package toolycity.realtime

import cats.effect.{Deferred, IO, Ref}
import java.time.Instant
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.domain.*

final class RealtimeEventPublisherSuite extends CatsEffectSuite:
  override val munitIOTimeout = 10.seconds

  private val allowAdmission = new RealtimeSnapshotAdmission:
    def reauthorize(
        snapshot: FeedSnapshot[?]
    ): IO[Either[DomainError, FeedSnapshot[?]]] = IO.pure(Right(snapshot))

  private val allowStorage = new RealtimeKafkaStorageAdmission:
    def admit(
        events: Vector[RealtimeEventV1],
        records: Vector[RealtimeWireRecord]
    ): IO[Unit] = IO.unit

  private def transport(
      publishRecord: (String, RealtimeWireRecord) => IO[
        RealtimeKafkaAcknowledgement
      ]
  ): RealtimeKafkaTransport =
    new RealtimeKafkaTransport:
      def publish(
          topic: String,
          record: RealtimeWireRecord
      ): IO[RealtimeKafkaAcknowledgement] = publishRecord(topic, record)

  private def publisher(
      sink: RealtimeKafkaTransport,
      admission: RealtimeSnapshotAdmission = allowAdmission,
      storage: RealtimeKafkaStorageAdmission = allowStorage,
      deadline: FiniteDuration = 2.seconds
  ): RealtimeEventPublisher =
    new RealtimeEventPublisher(sink, admission, storage, deadline)

  private def acknowledged(topic: String, offset: Long) =
    RealtimeKafkaAcknowledgement(topic, 0, offset, None)

  test("reports success only after the actual broker acknowledgement") {
    for
      entered <- Deferred[IO, Unit]
      acknowledge <- Deferred[IO, Unit]
      done <- Ref.of[IO, Boolean](false)
      sink = transport { (topic, _) =>
        entered.complete(()).void *> acknowledge.get.as(
          acknowledged(topic, 17L)
        )
      }
      fiber <- publisher(sink)
        .publish(RealtimePublisherFixtures.vehicleSnapshot)
        .flatTap(_ => done.set(true))
        .start
      _ <- entered.get
      beforeAck <- done.get
      _ = assert(!beforeAck)
      _ <- acknowledge.complete(())
      result <- fiber.joinWithNever
      afterAck <- done.get
      _ = assert(afterAck)
      _ = assertEquals(result.events.size, 1)
      _ = assertEquals(result.events.head.acknowledgement.offset, 17L)
    yield ()
  }

  test("retries of the same snapshot retain the deterministic event identity") {
    for
      ids <- Ref.of[IO, Vector[String]](Vector.empty)
      sink = transport { (topic, wire) =>
        val event = RealtimeEventV1
          .decode(wire)
          .fold(
            rejection =>
              throw new AssertionError(s"invalid wire record $rejection"),
            identity
          )
        ids.update(_ :+ event.eventId).as(acknowledged(topic, 1L))
      }
      publisherValue = publisher(sink)
      _ <- publisherValue.publish(RealtimePublisherFixtures.tripSnapshot)
      _ <- publisherValue.publish(RealtimePublisherFixtures.tripSnapshot)
      observed <- ids.get
      _ = assertEquals(observed.size, 2)
      _ = assertEquals(observed.head, observed.last)
    yield ()
  }

  test("keeps valid empty snapshots distinct from unchanged snapshots") {
    for
      sends <- Ref.of[IO, Int](0)
      sink = transport { (topic, _) =>
        sends.update(_ + 1).as(acknowledged(topic, 1L))
      }
      empty <- publisher(sink).publish(
        RealtimePublisherFixtures.emptyVehicleSnapshot
      )
      unchanged <- publisher(sink).publish(
        RealtimePublisherFixtures.unchangedTripSnapshot
      )
      attempted <- sends.get
      _ = assertEquals(empty.state, RealtimePublicationState.EmptyComplete)
      _ = assertEquals(empty.events.size, 0)
      _ = assertEquals(unchanged.state, RealtimePublicationState.Unchanged)
      _ = assertEquals(unchanged.events.size, 1)
      _ = assertEquals(attempted, 1)
    yield ()
  }

  test("rejects catalog and storage denials before Kafka receives a record") {
    for
      sends <- Ref.of[IO, Int](0)
      sink = transport { (topic, _) =>
        sends.update(_ + 1).as(acknowledged(topic, 0L))
      }
      deniedCatalog = new RealtimeSnapshotAdmission:
        def reauthorize(
            snapshot: FeedSnapshot[?]
        ): IO[Either[DomainError, FeedSnapshot[?]]] =
          IO.pure(
            Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
          )
      catalogResult <- publisher(sink, admission = deniedCatalog)
        .publish(RealtimePublisherFixtures.alertSnapshot)
        .attempt
      deniedStorage = new RealtimeKafkaStorageAdmission:
        def admit(
            events: Vector[RealtimeEventV1],
            records: Vector[RealtimeWireRecord]
        ): IO[Unit] =
          IO.raiseError(
            new RealtimePublicationFailure(
              RealtimePublicationFailureKind.StorageDenied,
              0
            )
          )
      storageResult <- publisher(sink, storage = deniedStorage)
        .publish(RealtimePublisherFixtures.alertSnapshot)
        .attempt
      attempted <- sends.get
      _ = assert(
        catalogResult.swap.toOption.exists(
          _.isInstanceOf[RealtimePublicationFailure]
        )
      )
      _ = assert(
        storageResult.swap.toOption.exists(
          _.isInstanceOf[RealtimePublicationFailure]
        )
      )
      _ = assertEquals(attempted, 0)
    yield ()
  }

  test("cancels a blocked broker wait when the monotonic deadline expires") {
    for
      entered <- Deferred[IO, Unit]
      cancelled <- Ref.of[IO, Boolean](false)
      sink = transport { (_, _) =>
        entered.complete(()).void *> IO
          .never[RealtimeKafkaAcknowledgement]
          .onCancel(cancelled.set(true))
      }
      result <- publisher(sink, deadline = 100.millis)
        .publish(RealtimePublisherFixtures.vehicleSnapshot)
        .attempt
      _ <- entered.get
      wasCancelled <- cancelled.get
      _ = assert(result.swap.toOption.exists {
        case failure: RealtimePublicationFailure =>
          failure.kind == RealtimePublicationFailureKind.DeadlineExceeded
        case _ => false
      })
      _ = assert(wasCancelled)
    yield ()
  }

  test("reports a partial generation when a later broker send fails") {
    for
      sends <- Ref.of[IO, Int](0)
      sink = transport { (topic, _) =>
        sends.modify(count => (count + 1, count + 1)).flatMap {
          case 1 => IO.pure(acknowledged(topic, 1L))
          case _ =>
            IO.raiseError(new IllegalStateException("broker unavailable"))
        }
      }
      result <- publisher(sink)
        .publish(RealtimePublisherFixtures.multiVehicleSnapshot)
        .attempt
      attempted <- sends.get
      _ = assertEquals(attempted, 2)
      _ = assert(result.swap.toOption.exists {
        case failure: RealtimePublicationFailure =>
          failure.kind == RealtimePublicationFailureKind.BrokerOutcomeUnknown &&
          failure.acknowledgedEvents == 1 &&
          failure.acknowledgements.map(_.acknowledgement.offset) == Vector(1L)
        case _ => false
      })
    yield ()
  }

  test("rejects controlled validation before admission or broker publication") {
    val scope = right(
      RealtimePublisherFixtures.metadata.admitSourceScope(
        RealtimePublisherFixtures.vehicleFeed,
        RealtimePublisherFixtures.datasetId,
        RealtimePublisherFixtures.namespace,
        TransitCapability.VehiclePositions,
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    val admitted = right(FeedSnapshotScope.from(scope))
    val snapshot = right(
      FeedSnapshot.vehiclePositions(
        admitted,
        FeedSnapshotResult.Unchanged,
        None,
        Instant.parse("2026-12-20T10:00:01Z")
      )
    )
    for
      sends <- Ref.of[IO, Int](0)
      sink = transport { (topic, _) =>
        sends.update(_ + 1).as(acknowledged(topic, 0L))
      }
      result <- publisher(sink).publish(snapshot).attempt
      attempted <- sends.get
      _ = assert(result.swap.toOption.exists {
        case failure: RealtimePublicationFailure =>
          failure.kind == RealtimePublicationFailureKind.ControlledValidation
        case _ => false
      })
      _ = assertEquals(attempted, 0)
    yield ()
  }

  private def right[A](value: Either[? <: DomainError, A]): A =
    value.fold(error => fail(error.message), identity)
