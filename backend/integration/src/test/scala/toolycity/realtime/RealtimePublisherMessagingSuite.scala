package toolycity.realtime

import cats.effect.IO
import cats.syntax.all.*
import fs2.kafka.*
import java.nio.charset.StandardCharsets
import java.util.UUID
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.IntegrationServices
import toolycity.domain.FeedSnapshot

final class RealtimePublisherMessagingSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test(
    "publishes all admitted event families with keys, headers and broker acks"
  ) {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val snapshots: Vector[FeedSnapshot[?]] = Vector(
        RealtimePublisherFixtures.vehicleSnapshot,
        RealtimePublisherFixtures.tripSnapshot,
        RealtimePublisherFixtures.alertSnapshot
      )
      val admission = new RealtimeSnapshotAdmission:
        def reauthorize(
            snapshot: FeedSnapshot[?]
        ): IO[Either[toolycity.domain.DomainError, FeedSnapshot[?]]] =
          IO.pure(Right(snapshot))
      val consumerSettings = ConsumerSettings[IO, Array[Byte], Array[Byte]]
        .withBootstrapServers(bootstrap)
        .withGroupId(s"realtime-publisher-${UUID.randomUUID()}")
        .withAutoOffsetReset(AutoOffsetReset.Earliest)
        .withEnableAutoCommit(false)
        .withCloseTimeout(2.seconds)

      for
        _ <- toolycity.KafkaTopicLifecycle.initializeTopics(bootstrap)
        outcomes <- RealtimeEventPublisher
          .resource(
            bootstrap,
            admission,
            RealtimeKafkaStorageAdmission.fixedTopicBudget
          )
          .use(publisher => snapshots.traverse(publisher.publish))
        records <- KafkaConsumer
          .stream(consumerSettings)
          .subscribeTo(
            "toolycity.vehicle.observed.v1",
            "toolycity.trip.updated.v1",
            "toolycity.service.alerts.v1"
          )
          .records
          .take(3)
          .compile
          .toVector
          .timeout(20.seconds)
        decoded <- records.traverse { committable =>
          val raw = committable.record
          val headers = raw.headers.toChain.toList.toVector.map(header =>
            new RealtimeWireHeader(header.key, header.value)
          )
          val wire = new RealtimeWireRecord(
            raw.key,
            headers,
            raw.value,
            serializedBytes(raw.key, raw.value, headers)
          )
          IO.fromEither(
            RealtimeEventV1
              .decode(wire)
              .left
              .map(error =>
                new IllegalStateException(s"invalid Kafka record: $error")
              )
          ).map(event => (raw.topic, raw.key, event))
        }
        _ <- IO {
          assertEquals(outcomes.map(_.events.size), Vector(1, 1, 1))
          assert(
            outcomes.flatMap(_.events).forall(_.acknowledgement.offset >= 0L)
          )
          assertEquals(
            decoded.map(_._3.family).toSet,
            Set(
              RealtimeEventFamily.VehicleObserved,
              RealtimeEventFamily.TripUpdated,
              RealtimeEventFamily.ServiceAlertUpdated
            )
          )
          assertEquals(
            decoded.map(_._1).toSet,
            Set(
              "toolycity.vehicle.observed.v1",
              "toolycity.trip.updated.v1",
              "toolycity.service.alerts.v1"
            )
          )
          decoded.foreach { case (topic, key, event) =>
            assertEquals(
              new String(key, StandardCharsets.UTF_8),
              event.partitionKey
            )
            assertEquals(
              topic,
              event.family match
                case RealtimeEventFamily.VehicleObserved =>
                  "toolycity.vehicle.observed.v1"
                case RealtimeEventFamily.TripUpdated =>
                  "toolycity.trip.updated.v1"
                case RealtimeEventFamily.ServiceAlertUpdated =>
                  "toolycity.service.alerts.v1"
            )
          }
        }
      yield ()
    }
  }

  test(
    "reauthorizes snapshot after Kafka retention storage admission"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        admitted <- toolycity.Database
          .resource(fixture.database)
          .use { database =>
            database.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            ) *>
              database.storageAdmission.admitKafkaRetention(
                432L * 1024L * 1024L
              ) *>
              database.catalog.reauthorizeRealtimeSnapshot(
                RealtimePublisherFixtures.vehicleSnapshot
              )
          }
        _ <- IO(
          assert(admitted.isRight, s"catalog rejected fixture: $admitted")
        )
      yield ()
    }
  }

  test(
    "reauthorizes a snapshot against the current verified database catalog"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        admitted <- toolycity.Database
          .resource(fixture.database)
          .use { database =>
            database.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            ) *> database.catalog.reauthorizeRealtimeSnapshot(
              RealtimePublisherFixtures.vehicleSnapshot
            )
          }
        _ <- IO(
          assert(admitted.isRight, s"catalog rejected fixture: $admitted")
        )
      yield ()
    }
  }

  private def serializedBytes(
      key: Array[Byte],
      value: Array[Byte],
      headers: Vector[RealtimeWireHeader]
  ): Long =
    val headerBytes = headers.foldLeft(0L) { (total, header) =>
      total + header.name.getBytes(StandardCharsets.UTF_8).length +
        header.value.length + 8L
    }
    value.length.toLong + key.length + headerBytes + 64L
