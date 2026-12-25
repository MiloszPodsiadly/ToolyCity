package toolycity.realtime

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import fs2.kafka.*
import java.time.Instant
import scala.concurrent.duration.*
import toolycity.{
  KafkaTopicLifecycle,
  RuntimeDeadlines,
  RuntimeMetrics,
  StorageAdmissionController,
  StorageBudget
}
import toolycity.domain.*
import toolycity.persistence.CatalogRepository

enum RealtimePublicationFailureKind:
  case ControlledValidation
  case CatalogRejected
  case CatalogUnavailable
  case InvalidSnapshot
  case InvalidEvent
  case StorageDenied
  case DeadlineExceeded
  case BrokerOutcomeUnknown

final class RealtimePublicationFailure(
    val kind: RealtimePublicationFailureKind,
    val acknowledgedEvents: Int,
    cause: Throwable = null,
    val acknowledgements: Vector[PublishedRealtimeEvent] = Vector.empty
) extends RuntimeException(
      s"Realtime publication failed (${kind.toString.toLowerCase}) after $acknowledgedEvents broker acknowledgements",
      cause
    )

final case class RealtimeKafkaAcknowledgement(
    topic: String,
    partition: Int,
    offset: Long,
    timestamp: Option[Instant]
)

final case class PublishedRealtimeEvent(
    eventId: String,
    family: RealtimeEventFamily,
    acknowledgement: RealtimeKafkaAcknowledgement
)

enum RealtimePublicationState:
  case Published
  case PublishedPartial
  case Unchanged
  case EmptyComplete
  case EmptyPartial

final case class RealtimePublicationOutcome(
    state: RealtimePublicationState,
    generationId: Option[String],
    events: Vector[PublishedRealtimeEvent]
)

trait RealtimeSnapshotAdmission:
  def reauthorize(
      snapshot: FeedSnapshot[?]
  ): IO[Either[DomainError, FeedSnapshot[?]]]

  private[realtime] def managed: Resource[IO, RealtimeSnapshotAdmission] =
    Resource.pure(this)

object RealtimeSnapshotAdmission:
  def fromCatalog(catalog: CatalogRepository): RealtimeSnapshotAdmission =
    new RealtimeSnapshotAdmission:
      def reauthorize(
          snapshot: FeedSnapshot[?]
      ): IO[Either[DomainError, FeedSnapshot[?]]] =
        catalog.reauthorizeRealtimeSnapshot(snapshot)

      override private[realtime] def managed
          : Resource[IO, RealtimeSnapshotAdmission] =
        Resource
          .eval(
            BoundedTtlCache.create(
              capacity = 128,
              ttl = 1.second,
              clock = IO.monotonic,
              loader = catalog.providerMetadata
            )
          )
          .map { metadataCache =>
            new RealtimeSnapshotAdmission:
              def reauthorize(
                  snapshot: FeedSnapshot[?]
              ): IO[Either[DomainError, FeedSnapshot[?]]] =
                Option(snapshot)
                  .flatMap(value => Option(value.scope))
                  .fold(
                    IO.pure[Either[DomainError, FeedSnapshot[?]]](
                      Left(InvalidFeedSnapshot("snapshot must be present"))
                    )
                  ) { scope =>
                    def authorize(
                        metadata: ProviderMetadata
                    ): Either[DomainError, FeedSnapshot[?]] =
                      FeedSnapshot.reauthorize(snapshot, metadata)

                    metadataCache.get(scope.datasetId.providerId).flatMap {
                      case None =>
                        IO.pure(
                          Left(
                            RequestNotAdmitted(
                              RequestAdmissionProblem.InvalidScope
                            )
                          )
                        )
                      case Some(metadata) =>
                        authorize(metadata) match
                          case accepted @ Right(_) => IO.pure(accepted)
                          case rejected @ Left(_)  =>
                            metadataCache
                              .refresh(scope.datasetId.providerId)
                              .map(_.fold(rejected)(authorize))
                    }
                  }
          }

trait RealtimeKafkaStorageAdmission:
  def admit(
      events: Vector[RealtimeEventV1],
      records: Vector[RealtimeWireRecord]
  ): IO[Unit]

object RealtimeKafkaStorageAdmission:
  private[realtime] def fixedTopicBudget: RealtimeKafkaStorageAdmission =
    val plan = KafkaTopicLifecycle.specs
    val budget = KafkaTopicLifecycle.validateBudget(
      plan,
      StorageBudget.initial.allocation.kafka
    )
    new RealtimeKafkaStorageAdmission:
      def admit(
          events: Vector[RealtimeEventV1],
          records: Vector[RealtimeWireRecord]
      ): IO[Unit] =
        val valid = budget *> validateWirePlan(events, records, plan)
        valid.fold(
          message =>
            IO.raiseError(
              new RealtimePublicationFailure(
                RealtimePublicationFailureKind.StorageDenied,
                0,
                new IllegalArgumentException(message)
              )
            ),
          IO.pure
        )

  def fromStorageController(
      controller: StorageAdmissionController,
      replicationFactor: Short = 1.toShort
  ): RealtimeKafkaStorageAdmission =
    val plan = KafkaTopicLifecycle.specsFor(replicationFactor)
    val budget = KafkaTopicLifecycle.validateBudget(
      plan,
      StorageBudget.initial.allocation.kafka
    )
    val footprint = KafkaTopicLifecycle.estimatedFootprintBytes(plan)
    new RealtimeKafkaStorageAdmission:
      def admit(
          events: Vector[RealtimeEventV1],
          records: Vector[RealtimeWireRecord]
      ): IO[Unit] =
        val valid = budget *> validateWirePlan(events, records, plan)
        valid match
          case Left(message) =>
            IO.raiseError(
              new RealtimePublicationFailure(
                RealtimePublicationFailureKind.StorageDenied,
                0,
                new IllegalArgumentException(message)
              )
            )
          case Right(_) if events.isEmpty => IO.unit
          case Right(_)                   =>
            (controller, footprint) match
              case (null, _) =>
                IO.raiseError(
                  new RealtimePublicationFailure(
                    RealtimePublicationFailureKind.StorageDenied,
                    0,
                    new IllegalArgumentException(
                      "Kafka storage admission controller is unavailable"
                    )
                  )
                )
              case (_, Left(message)) =>
                IO.raiseError(
                  new RealtimePublicationFailure(
                    RealtimePublicationFailureKind.StorageDenied,
                    0,
                    new IllegalArgumentException(message)
                  )
                )
              case (admission, Right(bytes)) =>
                admission.admitKafkaRetention(bytes).adaptError { case error =>
                  new RealtimePublicationFailure(
                    RealtimePublicationFailureKind.StorageDenied,
                    0,
                    error
                  )
                }

  private def validateWirePlan(
      events: Vector[RealtimeEventV1],
      records: Vector[RealtimeWireRecord],
      plan: Vector[toolycity.KafkaTopicSpec]
  ): Either[String, Unit] =
    val byTopic = plan.map(spec => spec.name -> spec).toMap
    if events == null || records == null || events.size != records.size then
      Left("Kafka publication plan is invalid")
    else
      events.zip(records).traverse_ { case (event, record) =>
        val topic = RealtimeEventPublisher.topicFor(event.family)
        byTopic
          .get(topic)
          .toRight(s"Kafka topic $topic is not in the bounded topic plan")
          .flatMap { spec =>
            Either.cond(
              record.serializedBytes <= spec.maxMessageBytes.toLong &&
                record.serializedBytes <= spec.retentionBytes,
              (),
              s"Kafka message for $topic exceeds its admitted storage limit"
            )
          }
      }

private[realtime] trait RealtimeKafkaTransport:
  def publish(
      topic: String,
      record: RealtimeWireRecord
  ): IO[RealtimeKafkaAcknowledgement]

private final class Fs2RealtimeKafkaTransport(
    producer: KafkaProducer[IO, Array[Byte], Array[Byte]]
) extends RealtimeKafkaTransport:
  def publish(
      topic: String,
      record: RealtimeWireRecord
  ): IO[RealtimeKafkaAcknowledgement] =
    val headers = Headers.fromSeq(
      record.headers.map(header => Header(header.name, header.value))
    )
    val kafkaRecord = ProducerRecord(topic, record.key, record.value)
      .withHeaders(headers)
    producer
      .produce(ProducerRecords.one(kafkaRecord))
      .flatten
      .flatMap { result =>
        result.toList.headOption match
          case Some((_, metadata)) =>
            IO.pure(
              RealtimeKafkaAcknowledgement(
                topic,
                metadata.partition,
                metadata.offset,
                Option.when(metadata.timestamp >= 0L)(
                  Instant.ofEpochMilli(metadata.timestamp)
                )
              )
            )
          case None =>
            IO.raiseError(
              new IllegalStateException(
                "Kafka returned no producer acknowledgement"
              )
            )
      }

final class RealtimeEventPublisher private[realtime] (
    transport: RealtimeKafkaTransport,
    admission: RealtimeSnapshotAdmission,
    storageAdmission: RealtimeKafkaStorageAdmission,
    deadline: FiniteDuration,
    metrics: Option[RuntimeMetrics] = None
):
  def publish(
      snapshot: FeedSnapshot[?]
  ): IO[RealtimePublicationOutcome] =
    val family = RealtimeEventPublisher.familyLabel(snapshot)
    IO.monotonic.flatMap { started =>
      publishWithinDeadline(snapshot).attempt.flatMap { result =>
        IO.monotonic.flatMap { finished =>
          IO(
            metrics.foreach(
              _.realtimeStageCompleted(
                "publisher_operation",
                (finished - started).toNanos
              )
            )
          )
        } *> (result match
          case Right(outcome) => IO.pure(outcome)
          case Left(error)    =>
            val label = error match
              case failure: RealtimePublicationFailure
                  if failure.kind ==
                    RealtimePublicationFailureKind.BrokerOutcomeUnknown =>
                "publish_uncertain"
              case _ => "publish_failed"
            IO(metrics.foreach(_.realtimeEventCompleted(family, label))) *>
              IO.raiseError(error))
      }
    }

  private def measuredStage[A](stage: String)(operation: IO[A]): IO[A] =
    metrics match
      case None        => operation
      case Some(value) =>
        IO.monotonic.flatMap { started =>
          operation.guarantee(
            IO.monotonic.flatMap { finished =>
              IO(
                value.realtimeStageCompleted(
                  stage,
                  (finished - started).toNanos
                )
              )
            }
          )
        }

  private def publishWithinDeadline(
      snapshot: FeedSnapshot[?]
  ): IO[RealtimePublicationOutcome] =
    IO.monotonic.flatMap { started =>
      def remaining: IO[FiniteDuration] =
        IO.monotonic.map(now => deadline - (now - started))

      def withinDeadline[A](
          operation: IO[A],
          acknowledged: Vector[PublishedRealtimeEvent]
      ): IO[A] =
        remaining.flatMap { timeLeft =>
          if timeLeft <= Duration.Zero then
            IO.raiseError(
              new RealtimePublicationFailure(
                RealtimePublicationFailureKind.DeadlineExceeded,
                acknowledged.size,
                acknowledgements = acknowledged
              )
            )
          else
            operation.timeoutTo(
              timeLeft,
              IO.raiseError(
                new RealtimePublicationFailure(
                  RealtimePublicationFailureKind.DeadlineExceeded,
                  acknowledged.size,
                  acknowledgements = acknowledged
                )
              )
            )
        }

      def typedStage[A](
          operation: IO[A],
          kind: RealtimePublicationFailureKind,
          acknowledged: Vector[PublishedRealtimeEvent]
      ): IO[A] = operation.handleErrorWith {
        case failure: RealtimePublicationFailure => IO.raiseError(failure)
        case error                               =>
          IO.raiseError(
            new RealtimePublicationFailure(
              kind,
              acknowledged.size,
              error,
              acknowledged
            )
          )
      }

      if snapshot == null || snapshot.scope == null then
        IO.raiseError(
          new RealtimePublicationFailure(
            RealtimePublicationFailureKind.InvalidSnapshot,
            0
          )
        )
      else if snapshot.scope.purpose != AdmissionPurpose.Production then
        IO.raiseError(
          new RealtimePublicationFailure(
            RealtimePublicationFailureKind.ControlledValidation,
            0
          )
        )
      else
        for
          current <- typedStage(
            withinDeadline(
              measuredStage("publisher_catalog_admission")(
                admission.reauthorize(snapshot)
              ),
              Vector.empty
            ),
            RealtimePublicationFailureKind.CatalogUnavailable,
            Vector.empty
          )
          authorized <- current match
            case Left(_) =>
              IO.raiseError(
                new RealtimePublicationFailure(
                  RealtimePublicationFailureKind.CatalogRejected,
                  0
                )
              )
            case Right(value) if value == null || value.scope == null =>
              IO.raiseError(
                new RealtimePublicationFailure(
                  RealtimePublicationFailureKind.CatalogRejected,
                  0
                )
              )
            case Right(value)
                if value.scope.purpose != AdmissionPurpose.Production =>
              IO.raiseError(
                new RealtimePublicationFailure(
                  RealtimePublicationFailureKind.ControlledValidation,
                  0
                )
              )
            case Right(value) => IO.pure(value)
          prepared <- typedStage(
            withinDeadline(
              measuredStage("publisher_encode")(
                IO.delay {
                  RealtimeEventV1.fromSnapshot(authorized).flatMap { events =>
                    events.traverse(event =>
                      RealtimeEventV1.encode(event).map(event -> _)
                    )
                  }
                }
              ),
              Vector.empty
            ),
            RealtimePublicationFailureKind.InvalidEvent,
            Vector.empty
          )
          (events, records) <- prepared match
            case Left(_) =>
              IO.raiseError(
                new RealtimePublicationFailure(
                  RealtimePublicationFailureKind.InvalidEvent,
                  0
                )
              )
            case Right(values) =>
              IO.pure((values.map(_._1), values.map(_._2)))
          generationId = events.headOption.map(_.snapshot.generationId)
          _ <- typedStage(
            withinDeadline(
              measuredStage("publisher_storage_admission")(
                storageAdmission.admit(events, records)
              ),
              Vector.empty
            ),
            RealtimePublicationFailureKind.StorageDenied,
            Vector.empty
          )
          _ = events.foreach(event =>
            metrics.foreach(
              _.realtimeEventCompleted(
                RealtimeEventPublisher.familyLabel(event.family),
                "accepted"
              )
            )
          )
          published <- events
            .zip(records)
            .zipWithIndex
            .foldLeftM(
              Vector.empty[PublishedRealtimeEvent]
            ) { case (acknowledged, ((event, record), _)) =>
              val topic = RealtimeEventPublisher.topicFor(event.family)
              withinDeadline(
                transport.publish(topic, record),
                acknowledged
              ).timed
                .handleErrorWith {
                  case failure: RealtimePublicationFailure =>
                    IO.raiseError(failure)
                  case error =>
                    IO.raiseError(
                      new RealtimePublicationFailure(
                        RealtimePublicationFailureKind.BrokerOutcomeUnknown,
                        acknowledged.size,
                        error,
                        acknowledged
                      )
                    )
                }
                .flatMap { (duration, ack) =>
                  IO(
                    metrics.foreach(
                      _.realtimeStageCompleted(
                        "producer_to_broker_ack",
                        duration.toNanos
                      )
                    )
                  ) *> IO(
                    metrics.foreach(
                      _.realtimeEventCompleted(
                        RealtimeEventPublisher.familyLabel(event.family),
                        "published"
                      )
                    )
                  ) *> IO.pure(
                    acknowledged :+ PublishedRealtimeEvent(
                      event.eventId,
                      event.family,
                      ack
                    )
                  )
                }
            }
        yield
          val state = authorized.result match
            case AdmittedFeedSnapshotResult.Unchanged =>
              RealtimePublicationState.Unchanged
            case records: AdmittedFeedSnapshotResult.Records[?] =>
              if events.nonEmpty &&
                records.completeness == SnapshotCompleteness.Partial
              then RealtimePublicationState.PublishedPartial
              else if events.nonEmpty then RealtimePublicationState.Published
              else if records.completeness == SnapshotCompleteness.Partial then
                RealtimePublicationState.EmptyPartial
              else RealtimePublicationState.EmptyComplete
          RealtimePublicationOutcome(state, generationId, published)
    }

object RealtimeEventPublisher:
  private val ProducerCloseTimeout = 2.seconds

  def resource(
      bootstrapServers: String,
      admission: RealtimeSnapshotAdmission,
      storageAdmission: RealtimeKafkaStorageAdmission,
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeEventPublisher] =
    if bootstrapServers == null || bootstrapServers.isBlank || admission == null ||
      storageAdmission == null
    then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "Kafka publisher configuration is invalid"
          )
        )
      )
    else
      val settings = ProducerSettings[IO, Array[Byte], Array[Byte]]
        .withBootstrapServers(bootstrapServers)
        .withAcks(Acks.All)
        .withCloseTimeout(ProducerCloseTimeout)
        .withEnableIdempotence(true)
        .withRetries(5)
        .withMaxInFlightRequestsPerConnection(5)
        .withRequestTimeout(RuntimeDeadlines.kafkaProducerRequest)
        .withDeliveryTimeout(RuntimeDeadlines.kafkaProducerDelivery)
        .withProperty(
          "max.block.ms",
          RuntimeDeadlines.kafkaProducerBlock.toMillis.toString
        )
        .withProperty("buffer.memory", "4194304")
        .withBatchSize(16 * 1024)
        .withLinger(5.millis)
      admission.managed.flatMap { managedAdmission =>
        KafkaProducer.resource(settings).map { producer =>
          new RealtimeEventPublisher(
            new Fs2RealtimeKafkaTransport(producer),
            managedAdmission,
            storageAdmission,
            RuntimeDeadlines.kafkaPublication,
            metrics
          )
        }
      }

  private def familyLabel(snapshot: FeedSnapshot[?]): String =
    Option(snapshot)
      .flatMap(value => Option(value.scope))
      .map(_.capability)
      .fold("unknown") {
        case TransitCapability.VehiclePositions => "vehicle"
        case TransitCapability.TripUpdates      => "trip_update"
        case TransitCapability.ServiceAlerts    => "service_alert"
        case _                                  => "unknown"
      }

  private def familyLabel(family: RealtimeEventFamily): String =
    family match
      case RealtimeEventFamily.VehicleObserved     => "vehicle"
      case RealtimeEventFamily.TripUpdated         => "trip_update"
      case RealtimeEventFamily.ServiceAlertUpdated => "service_alert"

  private[realtime] def topicFor(family: RealtimeEventFamily): String =
    family match
      case RealtimeEventFamily.VehicleObserved =>
        "toolycity.vehicle.observed.v1"
      case RealtimeEventFamily.TripUpdated => "toolycity.trip.updated.v1"
      case RealtimeEventFamily.ServiceAlertUpdated =>
        "toolycity.service.alerts.v1"
