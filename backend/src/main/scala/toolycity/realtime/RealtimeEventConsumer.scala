package toolycity.realtime

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import fs2.kafka.*
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import org.apache.kafka.common.TopicPartition
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import toolycity.{Database, KafkaTopicLifecycle, RuntimeMetrics}
import toolycity.domain.*
import toolycity.persistence.*

final class RealtimeEventConsumer private (
    consumerHealthy: Ref[IO, Boolean],
    cleanupHealthy: Ref[IO, Boolean],
    offsetGapDetected: Ref[IO, Boolean]
):
  def healthy: IO[Boolean] =
    (consumerHealthy.get, cleanupHealthy.get, offsetGapDetected.get)
      .mapN((consumer, cleanup, gap) => consumer && cleanup && !gap)

  def hasOffsetGap: IO[Boolean] = offsetGapDetected.get

object RealtimeEventConsumer:
  val VehicleTopic = "toolycity.vehicle.observed.v1"
  val TripUpdateTopic = "toolycity.trip.updated.v1"
  val ServiceAlertTopic = "toolycity.service.alerts.v1"
  val Topics = Vector(VehicleTopic, TripUpdateTopic, ServiceAlertTopic)

  private val ConsumerGroup = "toolycity-realtime-consumer-v1"
  private val MaximumParallelPartitions =
    KafkaTopicLifecycle.specs
      .filter(spec => Topics.contains(spec.name))
      .map(_.partitions)
      .sum
  private val ExpectedPartitions = KafkaTopicLifecycle.specs
    .filter(spec => Topics.contains(spec.name))
    .flatMap(spec =>
      (0 until spec.partitions)
        .map(partition => new TopicPartition(spec.name, partition))
    )
    .toSet
  private val MaximumPollRecords = 32
  private val MaximumCommitBatchSize = 128
  private val OffsetCommitInterval = 500.millis
  private val MaximumRawMessageBytes = RealtimeEventV1.MaxSerializedMessageBytes
  private val CleanupInterval = 5.seconds
  private val CleanupBacklogDelay = 250.millis
  private val LagMonitoringInterval = 5.seconds
  private val MaximumRestartDelay = 30.seconds
  private val MaximumRestarts = 5

  private final case class ProcessedRecord(
      offset: CommittableOffset[IO],
      family: String,
      outcome: String
  )

  def resource(
      bootstrapServers: String,
      database: Database,
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeEventConsumer] =
    for
      consumerHealthy <- Resource.eval(Ref.of[IO, Boolean](false))
      cleanupHealthy <- Resource.eval(Ref.of[IO, Boolean](false))
      offsetGapDetected <- Resource.eval(Ref.of[IO, Boolean](false))
      providerMetadataCache <- Resource.eval(
        BoundedTtlCache.create(
          capacity = 128,
          ttl = 1.second,
          clock = IO.monotonic,
          loader = database.catalog.providerMetadata
        )
      )
      consumeFiber <- Resource.make(
        superviseWorker(
          "consumer",
          consume(
            bootstrapServers,
            database,
            providerMetadataCache,
            offsetGapDetected,
            metrics
          ),
          consumerHealthy,
          logger
        ).start
      )(_.cancel)
      cleanupFiber <- Resource.make(
        superviseWorker(
          "receipt cleanup",
          cleanup(database),
          cleanupHealthy,
          logger
        ).start
      )(_.cancel)
    yield new RealtimeEventConsumer(
      consumerHealthy,
      cleanupHealthy,
      offsetGapDetected
    )

  private def settings(
      bootstrapServers: String
  ): ConsumerSettings[IO, Array[Byte], Array[Byte]] =
    ConsumerSettings[IO, Array[Byte], Array[Byte]]
      .withBootstrapServers(bootstrapServers)
      .withGroupId(ConsumerGroup)
      .withAutoOffsetReset(AutoOffsetReset.Earliest)
      .withEnableAutoCommit(false)
      .withIsolationLevel(IsolationLevel.ReadCommitted)
      .withMaxPollRecords(MaximumPollRecords)
      .withMaxPrefetchBatches(2)
      .withMaxPollInterval(120.seconds)
      .withSessionTimeout(10.seconds)
      .withHeartbeatInterval(3.seconds)
      .withRequestTimeout(3.seconds)
      .withDefaultApiTimeout(3.seconds)
      .withCommitTimeout(5.seconds)
      .withPollInterval(50.millis)
      .withPollTimeout(100.millis)
      .withCloseTimeout(2.seconds)
      .withAllowAutoCreateTopics(false)
      .withProperties(
        "fetch.max.bytes" -> "6291456",
        "max.partition.fetch.bytes" -> "2097152"
      )

  private def consume(
      bootstrapServers: String,
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      offsetGapDetected: Ref[IO, Boolean],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    KafkaConsumer
      .resource[IO, Array[Byte], Array[Byte]](
        settings(bootstrapServers)
      )
      .use { consumer =>
        consumer.subscribeTo(Topics.head, Topics.tail*) *>
          consumer.partitionedStream
            .map(
              _.evalMap(record =>
                processRecord(database, providerMetadataCache, record, metrics)
              )
            )
            .parJoin(MaximumParallelPartitions)
            .groupWithin(MaximumCommitBatchSize, OffsetCommitInterval)
            .evalMap(commitBatch(_, metrics))
            .concurrently(
              monitorOffsets(consumer, offsetGapDetected, metrics)
            )
            .compile
            .drain
      }

  private def monitorOffsets(
      consumer: KafkaConsumer[IO, Array[Byte], Array[Byte]],
      offsetGapDetected: Ref[IO, Boolean],
      metrics: Option[RuntimeMetrics]
  ): Stream[IO, Unit] =
    def observe: IO[Unit] =
      consumer.assignment.flatMap { assigned =>
        val partitions =
          if assigned.nonEmpty then assigned.toSet else ExpectedPartitions
        if partitions.isEmpty then
          IO(metrics.foreach(_.realtimeKafkaConsumerSnapshot(0, Some(0L))))
        else
          for
            beginning <- consumer.beginningOffsets(partitions)
            committed <- consumer.committed(partitions)
            ending <- consumer.endOffsets(partitions)
            gap = partitions.exists { partition =>
              val firstAvailable = beginning.getOrElse(partition, 0L)
              committed
                .get(partition)
                .flatMap(Option(_))
                .exists(_.offset() < firstAvailable)
            }
            lag = partitions.iterator.map { partition =>
              val firstAvailable = beginning.getOrElse(partition, 0L)
              val durableNext = committed
                .get(partition)
                .flatMap(Option(_))
                .fold(firstAvailable)(_.offset())
              val retainedNext = math.max(durableNext, firstAvailable)
              math.max(
                0L,
                ending.getOrElse(partition, retainedNext) - retainedNext
              )
            }.sum
            _ <- IO(
              metrics.foreach(
                _.realtimeKafkaConsumerSnapshot(assigned.size, Some(lag))
              )
            )
            firstGap <- offsetGapDetected.modify { previous =>
              if gap && !previous then true -> true
              else previous -> false
            }
            _ <-
              if firstGap then
                IO(metrics.foreach(_.realtimeKafkaOffsetGapDetected()))
              else IO.unit
          yield ()
      }
    Stream.eval(observe).drain ++
      Stream.awakeEvery[IO](LagMonitoringInterval).evalMap(_ => observe)

  private def processRecord(
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      committable: CommittableConsumerRecord[
        IO,
        Array[Byte],
        Array[Byte]
      ],
      metrics: Option[RuntimeMetrics]
  ): IO[ProcessedRecord] =
    val record = committable.record
    val appendedAt = record.timestamp match
      case Timestamp.LogAppendTime(value) => Some(Instant.ofEpochMilli(value))
      case _                              => None
    val position = RealtimeBrokerPosition(
      record.topic,
      record.partition,
      record.offset,
      appendedAt
    )
    val wireParts = wirePartsFor(record.key, record.headers, record.value)
    val serializedBytes = wireParts.map(_._3).getOrElse(Long.MaxValue)
    lazy val rawDigest = digest(record.key, record.headers, record.value)
    val family = familyLabel(record.topic)
    val processed: IO[String] =
      if !Topics.contains(record.topic) then
        reject(database, position, "unexpected_topic", rawDigest)
      else if appendedAt.isEmpty then
        reject(database, position, "untrusted_timestamp", rawDigest)
      else if serializedBytes > MaximumRawMessageBytes then
        reject(database, position, "oversized_message", rawDigest)
      else
        wireParts match
          case None =>
            reject(database, position, "malformed_message", rawDigest)
          case Some((key, headers, byteCount)) =>
            val wire = new RealtimeWireRecord(
              key,
              headers,
              record.value,
              byteCount
            )
            RealtimeEventV1.decode(wire) match
              case Left(rejection) =>
                reject(
                  database,
                  position,
                  rejectionCategory(rejection),
                  rawDigest
                )
              case Right(event) =>
                if RealtimeEventPublisher.topicFor(event.family) != record.topic
                then
                  reject(database, position, "topic_family_mismatch", rawDigest)
                else
                  processEvent(
                    database,
                    providerMetadataCache,
                    event,
                    position,
                    rawDigest
                  )
    val queueDelay = appendedAt.traverse_ { timestamp =>
      val delayNanos = Math.max(
        0L,
        java.time.Duration.between(timestamp, Instant.now()).toNanos
      )
      IO(
        metrics.foreach(
          _.realtimeStageCompleted("consumer_broker_queue", delayNanos)
        )
      )
    }
    queueDelay *> IO.monotonic.flatMap { started =>
      processed
        .flatMap { outcome =>
          IO.monotonic
            .flatMap { finished =>
              IO(
                metrics.foreach(
                  _.realtimeStageCompleted(
                    "consumer_processing",
                    (finished - started).toNanos
                  )
                )
              )
            }
            .as(ProcessedRecord(committable.offset, family, outcome))
        }
        .handleErrorWith { error =>
          IO(metrics.foreach(_.realtimeEventCompleted(family, "retried"))) *>
            IO.raiseError(error)
        }
    }

  private def commitBatch(
      records: Chunk[ProcessedRecord],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    if records.isEmpty then IO.unit
    else
      CommittableOffsetBatch
        .fromFoldable[IO, Chunk](records.map(_.offset))
        .commit
        .timed
        .flatMap { (duration, _) =>
          IO {
            metrics.foreach { value =>
              value.realtimeStageCompleted(
                "consumer_offset_commit",
                duration.toNanos
              )
              records.foreach { record =>
                value.realtimeEventCompleted(record.family, "consumed")
                value.realtimeEventCompleted(record.family, record.outcome)
              }
            }
          }
        }
        .handleErrorWith { error =>
          IO(metrics.foreach { value =>
            records.foreach(record =>
              value.realtimeEventCompleted(record.family, "retried")
            )
          }) *> IO.raiseError(error)
        }

  private[realtime] def processEvent(
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      event: RealtimeEventV1,
      position: RealtimeBrokerPosition,
      rawDigest: => String
  ): IO[String] =
    val processing = event.payload match
      case vehicle: RealtimeEventPayload.VehicleObserved =>
        withProviderMetadata(
          database,
          providerMetadataCache,
          event.scope.providerId,
          position,
          rawDigest
        )(vehicleSnapshot(event, vehicle, _)) { snapshot =>
          database.realtime
            .processVehicleEvent(
              snapshot,
              RealtimeEventIdentity(
                event.eventId,
                event.logicalMeasurementId,
                event.logicalEvidenceFingerprint,
                position
              )
            )
            .map(processingOutcomeLabel)
        }
      case trip: RealtimeEventPayload.TripUpdated =>
        withProviderMetadata(
          database,
          providerMetadataCache,
          event.scope.providerId,
          position,
          rawDigest
        )(tripUpdateSnapshot(event, trip, _)) { snapshot =>
          database.realtime
            .processTripUpdateEvent(
              snapshot,
              RealtimeEventIdentity(
                event.eventId,
                event.logicalMeasurementId,
                event.logicalEvidenceFingerprint,
                position
              )
            )
            .map(processingOutcomeLabel)
        }
      case alerts: RealtimeEventPayload.ServiceAlertUpdated =>
        withProviderMetadata(
          database,
          providerMetadataCache,
          event.scope.providerId,
          position,
          rawDigest
        )(serviceAlertSnapshot(event, alerts, _)) { snapshot =>
          database.realtime
            .processServiceAlertEvent(
              snapshot,
              RealtimeEventIdentity(
                event.eventId,
                event.logicalMeasurementId,
                event.logicalEvidenceFingerprint,
                position
              )
            )
            .map(processingOutcomeLabel)
        }
    processing.handleErrorWith {
      case rejected: RealtimePersistenceRejected =>
        terminalCategory(rejected.kind) match
          case Some(category) => reject(database, position, category, rawDigest)
          case None           => IO.raiseError(rejected)
      case error => IO.raiseError(error)
    }

  private[realtime] def terminalCategory(
      kind: RealtimePersistenceRejectionKind
  ): Option[String] =
    kind match
      case RealtimePersistenceRejectionKind.ControlledValidation =>
        Some("controlled_validation")
      case RealtimePersistenceRejectionKind.UnsupportedCapability =>
        Some("unsupported_capability")
      case RealtimePersistenceRejectionKind.UnsupportedSnapshotMutation =>
        Some("unsupported_snapshot_mutation")
      case RealtimePersistenceRejectionKind.SnapshotTooLarge =>
        Some("snapshot_too_large")
      case RealtimePersistenceRejectionKind.IncompleteSnapshot =>
        Some("incomplete_snapshot")
      case RealtimePersistenceRejectionKind.MissingAdmittedScope =>
        Some("catalog_rejected")
      case RealtimePersistenceRejectionKind.TimestampPrecision =>
        Some("timestamp_precision")
      case RealtimePersistenceRejectionKind.MissingStableEntityKey =>
        Some("missing_stable_entity_key")
      case RealtimePersistenceRejectionKind.PartitionOutOfRange |
          RealtimePersistenceRejectionKind.TripEvidenceUnavailable |
          RealtimePersistenceRejectionKind.TypedStateCapacityExceeded |
          RealtimePersistenceRejectionKind.InvalidStoredData =>
        None

  private def withProviderMetadata[A](
      database: Database,
      cache: BoundedTtlCache[ProviderId, ProviderMetadata],
      providerId: ProviderId,
      position: RealtimeBrokerPosition,
      rawDigest: => String
  )(
      build: ProviderMetadata => Either[DomainError, A]
  )(process: A => IO[String]): IO[String] =
    def rejected: IO[String] =
      reject(database, position, "catalog_rejected", rawDigest)

    def buildAndProcess(metadata: ProviderMetadata): IO[String] =
      build(metadata) match
        case Right(value) => process(value)
        case Left(_)      => rejected

    cache.get(providerId).flatMap {
      case None           => rejected
      case Some(metadata) =>
        build(metadata) match
          case Right(value) => process(value)
          case Left(_)      =>
            cache.refresh(providerId).flatMap {
              case Some(refreshed) => buildAndProcess(refreshed)
              case None            => rejected
            }
    }

  private def vehicleSnapshot(
      event: RealtimeEventV1,
      vehicle: RealtimeEventPayload.VehicleObserved,
      metadata: ProviderMetadata
  ): Either[DomainError, FeedSnapshot[VehicleObservation]] =
    for
      authorized <- metadata.admitSourceScope(
        event.scope.feedId,
        event.scope.datasetId,
        event.scope.identityNamespace,
        event.scope.capability,
        event.scope.region,
        event.scope.network,
        event.scope.mode,
        event.scope.purpose
      )
      scope <- FeedSnapshotScope.from(authorized)
      entityKey <- vehicle.entityId.traverse(id =>
        FeedEntityKey.from(scope, id)
      )
      record <- FeedRecord.from(entityKey, vehicle.observation)
      mode <- event.snapshot.mode.toRight(
        InvalidFeedSnapshot("vehicle event is missing its source update mode")
      )
      completeness <- event.snapshot.completeness.toRight(
        InvalidFeedSnapshot("vehicle event is missing its source completeness")
      )
      result <- FeedSnapshotResult.records(
        mode,
        completeness,
        Vector(record),
        diagnostics = event.snapshot.diagnostics
      )
      snapshot <- FeedSnapshot.vehiclePositions(
        scope,
        result,
        event.publishedAt,
        event.receivedAt,
        event.sourceScheduleVersionHint
      )
    yield snapshot

  private def tripUpdateSnapshot(
      event: RealtimeEventV1,
      trip: RealtimeEventPayload.TripUpdated,
      metadata: ProviderMetadata
  ): Either[DomainError, FeedSnapshot[TripUpdate]] =
    typedSnapshot(event, trip.snapshot, metadata, FeedSnapshot.tripUpdates)

  private def serviceAlertSnapshot(
      event: RealtimeEventV1,
      alerts: RealtimeEventPayload.ServiceAlertUpdated,
      metadata: ProviderMetadata
  ): Either[DomainError, FeedSnapshot[ServiceAlert]] =
    typedSnapshot(event, alerts.snapshot, metadata, FeedSnapshot.serviceAlerts)

  private def typedSnapshot[A <: RealtimeCandidate](
      event: RealtimeEventV1,
      payload: RealtimeSnapshotPayload[A],
      metadata: ProviderMetadata,
      create: (
          FeedSnapshotScope,
          FeedSnapshotResult[A],
          Option[Instant],
          Instant,
          Option[SourceReferenceValue]
      ) => Either[DomainError, FeedSnapshot[A]]
  ): Either[DomainError, FeedSnapshot[A]] =
    for
      authorized <- metadata.admitSourceScope(
        event.scope.feedId,
        event.scope.datasetId,
        event.scope.identityNamespace,
        event.scope.capability,
        event.scope.region,
        event.scope.network,
        event.scope.mode,
        event.scope.purpose
      )
      scope <- FeedSnapshotScope.from(authorized)
      result <- payload match
        case RealtimeSnapshotPayload.Unchanged =>
          Right(FeedSnapshotResult.Unchanged)
        case records: RealtimeSnapshotPayload.Records[A] @unchecked =>
          for
            upserts <- records.upserts.traverse { record =>
              record.entityId
                .traverse(id => FeedEntityKey.from(scope, id))
                .flatMap(key => FeedRecord.from(key, record.value))
            }
            removals <- records.removals.traverse(FeedEntityKey.from(scope, _))
            rebuilt <- FeedSnapshotResult.records(
              records.mode,
              records.completeness,
              upserts,
              removals,
              records.diagnostics
            )
          yield rebuilt
      snapshot <- create(
        scope,
        result,
        event.publishedAt,
        event.receivedAt,
        event.sourceScheduleVersionHint
      )
    yield snapshot

  private def reject(
      database: Database,
      position: RealtimeBrokerPosition,
      category: String,
      payloadDigest: String
  ): IO[String] =
    database.realtime
      .recordTerminalRejection(position, category, payloadDigest)
      .as("rejected")

  private def familyLabel(topic: String): String =
    topic match
      case VehicleTopic      => "vehicle"
      case TripUpdateTopic   => "trip_update"
      case ServiceAlertTopic => "service_alert"
      case _                 => "unknown"

  private def processingOutcomeLabel(
      outcome: RealtimeProcessingOutcome
  ): String =
    outcome match
      case RealtimeProcessingOutcome.Applied(_) |
          RealtimeProcessingOutcome.AppliedSnapshot(_) =>
        "applied"
      case RealtimeProcessingOutcome.Stale               => "stale"
      case RealtimeProcessingOutcome.Duplicate           => "duplicate"
      case RealtimeProcessingOutcome.Conflict            => "conflict"
      case RealtimeProcessingOutcome.ExpiredReplay       => "expired_replay"
      case RealtimeProcessingOutcome.PermanentlyRejected => "rejected"

  private def wirePartsFor(
      key: Array[Byte],
      rawHeaders: Headers,
      value: Array[Byte]
  ): Option[(Array[Byte], Vector[RealtimeWireHeader], Long)] =
    if key == null || rawHeaders == null || value == null then None
    else
      val headers = rawHeaders.toChain.toList.toVector.map(header =>
        new RealtimeWireHeader(header.key, header.value)
      )
      if headers.exists(header => header.name == null || header.value == null)
      then None
      else
        val headerBytes = headers.foldLeft(0L) { (total, header) =>
          total + header.name.getBytes(StandardCharsets.UTF_8).length +
            header.value.length + 8L
        }
        val serializedBytes =
          value.length.toLong + key.length + headerBytes + 64L
        Some((key, headers, serializedBytes))

  private def digest(
      key: Array[Byte],
      headers: Headers,
      value: Array[Byte]
  ): String =
    val hasher = MessageDigest.getInstance("SHA-256")
    def update(bytes: Array[Byte]): Unit =
      if bytes != null then hasher.update(bytes)
    update(Option(key).getOrElse(Array.emptyByteArray))
    update(Option(value).getOrElse(Array.emptyByteArray))
    Option(headers).foreach(_.toChain.toList.foreach { header =>
      Option(header.key).foreach(name =>
        update(name.getBytes(StandardCharsets.UTF_8))
      )
      update(Option(header.value).getOrElse(Array.emptyByteArray))
    })
    hasher.digest().iterator.map(byte => f"${byte & 0xff}%02x").mkString

  private def rejectionCategory(value: RealtimeEventRejection): String =
    value match
      case RealtimeEventRejection.Malformed            => "malformed_message"
      case RealtimeEventRejection.InvalidScope         => "invalid_scope"
      case RealtimeEventRejection.ScopePayloadMismatch =>
        "scope_payload_mismatch"
      case RealtimeEventRejection.InvalidPayload     => "invalid_payload"
      case RealtimeEventRejection.InvalidIdentity    => "invalid_identity"
      case RealtimeEventRejection.UnsupportedVersion => "unsupported_version"
      case RealtimeEventRejection.UnsupportedFamily  => "unsupported_family"
      case RealtimeEventRejection.Oversized          => "oversized_message"
      case RealtimeEventRejection.UnsupportedVehicleRemoval =>
        "unsupported_removal"
      case RealtimeEventRejection.SnapshotRecordLimitExceeded => "record_limit"
      case RealtimeEventRejection.PayloadLimitExceeded        => "payload_limit"
      case RealtimeEventRejection.TimestampPrecision => "timestamp_precision"

  private def cleanup(database: Database): IO[Unit] =
    Ref.of[IO, Option[RealtimeTypedCleanupCursor]](None).flatMap {
      typedCursor =>
        def cleanAll: IO[Boolean] =
          for
            receipts <- (0 until RealtimeReceiptLimits.Shards).toVector
              .traverse(shard =>
                database.realtime.cleanupReceiptShard(
                  shard,
                  RealtimeReceiptLimits.CleanupBatchRows
                )
              )
            cursor <- typedCursor.get
            typed <- database.realtime.cleanupExpiredTypedCurrentState(
              RealtimeReceiptLimits.CleanupBatchRows,
              cursor
            )
            _ <- typedCursor.set(typed.nextCursor)
          yield receipts.exists(_.workRemains) || typed.workRemains

        def loop: IO[Unit] =
          cleanAll.flatMap(workRemains =>
            IO.sleep(
              if workRemains then CleanupBacklogDelay else CleanupInterval
            ) *> IO.cede *> loop
          )

        loop
    }

  private def superviseWorker(
      name: String,
      worker: IO[Unit],
      healthy: Ref[IO, Boolean],
      logger: Logger[IO]
  ): IO[Unit] =
    def loop(delay: FiniteDuration, restartsRemaining: Int): IO[Unit] =
      healthy.set(true) *> worker.attempt.flatMap {
        case Left(error) =>
          healthy.set(false) *>
            (if restartsRemaining > 0 then
               logger.error(
                 s"Realtime $name failed (${error.getClass.getSimpleName}); " +
                   s"restarting ($restartsRemaining attempts left)"
               ) *> IO.sleep(delay) *>
                 loop(
                   (delay * 2).min(MaximumRestartDelay),
                   restartsRemaining - 1
                 )
             else
               logger.error(
                 s"Realtime $name stopped after repeated failures " +
                   s"(${error.getClass.getSimpleName})"
               ))
        case Right(_) =>
          healthy.set(false) *>
            logger.error(
              s"Realtime $name stopped unexpectedly"
            )
      }
    loop(1.second, MaximumRestarts)
