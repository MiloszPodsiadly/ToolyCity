package toolycity.realtime

import cats.effect.{IO, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import fs2.kafka.*
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.RetriableException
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
  private val VehiclePersistenceBatchDwell = 5.millis
  private val MaximumConsumerBatchWorkers = 16
  private val MaximumVehiclePersistenceBatchSize =
    RealtimeRepository.VehicleEventBatchLimit
  private val OffsetCommitInterval = 500.millis
  private val MaximumRawMessageBytes = RealtimeEventV1.MaxSerializedMessageBytes
  private val CleanupInterval = 5.seconds
  private val CleanupBacklogDelay = 250.millis
  private val LagMonitoringInterval = 5.seconds
  private val cleanupShardRotation = new AtomicInteger(0)
  private val RetryPolicy = SupervisorRetryPolicy(
    initialDelay = 1.second,
    maximumDelay = 30.seconds,
    jitterRatio = 0.2
  )

  private[realtime] final case class SupervisorRetryPolicy(
      initialDelay: FiniteDuration,
      maximumDelay: FiniteDuration,
      jitterRatio: Double
  ):
    require(initialDelay > Duration.Zero)
    require(maximumDelay >= initialDelay)
    require(jitterRatio >= 0.0 && jitterRatio <= 1.0)

    def delayAfter(failures: Int, jitterSample: Double): FiniteDuration =
      val base = (0 until failures.max(0).min(64)).foldLeft(initialDelay) {
        case (delay, _) => (delay * 2).min(maximumDelay)
      }
      val sample = jitterSample.max(0.0).min(1.0)
      val multiplier = 1.0 + ((sample * 2.0) - 1.0) * jitterRatio
      val jitteredNanos = (base.toNanos.toDouble * multiplier).toLong
      FiniteDuration(
        jitteredNanos.max(1L).min(maximumDelay.toNanos),
        NANOSECONDS
      )

  private[realtime] enum WorkerFailureClass:
    case KafkaDependency
    case DatabaseDependency
    case StorageDependency
    case StorageCapacity
    case ReceiptCapacity
    case RealtimeCapacity
    case AdvisoryCapacity
    case Fatal

  private final case class ProcessedRecord(
      offset: CommittableOffset[IO],
      family: String,
      outcome: String,
      topic: String,
      partition: Int
  )

  private final case class PreparedVehicleConsumerRecord(
      record: CommittableConsumerRecord[
        IO,
        Array[Byte],
        Array[Byte]
      ],
      snapshot: FeedSnapshot[VehicleObservation],
      identity: RealtimeEventIdentity
  )

  private[realtime] final case class OffsetObservation(
      assignedPartitions: Int,
      lag: Option[Long],
      hasGap: Boolean,
      verified: Boolean
  )

  private final case class SupervisorState(
      attempt: Long,
      consecutiveFailures: Int,
      lastFailure: Option[WorkerFailureClass]
  )

  def resource(
      bootstrapServers: String,
      database: Database,
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeEventConsumer] =
    resourceWithRetry(
      bootstrapServers,
      database,
      logger,
      metrics,
      RetryPolicy,
      IO.sleep,
      IO.delay(java.util.concurrent.ThreadLocalRandom.current().nextDouble())
    )

  private[realtime] def resourceWithRetry(
      bootstrapServers: String,
      database: Database,
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics],
      retryPolicy: SupervisorRetryPolicy,
      sleep: FiniteDuration => IO[Unit],
      jitter: IO[Double],
      beforeAttempt: IO[Unit] = IO.unit,
      beforeOffsetCommit: IO[Unit] = IO.unit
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
          (markReady, markConnected, markIdleRecovered) =>
            consume(
              bootstrapServers,
              database,
              providerMetadataCache,
              offsetGapDetected,
              metrics,
              consumerHealthy,
              markReady,
              markConnected,
              markIdleRecovered,
              beforeAttempt,
              beforeOffsetCommit
            ),
          consumerHealthy,
          logger,
          metrics,
          retryPolicy,
          sleep,
          jitter
        ).start
      )(_.cancel)
      cleanupFiber <- Resource.make(
        superviseWorker(
          "receipt_cleanup",
          (markReady, _, _) => cleanup(database, markReady, metrics),
          cleanupHealthy,
          logger,
          metrics,
          retryPolicy,
          sleep,
          jitter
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
      metrics: Option[RuntimeMetrics],
      consumerHealthy: Ref[IO, Boolean],
      markReady: IO[Unit],
      markConnected: IO[Unit],
      markIdleRecovered: IO[Boolean] => IO[Unit],
      beforeAttempt: IO[Unit],
      beforeOffsetCommit: IO[Unit]
  ): IO[Unit] =
    beforeAttempt *> KafkaConsumer
      .resource[IO, Array[Byte], Array[Byte]](
        settings(bootstrapServers)
      )
      .use { consumer =>
        consumer.subscribeTo(Topics.head, Topics.tail*) *>
          Semaphore[IO](MaximumConsumerBatchWorkers.toLong).flatMap {
            batchPermits =>
              val partitionRecords = consumer.partitionedStream
                .map { partition =>
                  partition
                    .groupWithin(
                      MaximumVehiclePersistenceBatchSize,
                      VehiclePersistenceBatchDwell
                    )
                    .evalMap { batch =>
                      val records = batch.toVector
                      if records.size >= 2 && records.headOption.exists(
                          _.record.topic == VehicleTopic
                        )
                      then
                        IO.monotonic.flatMap { waitingStarted =>
                          batchPermits.permit.use { _ =>
                            IO.monotonic.flatMap { acquiredAt =>
                              IO(
                                metrics.foreach(
                                  _.realtimeStageCompleted(
                                    "consumer_batch_permit_wait",
                                    (acquiredAt - waitingStarted).toNanos
                                  )
                                )
                              ) *> processPartitionBatch(
                                database,
                                providerMetadataCache,
                                records,
                                metrics
                              )
                            }
                          }
                        }
                      else
                        processPartitionBatch(
                          database,
                          providerMetadataCache,
                          records,
                          metrics
                        )
                    }
                    .flatMap(records => Stream.emits(records))
                }
                .parJoin(MaximumParallelPartitions)
              partitionRecords
                .groupWithin(MaximumCommitBatchSize, OffsetCommitInterval)
                .evalMap(batch =>
                  commitBatch(batch, metrics, beforeOffsetCommit) *> markReady
                )
                .concurrently(
                  monitorOffsets(
                    consumer,
                    offsetGapDetected,
                    metrics,
                    consumerHealthy,
                    markConnected,
                    markIdleRecovered,
                    database.ready
                  )
                )
                .compile
                .drain
          }
      }

  private def processPartitionBatch(
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      records: Vector[
        CommittableConsumerRecord[
          IO,
          Array[Byte],
          Array[Byte]
        ]
      ],
      metrics: Option[RuntimeMetrics]
  ): IO[Vector[ProcessedRecord]] =
    if records.size < 2 ||
      !records.headOption.exists(_.record.topic == VehicleTopic)
    then
      processRecordsIndividually(
        database,
        providerMetadataCache,
        records,
        metrics
      )
    else
      records
        .traverse(prepareVehicleRecord(providerMetadataCache, _))
        .attempt
        .flatMap {
          case Right(prepared) if prepared.forall(_.nonEmpty) =>
            processVehicleBatch(
              database,
              providerMetadataCache,
              prepared.flatten,
              metrics
            )
          case _ =>
            processRecordsIndividually(
              database,
              providerMetadataCache,
              records,
              metrics
            )
        }

  private def processVehicleBatch(
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      vehicles: Vector[PreparedVehicleConsumerRecord],
      metrics: Option[RuntimeMetrics]
  ): IO[Vector[ProcessedRecord]] =
    IO.monotonic.flatMap { started =>
      val startedAt = Instant.now()
      database.realtime
        .processVehicleEventsBatch(
          vehicles.map(vehicle => vehicle.snapshot -> vehicle.identity)
        )
        .attempt
        .flatMap {
          case Left(_: RealtimePersistenceRejected) =>
            IO.monotonic.flatMap { finished =>
              IO(
                metrics.foreach(
                  _.realtimeVehicleBatchFallback(
                    vehicles.size,
                    (finished - started).toNanos
                  )
                )
              ) *> processRecordsIndividually(
                database,
                providerMetadataCache,
                vehicles.map(_.record),
                metrics
              )
            }
          case Left(error) =>
            vehicles.traverse_(vehicle =>
              recordBrokerQueueDelay(vehicle.record, metrics, startedAt)
            ) *> IO(metrics.foreach { value =>
              vehicles.foreach(_ =>
                value.realtimeEventCompleted("vehicle", "retried")
              )
            }) *> IO.raiseError(error)
          case Right(outcomes) if outcomes.size != vehicles.size =>
            vehicles.traverse_(vehicle =>
              recordBrokerQueueDelay(vehicle.record, metrics, startedAt)
            ) *> IO.raiseError(
              new IllegalStateException(
                "vehicle persistence batch returned an incomplete outcome set"
              )
            )
          case Right(outcomes) =>
            IO.monotonic.flatMap { finished =>
              val elapsedNanos = (finished - started).toNanos
              vehicles.traverse_(vehicle =>
                recordBrokerQueueDelay(vehicle.record, metrics, startedAt)
              ) *> IO(
                metrics.foreach(
                  _.realtimeVehicleBatchCompleted(
                    vehicles.size,
                    elapsedNanos
                  )
                )
              ).as(
                vehicles.zip(outcomes).map { case (vehicle, outcome) =>
                  ProcessedRecord(
                    vehicle.record.offset,
                    "vehicle",
                    processingOutcomeLabel(outcome),
                    vehicle.record.record.topic,
                    vehicle.record.record.partition
                  )
                }
              )
            }
        }
    }

  private def processRecordsIndividually(
      database: Database,
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      records: Vector[
        CommittableConsumerRecord[
          IO,
          Array[Byte],
          Array[Byte]
        ]
      ],
      metrics: Option[RuntimeMetrics]
  ): IO[Vector[ProcessedRecord]] =
    records.traverse { record =>
      processRecord(
        database,
        providerMetadataCache,
        record,
        metrics
      )
    }

  private def prepareVehicleRecord(
      providerMetadataCache: BoundedTtlCache[ProviderId, ProviderMetadata],
      record: CommittableConsumerRecord[
        IO,
        Array[Byte],
        Array[Byte]
      ]
  ): IO[Option[PreparedVehicleConsumerRecord]] =
    val kafkaRecord = record.record
    val appendedAt = kafkaRecord.timestamp match
      case Timestamp.LogAppendTime(value) => Some(Instant.ofEpochMilli(value))
      case _                              => None
    val wireParts = wirePartsFor(
      kafkaRecord.key,
      kafkaRecord.headers,
      kafkaRecord.value
    )
    val serializedBytes = wireParts.map(_._3).getOrElse(Long.MaxValue)
    if kafkaRecord.topic != VehicleTopic || appendedAt.isEmpty ||
      serializedBytes > MaximumRawMessageBytes
    then IO.pure(None)
    else
      wireParts match
        case None                            => IO.pure(None)
        case Some((key, headers, byteCount)) =>
          val wire = new RealtimeWireRecord(
            key,
            headers,
            kafkaRecord.value,
            byteCount
          )
          RealtimeEventV1.decode(wire) match
            case Right(event)
                if RealtimeEventPublisher.topicFor(event.family) ==
                  VehicleTopic =>
              event.payload match
                case vehicle: RealtimeEventPayload.VehicleObserved =>
                  providerMetadataCache.get(event.scope.providerId).map {
                    case Some(metadata) =>
                      vehicleSnapshot(event, vehicle, metadata).toOption.map {
                        snapshot =>
                          val position = RealtimeBrokerPosition(
                            kafkaRecord.topic,
                            kafkaRecord.partition,
                            kafkaRecord.offset,
                            appendedAt
                          )
                          PreparedVehicleConsumerRecord(
                            record,
                            snapshot,
                            RealtimeEventIdentity(
                              event.eventId,
                              event.logicalMeasurementId,
                              event.logicalEvidenceFingerprint,
                              position
                            )
                          )
                      }
                    case None => None
                  }
                case _ => IO.pure(None)
            case _ => IO.pure(None)

  private def recordBrokerQueueDelay(
      committable: CommittableConsumerRecord[
        IO,
        Array[Byte],
        Array[Byte]
      ],
      metrics: Option[RuntimeMetrics],
      recordedAt: Instant
  ): IO[Unit] =
    val appendedAt = committable.record.timestamp match
      case Timestamp.LogAppendTime(value) => Some(Instant.ofEpochMilli(value))
      case _                              => None
    appendedAt.traverse_ { timestamp =>
      val delayNanos = Math.max(
        0L,
        java.time.Duration.between(timestamp, recordedAt).toNanos
      )
      IO(
        metrics.foreach(
          _.realtimeStageCompleted("consumer_broker_queue", delayNanos)
        )
      )
    }

  private def monitorOffsets(
      consumer: KafkaConsumer[IO, Array[Byte], Array[Byte]],
      offsetGapDetected: Ref[IO, Boolean],
      metrics: Option[RuntimeMetrics],
      consumerHealthy: Ref[IO, Boolean],
      markConnected: IO[Unit],
      markIdleRecovered: IO[Boolean] => IO[Unit],
      databaseReady: IO[Boolean]
  ): Stream[IO, Unit] =
    def observe: IO[Unit] =
      consumer.assignment.flatMap { assigned =>
        val partitions =
          if assigned.nonEmpty then assigned.toSet else ExpectedPartitions
        if partitions.isEmpty then
          IO(metrics.foreach(_.realtimeKafkaConsumerSnapshot(0, Some(0L)))) *>
            consumerHealthy.set(false)
        else
          for
            beginning <- consumer.beginningOffsets(partitions)
            committed <- consumer.committed(partitions)
            ending <- consumer.endOffsets(partitions)
            assignmentAfterQueries <- consumer.assignment
            observation = offsetObservation(
              assigned.toSet,
              partitions,
              assignmentAfterQueries.toSet,
              beginning,
              committed,
              ending
            )
            partitionLags = ExpectedPartitions.toVector.map { partition =>
              val lag =
                if !partitions.contains(partition) then None
                else
                  for
                    firstAvailable <- beginning.get(partition)
                    lastAvailable <- ending.get(partition)
                    if firstAvailable >= 0L && lastAvailable >= firstAvailable
                    durableNext = committed
                      .get(partition)
                      .flatMap(Option(_))
                      .fold(firstAvailable)(_.offset())
                    if durableNext >= 0L && durableNext <= lastAvailable
                  yield lastAvailable - math.max(durableNext, firstAvailable)
              (
                partition.topic(),
                partition.partition(),
                lag
              )
            }
            _ <- IO(
              metrics.foreach { value =>
                value.realtimeKafkaConsumerSnapshot(
                  observation.assignedPartitions,
                  observation.lag
                )
                partitionLags.foreach { case (topic, partition, lag) =>
                  value.realtimeKafkaConsumerPartitionSnapshot(
                    topic,
                    partition,
                    lag
                  )
                }
              }
            )
            firstGap <- offsetGapDetected.modify { previous =>
              if observation.hasGap && !previous then true -> true
              else previous -> false
            }
            gapLatched <- offsetGapDetected.get
            _ <-
              if firstGap then
                IO(metrics.foreach(_.realtimeKafkaOffsetGapDetected()))
              else IO.unit
            _ <-
              if observation.verified && !gapLatched then
                markConnected *>
                  (if observation.lag.contains(0L) then
                     markIdleRecovered(databaseReady)
                   else IO.unit)
              else consumerHealthy.set(false)
          yield ()
      }
    Stream.eval(observe).drain ++
      Stream.awakeEvery[IO](LagMonitoringInterval).evalMap(_ => observe)

  private[realtime] def offsetObservation(
      assigned: Set[TopicPartition],
      observedPartitions: Set[TopicPartition],
      assignmentAfterQueries: Set[TopicPartition],
      beginning: Map[TopicPartition, Long],
      committed: Map[TopicPartition, OffsetAndMetadata],
      ending: Map[TopicPartition, Long]
  ): OffsetObservation =
    val hasGap = observedPartitions.exists { partition =>
      beginning.get(partition).exists { firstAvailable =>
        committed
          .get(partition)
          .flatMap(Option(_))
          .exists(_.offset() < firstAvailable)
      }
    }
    val lags = observedPartitions.toVector.map { partition =>
      for
        firstAvailable <- beginning.get(partition)
        lastAvailable <- ending.get(partition)
        if firstAvailable >= 0L && lastAvailable >= firstAvailable
        durableNext = committed
          .get(partition)
          .flatMap(Option(_))
          .fold(firstAvailable)(_.offset())
        if durableNext >= 0L && durableNext <= lastAvailable
        retainedNext = math.max(durableNext, firstAvailable)
      yield lastAvailable - retainedNext
    }
    val lag =
      if lags.forall(_.nonEmpty) then
        try Some(lags.flatten.foldLeft(0L)(Math.addExact))
        catch case _: ArithmeticException => None
      else None
    val assignmentStable = assigned == assignmentAfterQueries
    val evidenceCoversAssignment = observedPartitions == assigned
    OffsetObservation(
      assigned.size,
      lag,
      hasGap,
      assigned.nonEmpty && assignmentStable && evidenceCoversAssignment &&
        lag.nonEmpty && !hasGap
    )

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
            .as(
              ProcessedRecord(
                committable.offset,
                family,
                outcome,
                record.topic,
                record.partition
              )
            )
        }
        .handleErrorWith { error =>
          IO(metrics.foreach(_.realtimeEventCompleted(family, "retried"))) *>
            IO.raiseError(error)
        }
    }

  private def commitBatch(
      records: Chunk[ProcessedRecord],
      metrics: Option[RuntimeMetrics],
      beforeOffsetCommit: IO[Unit]
  ): IO[Unit] =
    if records.isEmpty then IO.unit
    else
      beforeOffsetCommit *>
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
                  value.realtimeKafkaPartitionEventCommitted(
                    record.topic,
                    record.partition
                  )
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
      case RealtimePersistenceRejectionKind.VehicleIdentityCapacityExceeded =>
        Some("vehicle_identity_capacity_exhausted")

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

  private def cleanup(
      database: Database,
      markReady: IO[Unit],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    Ref.of[IO, Option[RealtimeTypedCleanupCursor]](None).flatMap {
      typedCursor =>
        def cleanAll: IO[Boolean] =
          for
            started <- IO.monotonic
            receipts <- cleanupShardOrder(
              cleanupShardRotation.getAndIncrement()
            )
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
            finished <- IO.monotonic
            now <- IO.realTimeInstant
            oldestDueAgeSeconds = receipts
              .flatMap(_.oldestExpiredAt)
              .map(expiredAt =>
                math.max(
                  0L,
                  java.time.Duration.between(expiredAt, now).getSeconds
                )
              )
              .maxOption
            _ = metrics.foreach(
              _.realtimeReceiptCleanupCycleCompleted(
                receipts.map(_.deletedRows).sum,
                receipts.exists(_.workRemains),
                oldestDueAgeSeconds,
                (finished - started).toNanos
              )
            )
            _ <- markReady
          yield receipts.exists(_.workRemains) || typed.workRemains

        def loop: IO[Unit] =
          cleanAll.flatMap(workRemains =>
            IO.sleep(
              if workRemains then CleanupBacklogDelay else CleanupInterval
            ) *> IO.cede *> loop
          )

        loop
    }

  private[realtime] def cleanupShardOrder(startShard: Int): Vector[Int] =
    val first = Math.floorMod(startShard, RealtimeReceiptLimits.Shards)
    Vector.tabulate(RealtimeReceiptLimits.Shards)(offset =>
      (first + offset) % RealtimeReceiptLimits.Shards
    )

  private[realtime] def superviseWorker(
      name: String,
      worker: (IO[Unit], IO[Unit], IO[Boolean] => IO[Unit]) => IO[Unit],
      healthy: Ref[IO, Boolean],
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics],
      retryPolicy: SupervisorRetryPolicy,
      sleep: FiniteDuration => IO[Unit],
      jitter: IO[Double]
  ): IO[Unit] =
    Ref.of[IO, SupervisorState](SupervisorState(0L, 0, None)).flatMap { state =>
      def reportRecovery(failures: Int): IO[Unit] =
        healthy.set(true) *>
          (if failures <= 0 then IO.unit
           else
             IO(metrics.foreach(_.realtimeWorkerEvent(name, "recovered"))) *>
               logger.info(s"Realtime $name recovered and ready"))

      def markReady(attempt: Long): IO[Unit] =
        state
          .modify { current =>
            if current.attempt != attempt then current -> None
            else
              current.copy(
                consecutiveFailures = 0,
                lastFailure = None
              ) -> Some(current.consecutiveFailures)
          }
          .flatMap(_.fold(IO.unit)(reportRecovery))

      def markConnected(attempt: Long): IO[Unit] =
        state.get.flatMap { current =>
          if current.attempt == attempt &&
            current.consecutiveFailures == 0 && current.lastFailure.isEmpty
          then healthy.set(true)
          else IO.unit
        }

      def markIdleRecovered(
          attempt: Long,
          databaseReady: IO[Boolean]
      ): IO[Unit] =
        state.get.flatMap { current =>
          val failureClass = current.lastFailure
          val dependencyReady =
            if current.attempt != attempt ||
              current.consecutiveFailures <= 0
            then None
            else
              failureClass match
                case Some(WorkerFailureClass.KafkaDependency) =>
                  Some(IO.pure(true))
                case Some(WorkerFailureClass.DatabaseDependency) =>
                  Some(databaseReady.handleError(_ => false))
                case _ => None
          dependencyReady.fold(IO.unit) { check =>
            check.flatMap {
              case false => IO.unit
              case true  =>
                state
                  .modify { latest =>
                    if latest.attempt == attempt &&
                      latest.lastFailure == failureClass &&
                      latest.consecutiveFailures > 0
                    then
                      latest.copy(
                        consecutiveFailures = 0,
                        lastFailure = None
                      ) -> Some(latest.consecutiveFailures)
                    else latest -> None
                  }
                  .flatMap(_.fold(IO.unit)(reportRecovery))
            }
          }
        }

      def loop: IO[Unit] = IO.defer {
        state
          .updateAndGet(current =>
            current.copy(attempt = Math.addExact(current.attempt, 1L))
          )
          .flatMap { attemptState =>
            val attempt = attemptState.attempt
            val ready = markReady(attempt)
            val connected = markConnected(attempt)
            val idleRecovered = (databaseReady: IO[Boolean]) =>
              markIdleRecovered(attempt, databaseReady)
            healthy.set(false) *>
              worker(ready, connected, idleRecovered).attempt.flatMap {
                case Left(error) =>
                  val failureClass = classifyWorkerFailure(error)
                  val isRecoverable = failureClass != WorkerFailureClass.Fatal
                  state
                    .modify { current =>
                      if current.attempt != attempt then
                        current -> current.consecutiveFailures
                      else
                        current.copy(
                          consecutiveFailures = current.consecutiveFailures + 1,
                          lastFailure = Some(failureClass)
                        ) -> current.consecutiveFailures
                    }
                    .flatMap { failuresBeforeThisAttempt =>
                      IO(
                        metrics.foreach(
                          _.realtimeWorkerEvent(
                            name,
                            if isRecoverable then "temporary_failure"
                            else "fatal_failure"
                          )
                        )
                      ) *> healthy.set(false) *>
                        (if isRecoverable then
                           jitter
                             .map(
                               retryPolicy.delayAfter(
                                 failuresBeforeThisAttempt,
                                 _
                               )
                             )
                             .flatMap { delay =>
                               IO(
                                 metrics.foreach(
                                   _.realtimeWorkerEvent(name, "restart")
                                 )
                               ) *>
                                 logger.warn(
                                   s"Realtime $name failed temporarily " +
                                     s"(${failureClass.toString}, ${error.getClass.getSimpleName}); " +
                                     s"retrying in ${delay.toMillis}ms"
                                 ) *> sleep(delay) *> loop
                             }
                         else
                           logger.error(
                             s"Realtime $name stopped on a permanent failure " +
                               s"(${error.getClass.getSimpleName})"
                           ))
                    }
                case Right(_) =>
                  healthy.set(false) *>
                    logger.error(
                      s"Realtime $name stopped unexpectedly"
                    )
              }
          }
      }
      loop
    }

  private[realtime] def classifyWorkerFailure(
      error: Throwable
  ): WorkerFailureClass =
    val visited = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[Throwable, java.lang.Boolean]()
    )

    def loop(current: Throwable): WorkerFailureClass =
      if current == null || !visited.add(current) then WorkerFailureClass.Fatal
      else
        current match
          case _: RetriableException => WorkerFailureClass.KafkaDependency
          case storage: ScheduleImportFailure =>
            storage.storageAdmissionFailure match
              case Some(kind) if kind.recoverable =>
                if kind == StorageAdmissionFailureKind.CapacityLimited then
                  WorkerFailureClass.StorageCapacity
                else WorkerFailureClass.StorageDependency
              case _ => WorkerFailureClass.Fatal
          case _: RealtimeReceiptCapacityExceeded =>
            WorkerFailureClass.ReceiptCapacity
          case _: AdvisoryLockCapacityExceeded =>
            WorkerFailureClass.AdvisoryCapacity
          case rejected: RealtimePersistenceRejected =>
            rejected.kind match
              case RealtimePersistenceRejectionKind.TripEvidenceUnavailable =>
                WorkerFailureClass.RealtimeCapacity
              case RealtimePersistenceRejectionKind.TypedStateCapacityExceeded =>
                WorkerFailureClass.RealtimeCapacity
              case RealtimePersistenceRejectionKind.VehicleIdentityCapacityExceeded =>
                WorkerFailureClass.Fatal
              case _ => WorkerFailureClass.Fatal
          case persistence: PersistenceError =>
            persistence.kind match
              case PersistenceFailureKind.ConnectionUnavailable |
                  PersistenceFailureKind.Timeout |
                  PersistenceFailureKind.TransactionConflict =>
                WorkerFailureClass.DatabaseDependency
              case PersistenceFailureKind.DatabaseFailure
                  if persistence.sqlState.exists(
                    Set("57P01", "57P02", "57P03").contains
                  ) || hasTransientDatabaseCause(persistence.getCause) =>
                WorkerFailureClass.DatabaseDependency
              case _ => WorkerFailureClass.Fatal
          case _: java.sql.SQLTransientException |
              _: java.sql.SQLRecoverableException |
              _: java.net.ConnectException |
              _: java.net.SocketTimeoutException =>
            WorkerFailureClass.DatabaseDependency
          case _: java.util.concurrent.CancellationException |
              _: InterruptedException =>
            WorkerFailureClass.Fatal
          case other => loop(other.getCause)

    loop(error)

  private def hasTransientDatabaseCause(error: Throwable): Boolean =
    val visited = java.util.Collections.newSetFromMap(
      new java.util.IdentityHashMap[Throwable, java.lang.Boolean]()
    )

    def loop(current: Throwable): Boolean =
      if current == null || !visited.add(current) then false
      else
        current match
          case _: java.sql.SQLTransientException |
              _: java.sql.SQLRecoverableException =>
            true
          case other => loop(other.getCause)

    loop(error)
