package toolycity.realtime

import cats.effect.{Deferred, ExitCode, FiberIO, IO, IOApp, Ref, Resource}
import cats.effect.std.{Queue, Semaphore, Supervisor}
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.circe.jawn.parse
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Properties
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.admin.{AdminClient, OffsetSpec}
import org.apache.kafka.common.TopicPartition
import org.testcontainers.containers.GenericContainer
import org.testcontainers.DockerClientFactory
import org.testcontainers.kafka.KafkaContainer
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using
import toolycity.*
import toolycity.domain.*
import toolycity.persistence.RealtimeProjectionTarget

/** Explicit disposable-container performance profile.
  *
  * Invoke with integration/Test/runMain
  * toolycity.realtime.RealtimePipelinePerformanceProfile normal. It is not
  * registered as an automatically running test.
  */
object RealtimePipelinePerformanceProfile extends IOApp:
  private val MiB = 1024L * 1024L
  private val GiB = 1024L * MiB
  private val DatabasePoolSize = 16
  private val PublisherWorkers = 16
  private val OfferQueueCapacity = 128
  private val OfferDescriptorUpperBoundBytes = 256L
  private val RedisObserverInterval = 100.millis
  private val RedisObserverParallelism = 8
  private val AcceptedRateTolerance = 0.05

  private[realtime] final case class Profile(
      name: String,
      warmupEvents: Int,
      measuredEvents: Int,
      vehicles: Int,
      interval: FiniteDuration,
      timeout: FiniteDuration,
      minimumFreeBytes: Long
  )

  private[realtime] final case class Attempt(
      index: Int,
      vehicle: Int,
      receivedAt: Instant,
      scheduledAt: FiniteDuration,
      checkedAt: FiniteDuration,
      admittedAt: Option[FiniteDuration],
      startedAt: Option[FiniteDuration],
      eventId: Option[String],
      acknowledgement: Option[RealtimeKafkaAcknowledgement],
      brokerAckAt: Option[FiniteDuration],
      acknowledgeNanos: Option[Long],
      failure: Option[String]
  )

  private final case class Offer(
      index: Int,
      vehicle: Int,
      receivedAt: Instant,
      scheduledAt: FiniteDuration,
      admittedAt: Deferred[IO, FiniteDuration]
  )

  private final case class PhaseState(
      queue: Queue[IO, Option[Offer]],
      attempts: Ref[IO, Map[Int, Attempt]],
      completedCount: Ref[IO, Int],
      allCompleted: Deferred[IO, Unit],
      inFlight: Ref[IO, Int],
      peakInFlight: Ref[IO, Int],
      queueDepth: Ref[IO, Int],
      queueGate: Semaphore[IO],
      peakQueue: Ref[IO, Int],
      tracking: Option[Ref[IO, Map[Int, Attempt]]],
      expectedCount: Int
  )

  private final case class PhaseResult(
      attempts: Vector[Attempt],
      startedAt: FiniteDuration,
      generatorFinishedAt: FiniteDuration,
      completedAt: FiniteDuration,
      peakQueueCount: Int,
      peakInFlight: Int
  )

  private[realtime] final case class VisibilitySample(
      vehicle: Int,
      eventIndex: Int,
      revision: Long,
      observedAt: FiniteDuration,
      sourceAt: Instant,
      sourceAgeNanos: Long
  )

  private[realtime] final case class ReadableVehicleState(
      sourceAt: Instant,
      revision: Long
  )

  private[realtime] final case class ProjectionResult(
      visible: Int,
      exactVisible: Int,
      superseded: Int,
      latencyNanos: Vector[Long],
      scheduledLatencyNanos: Vector[Long],
      ackToReadableNanos: Vector[Long],
      sourceAgeNanos: Vector[Long],
      unresolvedEventIndexes: Vector[Int],
      observerPollCount: Int,
      observerPollNanos: Vector[Long],
      observerIntervalNanos: Vector[Long],
      invalidPayloadSamples: Long
  )

  private final case class FinalProjectionCheck(
      validLatestKeys: Int,
      missingVehicleIds: Vector[Int],
      invalidVehicleIds: Vector[Int]
  )

  private final case class OffsetCheck(
      assignedPartitions: Int,
      checkedPartitions: Int,
      endLag: Long,
      commitMismatches: Vector[String]
  )

  private final case class ReceiptCheck(
      matchedAcknowledgements: Int,
      unexpectedDuplicateOutcomes: Long,
      mismatchedEventIds: Vector[String]
  )

  private[realtime] final case class PassFacts(
      expectedOffers: Int,
      acceptedOffers: Int,
      failedOffers: Int,
      invalidSamples: Long,
      acknowledgedRate: Double,
      minimumRate: Double,
      allDurable: Boolean,
      readableSamples: Int,
      unresolvedSamples: Int,
      latestKeys: Int,
      expectedLatestKeys: Int,
      latencySamples: Int,
      expectedLatencySamples: Int,
      p95Nanos: Long,
      p99Nanos: Long,
      sampledEndLag: Long,
      directEndLag: Long,
      offsetMismatches: Int,
      matchedReceipts: Int,
      expectedReceipts: Int,
      duplicateOutcomes: Long,
      receiptMismatches: Int,
      healthy: Boolean
  )

  private final case class Result(
      profile: Profile,
      warmupAccepted: Int,
      warmupFailed: Int,
      warmupElapsed: FiniteDuration,
      measuredElapsed: FiniteDuration,
      measuredPhase: PhaseResult,
      measured: Vector[Attempt],
      durableCounts: (Long, Long, Long),
      projection: ProjectionResult,
      finalProjection: FinalProjectionCheck,
      offsetCheck: OffsetCheck,
      receiptCheck: ReceiptCheck,
      consumerHealthy: Boolean,
      workerHealthy: Boolean,
      lagSamples: Vector[Long],
      databaseBytesBefore: Long,
      databaseBytesAfter: Long,
      postgresVolumeBytesBefore: Long,
      postgresVolumeBytesAfter: Long,
      kafkaVolumeBytesBefore: Long,
      kafkaVolumeBytesAfter: Long,
      redisUsedMemoryBytes: Long,
      redisKeys: Long,
      availableBytesBefore: Long,
      availableBytesAfter: Long,
      gcMillisBefore: Long,
      gcMillisAfter: Long,
      peakHeapBytes: Long,
      dockerMemoryBytes: Long,
      dockerProcessors: Int,
      dockerContainerLimits: String,
      renderedMetrics: String
  )

  def run(args: List[String]): IO[ExitCode] =
    args match
      case List("normal") => runProfile(normal).flatMap(finish)
      case List("scale")  => runProfile(scale).flatMap(finish)
      case _              =>
        IO.println("Choose exactly one explicit profile: normal or scale")
          .as(ExitCode.Error)

  private def normal: Profile =
    Profile(
      "normal",
      warmupEvents = 1000,
      measuredEvents = 6000,
      vehicles = 1000,
      interval = 5.millis,
      timeout = 3.minutes,
      minimumFreeBytes = 512L * MiB
    )

  private def scale: Profile =
    Profile(
      "scale",
      warmupEvents = 5000,
      measuredEvents = 60000,
      vehicles = 5000,
      interval = 1.millis,
      timeout = 5.minutes,
      minimumFreeBytes = 2L * GiB
    )

  private def finish(result: Result): IO[ExitCode] =
    val accepted = result.measured.count(_.eventId.nonEmpty)
    val failures = result.measured.count(_.failure.nonEmpty)
    val acknowledgedRate =
      accepted.toDouble /
        math.max(
          (result.measuredPhase.completedAt - result.measuredPhase.startedAt)
            .toNanos.toDouble / 1e9,
          0.001
        )
    val targetRate = 1.second.toNanos.toDouble / result.profile.interval.toNanos
    val expectedDurable =
      (result.profile.warmupEvents + result.profile.measuredEvents).toLong
    val allEventsDurable =
      result.durableCounts == (
        expectedDurable,
        expectedDurable,
        expectedDurable
      )
    val facts = PassFacts(
      result.profile.measuredEvents,
      accepted,
      failures + result.warmupFailed,
      result.projection.invalidPayloadSamples,
      acknowledgedRate,
      targetRate * (1.0 - AcceptedRateTolerance),
      allEventsDurable && result.warmupAccepted == result.profile.warmupEvents,
      result.projection.visible,
      result.projection.unresolvedEventIndexes.size,
      result.finalProjection.validLatestKeys,
      result.profile.vehicles,
      result.projection.latencyNanos.size,
      accepted,
      percentile(result.projection.latencyNanos, 0.95),
      percentile(result.projection.latencyNanos, 0.99),
      result.lagSamples.filter(_ >= 0L).lastOption.getOrElse(-1L),
      result.offsetCheck.endLag,
      result.offsetCheck.commitMismatches.size,
      result.receiptCheck.matchedAcknowledgements,
      expectedDurable.toInt,
      result.receiptCheck.unexpectedDuplicateOutcomes,
      result.receiptCheck.mismatchedEventIds.size,
      result.consumerHealthy && result.workerHealthy
    )
    val passed = passes(facts) &&
      result.finalProjection.missingVehicleIds.isEmpty &&
      result.finalProjection.invalidVehicleIds.isEmpty &&
      result.projection.latencyNanos.size == accepted
    IO.println(render(result, passed))
      .as(
        if passed then ExitCode.Success else ExitCode.Error
      )

  private[realtime] def passes(facts: PassFacts): Boolean =
    facts.acceptedOffers == facts.expectedOffers && facts.failedOffers == 0 &&
      facts.invalidSamples == 0L &&
      facts.acknowledgedRate >= facts.minimumRate && facts.allDurable &&
      facts.readableSamples == facts.acceptedOffers &&
      facts.unresolvedSamples == 0 && facts.latestKeys == facts.expectedLatestKeys &&
      facts.latencySamples == facts.expectedLatencySamples &&
      facts.p95Nanos <= 3.seconds.toNanos && facts.p99Nanos <= 4.seconds.toNanos &&
      facts.directEndLag == 0L && facts.offsetMismatches == 0 &&
      facts.matchedReceipts == facts.expectedReceipts &&
      facts.duplicateOutcomes == 0L && facts.receiptMismatches == 0 && facts.healthy

  private def runProfile(profile: Profile): IO[Result] =
    IntegrationServices.postgres
      .use { postgres =>
        IntegrationServices.kafka.use { kafka =>
          IntegrationServices.redis.use { case (redisContainer, cacheConfig) =>
            for
              availableBefore <- hostAvailableBytes
              _ <- requireSpace(profile, availableBefore)
              _ <- IntegrationServices.migrate(postgres)
              metrics <- IntegrationServices.runtimeMetrics
              result <- Database
                .resource(
                  postgres.database.copy(maxPoolSize = DatabasePoolSize),
                  metrics,
                  metrics
                )
                .use { database =>
                  Cache.resource(cacheConfig).use { redis =>
                    val bootstrap = kafka.getBootstrapServers
                    val logger =
                      Slf4jLogger.getLoggerFromName[IO](
                        "toolycity-realtime-performance"
                      )
                    for
                      _ <- database.catalog.registerProviderMetadata(
                        RealtimePublisherFixtures.metadata
                      )
                      _ <- KafkaTopicLifecycle.initializeTopics(bootstrap)
                      postgresBefore <- allocatedBytes(
                        postgres.container,
                        "/var/lib/postgresql"
                      )
                      kafkaBefore <- kafkaAllocatedBytes(kafka)
                      _ <- IntegrationServices.refreshStorageEvidence(
                        postgres.storageMeasurementPath,
                        postgresBefore + kafkaBefore,
                        postgresBefore,
                        coveredGrowthWatermark = 0L,
                        availableBytes = availableBefore
                      )
                      databaseBefore <- databaseBytes(database)
                      gcBefore <- gcCollectionMillis
                      heapPeak <- Ref.of[IO, Long](heapUsedBytes)
                      lagSamples <- Ref.of[IO, Vector[Long]](Vector.empty)
                      result <- RealtimeEventConsumer
                        .resource(bootstrap, database, logger, Some(metrics))
                        .use { consumer =>
                          RealtimeProjectionWorker
                            .resource(database, redis, logger, Some(metrics))
                            .use { worker =>
                              RealtimeEventPublisher
                                .resource(
                                  bootstrap,
                                  RealtimeSnapshotAdmission.fromCatalog(
                                    database.catalog
                                  ),
                                  RealtimeKafkaStorageAdmission
                                    .fromStorageController(
                                      database.storageAdmission
                                    ),
                                  Some(metrics)
                                )
                                .use { publisher =>
                                  Resource.make(
                                    startSampler(
                                      metrics,
                                      lagSamples,
                                      heapPeak
                                    )
                                  )(_._1.cancel).use { sampler =>
                                    for
                                        _ <- IO.println(
                                        profile.name + ": starting warmup offered=" +
                                          profile.warmupEvents
                                      )
                                        warmupStart <- IO.monotonic
                                        warmupPhase <- publishPhase(
                                        publisher,
                                        profile,
                                        firstIndex = 0,
                                        count = profile.warmupEvents,
                                        tracking = None,
                                        phaseFinished = None
                                      )
                                        warmup = warmupPhase.attempts
                                        warmupAccepted = warmup.count(_.eventId.nonEmpty)
                                        warmupFailed = warmup.count(_.failure.nonEmpty)
                                        warmupFailureKinds = warmup.flatMap(_.failure)
                                          .groupMapReduce(identity)(_ => 1)(_ + _)
                                          .toVector
                                          .sortBy(_._1)
                                          .map { case (kind, count) => s"$kind=$count" }
                                          .mkString(",")
                                        _ <- IO.println(
                                        profile.name + ": warmup finished accepted=" +
                                          warmupAccepted +
                                          " failures=" +
                                          warmupFailed +
                                          " failure_kinds=" + warmupFailureKinds +
                                          " schedule_seconds=" +
                                          (warmupPhase.generatorFinishedAt - warmupPhase.startedAt).toNanos / 1e9 +
                                          " completion_seconds=" +
                                          (warmupPhase.completedAt - warmupPhase.startedAt).toNanos / 1e9
                                      )
                                        warmupDurable <- database.transaction {
                                        connection =>
                                          (
                                            scalar(
                                              connection,
                                              "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
                                                "WHERE provider_id = 'publisher-fixture'"
                                            ),
                                            scalar(
                                              connection,
                                              "SELECT count(*) FROM toolycity.realtime_event_receipt " +
                                                "WHERE provider_id = 'publisher-fixture'"
                                            )
                                          )
                                      }
                                        warmupMetrics <- metrics.renderedMetrics
                                        consumerReady <- consumer.healthy
                                        _ <- IO.println(
                                        profile.name + ": warmup checkpoint durable=" +
                                          warmupDurable._1 +
                                          " receipts=" + warmupDurable._2 +
                                          " consumer_healthy=" + consumerReady +
                                          " metrics=" +
                                          warmupMetrics.linesIterator
                                            .filter(line =>
                                              line.startsWith(
                                                "toolycity_realtime_events_total"
                                              ) || line.startsWith(
                                                "toolycity_kafka_consumer_lag_records "
                                              )
                                            )
                                            .mkString(" | ")
                                      )
                                        _ <- awaitMetricCount(
                                        metrics,
                                        "vehicle",
                                        "consumed",
                                        warmupAccepted.toLong,
                                        profile.timeout
                                      )
                                        _ <- awaitProjectionDrain(
                                        database,
                                        profile.timeout
                                      )
                                        warmupEnd <- IO.monotonic
                                        drainedMetrics <- metrics.renderedMetrics
                                        _ <- IO.println(
                                        profile.name + ": warmup drained seconds=" +
                                          (warmupEnd - warmupStart).toNanos / 1e9 +
                                          " stage_histograms=" +
                                          stageHistogramSummaries(drainedMetrics).mkString(" | ")
                                      )
                                        _ <- IO.println(
                                        profile.name + ": starting measured offered=" +
                                          profile.measuredEvents
                                      )
                                        measuredResult <- runMeasuredPhase(
                                        publisher,
                                        redis,
                                        profile
                                      )
                                        measuredPhase = measuredResult._1
                                        measured = measuredPhase.attempts
                                        measuredAccepted = measured.count(_.eventId.nonEmpty)
                                        projection = measuredResult._2
                                        _ <- awaitMetricCount(
                                        metrics,
                                        "vehicle",
                                        "consumed",
                                        (
                                          warmupAccepted + measuredAccepted
                                        ).toLong,
                                        profile.timeout
                                      )
                                        _ <- IO.println(
                                        profile.name + ": all broker offsets committed"
                                      )
                                        _ <- awaitProjectionDrain(
                                        database,
                                        profile.timeout
                                      )
                                        _ <- IO.println(
                                        profile.name + ": projection backlog drained"
                                      )
                                        _ <- IO.println(
                                        profile.name + ": validating final Redis projections"
                                      )
                                        finalProjection <- checkFinalProjections(
                                        redis,
                                        profile,
                                        measured
                                      )
                                        offsetCheck <- authoritativeOffsetCheck(bootstrap)
                                        receiptCheck <- validateReceipts(
                                        database,
                                        warmup ++ measured
                                      )
                                        rendered <- metrics.renderedMetrics
                                        counts <- database.transaction {
                                        connection =>
                                          val observations = scalar(
                                            connection,
                                            "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
                                              "WHERE provider_id = 'publisher-fixture'"
                                          )
                                          val receipts = scalar(
                                            connection,
                                            "SELECT count(*) FROM toolycity.realtime_event_receipt " +
                                              "WHERE provider_id = 'publisher-fixture'"
                                          )
                                          val identities = scalar(
                                            connection,
                                            "SELECT count(*) FROM toolycity.realtime_measurement_identity " +
                                              "WHERE provider_id = 'publisher-fixture'"
                                          )
                                          (observations, receipts, identities)
                                      }
                                        consumerHealthy <- consumer.healthy
                                        workerHealthy <- worker.healthy
                                        samples <- sampler._2.get
                                        databaseAfter <- databaseBytes(database)
                                        postgresAfter <- allocatedBytes(
                                        postgres.container,
                                        "/var/lib/postgresql"
                                      )
                                        kafkaAfter <- kafkaAllocatedBytes(kafka)
                                        redisStats <- redisContainerStats(
                                        redisContainer,
                                        cacheConfig.password.value
                                      )
                                        availableAfter <- hostAvailableBytes
                                        gcAfter <- gcCollectionMillis
                                        peak <- heapPeak.get
                                        dockerEnvironment <- dockerEnvironment(
                                        Vector(
                                          "postgres" -> postgres.container,
                                          "kafka" -> kafka,
                                          "redis" -> redisContainer
                                        )
                                      )
                                    yield Result(
                                    profile,
                                    warmup.count(_.eventId.nonEmpty),
                                    warmup.count(_.failure.nonEmpty),
                                    warmupEnd - warmupStart,
                                    measuredPhase.generatorFinishedAt - measuredPhase.startedAt,
                                    measuredPhase,
                                    measured,
                                    counts,
                                    projection,
                                    finalProjection,
                                    offsetCheck,
                                    receiptCheck,
                                    consumerHealthy,
                                    workerHealthy,
                                    samples,
                                    databaseBefore,
                                    databaseAfter,
                                    postgresBefore,
                                    postgresAfter,
                                    kafkaBefore,
                                    kafkaAfter,
                                    redisStats._1,
                                    redisStats._2,
                                    availableBefore,
                                    availableAfter,
                                    gcBefore,
                                    gcAfter,
                                    peak,
                                    dockerEnvironment._1,
                                    dockerEnvironment._2,
                                    dockerEnvironment._3,
                                    rendered
                                    )
                                  }
                                }
                            }
                        }
                    yield result
                  }
                }
            yield result
          }
        }
      }
      .timeoutTo(
        profile.timeout,
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            profile.name + " realtime profile exceeded its whole-run limit"
          )
        )
      )

  private def runMeasuredPhase(
      publisher: RealtimeEventPublisher,
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile
  ): IO[(PhaseResult, ProjectionResult)] =
    for
      tracking <- Ref.of[IO, Map[Int, Attempt]](Map.empty)
      visibilitySamples <- Ref.of[IO, Map[Int, VisibilitySample]](Map.empty)
      phaseFinished <- Deferred[IO, Unit]
      result <- withObserver(
        startProjectionObserver(
          redis,
          profile,
          tracking,
          visibilitySamples,
          phaseFinished
        )
      ) { observerFiber =>
        for
          phase <- publishPhase(
            publisher,
            profile,
            firstIndex = profile.warmupEvents,
            count = profile.measuredEvents,
            tracking = Some(tracking),
            phaseFinished = Some(phaseFinished)
          )
          projection <- observerFiber.joinWithNever
        yield phase -> projection
      }
    yield result

  private[realtime] def withObserver[A, B](
      observer: IO[A]
  )(use: FiberIO[A] => IO[B]): IO[B] =
    Resource.make(observer.start)(_.cancel).use(use)

  private def publishPhase(
      publisher: RealtimeEventPublisher,
      profile: Profile,
      firstIndex: Int,
      count: Int,
      tracking: Option[Ref[IO, Map[Int, Attempt]]],
      phaseFinished: Option[Deferred[IO, Unit]]
  ): IO[PhaseResult] =
    Supervisor[IO](await = false).use { supervisor =>
      for
        queue <- Queue.bounded[IO, Option[Offer]](OfferQueueCapacity)
        attempts <- Ref.of[IO, Map[Int, Attempt]](Map.empty)
        completedCount <- Ref.of[IO, Int](0)
        allCompleted <- Deferred[IO, Unit]
        inFlight <- Ref.of[IO, Int](0)
        peakInFlight <- Ref.of[IO, Int](0)
        queueDepth <- Ref.of[IO, Int](0)
        queueGate <- Semaphore[IO](1L)
        peakQueue <- Ref.of[IO, Int](0)
        state = PhaseState(
          queue,
          attempts,
          completedCount,
          allCompleted,
          inFlight,
          peakInFlight,
          queueDepth,
          queueGate,
          peakQueue,
          tracking,
          count
        )
        readyWorkers <- Ref.of[IO, Int](0)
        allWorkersReady <- Deferred[IO, Unit]
        previousReceivedAt <- Ref.of[IO, Option[Instant]](None)
        _ <- Stream
          .range(0, PublisherWorkers)
          .covary[IO]
          .evalMap(_ =>
            supervisor.supervise(
              runOfferWorker(publisher, state, readyWorkers, allWorkersReady)
            )
          )
          .compile
          .drain
        _ <- allWorkersReady.get
        startedAt <- IO.monotonic
        generatorFinished <- (runOfferGenerator(
          state,
          profile,
          firstIndex,
          count,
          startedAt,
          previousReceivedAt
        ) *> IO.monotonic).timeout(profile.timeout)
        _ <- allCompleted.get.timeout(profile.timeout)
        completedAt <- IO.monotonic
        _ <- phaseFinished.traverse_(_.complete(()).void)
        _ <- List.fill(PublisherWorkers)(None).traverse_(queue.offer)
        completed <- attempts.get.map(_.values.toVector.sortBy(_.index))
        queuePeak <- peakQueue.get
        flightPeak <- peakInFlight.get
      yield PhaseResult(
        completed,
        startedAt,
        generatorFinished,
        completedAt,
        queuePeak,
        flightPeak
      )
    }

  private def completeAttempt(state: PhaseState, attempt: Attempt): IO[Unit] =
    state.attempts.update(_.updated(attempt.index, attempt)) *>
      state.tracking.traverse_(_.update(_.updated(attempt.index, attempt))) *>
      state.completedCount.modify { previous =>
        val next = previous + 1
        next -> (next >= state.expectedCount)
      }.flatMap(done => if done then state.allCompleted.complete(()).void else IO.unit)

  private def runOfferWorker(
      publisher: RealtimeEventPublisher,
      state: PhaseState,
      readyWorkers: Ref[IO, Int],
      allWorkersReady: Deferred[IO, Unit]
  ): IO[Unit] =
    def loop: IO[Unit] =
      state.queue.take.flatMap {
        case None => IO.unit
        case Some(offer) =>
          state.queueGate.permit.use(_ =>
            state.queueDepth.update(value => math.max(0, value - 1))
          ) *> processOffer(publisher, state, offer) *> loop
      }
    readyWorkers.updateAndGet(_ + 1).flatMap { ready =>
      if ready >= PublisherWorkers then allWorkersReady.complete(()).void
      else IO.unit
    } *> loop

  private def processOffer(
      publisher: RealtimeEventPublisher,
      state: PhaseState,
      offer: Offer
  ): IO[Unit] =
    offer.admittedAt.get.flatMap { admittedAt =>
      IO.monotonic.flatMap { actualStart =>
      state.inFlight.updateAndGet(_ + 1).flatMap { active =>
        state.peakInFlight.update(math.max(_, active)) *>
          IO.delay {
            val vehicleId = f"perf-vehicle-${offer.vehicle + 1}%05d"
            RealtimePublisherFixtures.vehicleSnapshotAt(
              offer.receivedAt,
              offer.receivedAt,
              vehicleValue = vehicleId,
              entityValue = "perf-entity-" + vehicleId
            )
          }.flatMap(publisher.publish).attempt.flatMap { result =>
            IO.monotonic.flatMap { finishedAt =>
              val (eventId, acknowledgement, failure) = result match
                case Right(outcome) =>
                  val published = outcome.events.headOption
                  (
                    published.map(_.eventId),
                    published.map(_.acknowledgement),
                    Option.when(published.isEmpty)("missing_broker_ack")
                  )
                case Left(error: RealtimePublicationFailure) =>
                  val published = error.acknowledgements.headOption
                  (
                    published.map(_.eventId),
                    published.map(_.acknowledgement),
                    Some(error.kind.toString)
                  )
                case Left(error) =>
                  (None, None, Some(error.getClass.getSimpleName))
              val attempt = Attempt(
                offer.index,
                offer.vehicle,
                offer.receivedAt,
                offer.scheduledAt,
                admittedAt,
                Some(admittedAt),
                Some(actualStart),
                eventId,
                acknowledgement,
                Option.when(eventId.nonEmpty)(finishedAt),
                Option.when(eventId.nonEmpty)((finishedAt - actualStart).toNanos),
                failure
              )
              completeAttempt(state, attempt)
            }
          }.guarantee(state.inFlight.update(value => math.max(0, value - 1)))
      }
      }
    }

  private def runOfferGenerator(
      state: PhaseState,
      profile: Profile,
      firstIndex: Int,
      count: Int,
      startedAt: FiniteDuration,
      previousReceivedAt: Ref[IO, Option[Instant]]
  ): IO[Unit] =
    def loop(localIndex: Int): IO[Unit] =
      if localIndex >= count then IO.unit
      else
        val scheduledAt = startedAt + profile.interval * (localIndex.toLong + 1L)
        IO.monotonic.flatMap { now =>
          val wait = scheduledAt - now
          (if wait > Duration.Zero then IO.sleep(wait) else IO.unit) *>
            (IO.monotonic, IO.realTimeInstant).tupled.flatMap {
              (checkedAt, wallNow) =>
                previousReceivedAt.modify { previous =>
                  val truncated = wallNow.truncatedTo(ChronoUnit.MICROS)
                  val receivedAt = previous.fold(truncated) { last =>
                    if truncated.isAfter(last) then truncated
                    else last.plusNanos(1000L)
                  }
                  Some(receivedAt) -> receivedAt
                }.flatMap { receivedAt =>
                  val index = firstIndex + localIndex
                  val vehicle = localIndex % profile.vehicles
                  val attempted = Attempt(
                    index,
                    vehicle,
                    receivedAt,
                    scheduledAt,
                    checkedAt,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None
                  )
                  state.tracking.traverse_(_.update(_.updated(index, attempted))) *>
                    Deferred[IO, FiniteDuration].flatMap { admittedAt =>
                      state.queueGate.permit.use { _ =>
                        state.queue.tryOffer(
                          Some(
                            Offer(
                              index,
                              vehicle,
                              receivedAt,
                              scheduledAt,
                              admittedAt
                            )
                          )
                        ).flatMap {
                          case false =>
                            completeAttempt(
                              state,
                              attempted.copy(failure = Some("offer_queue_full"))
                            )
                          case true =>
                            for
                              actualAdmission <- IO.monotonic
                              _ <- state.tracking.traverse_(_.update(
                                _.updated(
                                  index,
                                  attempted.copy(admittedAt = Some(actualAdmission))
                                )
                              ))
                              _ <- admittedAt.complete(actualAdmission).void
                              depth <- state.queueDepth.updateAndGet(_ + 1)
                              _ <- state.peakQueue.update(math.max(_, depth))
                            yield ()
                        }
                      } *> loop(localIndex + 1)
                    }
                }
            }
        }
    loop(0)

  private def startSampler(
      metrics: RuntimeMetrics,
      lagSamples: Ref[IO, Vector[Long]],
      heapPeak: Ref[IO, Long]
  ): IO[(cats.effect.FiberIO[Unit], Ref[IO, Vector[Long]])] =
    Stream
      .awakeEvery[IO](1.second)
      .evalMap { _ =>
        metrics.renderedMetrics.flatMap { rendered =>
          val lag =
            metricValue(rendered, "toolycity_kafka_consumer_lag_records")
          lagSamples.update { previous =>
            if previous.size < 360 then previous :+ lag else previous
          }
        } *> IO(heapUsedBytes).flatMap { used =>
          heapPeak.update(math.max(_, used))
        }
      }
      .compile
      .drain
      .start
      .map(_ -> lagSamples)

  private def awaitMetricCount(
      metrics: RuntimeMetrics,
      family: String,
      outcome: String,
      expected: Long,
      timeout: FiniteDuration
  ): IO[Unit] =
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def loop: IO[Unit] =
        metrics.renderedMetrics.flatMap { rendered =>
          val observed = eventMetricValue(rendered, family, outcome)
          if observed >= expected then IO.unit
          else
            polls.updateAndGet(_ + 1).flatMap { count =>
              val consumed = eventMetricValue(rendered, family, "consumed")
              val retried = eventMetricValue(rendered, family, "retried")
              val lag = metricValue(
                rendered,
                "toolycity_kafka_consumer_lag_records"
              )
              val progress =
                if count % 100 == 0 then
                  IO.println(
                    "realtime profile wait: family=" + family +
                      " outcome=" + outcome + " observed=" + observed +
                      " expected=" + expected + " consumed=" + consumed +
                      " retried=" + retried + " lag=" + lag
                  )
                else IO.unit
              progress *> IO.monotonic.flatMap { now =>
                if now - started >= timeout then
                  IO.raiseError(
                    new java.util.concurrent.TimeoutException(
                      "profile did not observe expected metric: family=" +
                        family + " outcome=" + outcome + " expected=" +
                        expected + " observed=" + observed + " consumed=" +
                        consumed + " retried=" + retried + " lag=" + lag
                    )
                  )
                else IO.sleep(50.millis) *> loop
              }
            }
        }
      loop
    }

  private def eventMetricValue(
      rendered: String,
      family: String,
      outcome: String
  ): Long =
    val prefix =
      "toolycity_realtime_events_total{family=\"" + family +
        "\",outcome=\"" + outcome + "\"} "
    rendered.linesIterator
      .find(_.startsWith(prefix))
      .flatMap(_.drop(prefix.length).trim.toLongOption)
      .getOrElse(0L)

  private def awaitLine(
      metrics: RuntimeMetrics,
      expected: String,
      timeout: FiniteDuration
  ): IO[Unit] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Unit] =
        metrics.renderedMetrics.flatMap { rendered =>
          if rendered.linesIterator.contains(expected) then IO.unit
          else
            IO.monotonic.flatMap { now =>
              if now - started >= timeout then
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    "profile did not observe expected metric: " + expected
                  )
                )
              else IO.sleep(50.millis) *> loop
            }
        }
      loop
    }

  private def awaitProjectionDrain(
      database: Database,
      timeout: FiniteDuration
  ): IO[Unit] =
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def loop: IO[Unit] =
        database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
          if backlog.pendingKeys == 0L then IO.unit
          else
            polls.updateAndGet(_ + 1).flatMap { count =>
              val progress =
                if count % 100 == 0 then
                  IO.println(
                    "realtime profile projection wait: pending=" +
                      backlog.pendingKeys + " oldest=" +
                      backlog.oldestRequestedAt
                        .map(_.toString)
                        .getOrElse("none")
                  )
                else IO.unit
              progress *> IO.monotonic.flatMap { now =>
                if now - started >= timeout then
                  IO.raiseError(
                    new java.util.concurrent.TimeoutException(
                      "projection backlog did not drain; pending=" +
                        backlog.pendingKeys
                    )
                  )
                else IO.sleep(50.millis) *> loop
              }
            }
        }
      loop
    }

  private[realtime] def startProjectionObserver(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      tracking: Ref[IO, Map[Int, Attempt]],
      visibilitySamples: Ref[IO, Map[Int, VisibilitySample]],
      phaseFinished: Deferred[IO, Unit]
  ): IO[ProjectionResult] =
    for
      started <- IO.monotonic
      pollCount <- Ref.of[IO, Int](0)
      pollDurations <- Ref.of[IO, Vector[Long]](Vector.empty)
      pollIntervals <- Ref.of[IO, Vector[Long]](Vector.empty)
      invalidSamples <- Ref.of[IO, Long](0L)
      previousPoll <- Ref.of[IO, Option[FiniteDuration]](None)
      result <-
        def finish: IO[ProjectionResult] =
          (
            tracking.get,
            visibilitySamples.get,
            pollCount.get,
            pollDurations.get,
            pollIntervals.get,
            invalidSamples.get
          ).mapN(buildProjectionResult)

        def poll: IO[Unit] =
          Stream
            .range(0, profile.vehicles)
            .covary[IO]
            .parEvalMapUnordered(RedisObserverParallelism) { vehicle =>
              val vehicleId = f"perf-vehicle-${vehicle + 1}%05d"
              val target = RealtimeProjectionTarget.Vehicle(
                RealtimePublisherFixtures.providerId.value,
                "dataset",
                RealtimePublisherFixtures.namespace.value,
                vehicleId
              )
              val (_, valueKey) = RealtimeProjectionWorker.redisKeys(target)
              redis.get(valueKey).attempt.flatMap {
                case Left(_) => IO.unit
                case Right(None) => IO.unit
                case Right(Some(payload)) =>
                  decodeReadableVehicle(payload, vehicleId) match
                    case Left(_) => invalidSamples.update(_ + 1L)
                    case Right(state) =>
                      tracking.get.flatMap { attempts =>
                        attempts.valuesIterator
                          .find(attempt =>
                            attempt.vehicle == vehicle &&
                              attempt.receivedAt == state.sourceAt
                          ) match
                          case None => IO.unit
                          case Some(attempt) =>
                            (IO.monotonic, IO.realTimeInstant).tupled.flatMap {
                              (observedAt, sampledWallTime) =>
                                val sample = VisibilitySample(
                                  vehicle,
                                  attempt.index,
                                  state.revision,
                                  observedAt,
                                  state.sourceAt,
                                  math.max(
                                    0L,
                                    java.time.Duration
                                      .between(state.sourceAt, sampledWallTime)
                                      .toNanos
                                  )
                                )
                                visibilitySamples.get.flatMap { previous =>
                                  val latestForVehicle = previous.valuesIterator
                                    .filter(_.vehicle == vehicle)
                                    .maxByOption(_.sourceAt)
                                  val orderingValid = validRevisionTransition(
                                    latestForVehicle,
                                    state.sourceAt,
                                    state.revision
                                  )
                                  if !orderingValid then invalidSamples.update(_ + 1L)
                                  else
                                    visibilitySamples.update { current =>
                                      current.get(attempt.index) match
                                        case Some(existing)
                                            if existing.observedAt <= observedAt =>
                                          current
                                        case _ =>
                                          current.updated(attempt.index, sample)
                                    }
                                }
                            }
                      }
              }
            }
            .compile
            .drain

        def loop: IO[ProjectionResult] =
          for
            now <- IO.monotonic
            done <- phaseFinished.tryGet.map(_.isDefined)
            attempts <- tracking.get
            samples <- visibilitySamples.get
            progress = buildProjectionResult(
              attempts,
              samples,
              0,
              Vector.empty,
              Vector.empty,
              0L
            )
            expired = now - started >= profile.timeout
            result <-
              if done && progress.unresolvedEventIndexes.isEmpty then finish
              else if expired then finish
              else
                for
                  pollStarted <- IO.monotonic
                  _ <- previousPoll.updateAndGet(_.map(previous => pollStarted - previous))
                    .flatMap(value =>
                      value.traverse_(interval =>
                        pollIntervals.update(_ :+ interval.toNanos)
                      )
                    )
                  _ <- previousPoll.set(Some(pollStarted))
                  _ <- poll
                  pollFinished <- IO.monotonic
                  _ <- pollCount.update(_ + 1)
                  _ <- pollDurations.update(_ :+ (pollFinished - pollStarted).toNanos)
                  elapsed = pollFinished - pollStarted
                  _ <- if elapsed < RedisObserverInterval then
                    IO.sleep(RedisObserverInterval - elapsed)
                  else IO.unit
                  next <- loop
                yield next
          yield result
        loop
    yield result

  private[realtime] def buildProjectionResult(
      attempts: Map[Int, Attempt],
      samples: Map[Int, VisibilitySample],
      pollCount: Int,
      pollDurations: Vector[Long],
      pollIntervals: Vector[Long],
      invalidSamples: Long
  ): ProjectionResult =
    val accepted = attempts.valuesIterator.filter(_.eventId.nonEmpty).toVector
    val acceptedIndexes = accepted.map(_.index).toSet
    val qualified = accepted.flatMap { attempt =>
      samples.valuesIterator
        .filter(sample =>
          sample.vehicle == attempt.vehicle && sample.eventIndex >= attempt.index &&
            acceptedIndexes.contains(sample.eventIndex) &&
            !sample.sourceAt.isBefore(attempt.receivedAt) && sample.revision > 0L
        )
        .toVector
        .sortBy(_.observedAt.toNanos)
        .headOption
        .map { sample =>
          val start = attempt.startedAt.getOrElse(attempt.checkedAt)
          val readableLatency = math.max(0L, (sample.observedAt - start).toNanos)
          val scheduledLatency = math.max(
            0L,
            (sample.observedAt - attempt.scheduledAt).toNanos
          )
          val ackLatency = attempt.brokerAckAt.fold(readableLatency) { ackAt =>
            math.max(0L, (sample.observedAt - ackAt).toNanos)
          }
          (
            attempt,
            sample,
            readableLatency,
            scheduledLatency,
            ackLatency
          )
        }
    }
    val exact = qualified.count { case (attempt, sample, _, _, _) =>
      attempt.index == sample.eventIndex
    }
    ProjectionResult(
      qualified.size,
      exact,
      qualified.size - exact,
      qualified.map(_._3),
      qualified.map(_._4),
      qualified.map(_._5),
      qualified.map(_._2.sourceAgeNanos),
      (accepted.map(_.index).toSet -- qualified.map(_._1.index).toSet).toVector.sorted,
      pollCount,
      pollDurations,
      pollIntervals,
      invalidSamples
    )

  private[realtime] def validRevisionTransition(
      previous: Option[VisibilitySample],
      currentSourceAt: Instant,
      currentRevision: Long
  ): Boolean =
    currentRevision > 0L && previous.forall { latest =>
      if currentSourceAt.isAfter(latest.sourceAt) then
        currentRevision > latest.revision
      else if currentSourceAt == latest.sourceAt then
        currentRevision == latest.revision
      else false
    }

  private[realtime] def decodeReadableVehicle(
      payload: String,
      expectedVehicleId: String
  ): Either[String, ReadableVehicleState] =
    def string(json: Json, name: String): Either[String, String] =
      json.hcursor.get[String](name).leftMap(_.getMessage)

    def instant(json: Json, name: String): Either[String, Instant] =
      string(json, name).flatMap { value =>
        scala.util.Try(Instant.parse(value)).toEither.leftMap(_ =>
          s"invalid $name"
        )
      }

    for
      json <- parse(payload).leftMap(_.getMessage)
      provider <- string(json, "providerId")
      dataset <- string(json, "datasetId")
      namespaceKind <- string(json, "namespaceKind")
      namespace <- string(json, "namespace")
      vehicle <- string(json, "vehicleId")
      position <- json.hcursor.get[Json]("position").leftMap(_.getMessage)
      longitude <- position.hcursor.get[Double]("longitude").leftMap(_.getMessage)
      latitude <- position.hcursor.get[Double]("latitude").leftMap(_.getMessage)
      observedAt <- instant(json, "positionObservedAt")
      sourceAt <- instant(json, "positionReceivedAt")
      revision <- json.hcursor.get[Long]("revision").leftMap(_.getMessage)
      _ <- Either.cond(
        provider == RealtimePublisherFixtures.providerId.value &&
          dataset == RealtimePublisherFixtures.datasetId.value &&
          namespaceKind == "dataset" &&
          namespace == RealtimePublisherFixtures.namespace.value &&
          vehicle == expectedVehicleId &&
          math.abs(longitude - 21.01) < 1e-8 &&
          math.abs(latitude - 52.25) < 1e-8 && observedAt == sourceAt &&
          revision > 0L,
        (),
        "projection identity, ordering or canonical state did not match"
      )
    yield ReadableVehicleState(sourceAt, revision)

  private def checkFinalProjections(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      attempts: Vector[Attempt]
  ): IO[FinalProjectionCheck] =
    val latest = attempts
      .filter(_.eventId.nonEmpty)
      .groupBy(_.vehicle)
      .view
      .mapValues(_.maxBy(_.index))
      .toMap
    Stream
      .emits((0 until profile.vehicles).toVector)
      .covary[IO]
      .parEvalMapUnordered(RedisObserverParallelism) { vehicle =>
        val vehicleId = f"perf-vehicle-${vehicle + 1}%05d"
        latest.get(vehicle) match
          case None => IO.pure((vehicle, "missing"))
          case Some(expected) =>
            val target = RealtimeProjectionTarget.Vehicle(
              RealtimePublisherFixtures.providerId.value,
              "dataset",
              RealtimePublisherFixtures.namespace.value,
              vehicleId
            )
            val (_, valueKey) = RealtimeProjectionWorker.redisKeys(target)
            redis.get(valueKey).map {
              case None => vehicle -> "missing"
              case Some(payload) =>
                decodeReadableVehicle(payload, vehicleId) match
                  case Left(_) => vehicle -> "invalid"
                  case Right(state) if state.sourceAt == expected.receivedAt =>
                    vehicle -> "valid"
                  case Right(_) => vehicle -> "missing"
            }
      }
      .compile
      .toVector
      .map { checks =>
        FinalProjectionCheck(
          checks.count(_._2 == "valid"),
          checks.collect { case (vehicle, "missing") => vehicle },
          checks.collect { case (vehicle, "invalid") => vehicle }
        )
      }

  private def authoritativeOffsetCheck(bootstrap: String): IO[OffsetCheck] =
    IO.blocking {
      val properties = new Properties()
      properties.put("bootstrap.servers", bootstrap)
      val consumerGroup = "toolycity-realtime-consumer-v1"
      Using.resource(AdminClient.create(properties)) { admin =>
        val group = admin
          .describeConsumerGroups(java.util.Collections.singleton(consumerGroup))
          .describedGroups()
          .get(consumerGroup)
          .get(10L, TimeUnit.SECONDS)
        val assigned = group.members().asScala.toVector
          .flatMap(_.assignment().topicPartitions().asScala)
          .toSet
        val expected = KafkaTopicLifecycle.specs
          .filter(spec => RealtimeEventConsumer.Topics.contains(spec.name))
          .flatMap(spec =>
            (0 until spec.partitions).map(partition =>
              new TopicPartition(spec.name, partition)
            )
          )
          .toSet
        val beginningsRequest = new java.util.HashMap[
          TopicPartition,
          OffsetSpec
        ]()
        val endingsRequest = new java.util.HashMap[
          TopicPartition,
          OffsetSpec
        ]()
        assigned.foreach { partition =>
          beginningsRequest.put(partition, OffsetSpec.earliest())
          endingsRequest.put(partition, OffsetSpec.latest())
        }
        val beginnings = admin
          .listOffsets(beginningsRequest)
          .all()
          .get(10L, TimeUnit.SECONDS)
        val endings = admin
          .listOffsets(endingsRequest)
          .all()
          .get(10L, TimeUnit.SECONDS)
        val committed = admin
          .listConsumerGroupOffsets(consumerGroup)
          .partitionsToOffsetAndMetadata()
          .get(10L, TimeUnit.SECONDS)
        val offsetMismatches = assigned.toVector.sortBy(partition =>
          (partition.topic(), partition.partition())
        ).flatMap { partition =>
          val beginning = beginnings.get(partition).offset()
          val ending = endings.get(partition).offset()
          val next = Option(committed.get(partition)).map(_.offset())
          val effectiveNext = next.getOrElse(beginning)
          val lag = math.max(0L, ending - effectiveNext)
          Option.when(
            lag != 0L ||
              (ending > beginning && !next.contains(ending)) ||
              effectiveNext < beginning || effectiveNext > ending
          )(
            partition.topic() + "-" + partition.partition() +
              " begin=" + beginning + " committed=" + next.getOrElse(-1L) +
              " end=" + ending + " lag=" + lag
          )
        }
        val assignmentMismatches =
          (expected -- assigned).toVector.map(partition =>
            "unassigned=" + partition.topic() + "-" + partition.partition()
          ) ++ (assigned -- expected).toVector.map(partition =>
            "unexpected_assignment=" + partition.topic() + "-" + partition.partition()
          )
        val endLag = assigned.iterator.map { partition =>
          val beginning = beginnings.get(partition).offset()
          val ending = endings.get(partition).offset()
          val next = Option(committed.get(partition)).fold(beginning)(_.offset())
          math.max(0L, ending - math.max(beginning, next))
        }.sum
        OffsetCheck(
          assigned.size,
          assigned.size,
          endLag,
          offsetMismatches ++ assignmentMismatches
        )
      }
    }

  private def validateReceipts(
      database: Database,
      attempts: Vector[Attempt]
  ): IO[ReceiptCheck] =
    val expected = attempts.flatMap { attempt =>
      (attempt.eventId, attempt.acknowledgement).mapN { (eventId, ack) =>
        eventId -> (
          ack.topic,
          ack.partition,
          ack.offset
        )
      }
    }.toMap
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT event_id, topic, partition_id, offset_value, outcome " +
            "FROM toolycity.realtime_event_receipt " +
            "WHERE provider_id = 'publisher-fixture'"
        )
      ) { statement =>
        val rows = statement.executeQuery()
        try
          var receipts = Map.empty[String, (String, Int, Long, String)]
          var duplicateOutcomes = 0L
          while rows.next() do
            val eventId = rows.getString(1)
            val receipt = (
              rows.getString(2),
              rows.getInt(3),
              rows.getLong(4),
              rows.getString(5)
            )
            receipts = receipts.updated(eventId, receipt)
            if receipt._4 == "duplicate" || receipt._4 == "conflict" then
              duplicateOutcomes += 1L
          val mismatched = expected.toVector.collect {
            case (eventId, (topic, partition, offset))
                if !receipts.get(eventId).exists(receipt =>
                  receipt._1 == topic && receipt._2 == partition &&
                    receipt._3 == offset
                ) => eventId
          } ++ receipts.keysIterator.filterNot(expected.contains).toVector
          ReceiptCheck(
            expected.count { case (eventId, (topic, partition, offset)) =>
              receipts.get(eventId).exists(receipt =>
                receipt._1 == topic && receipt._2 == partition &&
                  receipt._3 == offset
              )
            },
            duplicateOutcomes,
            mismatched.distinct.sorted
          )
        finally rows.close()
      }
    }

  private def databaseBytes(database: Database): IO[Long] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT pg_database_size(current_database())"
        )
      ) { statement =>
        val result = statement.executeQuery()
        try
          if result.next() then result.getLong(1)
          else throw new IllegalStateException("database size was unavailable")
        finally result.close()
      }
    }

  private def scalar(connection: java.sql.Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      val result = statement.executeQuery()
      try
        if result.next() then result.getLong(1)
        else
          throw new IllegalStateException("profile count query returned no row")
      finally result.close()
    }

  private def allocatedBytes(
      container: GenericContainer[?],
      path: String
  ): IO[Long] =
    IO.blocking {
      val result =
        container.execInContainer("du", "-sx", "--block-size=1", path)
      if result.getExitCode != 0 then
        throw new IllegalStateException(
          "container volume measurement failed: exit=" + result.getExitCode +
            " stdout=" + result.getStdout.trim +
            " stderr=" + result.getStderr.trim
        )
      result.getStdout.trim.takeWhile(_.isDigit).toLong
    }

  private def kafkaAllocatedBytes(container: KafkaContainer): IO[Long] =
    IO.blocking {
      val result = container.execInContainer(
        "du",
        "-sx",
        "--block-size=1",
        "/var/lib/kafka/data"
      )
      if result.getExitCode != 0 then
        throw new IllegalStateException(
          "Kafka volume measurement failed: exit=" + result.getExitCode +
            " stdout=" + result.getStdout.trim +
            " stderr=" + result.getStderr.trim
        )
      result.getStdout.trim.takeWhile(_.isDigit).toLong
    }

  private def redisContainerStats(
      container: IntegrationServices.RedisContainer,
      password: String
  ): IO[(Long, Long)] =
    IO.blocking {
      def command(args: String*): String =
        val result = container.execInContainer(args*)
        if result.getExitCode != 0 then
          throw new IllegalStateException("Redis statistics query failed")
        result.getStdout.trim
      val memory = command(
        "redis-cli",
        "--no-auth-warning",
        "-a",
        password,
        "INFO",
        "memory"
      )
      val keys = command(
        "redis-cli",
        "--no-auth-warning",
        "-a",
        password,
        "DBSIZE"
      ).toLong
      val used = "(?m)^used_memory:(\\d+)".r
        .findFirstMatchIn(memory)
        .map(_.group(1).toLong)
        .getOrElse(0L)
      used -> keys
    }

  private def dockerEnvironment(
      containers: Vector[(String, GenericContainer[?])]
  ): IO[(Long, Int, String)] =
    IO.blocking {
      val client = DockerClientFactory.instance().client()
      val info = client.infoCmd().exec()
      val limits = containers.map { case (name, container) =>
        val hostConfig = client
          .inspectContainerCmd(container.getContainerId)
          .exec()
          .getHostConfig
        val memory = Option(hostConfig).fold(0L)(_.getMemory)
        val cpuQuota = Option(hostConfig).fold(0L)(_.getCpuQuota)
        val cpuPeriod = Option(hostConfig).fold(0L)(_.getCpuPeriod)
        s"$name(memory_bytes=$memory,cpu_quota=$cpuQuota,cpu_period=$cpuPeriod)"
      }.mkString(" ")
      (info.getMemTotal, info.getNCPU, limits)
    }

  private def hostAvailableBytes: IO[Long] =
    IO.blocking {
      Files
        .getFileStore(Paths.get(System.getProperty("user.dir")))
        .getUsableSpace
    }

  private def requireSpace(profile: Profile, availableBytes: Long): IO[Unit] =
    if availableBytes < profile.minimumFreeBytes then
      IO.raiseError(
        new IllegalStateException(
          profile.name + " profile needs " + profile.minimumFreeBytes +
            " free disposable bytes; found " + availableBytes
        )
      )
    else IO.unit

  private def gcCollectionMillis: IO[Long] =
    IO(
      ManagementFactory.getGarbageCollectorMXBeans.asScala
        .map(bean => math.max(0L, bean.getCollectionTime))
        .sum
    )

  private def heapUsedBytes: Long =
    val runtime = Runtime.getRuntime
    runtime.totalMemory() - runtime.freeMemory()

  private def metricValue(rendered: String, name: String): Long =
    rendered.linesIterator
      .find(_.startsWith(name + " "))
      .flatMap(_.drop(name.length).trim.toLongOption)
      .getOrElse(-1L)

  private def percentile(values: Vector[Long], quantile: Double): Long =
    if values.isEmpty then Long.MaxValue
    else
      val sorted = values.sorted
      val rank = math.ceil(quantile * sorted.size.toDouble).toInt.max(1)
      sorted(math.min(sorted.size - 1, rank - 1))

  private def summary(name: String, values: Vector[Long]): String =
    val overFiveSeconds = values.count(_ > 5.seconds.toNanos)
    val overFivePercent =
      if values.isEmpty then Double.NaN
      else overFiveSeconds.toDouble * 100.0 / values.size.toDouble
    name + " count=" + values.size +
      " p50_ms=" + percentile(values, 0.50) / 1e6 +
      " p95_ms=" + percentile(values, 0.95) / 1e6 +
      " p99_ms=" + percentile(values, 0.99) / 1e6 +
      " max_ms=" + values.maxOption.getOrElse(-1L) / 1e6 +
      " over_5s_percent=" + overFivePercent

  private def stageHistogramSummaries(rendered: String): Vector[String] =
    val prefix = "toolycity_realtime_stage_duration_seconds_bucket{stage=\""
    val buckets = rendered.linesIterator.flatMap { line =>
      if !line.startsWith(prefix) then None
      else
        val stageStart = prefix.length
        val stageEnd = line.indexOf('\"', stageStart)
        val boundMarker = ",le=\""
        val boundStart = line.indexOf(boundMarker, stageEnd) + boundMarker.length
        val boundEnd = line.indexOf('\"', boundStart)
        val count = line.substring(line.lastIndexOf(' ') + 1).toLongOption
        for
          stage <- Option.when(stageEnd > stageStart)(
            line.substring(stageStart, stageEnd)
          )
          bound <- Option.when(boundEnd > boundStart)(
            line.substring(boundStart, boundEnd)
          )
          observed <- count
        yield stage -> (bound, observed)
    }.toVector.groupMap(_._1)(_._2)

    def upperBound(values: Vector[(String, Long)], quantile: Double): String =
      val total = values.find(_._1 == "+Inf").fold(0L)(_._2)
      if total == 0L then "none"
      else
        val rank = math.ceil(quantile * total.toDouble).toLong.max(1L)
        values
          .sortBy { case (bound, _) =>
            bound.toDoubleOption.getOrElse(Double.PositiveInfinity)
          }
          .find(_._2 >= rank)
          .fold("inf")(_._1 + "s")

    buckets.toVector.sortBy(_._1).flatMap { case (stage, values) =>
      val count = values.find(_._1 == "+Inf").fold(0L)(_._2)
      Option.when(count > 0L)(
        s"stage_histogram_upper_bound stage=$stage count=$count p50<=${upperBound(values, 0.50)} p95<=${upperBound(values, 0.95)} p99<=${upperBound(values, 0.99)}"
      )
    }

  private def render(result: Result, passed: Boolean): String =
    val accepted = result.measured.count(_.eventId.nonEmpty)
    val failures = result.measured.count(_.failure.nonEmpty)
    val failureKinds = result.measured.flatMap(_.failure)
      .groupMapReduce(identity)(_ => 1)(_ + _)
      .toVector
      .sortBy(_._1)
      .map { case (kind, count) => s"$kind=$count" }
      .mkString(",")
    val ackLatencies = result.measured
      .filter(_.eventId.nonEmpty)
      .flatMap(_.acknowledgeNanos)
    val samples = result.lagSamples.filter(_ >= 0L)
    val metricLines = result.renderedMetrics.linesIterator
      .filter(line =>
        line.startsWith("toolycity_db_transactions_total") ||
          line.startsWith("toolycity_db_transaction_duration_seconds") ||
          line.startsWith("toolycity_hikari_connections_") ||
          line.startsWith("toolycity_session_lock_connections_") ||
          line.startsWith("toolycity_realtime_events_total") ||
          line.startsWith("toolycity_realtime_projection_") ||
          line.startsWith("toolycity_kafka_consumer_") ||
          (line.startsWith("toolycity_realtime_stage_duration_seconds") &&
            (line.contains("_count{") || line.contains("_sum{")))
      )
      .mkString("\n")
    val stageSummaries = stageHistogramSummaries(result.renderedMetrics)
    val scheduledWindowSeconds =
      result.measuredElapsed.toNanos.toDouble / 1e9
    val completionWindowSeconds =
      (result.measuredPhase.completedAt - result.measuredPhase.startedAt)
        .toNanos.toDouble / 1e9
    val scheduledRate = result.profile.measuredEvents.toDouble /
      math.max(scheduledWindowSeconds, 0.001)
    val acknowledgedRate = accepted.toDouble /
      math.max(completionWindowSeconds, 0.001)
    val admitted = result.measured.count(_.admittedAt.nonEmpty)
    val started = result.measured.count(_.startedAt.nonEmpty)
    val schedulerJitter = result.measured.map(attempt =>
      math.max(0L, (attempt.checkedAt - attempt.scheduledAt).toNanos)
    )
    val queueWait = result.measured.flatMap(attempt =>
      attempt.admittedAt.zip(attempt.startedAt).map { case (admittedAt, startedAt) =>
        math.max(0L, (startedAt - admittedAt).toNanos)
      }
    )
    val sourceAge = summary(
      "synthetic_source_age_at_projection",
      result.projection.sourceAgeNanos
    )
    val targetPartitions = KafkaTopicLifecycle.specs
      .filter(spec => RealtimeEventConsumer.Topics.contains(spec.name))
      .map(_.partitions)
      .sum
    val gcMillis = result.gcMillisAfter - result.gcMillisBefore
    val runtime = ManagementFactory.getRuntimeMXBean
    val effectiveJvmFlags = runtime.getInputArguments.asScala
      .filter(argument =>
        argument.startsWith("-Xms") || argument.startsWith("-Xmx") ||
          argument.startsWith("-XX:+Use") || argument.startsWith("-XX:-Use") ||
          argument.startsWith("-XX:MaxGCPauseMillis=")
      )
      .mkString(",")
    val collectors = ManagementFactory.getGarbageCollectorMXBeans.asScala
      .map(_.getName)
      .toVector
      .sorted
      .mkString(",")
    Vector(
      s"TC-006 realtime performance profile: ${result.profile.name}",
      s"status=${if passed then "PASS" else "MISS"}",
      s"environment java=${System.getProperty("java.runtime.version")} scala=${scala.util.Properties.versionNumberString} processors=${Runtime.getRuntime.availableProcessors()} docker_memory_bytes=${result.dockerMemoryBytes} docker_processors=${result.dockerProcessors} jvm_max_heap_bytes=${Runtime.getRuntime.maxMemory()} jvm_effective_heap_gc_flags=$effectiveJvmFlags gc_collectors=$collectors peak_heap_bytes=${result.peakHeapBytes} gc_collection_ms_delta=$gcMillis",
      "docker_container_limits " + result.dockerContainerLimits,
      s"containers postgres=${ContainerImages.image("POSTGIS_IMAGE")} kafka=${ContainerImages.image("KAFKA_IMAGE")} redis=${ContainerImages.image("REDIS_IMAGE")}",
      s"profile warmup_offered=${result.profile.warmupEvents} warmup_accepted=${result.warmupAccepted} warmup_failed_or_missed=${result.warmupFailed} warmup_elapsed_seconds=${result.warmupElapsed.toNanos / 1e9}",
      s"measured_offered=${result.profile.measuredEvents} target_rate_per_second=${1.second.toNanos.toDouble / result.profile.interval.toNanos} schedule_rate_per_second=$scheduledRate acknowledged_rate_per_second=$acknowledgedRate acknowledged_rate_tolerance_percent=${AcceptedRateTolerance * 100.0} scheduled_window_seconds=$scheduledWindowSeconds publisher_completion_window_seconds=$completionWindowSeconds admitted=$admitted started=$started accepted=$accepted publish_failures=$failures offer_failure_kinds=$failureKinds",
      summary("offer_scheduler_jitter", schedulerJitter),
      summary("offer_queue_wait", queueWait),
      s"offer_bounds workers=$PublisherWorkers queue_capacity=$OfferQueueCapacity queue_descriptor_bytes_upper_bound=${OfferQueueCapacity * OfferDescriptorUpperBoundBytes} active_payload_bytes_upper_bound=${PublisherWorkers.toLong * RealtimeEventV1.MaxSerializedMessageBytes} peak_queue=${result.measuredPhase.peakQueueCount} peak_in_flight=${result.measuredPhase.peakInFlight}",
      s"durable_observations=${result.durableCounts._1} receipts=${result.durableCounts._2} logical_identities=${result.durableCounts._3} projected_measured_events=${result.projection.visible} exact_visible=${result.projection.exactVisible} legitimately_superseded=${result.projection.superseded} unresolved_accepted=${result.projection.unresolvedEventIndexes.size} final_latest_keys=${result.finalProjection.validLatestKeys} final_latest_missing=${result.finalProjection.missingVehicleIds.size} final_latest_invalid=${result.finalProjection.invalidVehicleIds.size}",
      summary("producer_ack_latency", ackLatencies),
      "readability_timing=first Redis GET completion observing a canonical exact-or-newer state; sampled latency is an upper bound on server visibility",
      summary("publisher_start_to_first_qualified_readable_state", result.projection.latencyNanos),
      summary("scheduled_to_first_qualified_readable_state", result.projection.scheduledLatencyNanos),
      summary("broker_ack_to_first_qualified_readable_state", result.projection.ackToReadableNanos),
      s"redis_observer poll_interval_target_ms=${RedisObserverInterval.toMillis} polls=${result.projection.observerPollCount} invalid_payload_samples=${result.projection.invalidPayloadSamples}",
      summary("redis_observer_poll_duration", result.projection.observerPollNanos),
      summary("redis_observer_actual_start_interval", result.projection.observerIntervalNanos),
      "stage_histogram_quantiles=approximate cumulative-bucket upper bounds",
      stageSummaries.mkString("\n"),
      sourceAge,
      s"consumer_lag_records_start=${samples.headOption.getOrElse(-1L)} peak=${samples.maxOption.getOrElse(-1L)} sampled_end=${samples.lastOption.getOrElse(-1L)} sampled_end_is_advisory=true samples=${samples.size}",
      s"authoritative_kafka_offsets assigned_partitions=${result.offsetCheck.assignedPartitions} checked_partitions=${result.offsetCheck.checkedPartitions} direct_end_lag=${result.offsetCheck.endLag} commit_mismatches=${result.offsetCheck.commitMismatches.size}",
      s"receipt_ack_correlation matched=${result.receiptCheck.matchedAcknowledgements} unexpected_duplicate_or_conflict=${result.receiptCheck.unexpectedDuplicateOutcomes} mismatch_or_unexpected_event_ids=${result.receiptCheck.mismatchedEventIds.size} consumer_healthy=${result.consumerHealthy} projection_worker_healthy=${result.workerHealthy}",
      s"postgres_database_bytes_before=${result.databaseBytesBefore} after=${result.databaseBytesAfter} delta=${result.databaseBytesAfter - result.databaseBytesBefore}",
      s"postgres_volume_bytes_before=${result.postgresVolumeBytesBefore} after=${result.postgresVolumeBytesAfter} kafka_volume_bytes_before=${result.kafkaVolumeBytesBefore} after=${result.kafkaVolumeBytesAfter}",
      s"redis_used_memory_bytes=${result.redisUsedMemoryBytes} redis_keys=${result.redisKeys} host_available_bytes_before=${result.availableBytesBefore} after=${result.availableBytesAfter}",
      s"bounded_settings max_message_bytes=${RealtimeEventV1.MaxSerializedMessageBytes} producer_buffer_bytes=4194304 producer_batch_bytes=16384 producer_linger_ms=5 publisher_max_in_flight=$PublisherWorkers consumer_partitions=$targetPartitions consumer_max_commit_batch=128 consumer_offset_commit_interval_ms=500 consumer_max_poll_records=32 consumer_prefetch_batches=2 consumer_fetch_max_bytes=6291456 consumer_max_partition_fetch_bytes=2097152 database_max_pool_size=$DatabasePoolSize",
      "metrics:",
      metricLines,
      "scale_profile=available_only_when_explicitly_selected_and_space_check_passes"
    ).mkString("\n")
