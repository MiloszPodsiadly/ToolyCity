package toolycity.realtime

import cats.effect.{Deferred, ExitCode, FiberIO, IO, IOApp, Ref, Resource}
import cats.effect.std.{Queue, Semaphore, Supervisor}
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import io.circe.jawn.parse
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.nio.file.StandardOpenOption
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
import toolycity.persistence.{
  RealtimeProjectionTarget,
  RealtimeProjectionWork,
  RealtimeTypedProjectionCursor,
  RetentionPolicy
}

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
  // Measured publisher work averages about 74 ms; 40 bounded workers leave
  // enough concurrency to exercise the 500 offers/second schedule.
  private val PublisherWorkers = 40
  private val OfferQueueCapacity = 128
  private val OfferDescriptorUpperBoundBytes = 256L
  private val StorageEvidenceRefreshInterval = 1.minute
  private val RedisObserverInterval = 100.millis
  private val RedisObserverParallelism = 8
  private val RedisObserverChunkKeys = 64
  private val PostMeasurementDrainTimeout = 1.minute
  private val AcceptedRateTolerance = 0.05
  private val sourceOrderOrdering: Ordering[(Instant, Int)] =
    new Ordering[(Instant, Int)]:
      def compare(left: (Instant, Int), right: (Instant, Int)): Int =
        val byTime = left._1.compareTo(right._1)
        if byTime == 0 then Integer.compare(left._2, right._2) else byTime

  private[realtime] def scopedVehicleKey(vehicle: Int): ScopedVehicleKey =
    scopedVehicleKey(vehicle, 0)

  private[realtime] def scopedVehicleKey(
      vehicle: Int,
      regionIndex: Int
  ): ScopedVehicleKey =
    val region = RealtimePublisherFixtures.performanceRegions
      .lift(regionIndex)
      .getOrElse(
        throw new IllegalArgumentException("performance region is invalid")
      )
    val vehicleId =
      if regionIndex == 0 then f"perf-vehicle-${vehicle + 1}%05d"
      else f"perf-region-${regionIndex + 1}%02d-vehicle-${vehicle + 1}%05d"
    ScopedVehicleKey(
      RealtimePublisherFixtures.providerId.value,
      "dataset",
      RealtimePublisherFixtures.namespace.value,
      vehicleId,
      vehicle,
      regionIndex,
      region.id.value
    )

  private[realtime] enum TrafficProfile:
    case VehicleOnly
    case FiveRegionMixed

  private[realtime] final case class TrafficSelection(
      family: RealtimeEventFamily,
      regionIndex: Int,
      vehicle: Int,
      regionalScope: Boolean
  )

  private[realtime] final case class Profile(
      name: String,
      warmupEvents: Int,
      measuredEvents: Int,
      vehicles: Int,
      interval: FiniteDuration,
      timeout: FiniteDuration,
      minimumFreeBytes: Long,
      traffic: TrafficProfile = TrafficProfile.VehicleOnly
  ):
    def regionCount: Int =
      if traffic == TrafficProfile.FiveRegionMixed then
        RealtimePublisherFixtures.performanceRegions.size
      else 1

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
      failure: Option[String],
      family: RealtimeEventFamily = RealtimeEventFamily.VehicleObserved,
      regionIndex: Int = 0
  )

  private final case class Offer(
      index: Int,
      vehicle: Int,
      receivedAt: Instant,
      scheduledAt: FiniteDuration,
      admittedAt: Deferred[IO, FiniteDuration],
      family: RealtimeEventFamily,
      regionIndex: Int,
      regionalScope: Boolean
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
      tracking: Option[Ref[IO, ProjectionIndex]],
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
      key: ScopedVehicleKey,
      eventIndex: Int,
      revision: Long,
      observedAt: FiniteDuration,
      sourceAt: Instant,
      sourceAgeNanos: Long
  )

  private[realtime] final case class ScopedVehicleKey(
      providerId: String,
      namespaceKind: String,
      namespace: String,
      vehicleId: String,
      vehicleIndex: Int,
      regionIndex: Int,
      regionId: String
  )

  private[realtime] final case class ProjectionIndex(
      attempts: Map[Int, Attempt] = Map.empty,
      attemptsByKeyAndSource: Map[(ScopedVehicleKey, Instant), Int] = Map.empty,
      samplesByEvent: Map[Int, VisibilitySample] = Map.empty,
      lastReadByKey: Map[ScopedVehicleKey, ReadableVehicleState] = Map.empty,
      latestAcceptedByKey: Map[ScopedVehicleKey, (Instant, Int)] = Map.empty,
      latestObservedAcceptedByKey: Map[ScopedVehicleKey, (Instant, Int)] =
        Map.empty,
      resolvedLatestKeys: Set[ScopedVehicleKey] = Set.empty,
      activeAttemptIndexesByKey: Map[ScopedVehicleKey, Set[Int]] = Map.empty,
      activeVehicleIndexes: Set[(Int, Int)] = Set.empty,
      invalidPayloadSamples: Long = 0L,
      invalidMarkerSamples: Long = 0L,
      invalidRevisionSamples: Long = 0L,
      missingProjectionPairs: Long = 0L
  ):
    def updateAttempt(attempt: Attempt): ProjectionIndex =
      if attempt.family != RealtimeEventFamily.VehicleObserved then this
      else
        val key = scopedVehicleKey(attempt.vehicle, attempt.regionIndex)
        val vehicleKey = attempt.regionIndex -> attempt.vehicle
        val sourceOrder = attempt.receivedAt -> attempt.index
        val wasActive = attempts.get(attempt.index).exists { previous =>
          previous.eventId.isEmpty && previous.failure.isEmpty
        }
        val isActive = attempt.eventId.isEmpty && attempt.failure.isEmpty
        val activeAttemptsForKey =
          if isActive then
            activeAttemptIndexesByKey.updated(
              key,
              activeAttemptIndexesByKey
                .getOrElse(key, Set.empty) + attempt.index
            )
          else if wasActive then
            activeAttemptIndexesByKey
              .get(key)
              .fold(activeAttemptIndexesByKey) { current =>
                val remaining = current - attempt.index
                if remaining.isEmpty then activeAttemptIndexesByKey - key
                else activeAttemptIndexesByKey.updated(key, remaining)
              }
          else activeAttemptIndexesByKey
        val activeVehicles =
          if activeAttemptsForKey.contains(key) then
            activeVehicleIndexes + vehicleKey
          else activeVehicleIndexes - vehicleKey
        val indexed = attemptsByKeyAndSource.updated(
          key -> attempt.receivedAt,
          attempt.index
        )
        val latestAccepted =
          if attempt.eventId.isEmpty then latestAcceptedByKey
          else
            latestAcceptedByKey.updatedWith(key) {
              case Some(previous) =>
                Some(
                  if sourceOrderOrdering.gteq(previous, sourceOrder) then
                    previous
                  else sourceOrder
                )
              case None => Some(sourceOrder)
            }
        val latestObserved =
          if attempt.eventId.isEmpty then latestObservedAcceptedByKey
          else
            samplesByEvent
              .get(attempt.index)
              .fold(latestObservedAcceptedByKey) { sample =>
                latestObservedAcceptedByKey.updatedWith(key) {
                  case Some(previous) =>
                    val observedOrder = sample.sourceAt -> sample.eventIndex
                    Some(
                      if sourceOrderOrdering.gteq(previous, observedOrder) then
                        previous
                      else observedOrder
                    )
                  case None => Some(sample.sourceAt -> sample.eventIndex)
                }
              }
        copy(
          attempts = attempts.updated(attempt.index, attempt),
          attemptsByKeyAndSource = indexed,
          latestAcceptedByKey = latestAccepted,
          latestObservedAcceptedByKey = latestObserved,
          activeAttemptIndexesByKey = activeAttemptsForKey,
          activeVehicleIndexes = activeVehicles
        ).refreshResolved(key)

    def observe(
        vehicle: Int,
        state: ReadableVehicleState,
        observedAt: FiniteDuration,
        sourceAgeNanos: Long,
        regionIndex: Int = 0
    ): ProjectionIndex =
      val key = scopedVehicleKey(vehicle, regionIndex)
      val transitionValid = lastReadByKey.get(key).forall { previous =>
        if state.sourceAt.isAfter(previous.sourceAt) then
          state.revision > previous.revision
        else if state.sourceAt == previous.sourceAt then
          state.revision == previous.revision
        else false
      }
      if !transitionValid then
        copy(invalidRevisionSamples = invalidRevisionSamples + 1L)
      else
        val nextRead = lastReadByKey.updated(key, state)
        attemptsByKeyAndSource.get(key -> state.sourceAt) match
          case None        => copy(lastReadByKey = nextRead)
          case Some(index) =>
            val sample = VisibilitySample(
              vehicle,
              key,
              index,
              state.revision,
              observedAt,
              state.sourceAt,
              sourceAgeNanos
            )
            val nextSamples = samplesByEvent.updatedWith(index) {
              case Some(previous) if previous.observedAt <= observedAt =>
                Some(previous)
              case _ => Some(sample)
            }
            val nextObserved =
              if attempts.get(index).exists(_.eventId.nonEmpty) then
                latestObservedAcceptedByKey.updatedWith(key) {
                  case Some(previous) =>
                    val observedOrder = state.sourceAt -> index
                    Some(
                      if sourceOrderOrdering.gteq(previous, observedOrder) then
                        previous
                      else observedOrder
                    )
                  case None => Some(state.sourceAt -> index)
                }
              else latestObservedAcceptedByKey
            copy(
              samplesByEvent = nextSamples,
              lastReadByKey = nextRead,
              latestObservedAcceptedByKey = nextObserved
            ).refreshResolved(key)

    def observePair(
        vehicle: Int,
        regionIndex: Int,
        marker: Option[String],
        payload: Option[String],
        observedAt: FiniteDuration,
        sampledWallTime: Instant,
        regionalScope: Boolean
    ): ProjectionIndex =
      (marker, payload) match
        case (None, None) =>
          copy(missingProjectionPairs = missingProjectionPairs + 1L)
        case (Some(_), None) | (None, Some(_)) =>
          copy(invalidMarkerSamples = invalidMarkerSamples + 1L)
        case (Some(markerValue), Some(payloadValue)) =>
          val key = scopedVehicleKey(vehicle, regionIndex)
          decodeReadableVehicle(
            payloadValue,
            key.vehicleId,
            regionIndex,
            regionalScope
          ) match
            case Left(_) =>
              copy(invalidPayloadSamples = invalidPayloadSamples + 1L)
            case Right(state) if markerValue == f"${state.revision}%019d" =>
              val sourceAge = math.max(
                0L,
                java.time.Duration
                  .between(state.sourceAt, sampledWallTime)
                  .toNanos
              )
              observe(
                vehicle,
                state,
                observedAt,
                sourceAge,
                regionIndex
              )
            case Right(_) =>
              copy(invalidMarkerSamples = invalidMarkerSamples + 1L)

    def allLatestAcceptedVisible(expectedKeys: Int): Boolean =
      latestAcceptedByKey.size == expectedKeys &&
        resolvedLatestKeys.size == expectedKeys

    def vehicleIndexesToPoll: Set[(Int, Int)] =
      activeVehicleIndexes ++ latestAcceptedByKey.keysIterator
        .filterNot(resolvedLatestKeys.contains)
        .map(key => key.regionIndex -> key.vehicleIndex)

    def toProjectionResult(
        pollCount: Int,
        pollDurations: Vector[Long],
        pollIntervals: Vector[Long],
        pollCommands: Long = 0L,
        pollKeys: Long = 0L,
        pollReplyBytes: Long = 0L,
        pollReadFailures: Long = 0L
    ): ProjectionResult =
      buildProjectionResult(
        attempts,
        samplesByEvent,
        pollCount,
        pollDurations,
        pollIntervals,
        invalidPayloadSamples,
        invalidMarkerSamples,
        invalidRevisionSamples,
        missingProjectionPairs,
        pollCommands,
        pollKeys,
        pollReplyBytes,
        pollReadFailures
      )

    private def refreshResolved(key: ScopedVehicleKey): ProjectionIndex =
      val resolved = latestAcceptedByKey.get(key).exists { accepted =>
        latestObservedAcceptedByKey
          .get(key)
          .exists(sourceOrderOrdering.gteq(_, accepted))
      }
      copy(
        resolvedLatestKeys =
          if resolved then resolvedLatestKeys + key
          else resolvedLatestKeys - key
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
      publisherStartLatencyNanos: Vector[Long],
      ackToReadableNanos: Vector[Long],
      sourceAgeNanos: Vector[Long],
      unresolvedEventIndexes: Vector[Int],
      observerPollCount: Int,
      observerPollNanos: Vector[Long],
      observerIntervalNanos: Vector[Long],
      invalidPayloadSamples: Long,
      invalidMarkerSamples: Long,
      invalidRevisionSamples: Long,
      invalidTimingSamples: Long,
      missingProjectionPairs: Long,
      observerCommandCount: Long,
      observerKeysRead: Long,
      observerReplyBytes: Long,
      observerReadFailures: Long
  )

  private final case class FinalProjectionCheck(
      validLatestKeys: Int,
      missingVehicleIds: Vector[Int],
      invalidVehicleIds: Vector[Int],
      readFailures: Long
  )

  private final case class FinalTypedProjectionCheck(
      expectedTargets: Int,
      validTargets: Int,
      missingTargets: Int,
      invalidTargets: Int,
      unresolvedIntents: Long,
      readFailures: Long
  )

  private final case class ProjectionDrainCheck(
      elapsed: FiniteDuration,
      pendingSamples: Vector[Long]
  )

  private final case class VehicleProjectionReadTarget(
      reportIndex: Int,
      vehicle: Int,
      regionIndex: Int,
      key: ScopedVehicleKey,
      revisionKey: String,
      valueKey: String
  )

  private def readVehicleProjectionChunk(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      targets: Vector[VehicleProjectionReadTarget]
  ): IO[Vector[(VehicleProjectionReadTarget, Option[String], Option[String])]] =
    if targets.isEmpty then IO.pure(Vector.empty)
    else
      val keys =
        targets.flatMap(target => Vector(target.revisionKey, target.valueKey))
      val uniqueKeys = keys.toSet
      if uniqueKeys.size != keys.size then
        IO.raiseError(
          new IllegalStateException("projection MGET contains duplicate keys")
        )
      else
        redis.mGet(uniqueKeys).map { values =>
          if values.keysIterator.exists(key => !uniqueKeys.contains(key)) then
            throw new IllegalStateException(
              "Redis returned an unrequested projection MGET key"
            )
          targets.map { target =>
            (
              target,
              values.get(target.revisionKey),
              values.get(target.valueKey)
            )
          }
        }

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
      durableCounts: (Long, Long, Long, Long),
      typedEntitiesByRegion: Vector[(String, Long)],
      durableReceiptsByFamilyRegion: Vector[(String, Option[String], Long)],
      durableIdentitiesByFamilyRegion: Vector[(String, Option[String], Long)],
      typedEntitiesByFamilyRegion: Vector[(String, Option[String], Long)],
      projection: ProjectionResult,
      finalProjection: FinalProjectionCheck,
      finalTypedProjection: FinalTypedProjectionCheck,
      projectionDrainCheck: Option[ProjectionDrainCheck],
      offsetCheck: OffsetCheck,
      receiptCheck: ReceiptCheck,
      consumerHealthy: Boolean,
      workerHealthy: Boolean,
      lifecycleWorkerHealthy: Boolean,
      retentionWorkerHealthy: Boolean,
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
      benchmarkJvmCpuMillis: Long,
      databaseWaitSamples: Vector[String],
      databaseStatementSummary: String,
      dockerMemoryBytes: Long,
      dockerProcessors: Int,
      dockerContainerLimits: String,
      renderedMetrics: String,
      mixedLifecycleRetentionCheck: Option[MixedLifecycleRetentionRun],
      publicHttpLoad: Option[RealtimePublicHttpLoad.Result]
  )

  private final case class MixedLifecycleRetentionRun(
      fixture: MixedLifecycleRetentionWorkload.Fixture,
      check: MixedLifecycleRetentionWorkload.Check
  ):
    def passed: Boolean = check.passed(fixture)

  def run(args: List[String]): IO[ExitCode] =
    args match
      case List("normal") => runProfile(normal).flatMap(finish)
      case List("mixed")  =>
        runProfile(normal, mixedLifecycleRetention = true).flatMap(finish)
      case List("base-500")      => runProfile(base500).flatMap(finish)
      case List("base500-smoke") =>
        runProfile(base500.copy(name = "base500-smoke")).flatMap(finish)
      case List("mixed500-pipeline") =>
        runProfile(
          mixed500Pipeline,
          mixedLifecycleRetention = true
        ).flatMap(finish)
      case List("mixed500-full") =>
        runProfile(
          mixed500Pipeline.copy(name = "mixed500-full"),
          mixedLifecycleRetention = true,
          publicHttpLoad = true
        ).flatMap(finish)
      case List("mixed500-debug") =>
        runProfile(
          mixed500Pipeline.copy(
            name = "mixed500-debug",
            measuredEvents = 15000,
            timeout = 5.minutes
          )
        ).flatMap(finish)
      case List("base-500-retention") =>
        runProfile(
          base500.copy(name = "base-500-retention"),
          mixedLifecycleRetention = true
        ).flatMap(finish)
      case List("scale")           => runProfile(scale).flatMap(finish)
      case List("cold-diagnostic") =>
        runProfile(coldDiagnostic).flatMap(finish)
      case List("known-population-diagnostic") =>
        runProfile(
          knownPopulationDiagnostic,
          warmupInterval = Some(25.millis)
        ).flatMap(finish)
      case List("mixed-population-diagnostic") =>
        runProfile(
          mixedPopulationDiagnostic,
          warmupInterval = Some(25.millis)
        ).flatMap(finish)
      case _ =>
        IO.println(
          "Choose exactly one explicit profile: normal, mixed, base-500, " +
            "base500-smoke, " +
            "mixed500-pipeline, mixed500-full, mixed500-debug, " +
            "base-500-retention, scale, " +
            "cold-diagnostic, known-population-diagnostic or " +
            "mixed-population-diagnostic"
        ).as(ExitCode.Error)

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

  private def base500: Profile =
    Profile(
      "base-500",
      warmupEvents = 1000,
      measuredEvents = 300000,
      vehicles = 1000,
      interval = 2.millis,
      timeout = 20.minutes,
      minimumFreeBytes = 2L * GiB
    )

  private def mixed500Pipeline: Profile =
    base500.copy(
      name = "mixed500-pipeline",
      traffic = TrafficProfile.FiveRegionMixed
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

  private def coldDiagnostic: Profile =
    Profile(
      "cold-diagnostic",
      warmupEvents = 0,
      measuredEvents = 512,
      vehicles = 256,
      interval = 5.millis,
      timeout = 3.minutes,
      minimumFreeBytes = 512L * MiB
    )

  private def knownPopulationDiagnostic: Profile =
    Profile(
      "known-population-diagnostic",
      warmupEvents = 256,
      measuredEvents = 512,
      vehicles = 256,
      interval = 5.millis,
      timeout = 3.minutes,
      minimumFreeBytes = 512L * MiB
    )

  private def mixedPopulationDiagnostic: Profile =
    Profile(
      "mixed-population-diagnostic",
      warmupEvents = 128,
      measuredEvents = 512,
      vehicles = 256,
      interval = 5.millis,
      timeout = 3.minutes,
      minimumFreeBytes = 512L * MiB
    )

  private def finish(result: Result): IO[ExitCode] =
    val accepted = result.measured.count(_.eventId.nonEmpty)
    val failures = result.measured.count(_.failure.nonEmpty)
    val acknowledgedRate =
      accepted.toDouble /
        math.max(
          (result.measuredPhase.completedAt - result.measuredPhase.startedAt).toNanos.toDouble / 1e9,
          0.001
        )
    val targetRate = 1.second.toNanos.toDouble / result.profile.interval.toNanos
    val expectedWarmup = expectedTrafficCounts(
      result.profile,
      result.profile.warmupEvents
    )
    val expectedMeasured = expectedTrafficCounts(
      result.profile,
      result.profile.measuredEvents
    )
    val expectedTotal = mergeTrafficCounts(expectedWarmup, expectedMeasured)
    val expectedDurable =
      (result.profile.warmupEvents + result.profile.measuredEvents).toLong
    val expectedVehicleDurable = expectedTotal.collect {
      case ((RealtimeEventFamily.VehicleObserved, _), count) => count
    }.sum
    val expectedTypedDurable = expectedTotal.collect {
      case ((family, _), count)
          if family != RealtimeEventFamily.VehicleObserved =>
        count
    }.sum
    val expectedTypedByRegion =
      if result.profile.traffic == TrafficProfile.FiveRegionMixed then
        (0 until result.profile.regionCount).map { regionIndex =>
          val count = expectedTotal.collect {
            case ((family, region), value)
                if region == regionIndex &&
                  family != RealtimeEventFamily.VehicleObserved =>
              value
          }.sum
          RealtimePublisherFixtures
            .performanceRegions(regionIndex)
            .id
            .value -> count
        }.toMap
      else Map.empty[String, Long]
    val expectedDurableByFamilyRegion = expectedTotal.map {
      case ((family, regionIndex), count) =>
        val region =
          if result.profile.traffic == TrafficProfile.FiveRegionMixed then
            Some(
              RealtimePublisherFixtures.performanceRegions(regionIndex).id.value
            )
          else None
        (eventCapability(family), region) -> count
    }
    val expectedTypedByFamilyRegion = expectedDurableByFamilyRegion.filterNot {
      case ((capability, _), _) => capability == "vehicle_positions"
    }
    val receiptBreakdownMatches = result.durableReceiptsByFamilyRegion.map {
      case (capability, region, count) =>
        (capability, region) -> count
    }.toMap == expectedDurableByFamilyRegion
    val identityBreakdownMatches = result.durableIdentitiesByFamilyRegion.map {
      case (capability, region, count) =>
        (capability, region) -> count
    }.toMap == expectedDurableByFamilyRegion
    val typedBreakdownMatches = result.typedEntitiesByFamilyRegion.map {
      case (capability, region, count) =>
        (capability, region) -> count
    }.toMap == expectedTypedByFamilyRegion
    val expectedMeasuredVehicleEvents = expectedMeasured
      .collect { case ((RealtimeEventFamily.VehicleObserved, _), count) =>
        count
      }
      .sum
      .toInt
    val allEventsDurable =
      result.durableCounts == (
        expectedVehicleDurable,
        expectedDurable,
        expectedDurable,
        expectedTypedDurable
      ) && receiptBreakdownMatches && identityBreakdownMatches &&
        typedBreakdownMatches
    val facts = PassFacts(
      result.profile.measuredEvents,
      accepted,
      failures + result.warmupFailed,
      result.projection.invalidPayloadSamples +
        result.projection.invalidMarkerSamples +
        result.projection.invalidRevisionSamples +
        result.projection.invalidTimingSamples +
        result.projection.observerReadFailures,
      acknowledgedRate,
      targetRate * (1.0 - AcceptedRateTolerance),
      allEventsDurable && result.warmupAccepted == result.profile.warmupEvents,
      result.projection.visible,
      result.projection.unresolvedEventIndexes.size,
      result.finalProjection.validLatestKeys,
      result.profile.vehicles * result.profile.regionCount,
      result.projection.latencyNanos.size,
      expectedMeasuredVehicleEvents,
      percentile(result.projection.latencyNanos, 0.95),
      percentile(result.projection.latencyNanos, 0.99),
      result.lagSamples.filter(_ >= 0L).lastOption.getOrElse(-1L),
      result.offsetCheck.endLag,
      result.offsetCheck.commitMismatches.size,
      result.receiptCheck.matchedAcknowledgements,
      expectedDurable.toInt,
      result.receiptCheck.unexpectedDuplicateOutcomes,
      result.receiptCheck.mismatchedEventIds.size,
      result.consumerHealthy && result.workerHealthy &&
        result.lifecycleWorkerHealthy && result.retentionWorkerHealthy
    )
    val passed = passes(
      facts,
      mixedTraffic = result.profile.traffic == TrafficProfile.FiveRegionMixed
    ) &&
      result.finalProjection.missingVehicleIds.isEmpty &&
      result.finalProjection.invalidVehicleIds.isEmpty &&
      result.finalProjection.readFailures == 0L &&
      result.finalTypedProjection.validTargets ==
      result.finalTypedProjection.expectedTargets &&
      result.finalTypedProjection.missingTargets == 0 &&
      result.finalTypedProjection.invalidTargets == 0 &&
      result.finalTypedProjection.unresolvedIntents == 0L &&
      result.finalTypedProjection.readFailures == 0L &&
      result.projection.latencyNanos.size == expectedMeasuredVehicleEvents &&
      result.typedEntitiesByRegion.toMap == expectedTypedByRegion &&
      result.mixedLifecycleRetentionCheck.forall(_.passed) &&
      result.publicHttpLoad.forall(_.passed) &&
      (result.profile.name != "mixed500-full" || result.publicHttpLoad.nonEmpty)
    writeRawSamples(result).flatMap { rawPath =>
      IO.println(
        s"raw_samples_file=${rawPath.getOrElse("not_configured")}"
      ) *> IO
        .println(render(result, passed))
        .as(
          if passed then ExitCode.Success else ExitCode.Error
        )
    }

  private[realtime] def passes(
      facts: PassFacts,
      mixedTraffic: Boolean = false
  ): Boolean =
    val expectedReadable =
      if mixedTraffic then facts.latencySamples else facts.acceptedOffers
    facts.acceptedOffers == facts.expectedOffers && facts.failedOffers == 0 &&
    facts.invalidSamples == 0L &&
    facts.acknowledgedRate >= facts.minimumRate && facts.allDurable &&
    facts.readableSamples == expectedReadable &&
    facts.unresolvedSamples == 0 && facts.latestKeys == facts.expectedLatestKeys &&
    facts.latencySamples == facts.expectedLatencySamples &&
    facts.p95Nanos <= 3.seconds.toNanos && facts.p99Nanos <= 4.seconds.toNanos &&
    facts.directEndLag == 0L && facts.offsetMismatches == 0 &&
    facts.matchedReceipts == facts.expectedReceipts &&
    facts.duplicateOutcomes == 0L && facts.receiptMismatches == 0 && facts.healthy

  private def expectedTrafficCounts(
      profile: Profile,
      count: Int
  ): Map[(RealtimeEventFamily, Int), Long] =
    (0 until count).iterator
      .map { localIndex =>
        val selected = trafficSelection(profile, localIndex)
        selected.family -> selected.regionIndex
      }
      .toVector
      .groupMapReduce(identity)(_ => 1L)(_ + _)

  private def mergeTrafficCounts(
      first: Map[(RealtimeEventFamily, Int), Long],
      second: Map[(RealtimeEventFamily, Int), Long]
  ): Map[(RealtimeEventFamily, Int), Long] =
    (first.keySet ++ second.keySet).iterator.map { key =>
      key -> (first.getOrElse(key, 0L) + second.getOrElse(key, 0L))
    }.toMap

  private def runProfile(
      profile: Profile,
      mixedLifecycleRetention: Boolean = false,
      warmupInterval: Option[FiniteDuration] = None,
      publicHttpLoad: Boolean = false
  ): IO[Result] =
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
                    val lifecycleAndRetentionWorkers =
                      profileWorkers(
                        database,
                        logger,
                        metrics,
                        mixedLifecycleRetention
                      )
                    for
                      _ <- database.catalog.registerProviderMetadata(
                        RealtimePublisherFixtures.metadata
                      )
                      _ <-
                        if profile.traffic == TrafficProfile.FiveRegionMixed
                        then registerPerformanceRegions(database)
                        else IO.unit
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
                      result <- lifecycleAndRetentionWorkers.use {
                        case (lifecycleWorker, retentionWorker) =>
                          withPeriodicStorageEvidenceRefresh(
                            postgres,
                            kafka,
                            database,
                            logger
                          ) {
                            runProfileServices(
                              profile,
                              postgres,
                              kafka,
                              redisContainer,
                              cacheConfig,
                              database,
                              redis,
                              bootstrap,
                              logger,
                              metrics,
                              availableBefore,
                              databaseBefore,
                              postgresBefore,
                              kafkaBefore,
                              gcBefore,
                              heapPeak,
                              lagSamples,
                              lifecycleWorker,
                              retentionWorker,
                              mixedLifecycleRetention,
                              warmupInterval,
                              publicHttpLoad
                            )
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

  private def registerPerformanceRegions(database: Database): IO[Unit] =
    RealtimePublisherFixtures.performanceRegions.traverse_ { region =>
      val value = Region
        .from(region.id, Some(region.name))
        .fold(
          error =>
            throw new IllegalArgumentException(
              "performance region is invalid: " + error
            ),
          identity
        )
      val network = Network
        .from(region.networkId, Some(region.name + " Performance Network"))
        .fold(
          error =>
            throw new IllegalArgumentException(
              "performance network is invalid: " + error
            ),
          identity
        )
      val providerNetwork = ProviderNetwork
        .from(RealtimePublisherFixtures.providerId, region.networkId)
        .fold(
          error =>
            throw new IllegalArgumentException(
              "performance provider network is invalid: " + error
            ),
          identity
        )
      database.catalog.putRegion(value) *>
        database.catalog.putNetwork(network) *>
        database.catalog.linkProviderNetwork(providerNetwork)
    }

  private def runProfileServices(
      profile: Profile,
      postgres: IntegrationServices.Postgres,
      kafka: KafkaContainer,
      redisContainer: IntegrationServices.RedisContainer,
      cacheConfig: CacheConfig,
      database: Database,
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      bootstrap: String,
      logger: org.typelevel.log4cats.Logger[IO],
      metrics: RuntimeMetrics,
      availableBefore: Long,
      databaseBefore: Long,
      postgresBefore: Long,
      kafkaBefore: Long,
      gcBefore: Long,
      heapPeak: Ref[IO, Long],
      lagSamples: Ref[IO, Vector[Long]],
      lifecycleWorker: TripLifecycleWorker,
      retentionWorker: RetentionWorker,
      mixedLifecycleRetention: Boolean,
      warmupInterval: Option[FiniteDuration],
      publicHttpLoad: Boolean
  ): IO[Result] =
    val warmupProfile = profile.copy(
      interval = warmupInterval.getOrElse(profile.interval)
    )
    val adminDataSource = postgres.database.target.dataSource(postgres.admin)
    val processCpuBefore = processCpuTimeNanos
    RealtimeEventConsumer
      .resource(
        bootstrap,
        database,
        logger,
        Some(metrics)
      )
      .use { consumer =>
        RealtimeProjectionWorker
          .resource(
            database,
            redis,
            logger,
            Some(metrics)
          )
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
                Resource
                  .make(
                    startSampler(
                      metrics,
                      lagSamples,
                      heapPeak,
                      adminDataSource
                    )
                  )(_._1.cancel)
                  .use { sampler =>
                    for
                      _ <- awaitProjectionHealthy(
                        worker,
                        profile.timeout
                      )
                      _ <- lifecycleWorker.awaitFirstCycle
                        .timeout(profile.timeout)
                      _ <- retentionWorker.awaitFirstCycle
                        .timeout(profile.timeout)
                      _ <- IO.println(
                        profile.name + ": starting warmup offered=" +
                          profile.warmupEvents +
                          " interval_ms=" + warmupProfile.interval.toMillis
                      )
                      warmupStart <- IO.monotonic
                      warmupPhase <- publishPhase(
                        publisher,
                        warmupProfile,
                        firstIndex = 0,
                        count = profile.warmupEvents,
                        tracking = None,
                        phaseFinished = None
                      )
                      warmup = warmupPhase.attempts
                      warmupAccepted = warmup.count(
                        _.eventId.nonEmpty
                      )
                      warmupFailed = warmup.count(
                        _.failure.nonEmpty
                      )
                      warmupFailureKinds = warmup
                        .flatMap(_.failure)
                        .groupMapReduce(identity)(_ => 1)(
                          _ + _
                        )
                        .toVector
                        .sortBy(_._1)
                        .map { case (kind, count) =>
                          s"$kind=$count"
                        }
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
                      warmupDurable <- database
                        .transaction { connection =>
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
                      warmupMetrics <-
                        metrics.renderedMetrics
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
                      _ <- awaitConsumedEvents(
                        metrics,
                        warmup,
                        profile.timeout
                      )
                      _ <- awaitProjectionDrain(
                        database,
                        profile.timeout
                      )
                      warmupEnd <- IO.monotonic
                      drainedMetrics <-
                        metrics.renderedMetrics
                      _ <- IO.println(
                        profile.name + ": warmup drained seconds=" +
                          (warmupEnd - warmupStart).toNanos / 1e9 +
                          " stage_histograms=" +
                          stageHistogramSummaries(
                            drainedMetrics
                          ).mkString(" | ")
                      )
                      _ <- IO.println(
                        profile.name + ": starting measured offered=" +
                          profile.measuredEvents
                      )
                      measuredRun <-
                        if publicHttpLoad then
                          RealtimePublicHttpLoad
                            .run(database, metrics) {
                              measuredPhaseWithMixedWorkload(
                                publisher,
                                redis,
                                database,
                                profile,
                                worker.ownerGeneration,
                                adminDataSource,
                                mixedLifecycleRetention
                              )
                            }
                            .map { case (workload, load) =>
                              workload -> Some(load)
                            }
                        else
                          measuredPhaseWithMixedWorkload(
                            publisher,
                            redis,
                            database,
                            profile,
                            worker.ownerGeneration,
                            adminDataSource,
                            mixedLifecycleRetention
                          ).map(workload =>
                            workload -> Option
                              .empty[RealtimePublicHttpLoad.Result]
                          )
                      measuredResult = measuredRun._1._1
                      mixedFixture = measuredRun._1._2
                      publicHttpLoadResult = measuredRun._2
                      measuredPhase = measuredResult._1
                      measured = measuredPhase.attempts
                      measuredAccepted = measured.count(
                        _.eventId.nonEmpty
                      )
                      projection = measuredResult._2
                      consumersDrained <- awaitOptionalDrain(
                        profile.name,
                        "consumer",
                        awaitConsumedEvents(
                          metrics,
                          warmup ++ measured,
                          PostMeasurementDrainTimeout
                        )
                      )
                      _ <-
                        if consumersDrained then
                          IO.println(
                            profile.name + ": all broker offsets committed"
                          )
                        else IO.unit
                      projectionDrainCheck <- awaitOptionalProjectionDrain(
                        profile.name,
                        database,
                        PostMeasurementDrainTimeout
                      )
                      _ <-
                        if projectionDrainCheck.nonEmpty then
                          IO.println(
                            profile.name + ": projection backlog drained"
                          )
                        else IO.unit
                      mixedLifecycleRetentionCheck <-
                        verifyMixedWorkload(
                          database,
                          mixedFixture,
                          profile.timeout
                        )
                      _ <- IO.println(
                        profile.name + ": validating final Redis projections"
                      )
                      finalProjection <-
                        checkFinalProjections(
                          redis,
                          profile,
                          measured,
                          worker.ownerGeneration
                        )
                      finalTypedProjection <- checkFinalTypedProjections(
                        database,
                        redis,
                        worker.ownerGeneration
                      )
                      offsetCheck <-
                        authoritativeOffsetCheck(
                          bootstrap
                        )
                      receiptCheck <- validateReceipts(
                        database,
                        warmup ++ measured
                      )
                      rendered <- metrics.renderedMetrics
                      counts <- database.transaction { connection =>
                        val observations = scalar(
                          connection,
                          "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
                            "WHERE provider_id = 'publisher-fixture'"
                        )
                        val receiptsByFamilyRegion = familyRegionCounts(
                          connection,
                          "SELECT capability, scope_region_id, count(*) " +
                            "FROM toolycity.realtime_event_receipt " +
                            "WHERE provider_id = 'publisher-fixture' " +
                            "GROUP BY capability, scope_region_id " +
                            "ORDER BY capability, scope_region_id"
                        )
                        val identitiesByFamilyRegion = familyRegionCounts(
                          connection,
                          "SELECT capability, scope_region_id, count(*) " +
                            "FROM toolycity.realtime_measurement_identity " +
                            "WHERE provider_id = 'publisher-fixture' " +
                            "GROUP BY capability, scope_region_id " +
                            "ORDER BY capability, scope_region_id"
                        )
                        val typedByFamilyRegion = familyRegionCounts(
                          connection,
                          "SELECT entity.capability, feed.scope_region_id, count(*) " +
                            "FROM toolycity.realtime_typed_entity_state AS entity " +
                            "JOIN toolycity.realtime_typed_feed_state AS feed " +
                            "USING (provider_id, dataset_id, feed_id, feed_scope_id, capability) " +
                            "WHERE entity.provider_id = 'publisher-fixture' " +
                            "GROUP BY entity.capability, feed.scope_region_id " +
                            "ORDER BY entity.capability, feed.scope_region_id"
                        )
                        val typedEntitiesByRegion = typedByFamilyRegion
                          .flatMap { case (_, region, rows) =>
                            region.map(_ -> rows)
                          }
                          .groupMapReduce(_._1)(_._2)(_ + _)
                          .toVector
                          .sortBy(_._1)
                        (
                          (
                            observations,
                            receiptsByFamilyRegion.map(_._3).sum,
                            identitiesByFamilyRegion.map(_._3).sum,
                            typedByFamilyRegion.map(_._3).sum
                          ),
                          typedEntitiesByRegion,
                          receiptsByFamilyRegion,
                          identitiesByFamilyRegion,
                          typedByFamilyRegion
                        )
                      }
                      durableCounts = counts._1
                      typedEntitiesByRegion = counts._2
                      durableReceiptsByFamilyRegion = counts._3
                      durableIdentitiesByFamilyRegion = counts._4
                      typedEntitiesByFamilyRegion = counts._5
                      consumerHealthy <- consumer.healthy
                      workerHealthy <- worker.healthy
                      lifecycleWorkerHealthy <-
                        lifecycleWorker.healthy
                      retentionWorkerHealthy <-
                        retentionWorker.healthy
                      samples <- sampler._2.get
                      databaseAfter <- databaseBytes(
                        database
                      )
                      postgresAfter <- allocatedBytes(
                        postgres.container,
                        "/var/lib/postgresql"
                      )
                      kafkaAfter <- kafkaAllocatedBytes(
                        kafka
                      )
                      redisStats <- redisContainerStats(
                        redisContainer,
                        cacheConfig.password.value
                      )
                      availableAfter <- hostAvailableBytes
                      gcAfter <- gcCollectionMillis
                      peak <- heapPeak.get
                      benchmarkJvmCpuMillis <- IO.delay {
                        val processCpuAfter = processCpuTimeNanos
                        if processCpuBefore < 0L || processCpuAfter < 0L then
                          -1L
                        else (processCpuAfter - processCpuBefore) / 1000000L
                      }
                      databaseWaitSamples <-
                        sampler._1.cancel *> sampler._3.get
                      databaseStatementSummary <-
                        readDatabaseStatementSummary(adminDataSource)
                      dockerEnvironment <-
                        dockerEnvironment(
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
                      durableCounts,
                      typedEntitiesByRegion,
                      durableReceiptsByFamilyRegion,
                      durableIdentitiesByFamilyRegion,
                      typedEntitiesByFamilyRegion,
                      projection,
                      finalProjection,
                      finalTypedProjection,
                      projectionDrainCheck,
                      offsetCheck,
                      receiptCheck,
                      consumerHealthy,
                      workerHealthy,
                      lifecycleWorkerHealthy,
                      retentionWorkerHealthy,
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
                      benchmarkJvmCpuMillis,
                      databaseWaitSamples,
                      databaseStatementSummary,
                      dockerEnvironment._1,
                      dockerEnvironment._2,
                      dockerEnvironment._3,
                      rendered,
                      mixedLifecycleRetentionCheck,
                      publicHttpLoadResult
                    )
                  }
              }
          }
      }

  private def profileWorkers(
      database: Database,
      logger: org.typelevel.log4cats.Logger[IO],
      metrics: RuntimeMetrics,
      mixedLifecycleRetention: Boolean
  ): Resource[IO, (TripLifecycleWorker, RetentionWorker)] =
    if mixedLifecycleRetention then
      val retentionSettings =
        RetentionWorkerSettings
          .from(
            1.second,
            100.millis,
            20.seconds,
            1.second,
            RetentionPolicy(batchRows = 4)
          )
          .fold(throw _, identity)
      for
        lifecycle <- TripLifecycleWorker.resourceWithSettings(
          database,
          logger,
          1.second,
          4,
          Some(metrics)
        )
        retention <- RetentionWorker.resourceWithSettings(
          database,
          logger,
          retentionSettings,
          Some(metrics)
        )
      yield lifecycle -> retention
    else
      for
        lifecycle <- TripLifecycleWorker.resource(
          database,
          logger,
          Some(metrics)
        )
        retention <- RetentionWorker.resource(database, logger, Some(metrics))
      yield lifecycle -> retention

  private def runMeasuredPhase(
      publisher: RealtimeEventPublisher,
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      ownerGeneration: Long,
      firstOfferQueued: Option[Deferred[IO, Unit]] = None,
      trafficEnded: Option[Deferred[IO, Unit]] = None
  ): IO[(PhaseResult, ProjectionResult)] =
    for
      tracking <- Ref.of[IO, ProjectionIndex](ProjectionIndex())
      phaseFinished <- Deferred[IO, Unit]
      result <- withObserver(
        startProjectionObserver(
          redis,
          profile,
          tracking,
          phaseFinished,
          ownerGeneration
        )
      ) { observerFiber =>
        for
          phase <- publishPhase(
            publisher,
            profile,
            firstIndex = profile.warmupEvents,
            count = profile.measuredEvents,
            tracking = Some(tracking),
            phaseFinished = Some(phaseFinished),
            firstOfferQueued = firstOfferQueued,
            trafficEnded = trafficEnded
          )
          projection <- observerFiber.joinWithNever
        yield phase -> projection
      }
    yield result

  private def measuredPhaseWithMixedWorkload(
      publisher: RealtimeEventPublisher,
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      database: Database,
      profile: Profile,
      ownerGeneration: Long,
      adminDataSource: javax.sql.DataSource,
      includeMixedLifecycleRetention: Boolean
  ): IO[
    (
        (PhaseResult, ProjectionResult),
        Option[MixedLifecycleRetentionWorkload.Fixture]
    )
  ] =
    if !includeMixedLifecycleRetention then
      runMeasuredPhase(publisher, redis, profile, ownerGeneration)
        .map(_ -> None)
    else
      MixedLifecycleRetentionWorkload.prepare(database).flatMap { prepared =>
        (Deferred[IO, Unit], Deferred[IO, Unit]).tupled.flatMap {
          (firstOfferQueued, trafficEnded) =>
            Resource
              .make(
                runMeasuredPhase(
                  publisher,
                  redis,
                  profile,
                  ownerGeneration,
                  Some(firstOfferQueued),
                  Some(trafficEnded)
                ).start
              ) { fiber =>
                trafficEnded.complete(()).void *> fiber.cancel
              }
              .use { fiber =>
                firstOfferQueued.get *>
                  MixedLifecycleRetentionWorkload
                    .activateAndAwaitConcurrentProgress(
                      database,
                      prepared,
                      trafficEnded,
                      adminDataSource
                    )
                    .flatMap { fixture =>
                      fiber.joinWithNever.map { case (phase, projection) =>
                        val overlapsPublisher =
                          mixedProgressGatePassed(
                            Some(fixture.progressObservedAt),
                            phase.attempts,
                            fixture.regionDueDetailsDeletedDuringTraffic,
                            fixture.regionDueLifecyclesFinalizedDuringTraffic,
                            fixture.regionUnmatchedDeletedDuringTraffic,
                            fixture.regionUnmatchedObservationCountsAtStart,
                            MixedLifecycleRetentionWorkload.RegionCount
                          )
                        (phase, projection) -> Some(
                          fixture.copy(
                            progressOverlappedPublisher = overlapsPublisher
                          )
                        )
                      }
                    }
              }
        }
      }

  private def verifyMixedWorkload(
      database: Database,
      fixture: Option[MixedLifecycleRetentionWorkload.Fixture],
      timeout: FiniteDuration
  ): IO[Option[MixedLifecycleRetentionRun]] =
    fixture.traverse(value =>
      MixedLifecycleRetentionWorkload
        .awaitAndVerify(database, value, timeout)
        .map(MixedLifecycleRetentionRun(value, _))
    )

  private[realtime] def withObserver[A, B](
      observer: IO[A]
  )(use: FiberIO[A] => IO[B]): IO[B] =
    Resource.make(observer.start)(_.cancel).use(use)

  private def publishPhase(
      publisher: RealtimeEventPublisher,
      profile: Profile,
      firstIndex: Int,
      count: Int,
      tracking: Option[Ref[IO, ProjectionIndex]],
      phaseFinished: Option[Deferred[IO, Unit]],
      firstOfferQueued: Option[Deferred[IO, Unit]] = None,
      trafficEnded: Option[Deferred[IO, Unit]] = None
  ): IO[PhaseResult] =
    Supervisor[IO](await = false)
      .use { supervisor =>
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
          _ <-
            if count == 0 then allCompleted.complete(()).void
            else IO.unit
          startedAt <- IO.monotonic
          generatorFinished <- (runOfferGenerator(
            state,
            profile,
            firstIndex,
            count,
            startedAt,
            previousReceivedAt,
            firstOfferQueued
          ) *> IO.monotonic).timeout(profile.timeout)
          _ <- allCompleted.get.timeout(profile.timeout)
          _ <- trafficEnded.traverse_(_.complete(()).void)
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
      .guarantee(trafficEnded.traverse_(_.complete(()).void))

  private[realtime] def mixedProgressOverlappedPublisher(
      observedAt: FiniteDuration,
      attempts: Vector[Attempt]
  ): Boolean =
    attempts.exists { attempt =>
      attempt.startedAt.exists(_ <= observedAt) &&
      attempt.brokerAckAt.exists(observedAt <= _)
    }

  private[realtime] def mixedProgressGatePassed(
      observedAt: Option[FiniteDuration],
      attempts: Vector[Attempt],
      regionDetailDeletes: Vector[Int],
      regionFinalizations: Vector[Int],
      regionUnmatchedDeletes: Vector[Int],
      regionUnmatchedAtWindowStart: Vector[Int],
      expectedRegions: Int
  ): Boolean =
    expectedRegions > 0 && regionDetailDeletes.size == expectedRegions &&
      regionDetailDeletes.forall(_ > 0) &&
      regionFinalizations.size == expectedRegions &&
      regionFinalizations.forall(_ > 0) &&
      regionUnmatchedAtWindowStart.size == expectedRegions &&
      regionUnmatchedAtWindowStart.forall(_ > 0) &&
      regionUnmatchedDeletes.size == expectedRegions &&
      regionUnmatchedDeletes.zip(regionUnmatchedAtWindowStart).forall {
        case (deleted, starting) => deleted == starting
      } &&
      observedAt.exists(mixedProgressOverlappedPublisher(_, attempts))

  private[realtime] def awaitBeforeTrafficEnds[A](
      work: IO[A],
      trafficEnded: Deferred[IO, Unit]
  ): IO[A] =
    IO.race(work, trafficEnded.get).flatMap {
      case Left(value) => IO.pure(value)
      case Right(_)    =>
        IO.raiseError(
          new IllegalStateException(
            "measured traffic ended before lifecycle/retention progress was observed"
          )
        )
    }

  private def completeAttempt(state: PhaseState, attempt: Attempt): IO[Unit] =
    state.attempts.update(_.updated(attempt.index, attempt)) *>
      state.tracking.traverse_(_.update(_.updateAttempt(attempt))) *>
      state.completedCount
        .modify { previous =>
          val next = previous + 1
          next -> (next >= state.expectedCount)
        }
        .flatMap(done =>
          if done then state.allCompleted.complete(()).void else IO.unit
        )

  private def runOfferWorker(
      publisher: RealtimeEventPublisher,
      state: PhaseState,
      readyWorkers: Ref[IO, Int],
      allWorkersReady: Deferred[IO, Unit]
  ): IO[Unit] =
    def loop: IO[Unit] =
      state.queue.take.flatMap {
        case None        => IO.unit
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
            IO.delay(snapshotFor(offer))
              .flatMap(publisher.publish)
              .attempt
              .flatMap { result =>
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
                    Option.when(eventId.nonEmpty)(
                      (finishedAt - actualStart).toNanos
                    ),
                    failure,
                    offer.family,
                    offer.regionIndex
                  )
                  completeAttempt(state, attempt)
                }
              }
              .guarantee(state.inFlight.update(value => math.max(0, value - 1)))
        }
      }
    }

  private def snapshotFor(offer: Offer): FeedSnapshot[?] =
    val scopedRegion =
      if offer.regionalScope then
        Some(
          RealtimePublisherFixtures.performanceRegions
            .lift(offer.regionIndex)
            .map(_.id)
            .getOrElse(
              throw new IllegalArgumentException(
                "performance region is invalid"
              )
            )
        )
      else None
    val scopedNetwork =
      if offer.regionalScope then
        RealtimePublisherFixtures.performanceRegions
          .lift(offer.regionIndex)
          .map(_.networkId)
      else None
    val entitySuffix = f"r${offer.regionIndex + 1}%02d-${offer.index}%08d"
    offer.family match
      case RealtimeEventFamily.VehicleObserved =>
        val vehicleId = scopedVehicleKey(
          offer.vehicle,
          offer.regionIndex
        ).vehicleId
        RealtimePublisherFixtures.vehicleSnapshotAt(
          offer.receivedAt,
          offer.receivedAt,
          vehicleValue = vehicleId,
          entityValue = "perf-entity-" + entitySuffix,
          region = scopedRegion,
          network = scopedNetwork
        )
      case RealtimeEventFamily.TripUpdated =>
        RealtimePublisherFixtures.tripSnapshotAt(
          offer.receivedAt,
          offer.receivedAt,
          entityValue = "perf-trip-" + entitySuffix,
          region = scopedRegion,
          network = scopedNetwork
        )
      case RealtimeEventFamily.ServiceAlertUpdated =>
        val regionId = scopedRegion.getOrElse(
          throw new IllegalArgumentException(
            "typed performance event requires a regional scope"
          )
        )
        val scope = RealtimePublisherFixtures.alertScope(
          regionId,
          network = scopedNetwork,
          mode = None
        )
        RealtimePublisherFixtures.alertSnapshotForScopeAt(
          scope,
          offer.receivedAt,
          offer.receivedAt,
          entityValue = "perf-alert-" + entitySuffix,
          text = "Controlled performance fixture"
        )

  private def runOfferGenerator(
      state: PhaseState,
      profile: Profile,
      firstIndex: Int,
      count: Int,
      startedAt: FiniteDuration,
      previousReceivedAt: Ref[IO, Option[Instant]],
      firstOfferQueued: Option[Deferred[IO, Unit]]
  ): IO[Unit] =
    def loop(localIndex: Int): IO[Unit] =
      if localIndex >= count then IO.unit
      else
        val scheduledAt =
          startedAt + profile.interval * (localIndex.toLong + 1L)
        IO.monotonic.flatMap { now =>
          val wait = scheduledAt - now
          (if wait > Duration.Zero then IO.sleep(wait) else IO.unit) *>
            (IO.monotonic, IO.realTimeInstant).tupled.flatMap {
              (checkedAt, wallNow) =>
                previousReceivedAt
                  .modify { previous =>
                    val truncated = wallNow.truncatedTo(ChronoUnit.MICROS)
                    val receivedAt = previous.fold(truncated) { last =>
                      if truncated.isAfter(last) then truncated
                      else last.plusNanos(1000L)
                    }
                    Some(receivedAt) -> receivedAt
                  }
                  .flatMap { receivedAt =>
                    val index = firstIndex + localIndex
                    val selected = trafficSelection(profile, localIndex)
                    val attempted = Attempt(
                      index,
                      selected.vehicle,
                      receivedAt,
                      scheduledAt,
                      checkedAt,
                      None,
                      None,
                      None,
                      None,
                      None,
                      None,
                      None,
                      selected.family,
                      selected.regionIndex
                    )
                    state.tracking.traverse_(
                      _.update(_.updateAttempt(attempted))
                    ) *>
                      Deferred[IO, FiniteDuration].flatMap { admittedAt =>
                        state.queueGate.permit.use { _ =>
                          state.queue
                            .tryOffer(
                              Some(
                                Offer(
                                  index,
                                  selected.vehicle,
                                  receivedAt,
                                  scheduledAt,
                                  admittedAt,
                                  selected.family,
                                  selected.regionIndex,
                                  selected.regionalScope
                                )
                              )
                            )
                            .flatMap {
                              case false =>
                                completeAttempt(
                                  state,
                                  attempted
                                    .copy(failure = Some("offer_queue_full"))
                                )
                              case true =>
                                for
                                  actualAdmission <- IO.monotonic
                                  _ <- state.tracking.traverse_(
                                    _.update(
                                      _.updateAttempt(
                                        attempted.copy(admittedAt =
                                          Some(actualAdmission)
                                        )
                                      )
                                    )
                                  )
                                  _ <- admittedAt.complete(actualAdmission).void
                                  _ <- firstOfferQueued.traverse_(
                                    _.complete(()).void
                                  )
                                  depth <- state.queueDepth.updateAndGet(_ + 1)
                                  _ <- state.peakQueue.update(
                                    math.max(_, depth)
                                  )
                                yield ()
                            }
                        } *> loop(localIndex + 1)
                      }
                  }
            }
        }
    loop(0)

  private[realtime] def trafficSelection(
      profile: Profile,
      localIndex: Int
  ): TrafficSelection =
    profile.traffic match
      case TrafficProfile.VehicleOnly =>
        TrafficSelection(
          RealtimeEventFamily.VehicleObserved,
          0,
          localIndex % profile.vehicles,
          false
        )
      case TrafficProfile.FiveRegionMixed =>
        val family = localIndex % 10 match
          case 8 => RealtimeEventFamily.TripUpdated
          case 9 => RealtimeEventFamily.ServiceAlertUpdated
          case _ => RealtimeEventFamily.VehicleObserved
        TrafficSelection(
          family,
          (localIndex / 10) % profile.regionCount,
          ((localIndex / 50) * 8 + localIndex % 10) % profile.vehicles,
          true
        )

  private def startSampler(
      metrics: RuntimeMetrics,
      lagSamples: Ref[IO, Vector[Long]],
      heapPeak: Ref[IO, Long],
      dataSource: javax.sql.DataSource
  ): IO[
    (
        cats.effect.FiberIO[Unit],
        Ref[IO, Vector[Long]],
        Ref[IO, Vector[String]]
    )
  ] =
    for
      databaseWaitSamples <- Ref.of[IO, Vector[String]](Vector.empty)
      started <- IO.monotonic
      fiber <-
        Stream
          .awakeEvery[IO](1.second)
          .evalMap { _ =>
            for
              rendered <- metrics.renderedMetrics
              lag = metricValue(
                rendered,
                "toolycity_kafka_consumer_lag_records"
              )
              _ <- lagSamples.update { previous =>
                if previous.size < 360 then previous :+ lag else previous
              }
              used <- IO(heapUsedBytes)
              _ <- heapPeak.update(math.max(_, used))
              elapsed <- IO.monotonic.map(now => now - started)
              waitSample <- databaseWaitSnapshot(
                dataSource,
                elapsed.toNanos
              ).attempt
              _ <- databaseWaitSamples.update { previous =>
                val value = waitSample.fold(
                  error =>
                    s"database_wait_sample_error elapsed_ms=${elapsed.toMillis} error=${error.getClass.getSimpleName}",
                  identity
                )
                if previous.size < 360 then previous :+ value else previous
              }
            yield ()
          }
          .compile
          .drain
          .start
    yield (fiber, lagSamples, databaseWaitSamples)

  private def databaseWaitSnapshot(
      dataSource: javax.sql.DataSource,
      elapsedNanos: Long
  ): IO[String] = IO.blocking {
    val query =
      """WITH activity AS (
        |  SELECT pid, COALESCE(application_name, '') AS application_name,
        |         state, wait_event_type, wait_event,
        |         left(replace(replace(COALESCE(query, ''), chr(10), ' '), chr(13), ' '), 180) AS query_text,
        |         pg_blocking_pids(pid) AS blockers
        |  FROM pg_stat_activity
        |  WHERE datname = current_database() AND pid <> pg_backend_pid()
        |), blocked_activity AS (
        |  SELECT waiter.pid, waiter.application_name, waiter.wait_event_type,
        |         waiter.wait_event, waiter.query_text,
        |         COALESCE(
        |           (
        |             SELECT string_agg(
        |               blocker.pid::text || ':' || blocker.query_text,
        |               ',' ORDER BY blocker.pid
        |             )
        |             FROM activity blocker
        |             WHERE blocker.pid = ANY(waiter.blockers)
        |           ),
        |           'none'
        |         ) AS blocker_queries
        |  FROM activity waiter
        |  WHERE cardinality(waiter.blockers) > 0
        |), activity_summary AS (
        |  SELECT count(*) FILTER (WHERE state = 'active') AS active,
        |         count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiters,
        |         count(*) FILTER (WHERE wait_event_type = 'IO') AS io_waiters,
        |         COALESCE(string_agg(DISTINCT wait_event_type || ':' || wait_event, ','), 'none') AS wait_events
        |  FROM activity
        |), blocked_summary AS (
        |  SELECT COALESCE(
        |           string_agg(
        |             pid::text || ':' || application_name || ':' ||
        |             COALESCE(wait_event_type, 'none') || ':' ||
        |             COALESCE(wait_event, 'none') || ':query=' || query_text ||
        |             ':blockers=' || blocker_queries, ';' ORDER BY pid
        |           ),
        |           'none'
        |         ) AS blocked
        |  FROM blocked_activity
        |), lock_summary AS (
        |  SELECT count(*) AS pending_locks,
        |         COALESCE(string_agg(DISTINCT locktype || ':' || mode, ','), 'none') AS lock_modes
        |  FROM pg_locks WHERE NOT granted
        |)
        |SELECT active, lock_waiters, io_waiters, wait_events, blocked,
        |       pending_locks, lock_modes
        |FROM activity_summary CROSS JOIN blocked_summary CROSS JOIN lock_summary""".stripMargin
    Using.resource(dataSource.getConnection) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        Using.resource(statement.executeQuery(query)) { result =>
          if !result.next() then
            s"database_wait_sample elapsed_ms=${elapsedNanos / 1000000L} missing_row=true"
          else
            def value(name: String): String =
              Option(result.getString(name)).getOrElse("none")
            s"database_wait_sample elapsed_ms=${elapsedNanos / 1000000L} active=${result.getLong("active")} lock_waiters=${result.getLong("lock_waiters")} io_waiters=${result.getLong("io_waiters")} pending_locks=${result.getLong("pending_locks")} wait_events=${value("wait_events")} lock_modes=${value("lock_modes")} blocked=${value("blocked")}"
        }
      }
    }
  }

  private def readDatabaseStatementSummary(
      dataSource: javax.sql.DataSource
  ): IO[String] =
    IO.blocking {
      Using.resource(dataSource.getConnection) { connection =>
        val available = Using.resource(connection.createStatement()) {
          statement =>
            Using.resource(
              statement.executeQuery(
                "SELECT to_regclass('pg_stat_statements') IS NOT NULL"
              )
            ) { result => result.next() && result.getBoolean(1) }
        }
        if !available then "pg_stat_statements=unavailable"
        else
          val query =
            """SELECT queryid, calls, round(total_exec_time::numeric, 3),
              |       round(mean_exec_time::numeric, 3), rows,
              |       left(regexp_replace(query, E'\\s+', ' ', 'g'), 180)
              |FROM pg_stat_statements
              |WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
              |ORDER BY total_exec_time DESC
              |LIMIT 8""".stripMargin
          Using.resource(connection.createStatement()) { statement =>
            Using.resource(statement.executeQuery(query)) { result =>
              val rows = Vector.newBuilder[String]
              while result.next() do
                val queryText =
                  Option(result.getString(6)).getOrElse("").replace('\n', ' ')
                rows +=
                  s"pg_stat_statement queryid=${result.getLong(1)} calls=${result.getLong(2)} total_ms=${result.getBigDecimal(3)} mean_ms=${result.getBigDecimal(4)} rows=${result.getLong(5)} query=$queryText"
              val values = rows.result()
              (Vector(
                s"pg_stat_statements=available top_queries=${values.size}"
              ) ++ values)
                .mkString("\n")
            }
          }
      }
    }.handleError(error =>
      s"pg_stat_statements=error type=${error.getClass.getSimpleName}"
    )

  private def processCpuTimeNanos: Long =
    ManagementFactory.getOperatingSystemMXBean match
      case bean: com.sun.management.OperatingSystemMXBean =>
        scala.util.Try(bean.getProcessCpuTime).getOrElse(-1L)
      case _ => -1L

  private def awaitConsumedEvents(
      metrics: RuntimeMetrics,
      attempts: Vector[Attempt],
      timeout: FiniteDuration
  ): IO[Unit] =
    val expectedByFamily = attempts
      .filter(_.eventId.nonEmpty)
      .groupMapReduce(attempt => metricFamilyLabel(attempt.family))(_ => 1L)(
        _ + _
      )
    expectedByFamily.toVector.sortBy(_._1).traverse_ { case (family, count) =>
      awaitMetricCount(metrics, family, "consumed", count, timeout)
    }

  private def awaitOptionalDrain(
      profileName: String,
      stage: String,
      drain: IO[Unit]
  ): IO[Boolean] =
    drain.as(true).handleErrorWith {
      case error: java.util.concurrent.TimeoutException =>
        IO.println(
          s"$profileName: $stage drain incomplete after " +
            s"$PostMeasurementDrainTimeout: ${error.getMessage}"
        ).as(false)
      case error => IO.raiseError(error)
    }

  private def awaitOptionalProjectionDrain(
      profileName: String,
      database: Database,
      timeout: FiniteDuration
  ): IO[Option[ProjectionDrainCheck]] =
    awaitProjectionDrain(database, timeout).map(Some(_)).handleErrorWith {
      case error: java.util.concurrent.TimeoutException =>
        IO.println(
          s"$profileName: projection drain incomplete after $timeout: " +
            error.getMessage
        ).as(None)
      case error => IO.raiseError(error)
    }

  private def metricFamilyLabel(family: RealtimeEventFamily): String =
    family match
      case RealtimeEventFamily.VehicleObserved     => "vehicle"
      case RealtimeEventFamily.TripUpdated         => "trip_update"
      case RealtimeEventFamily.ServiceAlertUpdated => "service_alert"

  private def eventCapability(family: RealtimeEventFamily): String =
    family match
      case RealtimeEventFamily.VehicleObserved     => "vehicle_positions"
      case RealtimeEventFamily.TripUpdated         => "trip_updates"
      case RealtimeEventFamily.ServiceAlertUpdated => "service_alerts"

  private def renderFamilyRegionCounts(
      values: Vector[(String, Option[String], Long)]
  ): String =
    values
      .sortBy { case (capability, region, _) =>
        capability -> region.getOrElse("")
      }
      .map { case (capability, region, count) =>
        s"$capability@${region.getOrElse("unscoped")}=$count"
      }
      .mkString(",")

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

  private def awaitProjectionHealthy(
      worker: RealtimeProjectionWorker,
      timeout: FiniteDuration
  ): IO[Unit] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Unit] =
        worker.healthy.flatMap {
          case true  => IO.unit
          case false =>
            IO.monotonic.flatMap { now =>
              if now - started >= timeout then
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    "realtime projection worker did not acquire ownership"
                  )
                )
              else IO.sleep(25.millis) *> loop
            }
        }
      loop
    }

  private def awaitProjectionDrain(
      database: Database,
      timeout: FiniteDuration
  ): IO[ProjectionDrainCheck] =
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def loop(pendingSamples: Vector[Long]): IO[ProjectionDrainCheck] =
        database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
          val sampledPending = pendingSamples :+ backlog.pendingKeys
          if backlog.pendingKeys == 0L then
            IO.monotonic.map(now =>
              ProjectionDrainCheck(now - started, sampledPending)
            )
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
                else IO.sleep(50.millis) *> loop(sampledPending)
              }
            }
        }
      loop(Vector.empty)
    }

  private[realtime] def startProjectionObserver(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      tracking: Ref[IO, ProjectionIndex],
      phaseFinished: Deferred[IO, Unit],
      ownerGeneration: Long
  ): IO[ProjectionResult] =
    val expectedVehicleKeys = profile.vehicles * profile.regionCount
    val expectedVehicleAttempts = expectedTrafficCounts(
      profile,
      profile.measuredEvents
    ).collect { case ((RealtimeEventFamily.VehicleObserved, _), count) =>
      count
    }.sum
      .toInt
    for
      started <- IO.monotonic
      pollCount <- Ref.of[IO, Int](0)
      pollDurations <- Ref.of[IO, Vector[Long]](Vector.empty)
      pollIntervals <- Ref.of[IO, Vector[Long]](Vector.empty)
      pollCommands <- Ref.of[IO, Long](0L)
      pollKeys <- Ref.of[IO, Long](0L)
      pollReplyBytes <- Ref.of[IO, Long](0L)
      pollReadFailures <- Ref.of[IO, Long](0L)
      previousPoll <- Ref.of[IO, Option[FiniteDuration]](None)
      result <-
        def finish: IO[ProjectionResult] =
          (
            tracking.get,
            pollCount.get,
            pollDurations.get,
            pollIntervals.get,
            pollCommands.get,
            pollKeys.get,
            pollReplyBytes.get,
            pollReadFailures.get
          ).mapN {
            (
                index,
                count,
                durations,
                intervals,
                commands,
                keys,
                replyBytes,
                readFailures
            ) =>
              index.toProjectionResult(
                count,
                durations,
                intervals,
                commands,
                keys,
                replyBytes,
                readFailures
              )
          }

        def poll: IO[Unit] =
          tracking.get.flatMap { index =>
            val targets = index.vehicleIndexesToPoll.toVector.sorted.map {
              case (regionIndex, vehicle) =>
                val key = scopedVehicleKey(vehicle, regionIndex)
                val target = RealtimeProjectionTarget.Vehicle(
                  key.providerId,
                  key.namespaceKind,
                  key.namespace,
                  key.vehicleId
                )
                val (revisionKey, valueKey) =
                  RealtimeProjectionWorker.redisKeys(target, ownerGeneration)
                VehicleProjectionReadTarget(
                  -1,
                  vehicle,
                  regionIndex,
                  key,
                  revisionKey,
                  valueKey
                )
            }
            val chunks =
              targets.grouped(RedisObserverChunkKeys).map(_.toVector).toVector
            Stream
              .emits(chunks)
              .covary[IO]
              .parEvalMapUnordered(RedisObserverParallelism) { chunk =>
                pollCommands.update(_ + 1L) *>
                  pollKeys.update(_ + chunk.size.toLong) *>
                  readVehicleProjectionChunk(redis, chunk).attempt.flatMap {
                    case Left(_)      => pollReadFailures.update(_ + 1L)
                    case Right(reads) =>
                      val replyBytes = reads.foldLeft(0L) {
                        case (total, (_, marker, payload)) =>
                          total + marker.fold(0L)(
                            _.getBytes(StandardCharsets.UTF_8).length.toLong
                          ) + payload.fold(0L)(
                            _.getBytes(StandardCharsets.UTF_8).length.toLong
                          )
                      }
                      pollReplyBytes.update(_ + replyBytes) *>
                        (IO.monotonic, IO.realTimeInstant).tupled.flatMap {
                          (observedAt, sampledWallTime) =>
                            tracking.update { initial =>
                              reads.foldLeft(initial) {
                                case (current, (target, marker, payload)) =>
                                  current.observePair(
                                    target.vehicle,
                                    target.regionIndex,
                                    marker,
                                    payload,
                                    observedAt,
                                    sampledWallTime,
                                    regionalScope = profile.traffic ==
                                      TrafficProfile.FiveRegionMixed
                                  )
                              }
                            }
                        }
                  }
              }
              .compile
              .drain
          }

        def loop: IO[ProjectionResult] =
          for
            now <- IO.monotonic
            done <- phaseFinished.tryGet.map(_.isDefined)
            state <- tracking.get
            expired = now - started >= profile.timeout
            result <-
              if done &&
                (state.allLatestAcceptedVisible(expectedVehicleKeys) ||
                  (state.attempts.size == expectedVehicleAttempts &&
                    state.latestAcceptedByKey.size < expectedVehicleKeys))
              then finish
              else if expired then finish
              else
                for
                  pollStarted <- IO.monotonic
                  _ <- previousPoll
                    .updateAndGet(_.map(previous => pollStarted - previous))
                    .flatMap(value =>
                      value.traverse_(interval =>
                        pollIntervals.update(_ :+ interval.toNanos)
                      )
                    )
                  _ <- previousPoll.set(Some(pollStarted))
                  _ <- poll
                  pollFinished <- IO.monotonic
                  _ <- pollCount.update(_ + 1)
                  _ <- pollDurations.update(
                    _ :+ (pollFinished - pollStarted).toNanos
                  )
                  elapsed = pollFinished - pollStarted
                  _ <-
                    if elapsed < RedisObserverInterval then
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
      invalidPayloadSamples: Long,
      invalidMarkerSamples: Long = 0L,
      invalidRevisionSamples: Long = 0L,
      missingProjectionPairs: Long = 0L,
      observerCommandCount: Long = 0L,
      observerKeysRead: Long = 0L,
      observerReplyBytes: Long = 0L,
      observerReadFailures: Long = 0L
  ): ProjectionResult =
    val accepted = attempts.valuesIterator
      .filter(attempt =>
        attempt.family == RealtimeEventFamily.VehicleObserved &&
          attempt.eventId.nonEmpty
      )
      .toVector
      .sortBy(attempt => (attempt.vehicle, attempt.receivedAt, attempt.index))
    val acceptedByIndex =
      accepted.map(attempt => attempt.index -> attempt).toMap
    val samplesByKey = samples.valuesIterator
      .filter { sample =>
        acceptedByIndex.get(sample.eventIndex).exists { sourceAttempt =>
          sample.key == scopedVehicleKey(
            sourceAttempt.vehicle,
            sourceAttempt.regionIndex
          ) &&
          sample.sourceAt == sourceAttempt.receivedAt &&
          sample.revision > 0L
        }
      }
      .toVector
      .groupBy(_.key)
      .view
      .mapValues(_.sortBy(sample => (sample.sourceAt, sample.eventIndex)))
      .toMap
    val acceptedByKey =
      accepted.groupBy(attempt =>
        scopedVehicleKey(attempt.vehicle, attempt.regionIndex)
      )
    var invalidProjectionTimingSamples = 0L
    val qualified = acceptedByKey.toVector.flatMap { case (key, keyAttempts) =>
      val orderedAttempts =
        keyAttempts.sortBy(attempt => (attempt.receivedAt, attempt.index))
      val orderedSamples = samplesByKey.getOrElse(key, Vector.empty)
      var samplePosition = orderedSamples.size - 1
      val observationsByTime =
        new java.util.TreeMap[FiniteDuration, Vector[VisibilitySample]]()
      orderedAttempts.reverseIterator.flatMap { attempt =>
        while samplePosition >= 0 &&
          sourceOrderOrdering.gteq(
            orderedSamples(samplePosition).sourceAt -> orderedSamples(
              samplePosition
            ).eventIndex,
            attempt.receivedAt -> attempt.index
          )
        do
          val candidate = orderedSamples(samplePosition)
          val sameTime = Option(observationsByTime.get(candidate.observedAt))
            .getOrElse(Vector.empty)
          observationsByTime.put(candidate.observedAt, sameTime :+ candidate)
          samplePosition -= 1

        val threshold = attempt.admittedAt.map(_.max(attempt.scheduledAt))
        val sample = threshold.flatMap { at =>
          Option(observationsByTime.ceilingEntry(at))
            .flatMap(entry =>
              entry.getValue.minByOption(candidate =>
                candidate.sourceAt -> candidate.eventIndex
              )
            )
        }
        if !observationsByTime.isEmpty && sample.isEmpty then
          invalidProjectionTimingSamples += 1L
        sample.map { visible =>
          val admissionLatency =
            (visible.observedAt - attempt.admittedAt.get).toNanos
          val scheduledLatency =
            (visible.observedAt - attempt.scheduledAt).toNanos
          (
            attempt,
            visible,
            admissionLatency,
            scheduledLatency,
            attempt.startedAt.map(startedAt =>
              (visible.observedAt - startedAt).toNanos
            ),
            attempt.brokerAckAt.map(ackAt =>
              (visible.observedAt - ackAt).toNanos
            )
          )
        }
      }
    }
    val orderedQualified = qualified.sortBy(_._1.index)
    val exact = orderedQualified.count { case (attempt, sample, _, _, _, _) =>
      attempt.index == sample.eventIndex
    }
    val invalidAttemptTimingSamples = attempts.valuesIterator.count { attempt =>
      val invalidOrder =
        attempt.checkedAt < attempt.scheduledAt ||
          attempt.admittedAt.exists(_ < attempt.checkedAt) ||
          attempt.startedAt.exists(startedAt =>
            attempt.admittedAt.forall(_ > startedAt)
          ) ||
          attempt.brokerAckAt.exists(ackAt =>
            attempt.startedAt.forall(_ > ackAt)
          )
      val incompleteAccepted = attempt.eventId.nonEmpty &&
        (attempt.admittedAt.isEmpty || attempt.startedAt.isEmpty ||
          attempt.brokerAckAt.isEmpty)
      invalidOrder || incompleteAccepted
    }
    ProjectionResult(
      orderedQualified.size,
      exact,
      orderedQualified.size - exact,
      orderedQualified.map(_._3).sorted,
      orderedQualified.map(_._4).sorted,
      orderedQualified.flatMap(_._5).sorted,
      orderedQualified.flatMap(_._6).sorted,
      orderedQualified.map(_._2.sourceAgeNanos),
      (accepted
        .map(_.index)
        .toSet -- orderedQualified.map(_._1.index).toSet).toVector.sorted,
      pollCount,
      pollDurations,
      pollIntervals,
      invalidPayloadSamples,
      invalidMarkerSamples,
      invalidRevisionSamples,
      invalidProjectionTimingSamples + invalidAttemptTimingSamples,
      missingProjectionPairs,
      observerCommandCount,
      observerKeysRead,
      observerReplyBytes,
      observerReadFailures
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
      expectedVehicleId: String,
      expectedRegionIndex: Int = 0,
      regionalScope: Boolean = false
  ): Either[String, ReadableVehicleState] =
    def string(json: Json, name: String): Either[String, String] =
      json.hcursor.get[String](name).leftMap(_.getMessage)

    def instant(json: Json, name: String): Either[String, Instant] =
      string(json, name).flatMap { value =>
        scala.util
          .Try(Instant.parse(value))
          .toEither
          .leftMap(_ => s"invalid $name")
      }

    for
      json <- parse(payload).leftMap(_.getMessage)
      provider <- string(json, "providerId")
      dataset <- string(json, "datasetId")
      namespaceKind <- string(json, "namespaceKind")
      namespace <- string(json, "namespace")
      vehicle <- string(json, "vehicleId")
      position <- json.hcursor.get[Json]("position").leftMap(_.getMessage)
      longitude <- position.hcursor
        .get[Double]("longitude")
        .leftMap(_.getMessage)
      latitude <- position.hcursor.get[Double]("latitude").leftMap(_.getMessage)
      observedAt <- instant(json, "positionObservedAt")
      sourceAt <- instant(json, "positionReceivedAt")
      revision <- json.hcursor.get[Long]("revision").leftMap(_.getMessage)
      expectedPosition =
        if regionalScope then
          RealtimePublisherFixtures.performanceRegions
            .lift(expectedRegionIndex)
            .map(region => region.longitude -> region.latitude)
            .getOrElse(Double.NaN -> Double.NaN)
        else 21.01 -> 52.25
      _ <- Either.cond(
        provider == RealtimePublisherFixtures.providerId.value &&
          dataset == RealtimePublisherFixtures.datasetId.value &&
          namespaceKind == "dataset" &&
          namespace == RealtimePublisherFixtures.namespace.value &&
          vehicle == expectedVehicleId &&
          math.abs(longitude - expectedPosition._1) < 1e-8 &&
          math.abs(latitude - expectedPosition._2) < 1e-8 &&
          observedAt == sourceAt &&
          revision > 0L,
        (),
        "projection identity, ordering or canonical state did not match"
      )
    yield ReadableVehicleState(sourceAt, revision)

  private def checkFinalProjections(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      attempts: Vector[Attempt],
      ownerGeneration: Long
  ): IO[FinalProjectionCheck] =
    val latest = attempts
      .filter(attempt =>
        attempt.family == RealtimeEventFamily.VehicleObserved &&
          attempt.eventId.nonEmpty
      )
      .groupBy(attempt => attempt.regionIndex -> attempt.vehicle)
      .view
      .mapValues(_.maxBy(_.index))
      .toMap
    val targets = (for
      regionIndex <- 0 until profile.regionCount
      vehicle <- 0 until profile.vehicles
    yield
      val reportIndex = regionIndex * profile.vehicles + vehicle
      val key = scopedVehicleKey(vehicle, regionIndex)
      val target = RealtimeProjectionTarget.Vehicle(
        key.providerId,
        key.namespaceKind,
        key.namespace,
        key.vehicleId
      )
      val (revisionKey, valueKey) =
        RealtimeProjectionWorker.redisKeys(target, ownerGeneration)
      VehicleProjectionReadTarget(
        reportIndex,
        vehicle,
        regionIndex,
        key,
        revisionKey,
        valueKey
      )
    ).toVector
    Stream
      .emits(targets.grouped(RedisObserverChunkKeys).map(_.toVector).toVector)
      .covary[IO]
      .parEvalMapUnordered(RedisObserverParallelism) { chunk =>
        readVehicleProjectionChunk(redis, chunk).attempt.map {
          case Left(_) =>
            chunk.map(target => target.reportIndex -> "invalid") ->
              chunk.size.toLong
          case Right(reads) =>
            val statuses = reads.map { case (target, marker, payload) =>
              latest.get(target.regionIndex -> target.vehicle) match
                case None           => target.reportIndex -> "missing"
                case Some(expected) =>
                  (marker, payload) match
                    case (None, None) => target.reportIndex -> "missing"
                    case (Some(markerValue), Some(payloadValue)) =>
                      decodeReadableVehicle(
                        payloadValue,
                        target.key.vehicleId,
                        target.regionIndex,
                        regionalScope =
                          profile.traffic == TrafficProfile.FiveRegionMixed
                      ) match
                        case Right(state)
                            if state.sourceAt == expected.receivedAt &&
                              markerValue == f"${state.revision}%019d" =>
                          target.reportIndex -> "valid"
                        case Right(_) | Left(_) =>
                          target.reportIndex -> "invalid"
                    case _ => target.reportIndex -> "invalid"
            }
            statuses -> 0L
        }
      }
      .compile
      .toVector
      .map { checks =>
        val statuses = checks.flatMap(_._1)
        FinalProjectionCheck(
          statuses.count(_._2 == "valid"),
          statuses.collect { case (vehicle, "missing") => vehicle },
          statuses.collect { case (vehicle, "invalid") => vehicle },
          checks.map(_._2).sum
        )
      }

  private def checkFinalTypedProjections(
      database: Database,
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      ownerGeneration: Long
  ): IO[FinalTypedProjectionCheck] =
    val pageSize = 256

    def cursorAfter(
        work: RealtimeProjectionWork
    ): Either[IllegalStateException, RealtimeTypedProjectionCursor] =
      work.target match
        case RealtimeProjectionTarget.Typed(
              providerId,
              datasetId,
              feedId,
              feedScopeId,
              capability,
              entityKey
            ) =>
          Right(
            RealtimeTypedProjectionCursor(
              providerId,
              datasetId,
              feedId,
              feedScopeId,
              capability,
              entityKey
            )
          )
        case _ =>
          Left(
            new IllegalStateException(
              "typed projection repair page returned a non-typed target"
            )
          )

    def inspectPage(
        works: Vector[RealtimeProjectionWork]
    ): IO[(Int, Int, Int, Long)] =
      val chunks =
        works.grouped(RedisObserverChunkKeys).map(_.toVector).toVector
      Stream
        .emits(chunks)
        .covary[IO]
        .parEvalMapUnordered(RedisObserverParallelism) { chunk =>
          val keyPairs = chunk.map { work =>
            RealtimeProjectionWorker
              .redisKeys(work.target, ownerGeneration)
          }
          val keys = keyPairs.flatMap(pair => List(pair._1, pair._2))
          val uniqueKeys = keys.toSet
          if uniqueKeys.size != keys.size then IO.pure((0, 0, chunk.size, 1L))
          else
            redis.mGet(uniqueKeys).attempt.map {
              case Left(_) =>
                (0, 0, chunk.size, 1L)
              case Right(values)
                  if values.keysIterator
                    .exists(key => !uniqueKeys.contains(key)) =>
                (0, 0, chunk.size, 1L)
              case Right(values) =>
                val statuses = chunk.indices.map { index =>
                  val work = chunk(index)
                  val (markerKey, payloadKey) = keyPairs(index)
                  val marker = values.get(markerKey)
                  val payload = values.get(payloadKey)
                  val expectedPayload =
                    work.payload.filter(_ => work.payloadTtlMillis > 0L)
                  val expectedMarker = f"${work.revision}%019d"
                  (marker, payload, expectedPayload) match
                    case (Some(actualMarker), actualPayload, Some(expected))
                        if actualMarker == expectedMarker &&
                          actualPayload.contains(expected) =>
                      "valid"
                    case (Some(actualMarker), None, None)
                        if actualMarker == expectedMarker =>
                      "valid"
                    case (None, None, _) => "missing"
                    case _               => "invalid"
                }
                (
                  statuses.count(_ == "valid"),
                  statuses.count(_ == "missing"),
                  statuses.count(_ == "invalid"),
                  0L
                )
            }
        }
        .compile
        .fold((0, 0, 0, 0L)) {
          case ((valid, missing, invalid, failures), next) =>
            (
              valid + next._1,
              missing + next._2,
              invalid + next._3,
              failures + next._4
            )
        }

    def readPages(
        after: Option[RealtimeTypedProjectionCursor],
        accumulated: (Int, Int, Int, Int, Long)
    ): IO[(Int, Int, Int, Int, Long)] =
      database.realtime
        .readRealtimeTypedProjectionRepairPage(after, pageSize)
        .flatMap { page =>
          inspectPage(page).flatMap { pageCounts =>
            val nextCounts = (
              accumulated._1 + pageCounts._1,
              accumulated._2 + pageCounts._2,
              accumulated._3 + pageCounts._3,
              accumulated._4 + page.size,
              accumulated._5 + pageCounts._4
            )
            if page.size < pageSize then IO.pure(nextCounts)
            else
              page.lastOption match
                case None =>
                  IO.raiseError(
                    new IllegalStateException(
                      "full typed projection repair page was empty"
                    )
                  )
                case Some(last) =>
                  cursorAfter(last) match
                    case Left(error)   => IO.raiseError(error)
                    case Right(cursor) => readPages(Some(cursor), nextCounts)
          }
        }

    readPages(None, (0, 0, 0, 0, 0L)).flatMap {
      case (valid, missing, invalid, expected, readFailures) =>
        database.realtime.realtimeProjectionBacklog.map { backlog =>
          FinalTypedProjectionCheck(
            expected,
            valid,
            missing,
            invalid,
            backlog.pendingKeys,
            readFailures
          )
        }
    }

  private def authoritativeOffsetCheck(bootstrap: String): IO[OffsetCheck] =
    IO.blocking {
      val properties = new Properties()
      properties.put("bootstrap.servers", bootstrap)
      val consumerGroup = "toolycity-realtime-consumer-v1"
      Using.resource(AdminClient.create(properties)) { admin =>
        val group = admin
          .describeConsumerGroups(
            java.util.Collections.singleton(consumerGroup)
          )
          .describedGroups()
          .get(consumerGroup)
          .get(10L, TimeUnit.SECONDS)
        val assigned = group
          .members()
          .asScala
          .toVector
          .flatMap(_.assignment().topicPartitions().asScala)
          .toSet
        val expected = KafkaTopicLifecycle.specs
          .filter(spec => RealtimeEventConsumer.Topics.contains(spec.name))
          .flatMap(spec =>
            (0 until spec.partitions)
              .map(partition => new TopicPartition(spec.name, partition))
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
        val offsetMismatches = assigned.toVector
          .sortBy(partition => (partition.topic(), partition.partition()))
          .flatMap { partition =>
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
            "unexpected_assignment=" + partition.topic() + "-" + partition
              .partition()
          )
        val endLag = assigned.iterator.map { partition =>
          val beginning = beginnings.get(partition).offset()
          val ending = endings.get(partition).offset()
          val next =
            Option(committed.get(partition)).fold(beginning)(_.offset())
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
                if !receipts
                  .get(eventId)
                  .exists(receipt =>
                    receipt._1 == topic && receipt._2 == partition &&
                      receipt._3 == offset
                  ) =>
              eventId
          } ++ receipts.keysIterator.filterNot(expected.contains).toVector
          ReceiptCheck(
            expected.count { case (eventId, (topic, partition, offset)) =>
              receipts
                .get(eventId)
                .exists(receipt =>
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

  private def familyRegionCounts(
      connection: java.sql.Connection,
      sql: String
  ): Vector[(String, Option[String], Long)] =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      val rows = statement.executeQuery()
      try
        val values = Vector.newBuilder[(String, Option[String], Long)]
        while rows.next() do
          values += ((
            rows.getString(1),
            Option(rows.getString(2)),
            rows.getLong(3)
          ))
        values.result()
      finally rows.close()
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

  private def withPeriodicStorageEvidenceRefresh[A](
      postgres: IntegrationServices.Postgres,
      kafka: KafkaContainer,
      database: Database,
      logger: org.typelevel.log4cats.Logger[IO]
  )(work: IO[A]): IO[A] =
    def refreshEvidence: IO[Unit] =
      for
        coveredGrowthWatermark <- database.transaction { connection =>
          scalar(
            connection,
            "SELECT committed_growth_watermark FROM toolycity.storage_budget_state WHERE singleton"
          )
        }
        postgresBytes <- allocatedBytes(
          postgres.container,
          "/var/lib/postgresql"
        )
        kafkaBytes <- kafkaAllocatedBytes(kafka)
        availableBytes <- hostAvailableBytes
        _ <- IntegrationServices.refreshStorageEvidence(
          postgres.storageMeasurementPath,
          postgresBytes + kafkaBytes,
          postgresBytes,
          coveredGrowthWatermark = coveredGrowthWatermark,
          availableBytes = availableBytes
        )
      yield ()

    def refreshLoop: IO[Unit] =
      IO.sleep(StorageEvidenceRefreshInterval) *>
        refreshEvidence.handleErrorWith(error =>
          logger.warn(error)(
            "Periodic storage evidence refresh failed; retrying next interval"
          )
        ) *>
        IO.defer(refreshLoop)

    Resource
      .make(refreshEvidence *> refreshLoop.start)(_.cancel)
      .use(_ => work)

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
      val limits = containers
        .map { case (name, container) =>
          val hostConfig = client
            .inspectContainerCmd(container.getContainerId)
            .exec()
            .getHostConfig
          val memory = Option(hostConfig).fold(0L)(_.getMemory)
          val cpuQuota = Option(hostConfig).fold(0L)(_.getCpuQuota)
          val cpuPeriod = Option(hostConfig).fold(0L)(_.getCpuPeriod)
          s"$name(memory_bytes=$memory,cpu_quota=$cpuQuota,cpu_period=$cpuPeriod)"
        }
        .mkString(" ")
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

  private[realtime] def percentile(
      values: Vector[Long],
      quantile: Double
  ): Long =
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
    val buckets = rendered.linesIterator
      .flatMap { line =>
        if !line.startsWith(prefix) then None
        else
          val stageStart = prefix.length
          val stageEnd = line.indexOf('\"', stageStart)
          val boundMarker = ",le=\""
          val boundStart =
            line.indexOf(boundMarker, stageEnd) + boundMarker.length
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
      }
      .toVector
      .groupMap(_._1)(_._2)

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
    val acceptedByFamily = result.measured
      .filter(_.eventId.nonEmpty)
      .groupMapReduce(attempt => metricFamilyLabel(attempt.family))(_ => 1)(
        _ + _
      )
      .toVector
      .sortBy(_._1)
      .map { case (family, count) => s"$family=$count" }
      .mkString(",")
    val failureKinds = result.measured
      .flatMap(_.failure)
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
          line.startsWith("toolycity_realtime_consumer_vehicle_batch") ||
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
      (result.measuredPhase.completedAt - result.measuredPhase.startedAt).toNanos.toDouble / 1e9
    val scheduledRate = result.profile.measuredEvents.toDouble /
      math.max(scheduledWindowSeconds, 0.001)
    val acknowledgedRate = accepted.toDouble /
      math.max(completionWindowSeconds, 0.001)
    val admitted = result.measured.count(_.admittedAt.nonEmpty)
    val started = result.measured.count(_.startedAt.nonEmpty)
    val schedulerJitter = result.measured.map(attempt =>
      (attempt.checkedAt - attempt.scheduledAt).toNanos
    )
    val queueWait = result.measured.flatMap(attempt =>
      attempt.admittedAt.zip(attempt.startedAt).map {
        case (admittedAt, startedAt) =>
          (startedAt - admittedAt).toNanos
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
    val publicHttpLoadSummary = result.publicHttpLoad.fold(
      "public_http_load=not_run"
    ) { load =>
      val clientsByRegion = load.initialClientsByRegion.toVector
        .sortBy(_._1)
        .map { case (region, count) => s"$region=$count" }
        .mkString(",")
      val framesByRegion = load.sseFramesByRegion.toVector
        .sortBy(_._1)
        .map { case (region, count) => s"$region=$count" }
        .mkString(",")
      val restByRegion = load.restRequestsByRegion.toVector
        .sortBy(_._1)
        .map { case (region, count) => s"$region=$count" }
        .mkString(",")
      s"public_http_load endpoint=vehicles initial_sse_clients=${load.initialSseClients} peak_sse_clients=${load.peakActiveSseClients} connections=${load.sseConnections} reconnects=${load.sseReconnects} frames=${load.sseFrames} snapshots=${load.sseSnapshots} deltas=${load.sseDeltas} resyncs=${load.sseResyncs} frame_bytes=${load.sseBytes} invalid_frames=${load.invalidSseFrames} stale_over_5s=${load.staleSseFrames} slow_reader_clients=${load.slowReaderClients} initial_clients_by_region=$clientsByRegion frames_by_region=$framesByRegion rest_offered=${load.restOffered} rest_issued=${load.restIssued} rest_completed=${load.restCompleted} rest_capacity_skips=${load.restSkippedForCapacity} rest_failed=${load.restFailed} rest_body_bytes=${load.restBytes} rest_requests_by_region=$restByRegion rest_rate_per_second=${load.restRatePerSecond} rest_start_lateness_max_ms=${load.restMaxStartLatenessMillis} rest_p95_ms=${load.restP95Millis} rest_max_ms=${load.restMaximumMillis} rest_statuses=${load.restStatuses.toVector.sortBy(_._1).mkString(",")} passed=${load.passed}"
    }
    Vector(
      s"TC-008 Review 06 realtime performance profile: ${result.profile.name}",
      s"status=${if passed then "PASS" else "MISS"}",
      s"environment java=${System.getProperty("java.runtime.version")} scala=${scala.util.Properties.versionNumberString} processors=${Runtime.getRuntime.availableProcessors()} docker_memory_bytes=${result.dockerMemoryBytes} docker_processors=${result.dockerProcessors} jvm_max_heap_bytes=${Runtime.getRuntime.maxMemory()} jvm_effective_heap_gc_flags=$effectiveJvmFlags gc_collectors=$collectors peak_heap_bytes=${result.peakHeapBytes} gc_collection_ms_delta=$gcMillis",
      "docker_container_limits " + result.dockerContainerLimits,
      s"containers postgres=${ContainerImages.image("POSTGIS_IMAGE")} kafka=${ContainerImages.image("KAFKA_IMAGE")} redis=${ContainerImages.image("REDIS_IMAGE")}",
      s"profile warmup_offered=${result.profile.warmupEvents} warmup_accepted=${result.warmupAccepted} warmup_failed_or_missed=${result.warmupFailed} warmup_elapsed_seconds=${result.warmupElapsed.toNanos / 1e9}",
      s"measured_offered=${result.profile.measuredEvents} target_rate_per_second=${1.second.toNanos.toDouble / result.profile.interval.toNanos} schedule_rate_per_second=$scheduledRate acknowledged_rate_per_second=$acknowledgedRate acknowledged_rate_tolerance_percent=${AcceptedRateTolerance * 100.0} scheduled_window_seconds=$scheduledWindowSeconds publisher_completion_window_seconds=$completionWindowSeconds admitted=$admitted started=$started accepted=$accepted publish_failures=$failures offer_failure_kinds=$failureKinds",
      publicHttpLoadSummary,
      s"measured_accepted_by_family=$acceptedByFamily region_count=${result.profile.regionCount}",
      summary("offer_scheduler_jitter", schedulerJitter),
      summary("offer_queue_wait", queueWait),
      s"offer_bounds workers=$PublisherWorkers queue_capacity=$OfferQueueCapacity queue_descriptor_bytes_upper_bound=${OfferQueueCapacity * OfferDescriptorUpperBoundBytes} active_payload_bytes_upper_bound=${PublisherWorkers.toLong * RealtimeEventV1.MaxSerializedMessageBytes} peak_queue=${result.measuredPhase.peakQueueCount} peak_in_flight=${result.measuredPhase.peakInFlight}",
      s"durable_vehicle_observations=${result.durableCounts._1} receipts=${result.durableCounts._2} logical_identities=${result.durableCounts._3} typed_current_entities=${result.durableCounts._4} typed_entities_by_region=${result.typedEntitiesByRegion.map { case (region, count) => s"$region=$count" }.mkString(",")} projected_measured_vehicle_events=${result.projection.visible} exact_visible=${result.projection.exactVisible} legitimately_superseded=${result.projection.superseded} unresolved_accepted=${result.projection.unresolvedEventIndexes.size} final_latest_keys=${result.finalProjection.validLatestKeys} final_latest_missing=${result.finalProjection.missingVehicleIds.size} final_latest_invalid=${result.finalProjection.invalidVehicleIds.size}",
      s"durable_counts_by_family_region receipts=${renderFamilyRegionCounts(result.durableReceiptsByFamilyRegion)} identities=${renderFamilyRegionCounts(result.durableIdentitiesByFamilyRegion)} typed_entities=${renderFamilyRegionCounts(result.typedEntitiesByFamilyRegion)}",
      s"final_typed_projection expected_targets=${result.finalTypedProjection.expectedTargets} visible=${result.finalTypedProjection.validTargets} missing=${result.finalTypedProjection.missingTargets} invalid=${result.finalTypedProjection.invalidTargets} unresolved_intents=${result.finalTypedProjection.unresolvedIntents} redis_read_failures=${result.finalTypedProjection.readFailures} visibility_latency=NOT_MEASURED",
      summary("producer_ack_latency", ackLatencies),
      "readability_timing=first Redis GET completion observing a canonical exact-or-newer state; sampled latency is an upper bound on server visibility",
      summary(
        "admission_to_first_qualified_readable_state",
        result.projection.latencyNanos
      ),
      summary(
        "publisher_start_to_first_qualified_readable_state",
        result.projection.publisherStartLatencyNanos
      ),
      summary(
        "scheduled_to_first_qualified_readable_state",
        result.projection.scheduledLatencyNanos
      ),
      summary(
        "broker_ack_to_first_qualified_readable_state",
        result.projection.ackToReadableNanos
      ),
      s"redis_observer poll_interval_target_ms=${RedisObserverInterval.toMillis} polls=${result.projection.observerPollCount} mget_commands=${result.projection.observerCommandCount} target_keys_read=${result.projection.observerKeysRead} reply_bytes=${result.projection.observerReplyBytes} read_failures=${result.projection.observerReadFailures} missing_pairs=${result.projection.missingProjectionPairs} invalid_payload_samples=${result.projection.invalidPayloadSamples} marker_mismatch_samples=${result.projection.invalidMarkerSamples} invalid_revision_samples=${result.projection.invalidRevisionSamples} invalid_timing_samples=${result.projection.invalidTimingSamples} chunk_target_limit=$RedisObserverChunkKeys parallel_chunks=$RedisObserverParallelism",
      summary(
        "redis_observer_poll_duration",
        result.projection.observerPollNanos
      ),
      summary(
        "redis_observer_actual_start_interval",
        result.projection.observerIntervalNanos
      ),
      "stage_histogram_quantiles=approximate cumulative-bucket upper bounds",
      stageSummaries.mkString("\n"),
      sourceAge,
      s"consumer_lag_records_start=${samples.headOption.getOrElse(-1L)} peak=${samples.maxOption.getOrElse(-1L)} sampled_end=${samples.lastOption.getOrElse(-1L)} sampled_end_is_advisory=true samples=${samples.size}",
      result.projectionDrainCheck.fold("projection_drain=INCOMPLETE") { drain =>
        val pending = drain.pendingSamples
        s"projection_drain elapsed_ms=${drain.elapsed.toMillis} sample_interval_ms=50 samples=${pending.size} pending_start=${pending.headOption.getOrElse(-1L)} pending_peak=${pending.maxOption.getOrElse(-1L)} pending_final=${pending.lastOption.getOrElse(-1L)} pending_samples=${pending.mkString(",")}"
      },
      s"authoritative_kafka_offsets assigned_partitions=${result.offsetCheck.assignedPartitions} checked_partitions=${result.offsetCheck.checkedPartitions} direct_end_lag=${result.offsetCheck.endLag} commit_mismatches=${result.offsetCheck.commitMismatches.size}",
      s"receipt_ack_correlation matched=${result.receiptCheck.matchedAcknowledgements} unexpected_duplicate_or_conflict=${result.receiptCheck.unexpectedDuplicateOutcomes} mismatch_or_unexpected_event_ids=${result.receiptCheck.mismatchedEventIds.size} consumer_healthy=${result.consumerHealthy} projection_worker_healthy=${result.workerHealthy} lifecycle_worker_healthy=${result.lifecycleWorkerHealthy} retention_worker_healthy=${result.retentionWorkerHealthy}",
      result.mixedLifecycleRetentionCheck.fold(
        "mixed_lifecycle_retention=not_run"
      ) { mixed =>
        s"mixed_lifecycle_retention passed=${mixed.passed} due_finalized=${mixed.check.dueSummaryCount}/${mixed.fixture.dueLifecycleCount} due_lifecycle_remaining=${mixed.check.dueLifecycleRemaining} region_lifecycle_start=${mixed.fixture.regionDueLifecycleCountsAtStart.mkString(",")} region_lifecycle_remaining=${mixed.check.regionDueLifecycleRemaining.mkString(",")} due_detail_rows_deleted=${mixed.fixture.dueDetailRows - mixed.check.dueDetailRowsRemaining}/${mixed.fixture.dueDetailRows} due_detail_rows_remaining=${mixed.check.dueDetailRowsRemaining} region_detail_start=${mixed.fixture.regionDueDetailRowsAtStart.mkString(",")} region_detail_remaining=${mixed.check.regionDueDetailsRemaining.mkString(",")} due_detail_deleted_during_traffic=${mixed.check.dueDetailsDeletedDuringTraffic} region_details_deleted_during_traffic=${mixed.fixture.regionDueDetailsDeletedDuringTraffic.mkString(",")} unmatched_deleted_during_traffic=${mixed.check.unmatchedDeletedDuringTraffic}/${mixed.fixture.unmatchedObservationCount} region_unmatched_start=${mixed.fixture.regionUnmatchedObservationCountsAtStart.mkString(",")} region_unmatched_deleted_during_traffic=${mixed.fixture.regionUnmatchedDeletedDuringTraffic.mkString(",")} region_unmatched_remaining=${mixed.check.regionUnmatchedObservationsRemaining.mkString(",")} finalized_during_traffic=${mixed.check.dueLifecyclesFinalizedDuringTraffic} region_finalized_start=${mixed.fixture.regionDueFinalizedCountsAtStart.mkString(",")} region_finalized_during_traffic=${mixed.fixture.regionDueLifecyclesFinalizedDuringTraffic.mkString(",")} region_finalized_summaries_final=${mixed.check.regionDueSummaryCounts.mkString(",")} window_started_ms=${result.measuredPhase.startedAt.toMillis} window_ended_ms=${result.measuredPhase.completedAt.toMillis} progress_observed_ms_after_start=${(mixed.fixture.progressObservedAt - result.measuredPhase.startedAt).toMillis} progress_observed_ms_before_end=${(result.measuredPhase.completedAt - mixed.fixture.progressObservedAt).toMillis} progress_overlapped_publisher=${mixed.fixture.progressOverlappedPublisher} retention_worker_poll_ms=1000 retention_worker_batch_rows=4 lifecycle_worker_poll_ms=1000 lifecycle_worker_batch_rows=4 retention_rows_remaining=${mixed.check.retentionLifecycleRemaining} retention_summaries_remaining=${mixed.check.retentionSummaryRemaining} protected_current=${mixed.check.protectedCurrentTripDetails}/${mixed.check.protectedCurrentLifecycleCount} protected_grace=${mixed.check.protectedGraceCount} active_schedule_versions=${mixed.check.activeScheduleVersionCount} protected_overnight=${mixed.check.protectedOvernightCount} replay_fence=${mixed.check.protectedReplayCount} replay_summary=${mixed.check.protectedReplaySummaryCount}"
          .prependedAll(
            "retention_candidate_explain_analyze_buffers=" +
              mixed.fixture.retentionCandidatePlan.mkString(" | ") +
              "\n"
          )
      },
      result.mixedLifecycleRetentionCheck.fold(
        "mixed_lifecycle_unmatched_window=not_run"
      ) { mixed =>
        s"mixed_lifecycle_unmatched_window start_by_region=${mixed.fixture.regionUnmatchedObservationCountsAtStart.mkString(",")} deleted_by_region=${mixed.fixture.regionUnmatchedDeletedDuringTraffic.mkString(",")} remaining_by_region=${mixed.check.regionUnmatchedObservationsRemaining.mkString(",")}"
      },
      s"postgres_database_bytes_before=${result.databaseBytesBefore} after=${result.databaseBytesAfter} delta=${result.databaseBytesAfter - result.databaseBytesBefore}",
      s"postgres_volume_bytes_before=${result.postgresVolumeBytesBefore} after=${result.postgresVolumeBytesAfter} kafka_volume_bytes_before=${result.kafkaVolumeBytesBefore} after=${result.kafkaVolumeBytesAfter}",
      s"redis_used_memory_bytes=${result.redisUsedMemoryBytes} redis_keys=${result.redisKeys} host_available_bytes_before=${result.availableBytesBefore} after=${result.availableBytesAfter}",
      s"bounded_settings max_message_bytes=${RealtimeEventV1.MaxSerializedMessageBytes} producer_buffer_bytes=4194304 producer_batch_bytes=16384 producer_linger_ms=5 publisher_max_in_flight=$PublisherWorkers consumer_partitions=$targetPartitions consumer_max_commit_batch=128 consumer_offset_commit_interval_ms=500 consumer_max_poll_records=32 consumer_prefetch_batches=2 consumer_fetch_max_bytes=6291456 consumer_max_partition_fetch_bytes=2097152 database_max_pool_size=$DatabasePoolSize",
      "metrics:",
      s"benchmark_jvm_cpu_ms=${result.benchmarkJvmCpuMillis}",
      s"database_wait_samples_count=${result.databaseWaitSamples.size}",
      result.databaseWaitSamples.mkString("\n"),
      result.databaseStatementSummary,
      metricLines,
      "scale_profile=available_only_when_explicitly_selected_and_space_check_passes"
    ).mkString("\n")

  private def writeRawSamples(result: Result): IO[Option[String]] =
    Option(System.getenv("TOOLYCITY_PROFILE_RAW_OUTPUT"))
      .filter(_.nonEmpty)
      .traverse { rawPath =>
        val queueWait = result.measured.flatMap { attempt =>
          attempt.admittedAt.zip(attempt.startedAt).map {
            case (admittedAt, startedAt) =>
              (startedAt - admittedAt).toNanos
          }
        }
        val schedulerJitter = result.measured
          .map(attempt => (attempt.checkedAt - attempt.scheduledAt).toNanos)
        val producerAcknowledgements = result.measured
          .filter(_.eventId.nonEmpty)
          .flatMap(_.acknowledgeNanos)
        val metrics = Vector(
          "admission_to_first_qualified_readable_state" -> result.projection.latencyNanos,
          "publisher_start_to_first_qualified_readable_state" -> result.projection.publisherStartLatencyNanos,
          "scheduled_to_first_qualified_readable_state" -> result.projection.scheduledLatencyNanos,
          "broker_ack_to_first_qualified_readable_state" -> result.projection.ackToReadableNanos,
          "producer_ack_latency" -> producerAcknowledgements,
          "offer_scheduler_jitter" -> schedulerJitter,
          "offer_queue_wait" -> queueWait,
          "redis_observer_poll_duration" -> result.projection.observerPollNanos,
          "redis_observer_actual_start_interval" -> result.projection.observerIntervalNanos,
          "synthetic_source_age_at_projection" -> result.projection.sourceAgeNanos
        )
        val rows = metrics.flatMap { case (metric, values) =>
          values.zipWithIndex.map { case (value, index) =>
            s"$metric,$index,$value"
          }
        }
        val content =
          (Vector("metric,sample_index,value_ns") ++ rows).mkString("\n") + "\n"
        IO.blocking {
          val path = Paths.get(rawPath)
          Files.write(
            path,
            content.getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE_NEW,
            StandardOpenOption.WRITE
          )
          path.toString
        }
      }
