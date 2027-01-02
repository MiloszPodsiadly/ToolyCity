package toolycity

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import org.http4s.HttpRoutes
import org.http4s.dsl.io.*
import org.typelevel.log4cats.Logger
import java.time.Instant
import java.util.Locale
import java.util.concurrent.atomic.{
  AtomicInteger,
  AtomicLong,
  AtomicReference,
  DoubleAdder,
  LongAdder
}
import scala.concurrent.duration.*
import toolycity.persistence.*
import toolycity.provider.krakow.*
import toolycity.provider.warsaw.WarsawGpsFeed
import toolycity.realtime.*

final class RuntimeMetrics private (
    state: Ref[IO, RuntimeMetrics.State],
    logger: Logger[IO],
    snapshot: ProbeSnapshot
) extends PersistenceTelemetry
    with StorageAdmissionTelemetry
    with ScheduleImportTelemetry:
  import RuntimeMetrics.*

  private val transactionCounts = outcomeCounters()
  private val transactionDuration = new DurationCounter
  private val poolActive = new AtomicInteger(0)
  private val poolIdle = new AtomicInteger(0)
  private val poolPending = new AtomicInteger(0)
  private val poolMaximum = new AtomicInteger(0)
  private val lockActive = new AtomicInteger(0)
  private val lockMaximum = new AtomicInteger(0)

  private val retentionCounts = outcomeCounters()
  private val retentionDuration = new DurationCounter
  private val retentionDeletedRows = new LongAdder
  private val retentionWorkerCycles = new LongAdder
  private val retentionWorkerWorkRemains = new AtomicInteger(-1)
  private val retentionWorkerStorageBlocked = new AtomicInteger(-1)
  private val receiptCleanupCycles = new LongAdder
  private val receiptCleanupDeletedRows = new LongAdder
  private val receiptCleanupWorkRemains = new AtomicInteger(-1)
  private val receiptCleanupOldestDueAgeSeconds = new AtomicLong(-1L)
  private val tripLifecycleVehicleStateReferencesExpired = new LongAdder
  private val tripLifecycleRetentionDetailsDeleted = new LongAdder
  private val tripLifecycleRetentionSummariesDeleted = new LongAdder
  private val tripLifecycleRetentionMarkersDeleted = new LongAdder
  private val tripLifecycleRetentionOldestDueAgeSeconds = new AtomicLong(-1L)

  private val importCounts = outcomeCounters()
  private val importDuration = new DurationCounter
  private val importPhases = phaseCounters()
  private val importBatches = new LongAdder

  private val realtimeProjectionCounts = Map.from(
    List(
      "projected",
      "reconciled",
      "unchanged",
      "superseded",
      "deferred",
      "failed"
    ).map(outcome => outcome -> new LongAdder)
  )
  private val realtimeProjectionPendingKeys = new AtomicLong(0L)
  private val realtimeProjectionOldestAgeNanos = new AtomicLong(-1L)
  private val realtimeProjectionPendingKeysHighWater = new AtomicLong(0L)
  private val realtimeProjectionOldestAgeHighWaterNanos = new AtomicLong(0L)
  private val realtimeProjectionWritesInFlight = new AtomicInteger(0)
  private val realtimeProjectionWritesHighWater = new AtomicInteger(0)
  private val realtimeProjectionReconciliationPages = new LongAdder
  private val realtimeProjectionReconciliationItems = new LongAdder
  private val realtimeEvents = Map.from(
    for
      family <- RealtimeFamilies
      outcome <- RealtimeEventOutcomes
    yield (family -> outcome) -> new LongAdder
  )
  private val realtimeStageDurations = Map.from(
    RealtimeStageNames.map(_ -> new FixedHistogram)
  )
  private val realtimeVehicleBatches = new LongAdder
  private val realtimeVehicleBatchEvents = new LongAdder
  private val realtimeVehicleBatchFallbacks = new LongAdder
  private val realtimeVehicleBatchFallbackEvents = new LongAdder
  private val realtimeVehicleBatchSizes = Map.from(
    (1 to RealtimeRepository.VehicleEventBatchLimit).map(size =>
      size -> new LongAdder
    )
  )
  private val realtimeKafkaConsumerLagRecords = new AtomicLong(-1L)
  private val realtimeKafkaAssignedPartitions = new AtomicInteger(0)
  private val realtimeKafkaOffsetGap = new AtomicInteger(0)
  private val realtimeKafkaOffsetGaps = new LongAdder
  private val realtimeKafkaPartitionEvents = Map.from(
    RuntimeMetrics.RealtimeConsumerPartitions.map(partition =>
      partition -> new LongAdder
    )
  )
  private val realtimeKafkaPartitionLagRecords = Map.from(
    RuntimeMetrics.RealtimeConsumerPartitions.map(partition =>
      partition -> new AtomicLong(-1L)
    )
  )
  private val realtimeWorkerEvents = Map.from(
    for
      worker <- RuntimeMetrics.RealtimeWorkerNames
      event <- RuntimeMetrics.RealtimeWorkerEvents
    yield (worker -> event) -> new LongAdder
  )
  private val tripLifecycleCycles = new LongAdder
  private val tripLifecycleMarkedStale = new LongAdder
  private val tripLifecycleExpired = new LongAdder
  private val tripLifecycleFinalized = new LongAdder
  private val tripLifecycleWorkRemains = new AtomicInteger(0)
  private val tripLifecycleOldestDueAgeSeconds = new AtomicLong(-1L)
  private val apiRequests = Map.from(
    for
      endpoint <- RuntimeMetrics.ApiEndpoints
      status <- RuntimeMetrics.ApiStatusClasses
    yield (endpoint -> status) -> new LongAdder
  )
  private val apiRequestDurations = Map.from(
    RuntimeMetrics.ApiEndpoints.map(_ -> new FixedHistogram)
  )
  private val apiResponseFirstChunkDurations = Map.from(
    RuntimeMetrics.ApiEndpoints.map(_ -> new FixedHistogram)
  )
  private val apiResponseBodyLifetimes = Map.from(
    RuntimeMetrics.ApiEndpoints.map(_ -> new FixedHistogram)
  )
  private val apiResponseBodyBytes = Map.from(
    RuntimeMetrics.ApiEndpoints.map(_ -> new LongAdder)
  )
  private val apiStreamEvents = Map.from(
    RuntimeMetrics.ApiStreamEvents.map(_ -> new LongAdder)
  )
  private val apiStreamEventBytes = new LongAdder
  private val apiStreamFirstFrameDuration = new FixedHistogram
  private val apiStreamsAccepted = new LongAdder
  private val apiStreamsRejected = new LongAdder
  private val apiStreamsClosed = new LongAdder
  private val apiStreamsActive = new AtomicInteger(0)
  private val apiStreamsHighWater = new AtomicInteger(0)
  private val apiViewRefreshes = Map.from(
    List("complete", "partial", "unavailable").map(_ -> new LongAdder)
  )
  private val apiViewRefreshDuration = new FixedHistogram
  private val apiViewAvailableRegions = new AtomicInteger(0)
  private val apiViewUnavailableRegions = new AtomicInteger(0)
  private val apiViewRows = new AtomicInteger(0)
  private val apiViewRegionOutcomes = Map.from(
    for
      region <- RuntimeMetrics.ApiViewRegions
      outcome <- RuntimeMetrics.ApiViewRegionOutcomes
    yield (region -> outcome) -> new LongAdder
  )
  private val apiViewRegionRefreshDuration = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new FixedHistogram)
  )
  private val apiViewRegionRows = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new AtomicInteger(0))
  )
  private val apiViewRegionEstimatedBytes = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new AtomicLong(0L))
  )
  private val apiViewRegionValidationAgeNanos = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new AtomicLong(-1L))
  )
  private val apiViewRegionGenerationChanges = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new LongAdder)
  )
  private val apiViewRegionGenerationReuses = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new LongAdder)
  )
  private val apiViewRegionPreparedRows = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new LongAdder)
  )
  private val apiViewRegionReusedRows = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new LongAdder)
  )
  private val apiViewRegionRemovedRows = Map.from(
    RuntimeMetrics.ApiViewRegions.map(_ -> new LongAdder)
  )
  private val apiViewEstimatedBytesHighWater = new AtomicLong(0L)
  private val apiCatalogRefreshes = Map.from(
    RuntimeMetrics.ApiCatalogRefreshOutcomes.map(_ -> new LongAdder)
  )
  private val apiCatalogRefreshDuration = new FixedHistogram
  private val apiCatalogExpectedScopes = new AtomicInteger(0)
  private val apiCatalogAvailableScopes = new AtomicInteger(0)
  private val apiCatalogQueryCount = new AtomicInteger(0)
  private val apiCatalogValidationAgeSeconds = new AtomicLong(-1L)

  private val admissionCounts = Map.from(
    for
      growth <- StorageGrowthKind.values.toList
      outcome <- List("accepted", "denied")
    yield (growth -> outcome) -> new LongAdder
  )
  private val denialCounts = Map.from(
    for
      growth <- StorageGrowthKind.values.toList
      reason <- StorageAdmissionDenial.values.toList
    yield (growth -> reason) -> new LongAdder
  )
  private val storage = new AtomicReference[StorageGauge](StorageGauge.empty)
  private val krakowFeedMetrics = Map.from(
    for
      dataset <- KrakowDatasetCode.values.toList
      feedKind <- KrakowFeedKind.values.toList
    yield KrakowFeedMetricKey(dataset, feedKind) -> new KrakowFeedMetrics
  )
  private val warsawProviderState = new AtomicReference[String]("disabled")
  private val warsawStaticScheduleState =
    new AtomicReference[String]("disabled")
  private val warsawStaticScheduleActive = new AtomicInteger(0)
  private val warsawStaticScheduleLastSuccess = new AtomicLong(-1L)
  private val warsawFeedMetrics = Map.from(
    WarsawGpsFeed.values.map(feed => feed.suffix -> new WarsawFeedMetrics)
  )

  def probes(samples: List[ProbeSample]): IO[Unit] =
    state
      .modify { previous =>
        val changed = samples.filter(sample =>
          previous.probes.get(sample.dependency).forall(_.up != sample.up)
        )
        val current = samples.foldLeft(previous.probes) { (probes, sample) =>
          val counters =
            probes.get(sample.dependency).fold(Timing.zero)(_.latency)
          probes.updated(
            sample.dependency,
            ProbeStatus(sample.up, counters.record(sample.duration))
          )
        }
        (previous.copy(probes = current), changed)
      }
      .flatMap(_.traverse_ { sample =>
        logger.info(s"Dependency ${sample.dependency} up=${sample.up}")
      })

  def request[A](route: String)(response: IO[A]): IO[A] =
    val boundedRoute = route match
      case "live" | "ready" => route
      case _                => "other"
    response.timed.flatMap { (duration, result) =>
      state
        .update { previous =>
          val timing = previous.requests
            .getOrElse(boundedRoute, Timing.zero)
            .record(duration)
          previous.copy(
            requests = previous.requests.updated(boundedRoute, timing)
          )
        }
        .as(result)
    }

  def transactionCompleted(
      outcome: TelemetryOutcome,
      elapsedNanos: Long
  ): Unit =
    transactionCounts(outcome).increment()
    transactionDuration.record(elapsedNanos)

  def poolSnapshot(active: Int, idle: Int, pending: Int, maximum: Int): Unit =
    poolActive.set(nonNegative(active))
    poolIdle.set(nonNegative(idle))
    poolPending.set(nonNegative(pending))
    poolMaximum.set(nonNegative(maximum))

  def sessionLockSnapshot(active: Int, maximum: Int): Unit =
    lockActive.set(nonNegative(active))
    lockMaximum.set(nonNegative(maximum))

  def retentionCompleted(
      outcome: TelemetryOutcome,
      deletedRows: Long,
      elapsedNanos: Long
  ): Unit =
    retentionCounts(outcome).increment()
    retentionDuration.record(elapsedNanos)
    if outcome == TelemetryOutcome.Success then
      retentionDeletedRows.add(nonNegative(deletedRows))

  def retentionWorkerCycleCompleted(
      workRemains: Boolean,
      elapsedNanos: Long,
      vehicleStateReferencesExpired: Int,
      detailsDeleted: Int,
      summariesDeleted: Int,
      markersDeleted: Int,
      oldestDueAgeSeconds: Option[Long],
      storageBlocked: Boolean = false
  ): Unit =
    retentionWorkerCycles.increment()
    retentionWorkerWorkRemains.set(if workRemains then 1 else 0)
    retentionWorkerStorageBlocked.set(if storageBlocked then 1 else 0)
    tripLifecycleVehicleStateReferencesExpired.add(
      nonNegative(vehicleStateReferencesExpired.toLong)
    )
    tripLifecycleRetentionDetailsDeleted.add(nonNegative(detailsDeleted.toLong))
    tripLifecycleRetentionSummariesDeleted.add(
      nonNegative(summariesDeleted.toLong)
    )
    tripLifecycleRetentionMarkersDeleted.add(nonNegative(markersDeleted.toLong))
    tripLifecycleRetentionOldestDueAgeSeconds.set(
      oldestDueAgeSeconds.fold(-1L)(nonNegative)
    )
    realtimeStageCompleted("retention_cleanup", elapsedNanos)

  def realtimeReceiptCleanupCycleCompleted(
      deletedRows: Int,
      workRemains: Boolean,
      oldestDueAgeSeconds: Option[Long],
      elapsedNanos: Long
  ): Unit =
    receiptCleanupCycles.increment()
    receiptCleanupDeletedRows.add(nonNegative(deletedRows.toLong))
    receiptCleanupWorkRemains.set(if workRemains then 1 else 0)
    receiptCleanupOldestDueAgeSeconds.set(
      oldestDueAgeSeconds.fold(-1L)(nonNegative)
    )
    realtimeStageCompleted("receipt_cleanup_sweep", elapsedNanos)

  def importCompleted(
      outcome: TelemetryOutcome,
      elapsedNanos: Long
  ): Unit =
    importCounts(outcome).increment()
    importDuration.record(elapsedNanos)

  def importPhase(phase: ScheduleImportMetricPhase): Unit =
    importPhases(phase).increment()

  def importBatchCompleted(): Unit = importBatches.increment()

  def realtimeProjectionCompleted(outcome: String): Unit =
    realtimeProjectionCounts.get(outcome).foreach(_.increment())

  def realtimeProjectionReconciliationCompleted(items: Int): Unit =
    realtimeProjectionReconciliationPages.increment()
    realtimeProjectionReconciliationItems.add(nonNegative(items.toLong))

  def realtimeProjectionBacklog(
      pendingKeys: Long,
      oldestAgeNanos: Option[Long]
  ): Unit =
    val safePending = nonNegative(pendingKeys)
    realtimeProjectionPendingKeys.set(safePending)
    realtimeProjectionPendingKeysHighWater.accumulateAndGet(
      safePending,
      (left, right) => math.max(left, right)
    )
    realtimeProjectionOldestAgeNanos.set(
      oldestAgeNanos.fold(-1L)(nonNegative)
    )
    oldestAgeNanos.foreach { age =>
      val safeAge = nonNegative(age)
      realtimeProjectionOldestAgeHighWaterNanos.accumulateAndGet(
        safeAge,
        (left, right) => math.max(left, right)
      )
      realtimeStageCompleted("projection_pending_age", safeAge)
    }

  def realtimeProjectionWriteStarted(): Unit =
    val active = realtimeProjectionWritesInFlight.incrementAndGet()
    realtimeProjectionWritesHighWater.accumulateAndGet(
      active,
      (left, right) => math.max(left, right)
    )

  def realtimeProjectionWriteFinished(): Unit =
    realtimeProjectionWritesInFlight.updateAndGet(value =>
      math.max(0, value - 1)
    )

  def realtimeEventCompleted(family: String, outcome: String): Unit =
    for
      safeFamily <- RealtimeFamilies.find(_ == family)
      safeOutcome <- RealtimeEventOutcomes.find(_ == outcome)
      counter <- realtimeEvents.get(safeFamily -> safeOutcome)
    do counter.increment()

  def realtimeStageCompleted(stage: String, elapsedNanos: Long): Unit =
    realtimeStageDurations
      .get(stage)
      .foreach(_.record(elapsedNanos))

  def realtimeVehicleBatchCompleted(
      eventCount: Int,
      elapsedNanos: Long
  ): Unit =
    if eventCount > 0 then
      realtimeVehicleBatches.increment()
      realtimeVehicleBatchEvents.add(nonNegative(eventCount.toLong))
      realtimeVehicleBatchSizes.get(eventCount).foreach(_.increment())
      realtimeStageCompleted("consumer_vehicle_batch", elapsedNanos)

  def realtimeVehicleBatchFallback(
      eventCount: Int,
      elapsedNanos: Long
  ): Unit =
    if eventCount > 0 then
      realtimeVehicleBatchFallbacks.increment()
      realtimeVehicleBatchFallbackEvents.add(nonNegative(eventCount.toLong))
      realtimeStageCompleted("consumer_vehicle_batch", elapsedNanos)

  override def stageCompleted(stage: String, elapsedNanos: Long): Unit =
    realtimeStageCompleted(stage, elapsedNanos)

  def realtimeKafkaConsumerSnapshot(
      assignedPartitions: Int,
      lagRecords: Option[Long]
  ): Unit =
    realtimeKafkaAssignedPartitions.set(nonNegative(assignedPartitions))
    realtimeKafkaConsumerLagRecords.set(
      lagRecords.fold(-1L)(nonNegative)
    )

  def realtimeKafkaOffsetGapDetected(): Unit =
    realtimeKafkaOffsetGap.set(1)
    realtimeKafkaOffsetGaps.increment()

  def realtimeKafkaPartitionEventCommitted(
      topic: String,
      partition: Int
  ): Unit =
    realtimeKafkaPartitionEvents.get(topic -> partition).foreach(_.increment())

  def realtimeKafkaConsumerPartitionSnapshot(
      topic: String,
      partition: Int,
      lagRecords: Option[Long]
  ): Unit =
    realtimeKafkaPartitionLagRecords
      .get(topic -> partition)
      .foreach(_.set(lagRecords.fold(-1L)(nonNegative)))

  def realtimeWorkerEvent(worker: String, event: String): Unit =
    for
      safeWorker <- RuntimeMetrics.RealtimeWorkerNames.find(_ == worker)
      safeEvent <- RuntimeMetrics.RealtimeWorkerEvents.find(_ == event)
      counter <- realtimeWorkerEvents.get(safeWorker -> safeEvent)
    do counter.increment()

  def apiRequest(endpoint: String, status: Int, elapsedNanos: Long): Unit =
    val safeEndpoint = RuntimeMetrics.safeApiEndpoint(endpoint)
    val statusClass =
      if status >= 200 && status < 300 then "2xx"
      else if status >= 300 && status < 400 then "3xx"
      else if status >= 400 && status < 500 then "4xx"
      else if status >= 500 && status < 600 then "5xx"
      else "other"
    apiRequests(safeEndpoint -> statusClass).increment()
    apiRequestDurations(safeEndpoint).record(elapsedNanos)

  def apiResponseFirstChunk(endpoint: String, elapsedNanos: Long): Unit =
    apiResponseFirstChunkDurations(
      RuntimeMetrics.safeApiEndpoint(endpoint)
    ).record(elapsedNanos)

  /** Records server-side body stream lifetime through completion or cancel. */
  def apiResponseBodyTerminated(
      endpoint: String,
      elapsedNanos: Long,
      emittedBytes: Long
  ): Unit =
    val safeEndpoint = RuntimeMetrics.safeApiEndpoint(endpoint)
    apiResponseBodyLifetimes(safeEndpoint).record(elapsedNanos)
    apiResponseBodyBytes(safeEndpoint).add(nonNegative(emittedBytes))

  def apiStreamAccepted(): Unit =
    apiStreamsAccepted.increment()
    val active = apiStreamsActive.incrementAndGet()
    apiStreamsHighWater.accumulateAndGet(
      active,
      (left, right) => math.max(left, right)
    )

  def apiStreamRejected(): Unit = apiStreamsRejected.increment()

  def apiStreamClosed(): Unit =
    apiStreamsClosed.increment()
    apiStreamsActive.updateAndGet(value => math.max(0, value - 1))

  def apiStreamEvent(event: String, bytes: Int): Unit =
    RuntimeMetrics.ApiStreamEvents
      .find(_ == event)
      .foreach(apiStreamEvents(_).increment())
    apiStreamEventBytes.add(nonNegative(bytes.toLong))

  /** Server-side frame emission; this does not assert client receipt. */
  def apiStreamFirstFrameEmitted(elapsedNanos: Long): Unit =
    apiStreamFirstFrameDuration.record(elapsedNanos)

  def apiReadViewRefresh(
      availableRegions: Int,
      unavailableRegions: Int,
      rows: Int,
      elapsedNanos: Long
  ): Unit =
    val available = nonNegative(availableRegions)
    val unavailable = nonNegative(unavailableRegions)
    val outcome =
      if unavailable == 0 then "complete"
      else if available == 0 then "unavailable"
      else "partial"
    apiViewRefreshes(outcome).increment()
    apiViewRefreshDuration.record(elapsedNanos)
    apiViewAvailableRegions.set(available)
    apiViewUnavailableRegions.set(unavailable)
    apiViewRows.set(nonNegative(rows))

  def apiReadViewRegionRefresh(
      region: String,
      outcome: String,
      elapsedNanos: Long,
      rows: Int,
      regionEstimatedBytes: Long,
      totalEstimatedBytes: Long,
      validationAgeNanos: Long,
      preparedRows: Int,
      reusedRows: Int,
      removedRows: Int,
      generationChanged: Boolean
  ): Unit =
    val safeRegion = RuntimeMetrics.ApiViewRegions.find(_ == region)
    val safeOutcome = RuntimeMetrics.ApiViewRegionOutcomes
      .find(_ == outcome)
      .getOrElse("unavailable")
    safeRegion.foreach { value =>
      apiViewRegionOutcomes(value -> safeOutcome).increment()
      apiViewRegionRefreshDuration(value).record(elapsedNanos)
      apiViewRegionRows(value).set(nonNegative(rows))
      apiViewRegionEstimatedBytes(value).set(nonNegative(regionEstimatedBytes))
      apiViewRegionValidationAgeNanos(value).set(validationAgeNanos)
      apiViewRegionPreparedRows(value).add(nonNegative(preparedRows).toLong)
      apiViewRegionReusedRows(value).add(nonNegative(reusedRows).toLong)
      apiViewRegionRemovedRows(value).add(nonNegative(removedRows).toLong)
      if generationChanged then
        apiViewRegionGenerationChanges(value).increment()
      else if safeOutcome == "unchanged" then
        apiViewRegionGenerationReuses(value).increment()
    }
    apiViewEstimatedBytesHighWater.accumulateAndGet(
      nonNegative(totalEstimatedBytes),
      (left, right) => math.max(left, right)
    )

  def apiCatalogRefresh(
      outcome: String,
      elapsedNanos: Long,
      availableScopes: Int,
      expectedScopes: Int,
      queryCount: Int
  ): Unit =
    val safeOutcome = RuntimeMetrics.ApiCatalogRefreshOutcomes
      .find(_ == outcome)
      .getOrElse("unavailable")
    apiCatalogRefreshes(safeOutcome).increment()
    apiCatalogRefreshDuration.record(elapsedNanos)
    apiCatalogExpectedScopes.set(nonNegative(expectedScopes))
    apiCatalogAvailableScopes.set(nonNegative(availableScopes))
    apiCatalogQueryCount.set(nonNegative(queryCount))

  def apiCatalogValidationAge(ageNanos: Long): Unit =
    apiCatalogValidationAgeSeconds.set(
      math.max(0L, ageNanos) / 1.second.toNanos
    )

  def tripLifecycleCycleCompleted(
      markedStale: Int,
      expired: Int,
      finalized: Int,
      workRemains: Boolean,
      oldestDueAgeSeconds: Option[Long],
      elapsedNanos: Long
  ): Unit =
    tripLifecycleCycles.increment()
    tripLifecycleMarkedStale.add(nonNegative(markedStale.toLong))
    tripLifecycleExpired.add(nonNegative(expired.toLong))
    tripLifecycleFinalized.add(nonNegative(finalized.toLong))
    tripLifecycleWorkRemains.set(if workRemains then 1 else 0)
    tripLifecycleOldestDueAgeSeconds.set(
      oldestDueAgeSeconds.fold(-1L)(nonNegative)
    )
    realtimeStageCompleted("trip_lifecycle_finalization", elapsedNanos)

  def recordKrakowValidation(report: KrakowValidationSessionReport): Unit =
    if report != null then
      report.feeds.foreach { result =>
        val key = for
          dataset <- KrakowDatasetCode.values.find(_.value == result.dataset)
          feedKind <- KrakowFeedKind.values.find(_.key == result.feedKind)
        yield KrakowFeedMetricKey(dataset, feedKind)
        key.flatMap(krakowFeedMetrics.get).foreach { metrics =>
          val outcome = boundedKrakowOutcome(result.outcome)
          metrics.operations(outcome).increment()
          metrics.httpAttempts.add(nonNegative(result.attempts).toLong)
          metrics.wireBytes.add(nonNegative(result.bytes))
          metrics.operationDuration.record(result.elapsed.toNanos)
          metrics.fetchDuration.record(result.fetchDuration.toNanos)
          metrics.parseDuration.record(result.parseDuration.toNanos)
          if Set("normalized", "partial", "valid_empty")
              .contains(result.outcome)
          then
            result.normalizedEntities
              .filter(_ >= 0L)
              .foreach(metrics.acceptedEntities.add)
          metrics.lastHttpStatus.set(httpStatusLabel(result.httpStatus))
          metrics.observed.set(1)
        }
      }
      report.operationalStates.foreach { state =>
        val key = for
          dataset <- KrakowDatasetCode.values.find(_.value == state.dataset)
          feedKind <- KrakowFeedKind.values.find(_.key == state.feedKind)
        yield KrakowFeedMetricKey(dataset, feedKind)
        key.flatMap(krakowFeedMetrics.get).foreach { metrics =>
          metrics.lastFreshness.set(state.freshness)
          metrics.lastEntityAgeSeconds.set(ageSeconds(state.freshnessAge))
          metrics.lastSourceAgeSeconds.set(ageSeconds(state.sourceTimestampAge))
          metrics.lastTransportAvailable.set(
            if state.lastAttemptAt.nonEmpty then
              if state.lastTransportSucceeded then 1.0 else 0.0
            else Double.NaN
          )
          metrics.lastHttpStatus.set(httpStatusLabel(state.lastHttpStatus))
          state.resolutionDuration
            .foreach(value => metrics.resolutionDuration.record(value.toNanos))
        }
      }

  def warsawProviderOperationalState(state: String): Unit =
    val safeState = RuntimeMetrics.WarsawProviderOperationalStates
      .find(_ == state)
      .getOrElse("other")
    warsawProviderState.set(safeState)

  def warsawStaticScheduleStatus(
      state: String,
      activeValidatedVersion: Boolean,
      lastSuccessAt: Option[Instant]
  ): Unit =
    val safeState = RuntimeMetrics.WarsawStaticScheduleStates
      .find(_ == state)
      .getOrElse("other")
    warsawStaticScheduleState.set(safeState)
    warsawStaticScheduleActive.set(if activeValidatedVersion then 1 else 0)
    warsawStaticScheduleLastSuccess.set(
      lastSuccessAt.fold(-1L)(_.getEpochSecond)
    )

  def warsawFeedStatus(
      feedId: String,
      status: ProviderIngestionFeedStatus
  ): Unit =
    if feedId != null && status != null then
      warsawFeedMetrics.get(feedId.stripPrefix("warsaw-")).foreach { metrics =>
        metrics.status.set(Some(status))
        metrics.observed.set(1)
      }

  def renderKrakowProviderMetrics: String =
    krakowFeedMetrics.toList
      .filter { case (_, metrics) => metrics.observed.get() == 1 }
      .sortBy { case (key, _) => (key.dataset.value, key.feedKind.key) }
      .flatMap { case (key, metrics) =>
        val labels =
          s"provider=\"ztp_krakow\",dataset=\"${key.dataset.value}\",feed_kind=\"${key.feedKind.key}\""
        val operations = KrakowOperationOutcomes.map { outcome =>
          s"toolycity_provider_feed_operations_total{$labels,outcome=\"$outcome\"} ${metrics.operations(outcome).sum()}"
        }
        val freshness = KrakowFeedFreshness.values.toList.map { value =>
          val label = value.toString.toLowerCase(Locale.ROOT)
          s"toolycity_provider_feed_freshness{$labels,state=\"$label\"} ${
              if metrics.lastFreshness.get() == value then 1 else 0
            }"
        }
        val status = List("200", "304", "other", "none").map { label =>
          s"toolycity_provider_feed_last_http_status{$labels,status=\"$label\"} ${
              if metrics.lastHttpStatus.get() == label then 1 else 0
            }"
        }
        operations ++ List(
          s"toolycity_provider_feed_http_attempts_total{$labels} ${metrics.httpAttempts.sum()}",
          s"toolycity_provider_feed_wire_bytes_total{$labels} ${metrics.wireBytes.sum()}",
          s"toolycity_provider_feed_accepted_entities_total{$labels} ${metrics.acceptedEntities.sum()}"
        ) ++ durationMetrics(
          "toolycity_provider_feed_operation_duration_seconds",
          metrics.operationDuration,
          labels
        ) ++ durationMetrics(
          "toolycity_provider_feed_fetch_duration_seconds",
          metrics.fetchDuration,
          labels
        ) ++ durationMetrics(
          "toolycity_provider_feed_parse_duration_seconds",
          metrics.parseDuration,
          labels
        ) ++ durationMetrics(
          "toolycity_provider_feed_resolution_duration_seconds",
          metrics.resolutionDuration,
          labels
        ) ++ List(
          s"toolycity_provider_feed_transport_available{$labels} ${metrics.lastTransportAvailable.get()}",
          s"toolycity_provider_feed_entity_age_seconds{$labels} ${metrics.lastEntityAgeSeconds.get()}",
          s"toolycity_provider_feed_source_timestamp_age_seconds{$labels} ${metrics.lastSourceAgeSeconds.get()}"
        ) ++ freshness ++ status
      }
      .mkString("", "\n", "\n")

  def measurementAccepted(
      growth: StorageGrowthKind,
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit =
    admissionCounts(growth -> "accepted").increment()
    measurementRefreshed(measurement, reservations)

  def measurementRefreshed(
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit =
    val status = measurement.completeness.toString.toLowerCase(Locale.ROOT)
    storage.set(
      StorageGauge(
        Some(measurement.sampledAt),
        measurement.observedAllocatedBytes.getOrElse(0L),
        measurement.observedAllocatedBytes.isDefined,
        status,
        "accepted",
        nonNegative(reservations.activeReservedBytes),
        nonNegative(reservations.activeConsumedBytes),
        nonNegative(reservations.uncoveredGrowthBytes)
      )
    )

  def reservationSnapshot(reservations: StorageReservationMetrics): Unit =
    storage.updateAndGet(
      _.copy(
        activeReservedBytes = nonNegative(reservations.activeReservedBytes),
        activeConsumedBytes = nonNegative(reservations.activeConsumedBytes),
        uncoveredGrowthBytes = nonNegative(reservations.uncoveredGrowthBytes)
      )
    )
    ()

  def admissionDenied(
      growth: StorageGrowthKind,
      reason: StorageAdmissionDenial
  ): Unit =
    admissionCounts(growth -> "denied").increment()
    denialCounts(growth -> reason).increment()
    val evidence = reason match
      case StorageAdmissionDenial.MeasurementUnavailable => "missing"
      case StorageAdmissionDenial.MeasurementInvalid     => "invalid"
      case StorageAdmissionDenial.MeasurementStale       => "stale"
      case StorageAdmissionDenial.MeasurementIncomplete  => "incomplete"
      case StorageAdmissionDenial.IdentityMismatch       => "identity_mismatch"
      case StorageAdmissionDenial.DatabaseUnavailable => "database_unavailable"
      case StorageAdmissionDenial.CapacityLimit       => "capacity_limited"
      case StorageAdmissionDenial.InvalidRequest      => "invalid_request"
      case StorageAdmissionDenial.Other               => "other"
    storage.updateAndGet(_.copy(evidenceState = evidence))
    ()

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO] {
    case GET -> Root / "metrics" =>
      renderedMetrics.flatMap(Ok(_))
  }

  def renderedMetrics: IO[String] =
    for
      (now, latest) <- snapshot.current
      metrics <- state.get
    yield render(metrics, latest, now, snapshot.maxAge)

  private def render(
      metrics: State,
      latest: Map[Dependency, ProbeSample],
      now: FiniteDuration,
      maxAge: FiniteDuration
  ): String =
    val dependencyMetrics = Dependency.values.toList.flatMap { dependency =>
      val status = metrics.probes.getOrElse(
        dependency,
        ProbeStatus(false, Timing.zero)
      )
      val sample = latest.get(dependency)
      val fresh = sample.exists(ProbeFreshness.isFresh(_, now, maxAge))
      val up = sample.exists(_.up) && fresh
      val age = sample
        .map(ProbeFreshness.ageSeconds(_, now))
        .getOrElse(Double.NaN)
      val name = dependency.toString.toLowerCase(Locale.ROOT)
      val label = s"dependency=\"$name\""
      List(
        s"toolycity_dependency_up{$label} ${if up then 1 else 0}",
        s"toolycity_dependency_probe_fresh{$label} ${if fresh then 1 else 0}",
        s"toolycity_dependency_probe_age_seconds{$label} $age",
        s"toolycity_dependency_probe_duration_seconds_count{$label} ${status.latency.count}",
        s"toolycity_dependency_probe_duration_seconds_sum{$label} ${status.latency.seconds}"
      )
    }
    val http = metrics.requests.toList.sortBy(_._1).flatMap { (route, timing) =>
      val label = s"route=\"$route\""
      List(
        s"toolycity_http_request_duration_seconds_count{$label} ${timing.count}",
        s"toolycity_http_request_duration_seconds_sum{$label} ${timing.seconds}"
      )
    }
    val transaction = outcomeMetrics(
      "toolycity_db_transactions_total",
      transactionCounts
    ) ++ durationMetrics(
      "toolycity_db_transaction_duration_seconds",
      transactionDuration
    )
    val pool = List(
      s"toolycity_hikari_connections_active ${poolActive.get()}",
      s"toolycity_hikari_connections_idle ${poolIdle.get()}",
      s"toolycity_hikari_connections_pending ${poolPending.get()}",
      s"toolycity_hikari_connections_maximum ${poolMaximum.get()}",
      s"toolycity_session_lock_connections_active ${lockActive.get()}",
      s"toolycity_session_lock_connections_maximum ${lockMaximum.get()}"
    )
    val retention = outcomeMetrics(
      "toolycity_retention_operations_total",
      retentionCounts
    ) ++ durationMetrics(
      "toolycity_retention_duration_seconds",
      retentionDuration
    ) ++ List(
      s"toolycity_retention_deleted_rows_total ${retentionDeletedRows.sum()}",
      s"toolycity_retention_worker_cycles_total ${retentionWorkerCycles.sum()}",
      s"toolycity_retention_worker_work_remains ${retentionWorkerWorkRemains.get()}",
      s"toolycity_retention_worker_storage_blocked ${retentionWorkerStorageBlocked.get()}",
      s"toolycity_realtime_receipt_cleanup_cycles_total ${receiptCleanupCycles.sum()}",
      s"toolycity_realtime_receipt_cleanup_deleted_rows_total ${receiptCleanupDeletedRows.sum()}",
      s"toolycity_realtime_receipt_cleanup_work_remains ${receiptCleanupWorkRemains.get()}",
      s"toolycity_realtime_receipt_cleanup_oldest_due_age_seconds ${receiptCleanupOldestDueAgeSeconds.get()}",
      s"toolycity_trip_lifecycle_vehicle_state_references_expired_total ${tripLifecycleVehicleStateReferencesExpired.sum()}",
      s"toolycity_trip_lifecycle_retention_details_deleted_total ${tripLifecycleRetentionDetailsDeleted.sum()}",
      s"toolycity_trip_lifecycle_retention_summaries_deleted_total ${tripLifecycleRetentionSummariesDeleted.sum()}",
      s"toolycity_trip_lifecycle_retention_markers_deleted_total ${tripLifecycleRetentionMarkersDeleted.sum()}",
      s"toolycity_trip_lifecycle_retention_oldest_due_age_seconds ${tripLifecycleRetentionOldestDueAgeSeconds.get()}"
    )
    val imports = outcomeMetrics(
      "toolycity_schedule_imports_total",
      importCounts
    ) ++ durationMetrics(
      "toolycity_schedule_import_duration_seconds",
      importDuration
    ) ++ ScheduleImportMetricPhase.values.toList.map { phase =>
      val label = phase.toString.toLowerCase(Locale.ROOT)
      s"toolycity_schedule_import_phase_total{phase=\"$label\"} ${importPhases(phase).sum()}"
    } ++ List(s"toolycity_schedule_import_batches_total ${importBatches.sum()}")
    val realtimeProjection = realtimeProjectionCounts.toList
      .sortBy(_._1)
      .map { case (outcome, count) =>
        s"toolycity_realtime_projection_operations_total{outcome=\"$outcome\"} ${count.sum()}"
      } ++ List(
      s"toolycity_realtime_projection_pending_keys ${realtimeProjectionPendingKeys.get()}",
      s"toolycity_realtime_projection_pending_keys_high_water ${realtimeProjectionPendingKeysHighWater.get()}",
      s"toolycity_realtime_projection_oldest_pending_age_seconds ${renderAgeSeconds(realtimeProjectionOldestAgeNanos.get())}",
      s"toolycity_realtime_projection_oldest_pending_age_high_water_seconds ${realtimeProjectionOldestAgeHighWaterNanos.get().toDouble / 1e9}",
      s"toolycity_realtime_projection_active_redis_writes ${realtimeProjectionWritesInFlight.get()}",
      s"toolycity_realtime_projection_redis_writes_high_water ${realtimeProjectionWritesHighWater.get()}",
      s"toolycity_realtime_projection_reconciliation_pages_total ${realtimeProjectionReconciliationPages.sum()}",
      s"toolycity_realtime_projection_reconciliation_items_total ${realtimeProjectionReconciliationItems.sum()}"
    )
    val realtimeEvents = RuntimeMetrics.RealtimeFamilies.flatMap { family =>
      RuntimeMetrics.RealtimeEventOutcomes.map { outcome =>
        val count = this.realtimeEvents(family -> outcome).sum()
        s"toolycity_realtime_events_total{family=\"$family\",outcome=\"$outcome\"} $count"
      }
    }
    val realtimeKafka = List(
      s"toolycity_kafka_consumer_lag_records ${realtimeKafkaConsumerLagRecords.get()}",
      s"toolycity_kafka_consumer_assigned_partitions ${realtimeKafkaAssignedPartitions.get()}",
      s"toolycity_kafka_consumer_offset_gap ${realtimeKafkaOffsetGap.get()}",
      s"toolycity_kafka_consumer_offset_gaps_total ${realtimeKafkaOffsetGaps.sum()}"
    ) ++ realtimeKafkaPartitionEvents.toVector
      .sortBy { case ((topic, partition), _) => topic -> partition }
      .map { case ((topic, partition), count) =>
        s"toolycity_kafka_consumer_partition_events_total{topic=\"$topic\",partition=\"$partition\"} ${count.sum()}"
      }
    val realtimeKafkaPartitionLag =
      realtimeKafkaPartitionLagRecords.toVector
        .sortBy { case ((topic, partition), _) => topic -> partition }
        .map { case ((topic, partition), lag) =>
          s"toolycity_kafka_consumer_partition_lag_records{topic=\"$topic\",partition=\"$partition\"} ${lag.get()}"
        }
    val realtimeConsumer = List(
      s"toolycity_realtime_consumer_vehicle_batches_total ${realtimeVehicleBatches.sum()}",
      s"toolycity_realtime_consumer_vehicle_batch_events_total ${realtimeVehicleBatchEvents.sum()}",
      s"toolycity_realtime_consumer_vehicle_batch_fallbacks_total ${realtimeVehicleBatchFallbacks.sum()}",
      s"toolycity_realtime_consumer_vehicle_batch_fallback_events_total ${realtimeVehicleBatchFallbackEvents.sum()}"
    ) ++ realtimeVehicleBatchSizes.toVector.sortBy(_._1).map {
      case (size, count) =>
        s"toolycity_realtime_consumer_vehicle_batch_size_total{size=\"$size\"} ${count.sum()}"
    }
    val realtimeWorkers = RuntimeMetrics.RealtimeWorkerNames.flatMap { worker =>
      RuntimeMetrics.RealtimeWorkerEvents.map { event =>
        s"toolycity_realtime_worker_events_total{worker=\"$worker\",event=\"$event\"} ${realtimeWorkerEvents(worker -> event).sum()}"
      }
    }
    val tripLifecycle = List(
      s"toolycity_trip_lifecycle_cycles_total ${tripLifecycleCycles.sum()}",
      s"toolycity_trip_lifecycle_marked_stale_total ${tripLifecycleMarkedStale.sum()}",
      s"toolycity_trip_lifecycle_expired_total ${tripLifecycleExpired.sum()}",
      s"toolycity_trip_lifecycle_finalized_total ${tripLifecycleFinalized.sum()}",
      s"toolycity_trip_lifecycle_work_remains ${tripLifecycleWorkRemains.get()}",
      s"toolycity_trip_lifecycle_oldest_due_age_seconds ${tripLifecycleOldestDueAgeSeconds.get()}"
    )
    val realtimeStages = RuntimeMetrics.RealtimeStageNames.flatMap { stage =>
      this
        .realtimeStageDurations(stage)
        .render(
          "toolycity_realtime_stage_duration_seconds",
          s"stage=\"$stage\""
        )
    }
    val api = RuntimeMetrics.ApiEndpoints.flatMap { endpoint =>
      RuntimeMetrics.ApiStatusClasses.map { status =>
        s"toolycity_api_requests_total{endpoint=\"$endpoint\",status_class=\"$status\"} ${apiRequests(endpoint -> status).sum()}"
      }
    } ++ RuntimeMetrics.ApiEndpoints.flatMap { endpoint =>
      apiRequestDurations(endpoint).render(
        "toolycity_api_request_duration_seconds",
        s"endpoint=\"$endpoint\""
      )
    } ++ RuntimeMetrics.ApiEndpoints.flatMap { endpoint =>
      apiResponseFirstChunkDurations(endpoint).render(
        "toolycity_api_response_first_chunk_emission_seconds",
        s"endpoint=\"$endpoint\""
      ) ++ apiResponseBodyLifetimes(endpoint).render(
        "toolycity_api_response_body_stream_lifetime_seconds",
        s"endpoint=\"$endpoint\""
      ) ++ List(
        s"toolycity_api_response_body_emitted_bytes_total{endpoint=\"$endpoint\"} ${apiResponseBodyBytes(endpoint).sum()}"
      )
    } ++ RuntimeMetrics.ApiStreamEvents.map { event =>
      s"toolycity_api_stream_events_total{event=\"$event\"} ${apiStreamEvents(event).sum()}"
    } ++ List(
      s"toolycity_api_stream_event_bytes_total ${apiStreamEventBytes.sum()}"
    ) ++ apiStreamFirstFrameDuration.render(
      "toolycity_api_stream_first_frame_emission_seconds",
      "scope=\"vehicles\""
    ) ++ List(
      s"toolycity_api_streams_accepted_total ${apiStreamsAccepted.sum()}",
      s"toolycity_api_streams_rejected_total ${apiStreamsRejected.sum()}",
      s"toolycity_api_streams_closed_total ${apiStreamsClosed.sum()}",
      s"toolycity_api_streams_active ${apiStreamsActive.get()}",
      s"toolycity_api_streams_active_high_water ${apiStreamsHighWater.get()}",
      s"toolycity_api_view_available_regions ${apiViewAvailableRegions.get()}",
      s"toolycity_api_view_unavailable_regions ${apiViewUnavailableRegions.get()}",
      s"toolycity_api_view_rows ${apiViewRows.get()}"
    ) ++ RuntimeMetrics.ApiViewRefreshOutcomes.map { outcome =>
      s"toolycity_api_view_refreshes_total{outcome=\"$outcome\"} ${apiViewRefreshes(outcome).sum()}"
    } ++ apiViewRefreshDuration.render(
      "toolycity_api_view_refresh_duration_seconds",
      "scope=\"regions\""
    ) ++ RuntimeMetrics.ApiViewRegions.flatMap { region =>
      RuntimeMetrics.ApiViewRegionOutcomes.map { outcome =>
        s"toolycity_api_view_region_refreshes_total{region=\"$region\",outcome=\"$outcome\"} ${apiViewRegionOutcomes(region -> outcome).sum()}"
      }
    } ++ RuntimeMetrics.ApiViewRegions.flatMap { region =>
      apiViewRegionRefreshDuration(region).render(
        "toolycity_api_view_region_refresh_duration_seconds",
        s"region=\"$region\""
      ) ++ List(
        s"toolycity_api_view_region_rows{region=\"$region\"} ${apiViewRegionRows(region).get()}",
        s"toolycity_api_view_region_estimated_bytes{region=\"$region\"} ${apiViewRegionEstimatedBytes(region).get()}",
        s"toolycity_api_view_region_validation_age_seconds{region=\"$region\"} ${renderAgeSeconds(apiViewRegionValidationAgeNanos(region).get())}",
        s"toolycity_api_view_region_generation_changes_total{region=\"$region\"} ${apiViewRegionGenerationChanges(region).sum()}",
        s"toolycity_api_view_region_generation_reuses_total{region=\"$region\"} ${apiViewRegionGenerationReuses(region).sum()}",
        s"toolycity_api_view_region_prepared_rows_total{region=\"$region\"} ${apiViewRegionPreparedRows(region).sum()}",
        s"toolycity_api_view_region_reused_rows_total{region=\"$region\"} ${apiViewRegionReusedRows(region).sum()}",
        s"toolycity_api_view_region_removed_rows_total{region=\"$region\"} ${apiViewRegionRemovedRows(region).sum()}"
      )
    } ++ List(
      s"toolycity_api_view_estimated_bytes_high_water ${apiViewEstimatedBytesHighWater.get()}"
    ) ++ RuntimeMetrics.ApiCatalogRefreshOutcomes.map { outcome =>
      s"toolycity_api_catalog_refreshes_total{outcome=\"$outcome\"} ${apiCatalogRefreshes(outcome).sum()}"
    } ++ apiCatalogRefreshDuration.render(
      "toolycity_api_catalog_refresh_duration_seconds",
      "scope=\"all\""
    ) ++ List(
      s"toolycity_api_catalog_expected_scopes ${apiCatalogExpectedScopes.get()}",
      s"toolycity_api_catalog_available_scopes ${apiCatalogAvailableScopes.get()}",
      s"toolycity_api_catalog_refresh_query_count ${apiCatalogQueryCount.get()}",
      s"toolycity_api_catalog_validation_age_seconds ${apiCatalogValidationAgeSeconds.get()}"
    )
    val admissions = StorageGrowthKind.values.toList.flatMap { growth =>
      val growthLabel = growthLabelName(growth)
      val outcomes = List("accepted", "denied").map { outcome =>
        s"toolycity_storage_admissions_total{growth=\"$growthLabel\",outcome=\"$outcome\"} ${admissionCounts(growth -> outcome).sum()}"
      }
      val reasons = StorageAdmissionDenial.values.toList.map { reason =>
        val label = denialLabelName(reason)
        s"toolycity_storage_admission_denials_total{growth=\"$growthLabel\",reason=\"$label\"} ${denialCounts(growth -> reason).sum()}"
      }
      outcomes ++ reasons
    }
    val storageMetrics = storage.get().render(Instant.now())
    val providerMetrics = renderKrakowProviderMetrics.linesIterator.toList
    val warsawMetrics = renderWarsawProviderMetrics(Instant.now())
    (dependencyMetrics ++ http ++ transaction ++ pool ++ retention ++ imports ++ realtimeProjection ++ realtimeEvents ++ realtimeKafka ++ realtimeKafkaPartitionLag ++ realtimeConsumer ++ realtimeWorkers ++ tripLifecycle ++ realtimeStages ++ api ++ admissions ++ storageMetrics ++ providerMetrics ++ warsawMetrics)
      .mkString("", "\n", "\n")

  private def renderWarsawProviderMetrics(now: Instant): List[String] =
    val overall = RuntimeMetrics.WarsawProviderOperationalStates.map { state =>
      s"toolycity_provider_runtime_state{provider=\"warsaw_gps\",state=\"$state\"} ${
          if warsawProviderState.get() == state then 1 else 0
        }"
    }
    val feeds = WarsawGpsFeed.values.toList.sortBy(_.suffix).flatMap { feed =>
      warsawFeedMetrics(feed.suffix).status.get().toList.flatMap { status =>
        val labels =
          s"provider=\"warsaw_gps\",feed=\"${feed.suffix}\""
        val state = ProviderIngestionFeedState.values.toList.map { value =>
          val label = value.toString.toLowerCase(Locale.ROOT)
          s"toolycity_provider_ingestion_feed_state{$labels,state=\"$label\"} ${
              if status.state == value then 1 else 0
            }"
        }
        val publicationResults = List(
          "none",
          "published",
          "unchanged"
        ).map { value =>
          val current = status.lastPublicationResult
            .exists(result => result.toString.toLowerCase(Locale.ROOT) == value)
          s"toolycity_provider_ingestion_feed_last_publication_result{$labels,result=\"$value\"} ${
              if current then 1 else 0
            }"
        }
        state ++ publicationResults ++ List(
          s"toolycity_provider_ingestion_feed_consecutive_failures{$labels} ${status.consecutiveFailures}",
          s"toolycity_provider_ingestion_feed_polls_total{$labels} ${status.totalPolls}",
          s"toolycity_provider_ingestion_feed_retries_total{$labels} ${status.totalRetries}",
          s"toolycity_provider_ingestion_feed_published_snapshots_total{$labels} ${status.totalPublishedSnapshots}",
          s"toolycity_provider_ingestion_feed_unchanged_snapshots_total{$labels} ${status.totalUnchangedSnapshots}",
          s"toolycity_provider_ingestion_feed_valid_observations_total{$labels} ${status.totalValidObservations}",
          s"toolycity_provider_ingestion_feed_rejected_observations_total{$labels} ${status.totalRejectedObservations}",
          s"toolycity_provider_ingestion_feed_omitted_observations_total{$labels} ${status.totalOmittedObservations}",
          s"toolycity_provider_ingestion_feed_partial_snapshots_total{$labels} ${status.totalPartialSnapshots}",
          s"toolycity_provider_ingestion_feed_published_events_total{$labels} ${status.totalPublishedEvents}",
          s"toolycity_provider_ingestion_feed_last_published_events{$labels} ${status.lastPublishedEventCount}",
          s"toolycity_provider_ingestion_feed_last_valid_observations{$labels} ${status.lastValidObservationCount}",
          s"toolycity_provider_ingestion_feed_last_rejected_observations{$labels} ${status.lastRejectedObservationCount}",
          s"toolycity_provider_ingestion_feed_last_omitted_observations{$labels} ${status.lastOmittedObservationCount}",
          s"toolycity_provider_ingestion_feed_last_partial{$labels} ${
              if status.lastPartial then 1 else 0
            }",
          s"toolycity_provider_ingestion_feed_source_signal_out_of_order{$labels} ${
              if status.lastSourceSignalOutOfOrder then 1 else 0
            }",
          s"toolycity_provider_ingestion_feed_source_signal_future{$labels} ${
              if status.lastSourceSignalFuture then 1 else 0
            }",
          s"toolycity_provider_ingestion_feed_last_success_age_seconds{$labels} ${instantAgeSeconds(status.lastSuccessfulPoll, now)}",
          s"toolycity_provider_ingestion_feed_source_signal_age_seconds{$labels} ${instantAgeSeconds(status.lastSourceSignal, now)}"
        )
      }
    }
    val staticSchedule = RuntimeMetrics.WarsawStaticScheduleStates.map {
      state =>
        s"toolycity_provider_static_schedule_state{provider=\"warsaw_static_gtfs\",state=\"$state\"} ${
            if warsawStaticScheduleState.get() == state then 1 else 0
          }"
    } ++ List(
      s"toolycity_provider_static_schedule_active_validated_version{provider=\"warsaw_static_gtfs\"} ${warsawStaticScheduleActive.get()}",
      s"toolycity_provider_static_schedule_last_success_age_seconds{provider=\"warsaw_static_gtfs\"} ${instantAgeSeconds(Option.when(warsawStaticScheduleLastSuccess.get() >= 0L)(Instant.ofEpochSecond(warsawStaticScheduleLastSuccess.get())), now)}"
    )
    overall ++ feeds ++ staticSchedule

  private def instantAgeSeconds(value: Option[Instant], now: Instant): Double =
    value.fold(Double.NaN) { instant =>
      try
        math
          .max(0L, java.time.Duration.between(instant, now).toSeconds)
          .toDouble
      catch case _: ArithmeticException => Double.NaN
    }

  private def outcomeMetrics(
      name: String,
      values: Map[TelemetryOutcome, LongAdder]
  ): List[String] = TelemetryOutcome.values.toList.map { outcome =>
    val label = outcome.toString.toLowerCase(Locale.ROOT)
    s"$name{outcome=\"$label\"} ${values(outcome).sum()}"
  }

  private def durationMetrics(
      name: String,
      counter: DurationCounter
  ): List[String] =
    List(
      s"${name}_count ${counter.count.sum()}",
      s"${name}_sum ${counter.seconds.sum()}"
    )

  private def durationMetrics(
      name: String,
      counter: DurationCounter,
      labels: String
  ): List[String] =
    List(
      s"${name}_count{$labels} ${counter.count.sum()}",
      s"${name}_sum{$labels} ${counter.seconds.sum()}"
    )

  private def boundedKrakowOutcome(value: String): String =
    if KrakowOperationOutcomes.contains(value) then value
    else "other"

  private def httpStatusLabel(status: Option[Int]): String = status match
    case Some(200) => "200"
    case Some(304) => "304"
    case Some(_)   => "other"
    case None      => "none"

  private def ageSeconds(age: Option[FiniteDuration]): Double =
    age.fold(Double.NaN)(_.toNanos.toDouble / 1e9)

  private def growthLabelName(growth: StorageGrowthKind): String = growth match
    case StorageGrowthKind.ScheduleImport    => "schedule_import"
    case StorageGrowthKind.RealtimeHistory   => "realtime_history"
    case StorageGrowthKind.RetentionRecovery => "retention_recovery"
    case StorageGrowthKind.KafkaRetention    => "kafka_retention"

  private def denialLabelName(reason: StorageAdmissionDenial): String =
    reason match
      case StorageAdmissionDenial.InvalidRequest         => "invalid_request"
      case StorageAdmissionDenial.MeasurementUnavailable =>
        "measurement_unavailable"
      case StorageAdmissionDenial.MeasurementInvalid    => "measurement_invalid"
      case StorageAdmissionDenial.MeasurementStale      => "measurement_stale"
      case StorageAdmissionDenial.MeasurementIncomplete =>
        "measurement_incomplete"
      case StorageAdmissionDenial.IdentityMismatch    => "identity_mismatch"
      case StorageAdmissionDenial.CapacityLimit       => "capacity_limit"
      case StorageAdmissionDenial.DatabaseUnavailable => "database_unavailable"
      case StorageAdmissionDenial.Other               => "other"

  private def nonNegative(value: Long): Long = math.max(0L, value)
  private def nonNegative(value: Int): Int = math.max(0, value)

  private def renderAgeSeconds(nanos: Long): Double =
    if nanos < 0L then -1.0 else nanos.toDouble / 1e9

object RuntimeMetrics:
  private def safeApiEndpoint(endpoint: String): String =
    ApiEndpoints.find(_ == endpoint).getOrElse("other")

  private val WarsawProviderOperationalStates = List(
    "disabled",
    "awaiting_authorization",
    "pipeline_disabled",
    "owned_elsewhere",
    "starting",
    "running",
    "other"
  )
  private val WarsawStaticScheduleStates = List(
    "disabled",
    "authorization_blocked",
    "owned_elsewhere",
    "starting",
    "fetching",
    "backoff",
    "unchanged",
    "imported",
    "invalid_content",
    "budget_refused",
    "other"
  )
  private val RealtimeFamilies =
    List("vehicle", "trip_update", "service_alert", "unknown")
  private val RealtimeEventOutcomes = List(
    "accepted",
    "published",
    "publish_failed",
    "publish_uncertain",
    "consumed",
    "applied",
    "duplicate",
    "stale",
    "conflict",
    "rejected",
    "expired_replay",
    "retried"
  )
  private val RealtimeWorkerNames = List(
    "consumer",
    "receipt_cleanup",
    "trip_lifecycle",
    "retention"
  )
  private val RealtimeWorkerEvents = List(
    "temporary_failure",
    "fatal_failure",
    "restart",
    "recovered"
  )
  private val ApiEndpoints = List(
    "index",
    "openapi",
    "regions",
    "region_capabilities",
    "provider_status",
    "vehicles",
    "vehicle_detail",
    "vehicle_stream",
    "stops",
    "nearby_stops",
    "routes",
    "route_geometry",
    "departures",
    "alerts",
    "other"
  )
  private val ApiStatusClasses = List("2xx", "3xx", "4xx", "5xx", "other")
  private val ApiStreamEvents = List(
    "snapshot",
    "delta",
    "heartbeat",
    "resync_closed"
  )
  private val ApiViewRefreshOutcomes =
    List("complete", "partial", "unavailable")
  private val ApiViewRegions =
    List("warsaw", "krakow", "gdansk", "poznan", "gzm")
  private val ApiViewRegionOutcomes =
    List(
      "available",
      "unchanged",
      "unsupported",
      "unavailable",
      "capacity_exceeded"
    )
  private val ApiCatalogRefreshOutcomes =
    List("complete", "partial", "unavailable")
  private val RealtimeStageNames = List(
    "publisher_operation",
    "publisher_catalog_admission",
    "publisher_encode",
    "publisher_storage_admission",
    "producer_to_broker_ack",
    "consumer_broker_queue",
    "consumer_batch_permit_wait",
    "consumer_processing",
    "consumer_vehicle_batch",
    "consumer_offset_commit",
    "storage_shared_pool_mutex_wait",
    "storage_kafka_admission_mutex_wait",
    "storage_shared_pool_replenishment",
    "storage_shared_pool_renewal",
    "storage_reservation_admission",
    "database_connection_acquire",
    "database_transaction_execution",
    "database_transaction_commit",
    "realtime_vehicle_scope_authorization",
    "realtime_receipt_identity_lock",
    "realtime_vehicle_receipt_decision",
    "realtime_storage_reservation_charge",
    "realtime_vehicle_identity_capacity",
    "realtime_logical_identity_insert",
    "realtime_vehicle_snapshot_write",
    "realtime_receipt_insert",
    "realtime_receipt_capacity_batch",
    "realtime_batch_advisory_lock_acquisition",
    "trip_lifecycle_finalization",
    "retention_cleanup",
    "receipt_cleanup_sweep",
    "projection_read_batch",
    "projection_pending_age",
    "redis_lua_write",
    "projection_acknowledgement_batch"
  )
  private val RealtimeConsumerPartitions = KafkaTopicLifecycle.specs
    .filter(spec => RealtimeEventConsumer.Topics.contains(spec.name))
    .flatMap(spec =>
      (0 until spec.partitions).map(partition => spec.name -> partition)
    )

  private val KrakowOperationOutcomes = Vector(
    "normalized",
    "valid_empty",
    "partial",
    "unchanged",
    "not_modified",
    "unavailable",
    "rate_limited",
    "timeout",
    "unauthorized",
    "forbidden",
    "invalid_payload",
    "normalization_failed",
    "capability_unverified",
    "unsupported_capability",
    "unsupported_feed_semantics",
    "session_time_cap",
    "realtime_time_cap",
    "http_attempt_cap",
    "wire_byte_cap",
    "static_download_cap",
    "other"
  )

  private final case class KrakowFeedMetricKey(
      dataset: KrakowDatasetCode,
      feedKind: KrakowFeedKind
  )

  private final class KrakowFeedMetrics:
    val operations = KrakowOperationOutcomes.map(_ -> new LongAdder).toMap
    val httpAttempts = new LongAdder
    val wireBytes = new LongAdder
    val acceptedEntities = new LongAdder
    val operationDuration = new DurationCounter
    val fetchDuration = new DurationCounter
    val parseDuration = new DurationCounter
    val resolutionDuration = new DurationCounter
    val lastFreshness = new AtomicReference[KrakowFeedFreshness](
      KrakowFeedFreshness.Unknown
    )
    val lastTransportAvailable = new AtomicReference[Double](Double.NaN)
    val lastEntityAgeSeconds = new AtomicReference[Double](Double.NaN)
    val lastSourceAgeSeconds = new AtomicReference[Double](Double.NaN)
    val lastHttpStatus = new AtomicReference[String]("none")
    val observed = new AtomicInteger(0)

  private final class WarsawFeedMetrics:
    val status = new AtomicReference[Option[ProviderIngestionFeedStatus]](None)
    val observed = new AtomicInteger(0)

  private val OperationOutcomes = KrakowOperationOutcomes

  private def outcomeCounters(): Map[TelemetryOutcome, LongAdder] =
    TelemetryOutcome.values.map(_ -> new LongAdder).toMap

  private def phaseCounters(): Map[ScheduleImportMetricPhase, LongAdder] =
    ScheduleImportMetricPhase.values.map(_ -> new LongAdder).toMap

  private final case class Timing(count: Long, seconds: Double):
    def record(duration: FiniteDuration): Timing =
      Timing(count + 1L, seconds + duration.toNanos / 1e9)

  private object Timing:
    val zero = Timing(0L, 0.0)

  private final case class ProbeStatus(up: Boolean, latency: Timing)
  private final case class State(
      probes: Map[Dependency, ProbeStatus],
      requests: Map[String, Timing]
  )

  private final class DurationCounter:
    val count = new LongAdder
    val seconds = new DoubleAdder
    def record(nanos: Long): Unit =
      count.increment()
      seconds.add(math.max(0L, nanos).toDouble / 1e9)

  private final class FixedHistogram:
    private val finiteBounds =
      Vector(
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 3.0, 4.0, 5.0, 10.0,
        30.0, 60.0, 120.0, 300.0
      )
    private val boundCounters = finiteBounds.map(_ -> new LongAdder)
    private val infinity = new LongAdder
    private val count = new LongAdder
    private val seconds = new DoubleAdder

    def record(nanos: Long): Unit =
      val value = math.max(0L, nanos).toDouble / 1e9
      count.increment()
      seconds.add(value)
      boundCounters.foreach { case (bound, counter) =>
        if value <= bound then counter.increment()
      }
      infinity.increment()

    def render(name: String, labels: String): List[String] =
      boundCounters.map { case (bound, counter) =>
        val renderedBound =
          BigDecimal(bound).bigDecimal.stripTrailingZeros.toPlainString
        s"${name}_bucket{$labels,le=\"$renderedBound\"} ${counter.sum()}"
      }.toList ++ List(
        s"${name}_bucket{$labels,le=\"+Inf\"} ${infinity.sum()}",
        s"${name}_count{$labels} ${count.sum()}",
        s"${name}_sum{$labels} ${seconds.sum()}"
      )

  private final case class StorageGauge(
      sampledAt: Option[Instant],
      allocatedBytes: Long,
      allocatedAvailable: Boolean,
      acceptedState: String,
      evidenceState: String,
      activeReservedBytes: Long,
      activeConsumedBytes: Long,
      uncoveredGrowthBytes: Long
  ):
    def render(now: Instant): List[String] =
      val age = sampledAt
        .map(sample =>
          math
            .max(0L, java.time.Duration.between(sample, now).toSeconds)
            .toDouble
        )
        .getOrElse(Double.NaN)
      val fresh = sampledAt.exists(sample =>
        !sample.isAfter(now) &&
          java.time.Duration.between(sample, now).toSeconds < 300L
      )
      val states = List(
        "missing",
        "complete",
        "partial",
        "unavailable",
        "invalid"
      )
        .map { value =>
          s"toolycity_storage_last_accepted_measurement_state{state=\"$value\"} ${
              if acceptedState == value then 1 else 0
            }"
        }
      val evidence = List(
        "accepted",
        "missing",
        "invalid",
        "stale",
        "incomplete",
        "identity_mismatch",
        "database_unavailable",
        "capacity_limited",
        "invalid_request",
        "other"
      ).map { value =>
        s"toolycity_storage_evidence_state{state=\"$value\"} ${
            if evidenceState == value then 1 else 0
          }"
      }
      states ++ evidence ++ List(
        s"toolycity_storage_last_accepted_measurement_age_seconds $age",
        s"toolycity_storage_last_accepted_measurement_fresh ${
            if fresh then 1 else 0
          }",
        s"toolycity_storage_observed_allocated_bytes ${
            if allocatedAvailable then allocatedBytes else 0L
          }",
        s"toolycity_storage_observed_allocated_bytes_available ${
            if allocatedAvailable then 1 else 0
          }",
        s"toolycity_storage_active_reserved_bytes $activeReservedBytes",
        s"toolycity_storage_active_consumed_bytes $activeConsumedBytes",
        s"toolycity_storage_uncovered_growth_bytes $uncoveredGrowthBytes"
      )

  private object StorageGauge:
    val empty = StorageGauge(
      None,
      0L,
      false,
      "missing",
      "missing",
      0L,
      0L,
      0L
    )

  def create(
      logger: Logger[IO],
      snapshot: ProbeSnapshot
  ): IO[RuntimeMetrics] =
    Ref
      .of[IO, State](State(Map.empty, Map.empty))
      .map(new RuntimeMetrics(_, logger, snapshot))
