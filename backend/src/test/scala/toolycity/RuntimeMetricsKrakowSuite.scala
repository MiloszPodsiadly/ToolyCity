package toolycity

import cats.effect.IO
import munit.CatsEffectSuite
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.provider.krakow.*
import toolycity.realtime.RealtimeEventConsumer

final class RuntimeMetricsKrakowSuite extends CatsEffectSuite:
  test("Krakow provider metrics use bounded labels and retain unknown ages") {
    val feed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    val state = KrakowFeedOperationalState(
      feedId = feed.id,
      dataset = "A",
      feedKind = KrakowFeedKind.VehiclePositions.key,
      lastAttemptAt = Some(java.time.Instant.parse("2026-12-19T12:00:00Z")),
      lastSuccessfulTransportAt = Some(
        java.time.Instant.parse("2026-12-19T12:00:00Z")
      ),
      lastTransportSucceeded = true,
      lastHttpStatus = Some(200),
      lastAcceptedParseAt =
        Some(java.time.Instant.parse("2026-12-19T12:00:00Z")),
      lastNewAcceptedSnapshotAt = Some(
        java.time.Instant.parse("2026-12-19T12:00:00Z")
      ),
      sourceFeedTimestamp = None,
      sourceTimestampAge = None,
      staticServiceStart = None,
      staticServiceEnd = None,
      staticTimeZone = None,
      staticDateCoverage = KrakowStaticDateCoverage.NotApplicable,
      oldestEntityObservedAt = Some(
        java.time.Instant.parse("2026-12-19T11:58:30Z")
      ),
      newestEntityObservedAt = Some(
        java.time.Instant.parse("2026-12-19T11:58:30Z")
      ),
      entityCount = 2L,
      freshnessAge = Some(90.seconds),
      freshnessPolicy = Some(90.seconds),
      freshness = KrakowFeedFreshness.Fresh,
      lastGoodFreshness = Some(KrakowFeedFreshness.Fresh),
      timestampQuality = KrakowTimestampQuality.Valid,
      completeness = None,
      resolvedReferenceCount = 1L,
      unresolvedReferenceCount = 1L,
      knownOptionalFieldCount = 3L,
      unknownOptionalFieldCount = 0L,
      rejectedEntityCount = None,
      omittedEntityCount = None,
      bytes = 16L,
      fetchDuration = 300.millis,
      parseDuration = 100.millis,
      resolutionDuration = None,
      lastOutcome = "normalized",
      possibleDuplicateScopeEvidence = false
    )
    val report = KrakowValidationSessionReport(
      elapsed = 500.millis,
      attempts = 2,
      bytes = 16L,
      maxConcurrency = 1,
      stopReason = "completed",
      feeds = Vector(
        KrakowValidationFeedResult(
          "A",
          KrakowFeedKind.VehiclePositions.key,
          attempts = 2,
          bytes = 16L,
          httpStatus = Some(200),
          elapsed = 500.millis,
          outcome = "normalized",
          normalizedEntities = Some(2L),
          parseDuration = 100.millis,
          fetchDuration = 300.millis
        ),
        KrakowValidationFeedResult(
          "A",
          KrakowFeedKind.VehiclePositions.key,
          attempts = 0,
          bytes = 0L,
          httpStatus = None,
          elapsed = Duration.Zero,
          outcome = "vehicle_id=veh-001",
          normalizedEntities = None
        )
      ),
      operationalStates = Vector(state)
    )

    for
      snapshot <- ProbeSnapshot.create(1.minute)
      metrics <- RuntimeMetrics.create(
        Slf4jLogger.getLoggerFromName[IO]("toolycity-krakow-metrics-test"),
        snapshot
      )
      _ = metrics.recordKrakowValidation(report)
      rendered = metrics.renderKrakowProviderMetrics
    yield
      assert(rendered.contains("outcome=\"normalized\"} 1"))
      assert(rendered.contains("outcome=\"other\"} 1"))
      assert(
        rendered.contains(
          "http_attempts_total{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\"} 2"
        )
      )
      assert(
        rendered.contains(
          "wire_bytes_total{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\"} 16"
        )
      )
      assert(
        rendered.contains(
          "accepted_entities_total{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\"} 2"
        )
      )
      assert(
        rendered.contains(
          "entity_age_seconds{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\"} 90.0"
        )
      )
      assert(
        rendered.contains(
          "source_timestamp_age_seconds{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\"} NaN"
        )
      )
      assert(
        rendered.contains(
          "last_http_status{provider=\"ztp_krakow\",dataset=\"A\",feed_kind=\"vehicle-positions\",status=\"200\"} 1"
        )
      )
      assert(!rendered.contains("veh-001"))
      assert(!rendered.contains("gtfs.ztp.krakow.pl"))
  }

  test("realtime metrics use fixed labels and bounded stage histograms") {
    for
      snapshot <- ProbeSnapshot.create(1.minute)
      metrics <- RuntimeMetrics.create(
        Slf4jLogger.getLoggerFromName[IO]("toolycity-realtime-metrics-test"),
        snapshot
      )
      _ = metrics.realtimeEventCompleted("vehicle", "applied")
      _ = metrics.realtimeEventCompleted("vehicle-opaque-id", "applied")
      _ = metrics.realtimeStageCompleted(
        "consumer_processing",
        75.millis.toNanos
      )
      _ = metrics.realtimeStageCompleted(
        "consumer_batch_permit_wait",
        8.millis.toNanos
      )
      _ = metrics.realtimeVehicleBatchCompleted(3, 20.millis.toNanos)
      _ = metrics.realtimeVehicleBatchFallback(2, 30.millis.toNanos)
      _ = metrics.apiStreamFirstFrameEmitted(40.millis.toNanos)
      _ = metrics.apiResponseFirstChunk("vehicles", 25.millis.toNanos)
      _ = metrics.apiResponseBodyTerminated(
        "vehicles",
        60.millis.toNanos,
        768L
      )
      _ = metrics.realtimeReceiptCleanupCycleCompleted(
        deletedRows = 320,
        workRemains = true,
        oldestDueAgeSeconds = Some(12L),
        elapsedNanos = 250.millis.toNanos
      )
      _ = metrics.stageCompleted(
        "database_transaction_commit",
        20.millis.toNanos
      )
      _ = metrics.stageCompleted("unbounded-provider-label", 1.second.toNanos)
      _ = metrics.realtimeProjectionBacklog(9L, Some(4.seconds.toNanos))
      _ = metrics.realtimeProjectionReconciliationCompleted(7)
      _ = metrics.realtimeProjectionWriteStarted()
      _ = metrics.realtimeProjectionWriteStarted()
      _ = metrics.realtimeProjectionWriteFinished()
      _ = metrics.realtimeKafkaConsumerSnapshot(5, Some(12L))
      _ = metrics.realtimeKafkaOffsetGapDetected()
      _ = metrics.realtimeKafkaPartitionEventCommitted(
        RealtimeEventConsumer.VehicleTopic,
        0
      )
      _ = metrics.realtimeKafkaConsumerPartitionSnapshot(
        RealtimeEventConsumer.VehicleTopic,
        0,
        Some(7L)
      )
      rendered <- metrics.renderedMetrics
    yield
      assert(
        rendered.contains(
          "toolycity_realtime_events_total{family=\"vehicle\",outcome=\"applied\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_bucket{stage=\"consumer_processing\",le=\"0.1\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_bucket{stage=\"consumer_batch_permit_wait\",le=\"0.01\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_consumer_vehicle_batches_total 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_consumer_vehicle_batch_events_total 3"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_consumer_vehicle_batch_fallbacks_total 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_consumer_vehicle_batch_fallback_events_total 2"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_consumer_vehicle_batch_size_total{size=\"3\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_api_stream_first_frame_emission_seconds_bucket{scope=\"vehicles\",le=\"0.05\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_api_response_first_chunk_emission_seconds_count{endpoint=\"vehicles\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_api_response_body_emitted_bytes_total{endpoint=\"vehicles\"} 768"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_receipt_cleanup_deleted_rows_total 320"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_receipt_cleanup_oldest_due_age_seconds 12"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_count{stage=\"receipt_cleanup_sweep\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_count{stage=\"consumer_processing\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_count{stage=\"database_transaction_commit\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_stage_duration_seconds_count{stage=\"projection_pending_age\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_projection_pending_keys_high_water 9"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_projection_reconciliation_pages_total 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_projection_reconciliation_items_total 7"
        )
      )
      assert(
        rendered.contains(
          "toolycity_realtime_projection_oldest_pending_age_high_water_seconds 4.0"
        )
      )
      assert(
        rendered.contains("toolycity_realtime_projection_active_redis_writes 1")
      )
      assert(
        rendered.contains(
          "toolycity_realtime_projection_redis_writes_high_water 2"
        )
      )
      assert(!rendered.contains("unbounded-provider-label"))
      assert(rendered.contains("toolycity_kafka_consumer_lag_records 12"))
      assert(
        rendered.contains("toolycity_kafka_consumer_assigned_partitions 5")
      )
      assert(rendered.contains("toolycity_kafka_consumer_offset_gap 1"))
      assert(
        rendered.contains(
          "toolycity_kafka_consumer_partition_events_total{topic=\"toolycity.vehicle.observed.v1\",partition=\"0\"} 1"
        )
      )
      assert(
        rendered.contains(
          "toolycity_kafka_consumer_partition_lag_records{topic=\"toolycity.vehicle.observed.v1\",partition=\"0\"} 7"
        )
      )
      assert(rendered.contains("toolycity_kafka_consumer_offset_gaps_total 1"))
      assert(!rendered.contains("vehicle-opaque-id"))
  }
