package toolycity.realtime

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import java.time.Instant
import scala.concurrent.duration.*
import toolycity.Cache
import toolycity.IntegrationServices
import toolycity.persistence.RealtimeProjectionTarget

final class RealtimePipelinePerformanceProfileSuite
    extends munit.CatsEffectSuite:
  private val baseTime = Instant.parse("2026-12-22T12:00:00Z")
  private val sourceOrderOrdering: Ordering[(Instant, Int)] =
    new Ordering[(Instant, Int)]:
      def compare(left: (Instant, Int), right: (Instant, Int)): Int =
        val byTime = left._1.compareTo(right._1)
        if byTime == 0 then Integer.compare(left._2, right._2) else byTime

  test("five-region traffic selection keeps the 80/10/10 event mix balanced") {
    val profile = RealtimePipelinePerformanceProfile.Profile(
      name = "mixed-selection-test",
      warmupEvents = 0,
      measuredEvents = 500,
      vehicles = 10,
      interval = 2.millis,
      timeout = 1.minute,
      minimumFreeBytes = 0L,
      traffic =
        RealtimePipelinePerformanceProfile.TrafficProfile.FiveRegionMixed
    )
    val selected = (0 until profile.measuredEvents).map(index =>
      RealtimePipelinePerformanceProfile.trafficSelection(profile, index)
    )

    assertEquals(
      selected.count(_.family == RealtimeEventFamily.VehicleObserved),
      400
    )
    assertEquals(
      selected.count(_.family == RealtimeEventFamily.TripUpdated),
      50
    )
    assertEquals(
      selected.count(_.family == RealtimeEventFamily.ServiceAlertUpdated),
      50
    )
    (0 until profile.regionCount).foreach { regionIndex =>
      val regional = selected.filter(_.regionIndex == regionIndex)
      assertEquals(regional.size, 100)
      assertEquals(
        regional.count(_.family == RealtimeEventFamily.VehicleObserved),
        80
      )
      assertEquals(
        regional.count(_.family == RealtimeEventFamily.TripUpdated),
        10
      )
      assertEquals(
        regional.count(_.family == RealtimeEventFamily.ServiceAlertUpdated),
        10
      )
      assert(regional.forall(_.regionalScope))
      assertEquals(regional.map(_.vehicle).distinct.size, profile.vehicles)
    }
    val scopedVehicleIds = (for
      regionIndex <- 0 until profile.regionCount
      vehicle <- 0 until profile.vehicles
    yield RealtimePipelinePerformanceProfile
      .scopedVehicleKey(vehicle, regionIndex)
      .vehicleId)
    assertEquals(
      scopedVehicleIds.distinct.size,
      profile.regionCount * profile.vehicles
    )
    assertEquals(
      RealtimePublisherFixtures.performanceRegions
        .map(_.networkId)
        .distinct
        .size,
      profile.regionCount
    )
    assertEquals(
      selected
        .slice(0, 10)
        .filter(_.family == RealtimeEventFamily.VehicleObserved)
        .map(_.vehicle),
      (0 until 8).toVector
    )
    assertEquals(
      selected
        .slice(50, 60)
        .filter(_.family == RealtimeEventFamily.VehicleObserved)
        .map(_.vehicle),
      (8 until 16).map(_ % profile.vehicles).toVector
    )
  }

  test("mixed projection decoding enforces the vehicle region coordinates") {
    val regionIndex = 3
    val region = RealtimePublisherFixtures.performanceRegions(regionIndex)
    val key =
      RealtimePipelinePerformanceProfile.scopedVehicleKey(7, regionIndex)
    val timestamp = baseTime.toString
    val payload =
      s"""{"providerId":"${RealtimePublisherFixtures.providerId.value}","datasetId":"${RealtimePublisherFixtures.datasetId.value}","namespaceKind":"dataset","namespace":"${RealtimePublisherFixtures.namespace.value}","vehicleId":"${key.vehicleId}","position":{"longitude":${region.longitude},"latitude":${region.latitude}},"positionObservedAt":"$timestamp","positionReceivedAt":"$timestamp","revision":1}"""

    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(
          payload,
          key.vehicleId,
          regionIndex,
          regionalScope = true
        )
        .isRight
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(
          payload,
          key.vehicleId,
          expectedRegionIndex = 0,
          regionalScope = true
        )
        .isLeft
    )
  }

  test("public HTTP load validator enforces SSE region and cursor continuity") {
    val snapshot =
      """{"schemaVersion":1,"regionId":"warsaw","snapshotCursor":"c1","asOf":"2026-12-22T12:00:00Z","complete":true,"status":"available","vehicles":[]}"""
    val first = RealtimePublicHttpLoad.validateFrame(
      "warsaw",
      "snapshot",
      "c1",
      snapshot,
      None
    )
    assertEquals(first.map(_.nextCursor), Right(Some("c1")))
    assert(
      RealtimePublicHttpLoad
        .validateFrame("krakow", "snapshot", "c1", snapshot, None)
        .isLeft
    )

    val delta =
      """{"schemaVersion":1,"regionId":"warsaw","fromCursor":"c1","toCursor":"c2","asOf":"2026-12-22T12:00:01Z","upserts":[],"removedVehicleIds":[]}"""
    val next = RealtimePublicHttpLoad.validateFrame(
      "warsaw",
      "delta",
      "c2",
      delta,
      Some("c1")
    )
    assertEquals(next.map(_.nextCursor), Right(Some("c2")))
    assert(
      RealtimePublicHttpLoad
        .validateFrame("warsaw", "delta", "c2", delta, Some("c0"))
        .isLeft
    )
  }

  private def attempt(
      index: Int,
      vehicle: Int,
      receivedAt: Instant,
      ackAt: FiniteDuration = 10.millis
  ): RealtimePipelinePerformanceProfile.Attempt =
    RealtimePipelinePerformanceProfile.Attempt(
      index,
      vehicle,
      receivedAt,
      0.nanos,
      1.millis,
      Some(2.millis),
      Some(5.millis),
      Some(f"$index%064x"),
      None,
      Some(ackAt),
      Some((ackAt - 5.millis).toNanos),
      None
    )

  private def sample(
      vehicle: Int,
      index: Int,
      receivedAt: Instant,
      at: FiniteDuration,
      revision: Long = 1L
  ): RealtimePipelinePerformanceProfile.VisibilitySample =
    RealtimePipelinePerformanceProfile.VisibilitySample(
      vehicle,
      RealtimePipelinePerformanceProfile.scopedVehicleKey(vehicle),
      index,
      revision,
      at,
      receivedAt,
      0L
    )

  private def projection(
      attempts: Vector[RealtimePipelinePerformanceProfile.Attempt],
      samples: Vector[RealtimePipelinePerformanceProfile.VisibilitySample]
  ): RealtimePipelinePerformanceProfile.ProjectionResult =
    RealtimePipelinePerformanceProfile.buildProjectionResult(
      attempts.map(value => value.index -> value).toMap,
      samples.map(value => value.eventIndex -> value).toMap,
      0,
      Vector.empty,
      Vector.empty,
      0L
    )

  test("keeps first readability timing independent across vehicle keys") {
    val first = attempt(10, 0, baseTime)
    val unrelated = attempt(11, 1, baseTime.plusMillis(5))
    val result = projection(
      Vector(first, unrelated),
      Vector(
        sample(0, 10, first.receivedAt, 50.millis),
        sample(1, 11, unrelated.receivedAt, 2.seconds)
      )
    )

    assertEquals(result.visible, 2)
    assertEquals(result.exactVisible, 2)
    assertEquals(result.superseded, 0)
    assertEquals(
      result.latencyNanos,
      Vector(48.millis.toNanos, 1998.millis.toNanos)
    )
    assertEquals(
      result.publisherStartLatencyNanos,
      Vector(45.millis.toNanos, 1995.millis.toNanos)
    )
    assertEquals(
      result.scheduledLatencyNanos,
      Vector(50.millis.toNanos, 2.seconds.toNanos)
    )
  }

  test("admission latency includes queue wait and retains a pre-ack GET") {
    val queued = attempt(15, 0, baseTime).copy(
      scheduledAt = 0.nanos,
      checkedAt = 100.millis,
      admittedAt = Some(100.millis),
      startedAt = Some(900.millis),
      brokerAckAt = Some(1300.millis)
    )
    val result = projection(
      Vector(queued),
      Vector(sample(0, 15, queued.receivedAt, 1200.millis))
    )

    assertEquals(result.latencyNanos, Vector(1100.millis.toNanos))
    assertEquals(result.scheduledLatencyNanos, Vector(1200.millis.toNanos))
    assertEquals(result.publisherStartLatencyNanos, Vector(300.millis.toNanos))
    assertEquals(result.ackToReadableNanos, Vector((-100).millis.toNanos))
  }

  test("does not turn a GET before admission into a zero latency pass") {
    val lateAdmission = attempt(16, 0, baseTime).copy(
      scheduledAt = 0.nanos,
      admittedAt = Some(100.millis),
      startedAt = Some(110.millis),
      brokerAckAt = Some(120.millis)
    )
    val result = projection(
      Vector(lateAdmission),
      Vector(sample(0, 16, lateAdmission.receivedAt, 50.millis))
    )

    assertEquals(result.visible, 0)
    assertEquals(result.unresolvedEventIndexes, Vector(16))
    assertEquals(result.invalidTimingSamples, 1L)
  }

  test("keeps scheduled lateness in the scheduled-to-readable metric") {
    val lateOffer = attempt(18, 0, baseTime).copy(
      scheduledAt = 100.millis,
      checkedAt = 900.millis,
      admittedAt = Some(900.millis),
      startedAt = Some(1000.millis),
      brokerAckAt = Some(1050.millis)
    )
    val result = projection(
      Vector(lateOffer),
      Vector(sample(0, 18, lateOffer.receivedAt, 1200.millis))
    )

    assertEquals(result.latencyNanos, Vector(300.millis.toNanos))
    assertEquals(result.scheduledLatencyNanos, Vector(1100.millis.toNanos))
    assertEquals(result.invalidTimingSamples, 0L)
  }

  test("does not qualify an unacknowledged or wrong-scope source") {
    val olderAccepted = attempt(19, 0, baseTime)
    val newerRejected = attempt(20, 0, baseTime.plusMillis(5)).copy(
      eventId = None,
      failure = Some("publish_failed")
    )
    val wrongScopeAccepted = attempt(21, 1, baseTime.plusMillis(10))
    val result = projection(
      Vector(olderAccepted, newerRejected, wrongScopeAccepted),
      Vector(
        sample(0, 20, newerRejected.receivedAt, 50.millis),
        sample(1, 21, wrongScopeAccepted.receivedAt, 60.millis).copy(
          key = RealtimePipelinePerformanceProfile
            .scopedVehicleKey(1)
            .copy(namespace = "another-feed")
        )
      )
    )

    assertEquals(result.visible, 0)
    assertEquals(result.unresolvedEventIndexes, Vector(19, 21))
  }

  test("ignores duplicate observations and rejects a regressing Redis state") {
    val older = attempt(22, 0, baseTime)
    val newer = attempt(23, 0, baseTime.plusMillis(5))
    val tracked = RealtimePipelinePerformanceProfile
      .ProjectionIndex()
      .updateAttempt(older)
      .updateAttempt(newer)
    val latestRead = tracked.observe(
      0,
      RealtimePipelinePerformanceProfile.ReadableVehicleState(
        newer.receivedAt,
        2L
      ),
      30.millis,
      0L
    )
    val duplicate = latestRead.observe(
      0,
      RealtimePipelinePerformanceProfile.ReadableVehicleState(
        newer.receivedAt,
        2L
      ),
      40.millis,
      0L
    )
    val regressed = duplicate.observe(
      0,
      RealtimePipelinePerformanceProfile.ReadableVehicleState(
        older.receivedAt,
        1L
      ),
      50.millis,
      0L
    )
    val result = regressed.toProjectionResult(3, Vector.empty, Vector.empty)

    assertEquals(duplicate.samplesByEvent.size, 1)
    assertEquals(duplicate.samplesByEvent(23).observedAt, 30.millis)
    assertEquals(result.visible, 2)
    assertEquals(result.invalidRevisionSamples, 1L)
  }

  test("retains an observation that races acknowledgement registration") {
    val pending = attempt(17, 0, baseTime).copy(eventId = None)
    val observed = RealtimePipelinePerformanceProfile
      .ProjectionIndex()
      .updateAttempt(pending)
      .observe(
        0,
        RealtimePipelinePerformanceProfile.ReadableVehicleState(
          pending.receivedAt,
          1L
        ),
        20.millis,
        0L
      )
    val accepted =
      observed.updateAttempt(pending.copy(eventId = Some("durable")))
    val result = accepted.toProjectionResult(0, Vector.empty, Vector.empty)

    assert(accepted.allLatestAcceptedVisible(1))
    assertEquals(result.visible, 1)
    assertEquals(result.latencyNanos, Vector(18.millis.toNanos))
  }

  test(
    "matches an exhaustive oracle across deterministic mixed and reordered fixtures"
  ) {
    val random = new scala.util.Random(0x6002)
    for _ <- 0 until 120 do
      val count = 1 + random.nextInt(36)
      val attempts = Vector.tabulate(count) { index =>
        val vehicle =
          if random.nextInt(4) == 0 then random.nextInt(4)
          else 0
        val schedule = index.toLong * 5L
        attempt(index, vehicle, baseTime.plusNanos(index.toLong + 1L)).copy(
          scheduledAt = schedule.millis,
          checkedAt = (schedule + 1L).millis,
          admittedAt = Some((schedule + 2L).millis),
          startedAt = Some((schedule + 3L).millis),
          eventId = Option.when(random.nextInt(5) != 0)(s"durable-$index"),
          brokerAckAt = Some((schedule + 4L).millis)
        )
      }
      val accepted = attempts.filter(_.eventId.nonEmpty)
      val samples = random
        .shuffle(accepted)
        .take(random.nextInt(accepted.size + 1))
        .map { source =>
          val observationMillis =
            source.scheduledAt.toMillis + 20L + random.nextInt(20)
          val key =
            if random.nextInt(12) == 0 then
              RealtimePipelinePerformanceProfile
                .scopedVehicleKey(source.vehicle)
                .copy(namespace = "wrong-scope")
            else
              RealtimePipelinePerformanceProfile.scopedVehicleKey(
                source.vehicle
              )
          sample(
            source.vehicle,
            source.index,
            source.receivedAt,
            observationMillis.millis,
            revision = 1L
          ).copy(key = key)
        }
      val attemptMap = attempts.map(value => value.index -> value).toMap
      val sampleMap = samples.map(value => value.eventIndex -> value).toMap
      val actual = RealtimePipelinePerformanceProfile.buildProjectionResult(
        attemptMap,
        sampleMap,
        0,
        Vector.empty,
        Vector.empty,
        0L
      )
      val expected = referenceProjection(attemptMap, sampleMap)
      assertEquals(actual, expected)
  }

  test(
    "counts a proven newer same-key revision as supersession and leaves missing data unresolved"
  ) {
    val older = attempt(20, 0, baseTime)
    val newer = attempt(21, 0, baseTime.plusMillis(5), 20.millis)
    val unrelated = attempt(22, 1, baseTime.plusMillis(10))
    val result = projection(
      Vector(older, newer, unrelated),
      Vector(sample(0, 21, newer.receivedAt, 2.seconds, revision = 2L))
    )

    assertEquals(result.visible, 2)
    assertEquals(result.exactVisible, 1)
    assertEquals(result.superseded, 1)
    assertEquals(result.unresolvedEventIndexes, Vector(22))
  }

  test(
    "unrelated keys and warmup-only revisions cannot satisfy measured events"
  ) {
    val measured = attempt(1000, 0, baseTime.plusSeconds(10))
    val otherVehicle = attempt(1001, 1, baseTime.plusSeconds(11))
    val result = projection(
      Vector(measured, otherVehicle),
      Vector(
        sample(0, 0, baseTime, 30.millis),
        sample(1, 1001, otherVehicle.receivedAt, 40.millis)
      )
    )

    assertEquals(result.visible, 1)
    assertEquals(result.unresolvedEventIndexes, Vector(1000))
  }

  test("rejects wrong-scope, wrong-identity and noncanonical Redis payloads") {
    val vehicleId = "perf-vehicle-00001"
    val timestamp = baseTime.toString
    val valid = projectionPayload(vehicleId, timestamp)
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(valid, vehicleId)
        .isRight
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(
          valid.replace(
            RealtimePublisherFixtures.providerId.value,
            "other-provider"
          ),
          vehicleId
        )
        .isLeft
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(valid, "perf-vehicle-00002")
        .isLeft
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(valid.replace("21.01", "22.01"), vehicleId)
        .isLeft
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(
          valid.replace("\"revision\":1", "\"revision\":0"),
          vehicleId
        )
        .isLeft
    )
    assert(
      RealtimePipelinePerformanceProfile
        .decodeReadableVehicle(
          valid.replace(",\"revision\":1", ""),
          vehicleId
        )
        .isLeft
    )
  }

  test("requires Redis revisions to advance with source ordering") {
    val previous = sample(0, 1, baseTime, 10.millis, revision = 2L)
    assert(
      RealtimePipelinePerformanceProfile.validRevisionTransition(
        Some(previous),
        baseTime.plusMillis(5),
        3L
      )
    )
    assert(
      RealtimePipelinePerformanceProfile.validRevisionTransition(
        Some(previous),
        baseTime,
        2L
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.validRevisionTransition(
        Some(previous),
        baseTime,
        3L
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.validRevisionTransition(
        Some(previous),
        baseTime.plusMillis(5),
        2L
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.validRevisionTransition(
        Some(previous),
        baseTime.minusMillis(1),
        3L
      )
    )
  }

  test(
    "PASS requires exact offered load, complete samples and direct broker lag"
  ) {
    val complete = RealtimePipelinePerformanceProfile.PassFacts(
      expectedOffers = 6000,
      acceptedOffers = 6000,
      failedOffers = 0,
      invalidSamples = 0L,
      acknowledgedRate = 196.0,
      minimumRate = 190.0,
      allDurable = true,
      readableSamples = 6000,
      unresolvedSamples = 0,
      latestKeys = 1000,
      expectedLatestKeys = 1000,
      latencySamples = 6000,
      expectedLatencySamples = 6000,
      p95Nanos = 2.seconds.toNanos,
      p99Nanos = 3.seconds.toNanos,
      sampledEndLag = 169L,
      directEndLag = 0L,
      offsetMismatches = 0,
      matchedReceipts = 7000,
      expectedReceipts = 7000,
      duplicateOutcomes = 0L,
      receiptMismatches = 0,
      healthy = true
    )
    assert(RealtimePipelinePerformanceProfile.passes(complete))
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(acceptedOffers = 5700)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(failedOffers = 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(invalidSamples = 1L)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(acknowledgedRate = 189.9)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(readableSamples = 5999)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(latencySamples = 5999)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(unresolvedSamples = 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(latestKeys = 999)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(p95Nanos = 3.seconds.toNanos + 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(p99Nanos = 4.seconds.toNanos + 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(matchedReceipts = 6999)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(receiptMismatches = 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(duplicateOutcomes = 1L)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(directEndLag = 1L)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(offsetMismatches = 1)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(complete.copy(healthy = false))
    )
    // Sampled lag is advisory and may be stale; direct broker offsets decide PASS.
    assert(
      RealtimePipelinePerformanceProfile.passes(
        complete.copy(sampledEndLag = 169L)
      )
    )
    assert(
      !RealtimePipelinePerformanceProfile.passes(
        complete.copy(sampledEndLag = 0L, directEndLag = 1L)
      )
    )
  }

  test("percentiles use nearest-rank and an empty cohort cannot meet a gate") {
    val measurements = (1L to 100L).map(_.millis.toNanos).toVector
    assertEquals(
      RealtimePipelinePerformanceProfile.percentile(measurements, 0.50),
      50.millis.toNanos
    )
    assertEquals(
      RealtimePipelinePerformanceProfile.percentile(measurements, 0.95),
      95.millis.toNanos
    )
    assertEquals(
      RealtimePipelinePerformanceProfile.percentile(measurements, 0.99),
      99.millis.toNanos
    )
    assertEquals(
      RealtimePipelinePerformanceProfile.percentile(Vector.empty, 0.95),
      Long.MaxValue
    )
    assertEquals(
      projection(Vector.empty, Vector.empty).latencyNanos,
      Vector.empty
    )
  }

  test("observer fibers are canceled with their Resource scope") {
    for
      observerStarted <- Deferred[IO, Unit]
      cleanupCompleted <- Deferred[IO, Unit]
      observer = Resource
        .make(IO.unit)(_ => cleanupCompleted.complete(()).void)
        .use(_ => observerStarted.complete(()).void *> IO.never[Unit])
      _ <- RealtimePipelinePerformanceProfile
        .withObserver(observer)(_ => observerStarted.get)
      _ <- cleanupCompleted.get.timeout(1.second)
    yield ()
  }

  test("mixed retention progress needs publisher overlap in every region") {
    val active = attempt(40, 0, baseTime).copy(
      startedAt = Some(10.millis),
      brokerAckAt = Some(30.millis)
    )
    val gate = RealtimePipelinePerformanceProfile.mixedProgressGatePassed
    val details = Vector(1, 1)
    val finalized = Vector(1, 1)
    val unmatchedStart = Vector(2, 2)
    val unmatchedDeleted = Vector(2, 2)

    assert(
      !gate(
        Some(5.millis),
        Vector(active),
        details,
        finalized,
        unmatchedDeleted,
        unmatchedStart,
        2
      )
    )
    assert(
      !gate(
        Some(35.millis),
        Vector(active),
        details,
        finalized,
        unmatchedDeleted,
        unmatchedStart,
        2
      )
    )
    assert(
      !gate(
        Some(20.millis),
        Vector(active),
        details,
        finalized,
        Vector(0, 0),
        unmatchedStart,
        2
      )
    )
    assert(
      !gate(
        Some(20.millis),
        Vector(active),
        details,
        finalized,
        Vector(2, 0),
        unmatchedStart,
        2
      )
    )
    assert(
      !gate(
        Some(20.millis),
        Vector(active),
        Vector(1, 0),
        finalized,
        unmatchedDeleted,
        unmatchedStart,
        2
      )
    )
    assert(
      !gate(
        Some(20.millis),
        Vector(active),
        details,
        Vector(1, 0),
        unmatchedDeleted,
        unmatchedStart,
        2
      )
    )
    assert(
      gate(
        Some(20.millis),
        Vector(active),
        details,
        finalized,
        unmatchedDeleted,
        unmatchedStart,
        2
      )
    )
  }

  test("mixed retention progress fails when measured traffic ends first") {
    for
      trafficEnded <- Deferred[IO, Unit]
      result <- RealtimePipelinePerformanceProfile
        .awaitBeforeTrafficEnds(IO.never[Int], trafficEnded)
        .start
      _ <- trafficEnded.complete(())
      failure <- result.joinWithNever.attempt
    yield assert(
      failure.left.toOption.exists(_.getMessage.contains("traffic ended"))
    )
  }

  test("mixed retention gate cancellation releases its active work") {
    for
      trafficEnded <- Deferred[IO, Unit]
      workStarted <- Deferred[IO, Unit]
      cleanupCompleted <- Deferred[IO, Unit]
      work = Resource
        .make(workStarted.complete(()).void)(_ =>
          cleanupCompleted.complete(()).void
        )
        .use(_ => IO.never[Int])
      fiber <- RealtimePipelinePerformanceProfile
        .awaitBeforeTrafficEnds(work, trafficEnded)
        .start
      _ <- workStarted.get
      _ <- fiber.cancel
      _ <- cleanupCompleted.get.timeout(1.second)
    yield ()
  }

  test("projection payload lifetime is reduced by the read-to-apply delay") {
    assertEquals(
      RealtimeProjectionWorker.remainingPayloadTtlMillis(1000L, 125L),
      875L
    )
    assertEquals(
      RealtimeProjectionWorker.remainingPayloadTtlMillis(1000L, 1000L),
      0L
    )
    assertEquals(
      RealtimeProjectionWorker.remainingPayloadTtlMillis(1000L, 1500L),
      0L
    )
    assertEquals(
      RealtimeProjectionWorker.remainingPayloadTtlMillis(1000L, -10L),
      1000L
    )
  }

  test(
    "Redis projection CAS compares revisions above Lua's exact integer range"
  ) {
    IntegrationServices.redis.use { case (_, cacheConfig) =>
      Cache.resource(cacheConfig).use { redis =>
        val target = RealtimeProjectionTarget.Vehicle(
          RealtimePublisherFixtures.providerId.value,
          "dataset",
          RealtimePublisherFixtures.namespace.value,
          s"revision-${java.util.UUID.randomUUID()}"
        )
        val (revisionKey, valueKey) = RealtimeProjectionWorker.redisKeys(
          target,
          1L
        )
        val newest = "9223372036854775807"
        val older = "9223372036854775806"
        val script = RealtimeProjectionWorker.revisionSafeWrite
        for
          applied <- redis.eval(
            script,
            dev.profunktor.redis4cats.effects.ScriptOutputType.Integer,
            List(revisionKey, valueKey),
            List(newest, "300", "1", "300", "newest")
          )
          stale <- redis.eval(
            script,
            dev.profunktor.redis4cats.effects.ScriptOutputType.Integer,
            List(revisionKey, valueKey),
            List(older, "300", "1", "300", "stale")
          )
          marker <- redis.get(revisionKey)
          payload <- redis.get(valueKey)
          _ <- IO {
            assertEquals(applied, 1L)
            assertEquals(stale, 0L)
            assertEquals(marker, Some(newest))
            assertEquals(payload, Some("newest"))
          }
        yield ()
      }
    }
  }

  test(
    "reads bounded concurrent projections from disposable Redis using the production key and JSON contract"
  ) {
    IntegrationServices.redis.use { case (_, cacheConfig) =>
      Cache.resource(cacheConfig).use { redis =>
        val vehicleCount = 40
        val profile = RealtimePipelinePerformanceProfile.Profile(
          "observer-smoke",
          warmupEvents = 0,
          measuredEvents = vehicleCount,
          vehicles = vehicleCount,
          interval = 1.millis,
          timeout = 5.seconds,
          minimumFreeBytes = 0L
        )
        val expected = Vector.tabulate(vehicleCount) { vehicle =>
          attempt(
            7 + vehicle,
            vehicle,
            baseTime.plusNanos(vehicle.toLong * 1000L)
          )
        }
        for
          _ <- expected.traverse_ { event =>
            val vehicleId = f"perf-vehicle-${event.vehicle + 1}%05d"
            val target = RealtimeProjectionTarget.Vehicle(
              RealtimePublisherFixtures.providerId.value,
              "dataset",
              RealtimePublisherFixtures.namespace.value,
              vehicleId
            )
            val (revisionKey, valueKey) =
              RealtimeProjectionWorker.redisKeys(target, 1L)
            redis.set(revisionKey, f"${1L}%019d") *> redis.set(
              valueKey,
              projectionPayload(vehicleId, event.receivedAt.toString)
            )
          }
          tracking <- Ref
            .of[IO, RealtimePipelinePerformanceProfile.ProjectionIndex](
              expected.foldLeft(
                RealtimePipelinePerformanceProfile.ProjectionIndex()
              )((index, event) => index.updateAttempt(event))
            )
          phaseFinished <- Deferred[IO, Unit]
          _ <- phaseFinished.complete(()).void
          observed <- RealtimePipelinePerformanceProfile
            .startProjectionObserver(
              redis,
              profile,
              tracking,
              phaseFinished,
              1L
            )
          index <- tracking.get
          _ <- IO {
            assertEquals(index.samplesByEvent.size, vehicleCount)
            assertEquals(index.invalidPayloadSamples, 0L)
            assertEquals(index.invalidRevisionSamples, 0L)
            assertEquals(observed.visible, vehicleCount)
            assertEquals(observed.exactVisible, vehicleCount)
            assertEquals(observed.unresolvedEventIndexes, Vector.empty)
            assert(observed.observerPollCount >= 1)
          }
          missingTarget = RealtimeProjectionTarget.Vehicle(
            RealtimePublisherFixtures.providerId.value,
            "dataset",
            RealtimePublisherFixtures.namespace.value,
            f"perf-vehicle-${expected.head.vehicle + 1}%05d"
          )
          (missingRevisionKey, _) = RealtimeProjectionWorker.redisKeys(
            missingTarget,
            1L
          )
          _ <- redis.del(missingRevisionKey).void
          missingTracking <- Ref.of[
            IO,
            RealtimePipelinePerformanceProfile.ProjectionIndex
          ](
            RealtimePipelinePerformanceProfile
              .ProjectionIndex()
              .updateAttempt(expected.head)
          )
          missingFinished <- Deferred[IO, Unit]
          _ <- missingFinished.complete(()).void
          missing <- RealtimePipelinePerformanceProfile.startProjectionObserver(
            redis,
            profile.copy(
              name = "observer-timeout",
              measuredEvents = 1,
              vehicles = 1,
              timeout = 250.millis
            ),
            missingTracking,
            missingFinished,
            1L
          )
          _ <- IO {
            assertEquals(missing.visible, 0)
            assertEquals(
              missing.unresolvedEventIndexes,
              Vector(expected.head.index)
            )
            assert(missing.invalidMarkerSamples > 0L)
            assert(missing.observerPollCount >= 1)
          }
        yield ()
      }
    }
  }

  private def projectionPayload(vehicleId: String, timestamp: String): String =
    s"""{"providerId":"${RealtimePublisherFixtures.providerId.value}","datasetId":"${RealtimePublisherFixtures.datasetId.value}","namespaceKind":"dataset","namespace":"${RealtimePublisherFixtures.namespace.value}","vehicleId":"$vehicleId","position":{"longitude":21.01,"latitude":52.25},"positionObservedAt":"$timestamp","positionReceivedAt":"$timestamp","revision":1}"""

  private def referenceProjection(
      attempts: Map[Int, RealtimePipelinePerformanceProfile.Attempt],
      samples: Map[Int, RealtimePipelinePerformanceProfile.VisibilitySample]
  ): RealtimePipelinePerformanceProfile.ProjectionResult =
    val accepted = attempts.valuesIterator.filter(_.eventId.nonEmpty).toVector
    val acceptedByIndex = accepted.map(value => value.index -> value).toMap
    val outcomes = accepted.sortBy(_.index).map { current =>
      val candidates = samples.valuesIterator.filter { sample =>
        acceptedByIndex.get(sample.eventIndex).exists { source =>
          sample.vehicle == current.vehicle &&
          sample.key == RealtimePipelinePerformanceProfile
            .scopedVehicleKey(source.vehicle) &&
          sample.sourceAt == source.receivedAt &&
          sample.revision > 0L &&
          sourceOrderOrdering.gteq(
            sample.sourceAt -> sample.eventIndex,
            current.receivedAt -> current.index
          )
        }
      }.toVector
      val valid = candidates.filter { sample =>
        current.admittedAt.exists { admittedAt =>
          sample.observedAt >= admittedAt.max(current.scheduledAt)
        }
      }
      val first = valid
        .sortBy(sample => (sample.observedAt, sample.eventIndex))
        .headOption
      (current, first, candidates.nonEmpty && valid.isEmpty)
    }
    val qualified = outcomes.flatMap { case (current, sample, _) =>
      sample.flatMap { visible =>
        current.admittedAt.map { admittedAt =>
          (
            current,
            visible,
            (visible.observedAt - admittedAt).toNanos,
            (visible.observedAt - current.scheduledAt).toNanos,
            current.startedAt.map(start =>
              (visible.observedAt - start).toNanos
            ),
            current.brokerAckAt.map(ack => (visible.observedAt - ack).toNanos)
          )
        }
      }
    }
    val exact = qualified.count { case (current, visible, _, _, _, _) =>
      current.index == visible.eventIndex
    }
    val invalidAttemptTiming = attempts.valuesIterator.count { current =>
      current.checkedAt < current.scheduledAt ||
      current.admittedAt.exists(_ < current.checkedAt) ||
      current.startedAt.exists(startedAt =>
        current.admittedAt.forall(_ > startedAt)
      ) ||
      current.brokerAckAt.exists(ackAt =>
        current.startedAt.forall(_ > ackAt)
      ) ||
      (current.eventId.nonEmpty &&
        (current.admittedAt.isEmpty || current.startedAt.isEmpty ||
          current.brokerAckAt.isEmpty))
    }
    RealtimePipelinePerformanceProfile.ProjectionResult(
      qualified.size,
      exact,
      qualified.size - exact,
      qualified.map(_._3).sorted,
      qualified.map(_._4).sorted,
      qualified.flatMap(_._5).sorted,
      qualified.flatMap(_._6).sorted,
      qualified.map(_._2.sourceAgeNanos),
      outcomes.collect { case (current, None, _) => current.index },
      0,
      Vector.empty,
      Vector.empty,
      0L,
      0L,
      0L,
      outcomes.count(_._3).toLong + invalidAttemptTiming,
      0L,
      0L,
      0L,
      0L,
      0L
    )
