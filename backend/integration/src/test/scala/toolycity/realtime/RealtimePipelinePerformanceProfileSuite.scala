package toolycity.realtime

import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import java.time.Instant
import scala.concurrent.duration.*
import toolycity.Cache
import toolycity.IntegrationServices
import toolycity.persistence.RealtimeProjectionTarget

final class RealtimePipelinePerformanceProfileSuite extends munit.CatsEffectSuite:
  private val baseTime = Instant.parse("2026-12-22T12:00:00Z")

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
    assertEquals(result.latencyNanos, Vector(45.millis.toNanos, 1995.millis.toNanos))
    assertEquals(
      result.scheduledLatencyNanos,
      Vector(50.millis.toNanos, 2.seconds.toNanos)
    )
  }

  test("counts a proven newer same-key revision as supersession and leaves missing data unresolved") {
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

  test("unrelated keys and warmup-only revisions cannot satisfy measured events") {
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
          valid.replace(RealtimePublisherFixtures.providerId.value, "other-provider"),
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
        .decodeReadableVehicle(valid.replace("\"revision\":1", "\"revision\":0"), vehicleId)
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

  test("PASS requires exact offered load, complete samples and direct broker lag") {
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
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(acceptedOffers = 5700)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(failedOffers = 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(invalidSamples = 1L)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(acknowledgedRate = 189.9)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(readableSamples = 5999)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(latencySamples = 5999)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(unresolvedSamples = 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(latestKeys = 999)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(p95Nanos = 3.seconds.toNanos + 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(p99Nanos = 4.seconds.toNanos + 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(matchedReceipts = 6999)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(receiptMismatches = 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(duplicateOutcomes = 1L)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(directEndLag = 1L)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(offsetMismatches = 1)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(healthy = false)))
    // Sampled lag is advisory and may be stale; direct broker offsets decide PASS.
    assert(RealtimePipelinePerformanceProfile.passes(complete.copy(sampledEndLag = 169L)))
    assert(!RealtimePipelinePerformanceProfile.passes(complete.copy(sampledEndLag = 0L, directEndLag = 1L)))
  }

  test("observer fibers are canceled with their Resource scope") {
    for
      released <- Ref.of[IO, Boolean](false)
      _ <- RealtimePipelinePerformanceProfile
        .withObserver(IO.never.guarantee(released.set(true)))(_ => IO.unit)
      wasReleased <- released.get
      _ <- IO(assert(wasReleased))
    yield ()
  }

  test("reads bounded concurrent projections from disposable Redis using the production key and JSON contract") {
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
            val (_, valueKey) = RealtimeProjectionWorker.redisKeys(target)
            redis.set(valueKey, projectionPayload(vehicleId, event.receivedAt.toString))
          }
          tracking <- Ref.of[IO, Map[Int, RealtimePipelinePerformanceProfile.Attempt]](
            expected.map(event => event.index -> event).toMap
          )
          samples <- Ref.of[
            IO,
            Map[Int, RealtimePipelinePerformanceProfile.VisibilitySample]
          ](Map.empty)
          phaseFinished <- Deferred[IO, Unit]
          _ <- phaseFinished.complete(()).void
          observed <- RealtimePipelinePerformanceProfile
            .startProjectionObserver(
              redis,
              profile,
              tracking,
              samples,
              phaseFinished
            )
          _ <- IO {
            assertEquals(observed.visible, vehicleCount)
            assertEquals(observed.exactVisible, vehicleCount)
            assertEquals(observed.unresolvedEventIndexes, Vector.empty)
            assert(observed.observerPollCount >= 1)
          }
        yield ()
      }
    }
  }

  private def projectionPayload(vehicleId: String, timestamp: String): String =
    s"""{"providerId":"${RealtimePublisherFixtures.providerId.value}","datasetId":"${RealtimePublisherFixtures.datasetId.value}","namespaceKind":"dataset","namespace":"${RealtimePublisherFixtures.namespace.value}","vehicleId":"$vehicleId","position":{"longitude":21.01,"latitude":52.25},"positionObservedAt":"$timestamp","positionReceivedAt":"$timestamp","revision":1}"""
