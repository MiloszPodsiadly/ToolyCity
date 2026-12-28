package toolycity.realtime

import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import java.time.Instant
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.WarsawGpsRuntimeConfig
import toolycity.domain.*
import toolycity.provider.{PayloadProblem, ProviderError}
import toolycity.provider.RealtimeFeedScope
import toolycity.provider.krakow.{
  KrakowDatasetCode,
  KrakowFeedKind,
  KrakowProviderCatalog
}
import toolycity.provider.warsaw.{WarsawGpsFeed, WarsawGpsProviderCatalog}
import toolycity.persistence.{
  ScheduleImportFailure,
  StorageAdmissionFailureKind
}

final class ProviderIngestionRuntimeSuite extends munit.CatsEffectSuite:
  private val receivedAt = Instant.parse("2026-12-27T18:00:00Z")
  private val logger =
    Slf4jLogger.getLoggerFromName[IO]("test.provider-ingestion")
  private val settings = ProviderIngestionRuntime.Settings(
    10.seconds,
    1.second,
    5.minutes
  )

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def warsawScope: RealtimeFeedScope =
    right(
      WarsawGpsProviderCatalog.scope(
        WarsawGpsFeed.Bus,
        AdmissionPurpose.ControlledValidation,
        sourceApproved = true
      )
    )

  private def krakowScope: RealtimeFeedScope =
    val feed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    right(
      RealtimeFeedScope.from(
        KrakowProviderCatalog.metadata,
        feed.id,
        feed.datasetId,
        feed.identityNamespace,
        TransitCapability.VehiclePositions,
        region = Some(KrakowProviderCatalog.regionId),
        network = Some(KrakowProviderCatalog.networkId),
        purpose = AdmissionPurpose.ControlledValidation
      )
    )

  private def unchanged(
      scope: RealtimeFeedScope
  ): FeedSnapshot[VehicleObservation] =
    val snapshotScope = right(FeedSnapshotScope.from(scope.sourceScope))
    right(
      FeedSnapshot.vehiclePositions(
        snapshotScope,
        FeedSnapshotResult.Unchanged,
        None,
        receivedAt
      )
    )

  private val unchangedOutcome = RealtimePublicationOutcome(
    RealtimePublicationState.Unchanged,
    None,
    Vector.empty
  )

  test("default Warsaw configuration keeps every feed disabled") {
    val config = WarsawGpsRuntimeConfig.disabled
    assert(!config.enabled)
    assert(!config.ready)
    assert(config.enabledFeeds.isEmpty)
    assertEquals(config.activeApiKey, None)
  }

  test("independent regions poll and publish without identity collisions") {
    val warsaw = unchanged(warsawScope)
    val krakow = unchanged(krakowScope)
    for
      warsawPolled <- Deferred[IO, Unit]
      krakowPolled <- Deferred[IO, Unit]
      bothPublished <- Deferred[IO, Unit]
      calls <- Ref.of[IO, Map[String, Int]](Map.empty)
      published <- Ref.of[IO, Vector[(String, String, String)]](Vector.empty)
      feeds = Vector(
        ProviderIngestionFeed(
          "warsaw-bus",
          Duration.Zero,
          calls.update(map =>
            map.updated("warsaw", map.getOrElse("warsaw", 0) + 1)
          ) *>
            warsawPolled.complete(()).void.as(Right(warsaw))
        ),
        ProviderIngestionFeed(
          "krakow-bus",
          Duration.Zero,
          calls.update(map =>
            map.updated("krakow", map.getOrElse("krakow", 0) + 1)
          ) *>
            krakowPolled.complete(()).void.as(Right(krakow))
        )
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit else IO.never
      publish = (snapshot: FeedSnapshot[?]) =>
        val identity = (
          snapshot.scope.region.map(_.value).getOrElse("none"),
          snapshot.scope.datasetId.value,
          snapshot.scope.identityNamespace.toString
        )
        published
          .modify { values =>
            val next = values :+ identity
            (next, next.size == 2)
          }
          .flatMap(complete =>
            (if complete then bothPublished.complete(()).void else IO.unit)
              .as(unchangedOutcome)
          )
      _ <- ProviderIngestionRuntime
        .resourceWith(
          feeds,
          publish,
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(_ =>
          (warsawPolled.get, krakowPolled.get, bothPublished.get).tupled
        )
      callCounts <- calls.get
      identities <- published.get
    yield
      assertEquals(callCounts, Map("warsaw" -> 1, "krakow" -> 1))
      assertEquals(identities.map(_._1).toSet, Set("warsaw", "krakow"))
      assertEquals(identities.map(_._2).distinct.size, 2)
      assertEquals(identities.map(_._3).distinct.size, 2)
  }

  test("feed resources cancel an in-flight poll when their scope closes") {
    for
      started <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        started.complete(()).void *> IO.never.onCancel(
          cancelled.complete(()).void
        )
      )
      sleep = (_: FiniteDuration) => IO.unit
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(_ => started.get)
      _ <- cancelled.get
    yield assert(true)
  }

  test("feed waits for runtime readiness before calling its provider") {
    val snapshot = unchanged(warsawScope)
    for
      readinessReached <- Deferred[IO, Unit]
      runtimeReady <- Deferred[IO, Unit]
      published <- Deferred[IO, Unit]
      pollCount <- Ref.of[IO, Int](0)
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        pollCount.update(_ + 1).as(Right(snapshot))
      )
      awaitReadiness = readinessReached.complete(()).void *> runtimeReady.get
      publish = (_: FeedSnapshot[?]) =>
        published.complete(()).void.as(unchangedOutcome)
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          publish,
          logger,
          settings,
          _ => IO.unit,
          IO.pure(0.5),
          awaitReadiness = awaitReadiness
        )
        .use { _ =>
          readinessReached.get *> pollCount.get.flatMap { beforeReady =>
            IO(assertEquals(beforeReady, 0)) *> runtimeReady.complete(()) *>
              published.get
          }
        }
      finalPollCount <- pollCount.get
    yield assertEquals(finalPollCount, 1)
  }

  test("429 Retry-After is respected before that feed retries") {
    val snapshot = unchanged(warsawScope)
    for
      calls <- Ref.of[IO, Int](0)
      retryDelay <- Ref.of[IO, Option[FiniteDuration]](None)
      retryReached <- Deferred[IO, Unit]
      published <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .modify { current =>
            val next = current + 1
            (next, next)
          }
          .map {
            case 1 =>
              Left(
                ProviderError.RateLimited(
                  WarsawGpsProviderCatalog.providerId,
                  WarsawGpsFeed.Bus.feedId,
                  Some(Instant.now().plusSeconds(20))
                )
              )
            case _ => Right(snapshot)
          }
      )
      nonZeroSleeps <- Ref.of[IO, Int](0)
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          nonZeroSleeps.modify(count => (count + 1, count + 1)).flatMap {
            case 1 =>
              retryDelay.set(Some(delay)) *> retryReached.complete(()).void
            case _ => IO.never
          }
      publish = (_: FeedSnapshot[?]) =>
        published.complete(()).void.as(unchangedOutcome)
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          publish,
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(_ => published.get)
      _ <- retryReached.get
      attempts <- calls.get
      delay <- retryDelay.get
    yield
      assertEquals(attempts, 2)
      assert(delay.exists(_ >= 19.seconds))
  }

  test("temporary storage evidence refusal pauses polling and recovers") {
    val snapshot = unchanged(warsawScope)
    for
      readinessChecks <- Ref.of[IO, Int](0)
      pollCount <- Ref.of[IO, Int](0)
      nonZeroSleeps <- Ref.of[IO, Int](0)
      published <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        pollCount.update(_ + 1).as(Right(snapshot))
      )
      beforePoll = readinessChecks
        .modify(value => (value + 1, value + 1))
        .flatMap {
          case 1 =>
            IO.raiseError(
              ScheduleImportFailure(
                "storage_unavailable",
                "collector sample is temporarily unavailable",
                Some(StorageAdmissionFailureKind.MeasurementUnavailable)
              )
            )
          case _ => IO.unit
        }
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          nonZeroSleeps.modify(value => (value + 1, value + 1)).flatMap {
            case 1 => IO.unit
            case _ => IO.never
          }
      publish = (_: FeedSnapshot[?]) =>
        published.complete(()).void.as(unchangedOutcome)
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          publish,
          logger,
          settings,
          sleep,
          IO.pure(0.5),
          beforePoll
        )
        .use(_ => published.get)
      checks <- readinessChecks.get
      polls <- pollCount.get
    yield
      assertEquals(checks, 2)
      assertEquals(polls, 1)
  }

  test(
    "temporary invalid payload backs off then recovers in the same runtime"
  ) {
    val snapshot = unchanged(warsawScope)
    for
      calls <- Ref.of[IO, Int](0)
      sleeps <- Ref.of[IO, Int](0)
      retryDelay <- Deferred[IO, FiniteDuration]
      successfulPollPaused <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .modify(value => (value + 1, value + 1))
          .map {
            case 1 =>
              Left(
                ProviderError.InvalidPayload(
                  WarsawGpsProviderCatalog.providerId,
                  WarsawGpsFeed.Bus.feedId,
                  PayloadProblem.Malformed
                )
              )
            case _ => Right(snapshot)
          }
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          sleeps
            .modify(value => (value + 1, value + 1))
            .flatMap {
              case 1 => retryDelay.complete(delay).void
              case _ => successfulPollPaused.complete(()).void *> IO.never
            }
      runtimeStatuses <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(runtime => successfulPollPaused.get *> runtime.feedStatuses)
      attempts <- calls.get
      firstDelay <- retryDelay.get
    yield
      assertEquals(attempts, 2)
      assert(firstDelay >= settings.pollInterval)
      assertEquals(
        runtimeStatuses("warsaw-bus").state,
        ProviderIngestionFeedState.Unchanged
      )
      assertEquals(runtimeStatuses("warsaw-bus").consecutiveFailures, 0)
      assertEquals(runtimeStatuses("warsaw-bus").reason, None)
      assert(runtimeStatuses("warsaw-bus").lastSuccessfulPoll.nonEmpty)
  }
