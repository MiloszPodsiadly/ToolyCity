package toolycity.realtime

import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import java.time.Instant
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.{ProbeSnapshot, RuntimeMetrics}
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
      interPollDelayReached <- Deferred[IO, Unit]
      interPollDelayCancelled <- Deferred[IO, Unit]
      pollCount <- Ref.of[IO, Int](0)
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        pollCount.update(_ + 1).as(Right(snapshot))
      )
      awaitReadiness = readinessReached.complete(()).void *> runtimeReady.get
      publish = (_: FeedSnapshot[?]) =>
        published.complete(()).void.as(unchangedOutcome)
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          interPollDelayReached.complete(()).void *>
            IO.never.onCancel(interPollDelayCancelled.complete(()).void)
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          publish,
          logger,
          settings,
          sleep,
          IO.pure(0.5),
          awaitReadiness = awaitReadiness
        )
        .use { _ =>
          readinessReached.get *> pollCount.get.flatMap { beforeReady =>
            IO(assertEquals(beforeReady, 0)) *> runtimeReady.complete(()) *>
              published.get *> interPollDelayReached.get *>
              pollCount.get
                .map(afterFirstPoll => assertEquals(afterFirstPoll, 1))
          }
        }
      _ <- interPollDelayCancelled.get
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

  test("permanent authorization failure blocks the feed after one poll") {
    for
      calls <- Ref.of[IO, Int](0)
      blocked <- Deferred[IO, ProviderIngestionFeedStatus]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .update(_ + 1)
          .as(
            Left(
              ProviderError.Unauthorized(
                WarsawGpsProviderCatalog.providerId,
                WarsawGpsFeed.Bus.feedId
              )
            )
          )
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit else IO.never
      status <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5),
          statusChanged = (_, value) =>
            Option
              .when(value.state == ProviderIngestionFeedState.Blocked)(
                blocked.complete(value).void
              )
              .getOrElse(IO.unit)
        )
        .use(_ => blocked.get)
      attempts <- calls.get
    yield
      assertEquals(status.state, ProviderIngestionFeedState.Blocked)
      assertEquals(status.reason, Some("unauthorized"))
      assertEquals(status.totalPolls, 1L)
      assertEquals(attempts, 1)
  }

  test("consecutive provider retries stay within the configured cap") {
    val cappedSettings = settings.copy(
      initialBackoff = 10.seconds,
      maximumBackoff = 20.seconds
    )
    for
      calls <- Ref.of[IO, Int](0)
      delays <- Ref.of[IO, Vector[FiniteDuration]](Vector.empty)
      fourthRetry <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .update(_ + 1)
          .as(
            Left(
              ProviderError.Unavailable(
                WarsawGpsProviderCatalog.providerId,
                WarsawGpsFeed.Bus.feedId
              )
            )
          )
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          delays
            .update(_ :+ delay) *> delays.get.flatMap { recorded =>
            if recorded.size >= 4 then fourthRetry.complete(()).void *> IO.never
            else IO.unit
          }
      _ <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          cappedSettings,
          sleep,
          IO.pure(0.5)
        )
        .use(_ => fourthRetry.get)
      recordedDelays <- delays.get
      attempts <- calls.get
    yield
      assertEquals(attempts, 4)
      assertEquals(
        recordedDelays,
        Vector(10.seconds, 20.seconds, 20.seconds, 20.seconds)
      )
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

  test(
    "partial polls retain the last complete publication evidence without refreshing it"
  ) {
    val complete = signalSnapshot(receivedAt.minusSeconds(10))
    val scope = right(FeedSnapshotScope.from(warsawScope.sourceScope))
    val diagnostics = right(
      SnapshotDiagnostics.from(
        Some(1L),
        None,
        Set(SnapshotDiagnosticCategory.MalformedRecords)
      )
    )
    val partialResult: FeedSnapshotResult[VehicleObservation] = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Partial,
        Vector.empty[FeedRecord[VehicleObservation]],
        diagnostics = Some(diagnostics)
      )
    )
    val partial = right(
      FeedSnapshot.vehiclePositions(scope, partialResult, None, receivedAt)
    )
    for
      calls <- Ref.of[IO, Int](0)
      secondSnapshotObserved <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .modify(value => (value + 1, value))
          .map(index => Right(if index == 0 then complete else partial))
      )
      sleepCalls <- Ref.of[IO, Int](0)
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          sleepCalls
            .modify(value => (value + 1, value + 1))
            .flatMap {
              case 1 => IO.unit
              case _ => secondSnapshotObserved.complete(()).void *> IO.never
            }
      statuses <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(runtime => secondSnapshotObserved.get *> runtime.feedStatuses)
      status = statuses("warsaw-bus")
    yield
      assert(status.lastPartial)
      assertEquals(
        status.lastCompletePublication.map(_.sourceObservedAt),
        Some(Some(receivedAt.minusSeconds(10)))
      )
      assertEquals(
        status.lastCompletePublication.map(_.observationCount),
        Some(1)
      )
      assertEquals(
        status.lastCompletePublication.map(_.result),
        Some(ProviderIngestionPublicationResult.Unchanged)
      )
  }

  test("an older source signal never moves feed freshness backwards") {
    val firstSignal = receivedAt.minusSeconds(10L)
    val olderSignal = receivedAt.minusSeconds(20L)
    val snapshots = Vector(
      signalSnapshot(firstSignal),
      signalSnapshot(olderSignal)
    )
    for
      calls <- Ref.of[IO, Int](0)
      pauses <- Ref.of[IO, Int](0)
      secondPollPaused <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        calls
          .modify(value => (value + 1, value))
          .map(index => Right(snapshots(index.min(1))))
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else
          pauses.modify(value => (value + 1, value + 1)).flatMap {
            case 1 => IO.unit
            case _ => secondPollPaused.complete(()).void *> IO.never
          }
      statuses <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(runtime => secondPollPaused.get *> runtime.feedStatuses)
    yield
      val status = statuses("warsaw-bus")
      assertEquals(status.state, ProviderIngestionFeedState.Unchanged)
      assertEquals(status.lastSourceSignal, Some(firstSignal))
      assert(status.lastSourceSignalOutOfOrder)
      assertEquals(status.reason, Some("source_signal_older"))
      assert(status.lastSuccessfulPoll.nonEmpty)
      assertEquals(status.lastValidObservationCount, 1)
      assertEquals(status.lastRejectedObservationCount, 0L)
      assertEquals(status.lastOmittedObservationCount, 0L)
      assert(!status.lastPartial)
  }

  test("Warsaw feed status is visible through bounded runtime metrics") {
    val snapshot = signalSnapshot(Instant.now().minusSeconds(10L))
    for
      metricsSnapshot <- ProbeSnapshot.create(1.minute)
      metrics <- RuntimeMetrics.create(logger, metricsSnapshot)
      calls <- Ref.of[IO, Int](0)
      sleeps <- Ref.of[IO, Int](0)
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
              case 1 => IO.unit
              case _ => successfulPollPaused.complete(()).void *> IO.never
            }
      _ = metrics.warsawProviderOperationalState("running")
      rendered <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5),
          statusChanged = (feedId, status) =>
            IO.delay(metrics.warsawFeedStatus(feedId, status))
        )
        .use(_ => successfulPollPaused.get *> metrics.renderedMetrics)
    yield
      assert(
        rendered.contains(
          "provider_runtime_state{provider=\"warsaw_gps\",state=\"running\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_state{provider=\"warsaw_gps\",feed=\"bus\",state=\"unchanged\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_polls_total{provider=\"warsaw_gps\",feed=\"bus\"} 2"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_retries_total{provider=\"warsaw_gps\",feed=\"bus\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_unchanged_snapshots_total{provider=\"warsaw_gps\",feed=\"bus\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_valid_observations_total{provider=\"warsaw_gps\",feed=\"bus\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_last_publication_result{provider=\"warsaw_gps\",feed=\"bus\",result=\"unchanged\"} 1"
        )
      )
      assert(
        rendered.contains(
          "provider_ingestion_feed_source_signal_age_seconds{provider=\"warsaw_gps\",feed=\"bus\"} "
        )
      )
      assert(!rendered.contains("signal-test"))
  }

  test("far-future source signals do not advance feed freshness") {
    val futureSignal = Instant.now().plusSeconds(10.minutes.toSeconds)
    val snapshot = signalSnapshot(futureSignal)
    for
      pollPaused <- Deferred[IO, Unit]
      feed = ProviderIngestionFeed(
        "warsaw-bus",
        Duration.Zero,
        IO.pure(Right(snapshot))
      )
      sleep = (delay: FiniteDuration) =>
        if delay <= Duration.Zero then IO.unit
        else pollPaused.complete(()).void *> IO.never
      status <- ProviderIngestionRuntime
        .resourceWith(
          Vector(feed),
          _ => IO.pure(unchangedOutcome),
          logger,
          settings,
          sleep,
          IO.pure(0.5)
        )
        .use(runtime =>
          pollPaused.get *> runtime.feedStatuses.map(_("warsaw-bus"))
        )
    yield
      assertEquals(status.lastSourceSignal, None)
      assert(status.lastSourceSignalFuture)
      assertEquals(status.reason, Some("source_signal_future"))
      assert(status.lastSuccessfulPoll.nonEmpty)
  }

  private def signalSnapshot(
      sourceSignal: Instant
  ): FeedSnapshot[VehicleObservation] =
    val received = receivedAt
    val source = right(
      RealtimeSourceContext.from(
        WarsawGpsFeed.Bus.datasetId,
        WarsawGpsFeed.Bus.namespace,
        WarsawGpsFeed.Bus.feedId
      )
    )
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(sourceSignal),
        None,
        None,
        received
      )
    )
    val position = right(
      GeoPosition.from(52.1, 21.1).toEither.left.map(_.head)
    )
    val vehicle = right(
      VehicleId.from(WarsawGpsFeed.Bus.namespace, "signal-test")
    )
    val observation = right(
      PositionedVehicleObservation.from(
        metadata,
        position,
        PositionEvidence.Observed,
        Some(vehicle),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val scope = right(FeedSnapshotScope.from(warsawScope.sourceScope))
    val entity = right(
      FeedEntityId.from(WarsawGpsFeed.Bus.feedId, "signal-test")
    )
    val record = right(
      FeedRecord.from(
        Some(right(FeedEntityKey.from(scope, entity))),
        observation
      )
    )
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(FeedSnapshot.vehiclePositions(scope, result, None, received))
