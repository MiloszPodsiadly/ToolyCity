package toolycity.provider.krakow

import cats.effect.{Clock, IO, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import java.time.{Instant, ZoneId}
import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.{
  GtfsLimits,
  GtfsRealtimeSnapshot,
  GtfsSchedulePreparation
}
import toolycity.provider.*

final case class KrakowValidationSessionConfig(
    datasets: Set[KrakowDatasetCode],
    realtimeSamples: Int = 1,
    maxSessionDuration: FiniteDuration = 2.minutes,
    maxRealtimeDuration: FiniteDuration = 90.seconds,
    maxHttpAttempts: Int = 50,
    maxWireBytes: Long = 512L * 1024L * 1024L,
    maxStaticDownloads: Int = 3
):
  def validationError: Option[String] =
    if datasets == null || datasets.isEmpty ||
      datasets.exists(
        _ == null
      ) || datasets.size > KrakowDatasetCode.values.size
    then Some("select one or more datasets A, M, or T")
    else if realtimeSamples < 1 || realtimeSamples > 3 then
      Some("realtime samples must be between 1 and 3")
    else if !finitePositive(maxSessionDuration) ||
      maxSessionDuration > 30.minutes
    then Some("session duration must be finite and between 0 and 30 minutes")
    else if !finitePositive(maxRealtimeDuration) ||
      maxRealtimeDuration > 5.minutes ||
      maxRealtimeDuration > maxSessionDuration
    then
      Some(
        "realtime duration must be finite, at most 5 minutes, and within the session"
      )
    else if maxHttpAttempts < 1 || maxHttpAttempts > 50 then
      Some("HTTP attempts must be between 1 and 50")
    else if maxWireBytes < 1L || maxWireBytes > 512L * 1024L * 1024L then
      Some("wire byte budget must be between 1 byte and 512 MiB")
    else if maxStaticDownloads < 1 || maxStaticDownloads > 3 then
      Some("static downloads must be between 1 and 3")
    else None

  private def finitePositive(value: FiniteDuration): Boolean =
    value != null && value > Duration.Zero && value.toNanos > 0L

object KrakowValidationSessionConfig:
  def parse(args: List[String]): Either[String, KrakowValidationSessionConfig] =
    val parsed = args.grouped(2).toList
    val malformed = args.length % 2 != 0 || parsed.exists {
      case key :: value :: Nil =>
        !Set(
          "--datasets",
          "--samples",
          "--max-seconds",
          "--realtime-seconds",
          "--max-attempts",
          "--max-bytes",
          "--static-downloads"
        ).contains(key) || value.startsWith("--")
      case _ => true
    }
    if malformed then Left(usage)
    else
      val options = parsed.collect { case key :: value :: Nil => key -> value }
      val keys = options.map(_._1)
      if keys.distinct.size != keys.size then
        Left("options may only be specified once")
      else
        val values = options.toMap
        val datasets = values
          .get("--datasets")
          .toRight("--datasets is required")
          .flatMap(parseDatasets)
        val samples = positiveInt(values, "--samples", 1)
        val duration = positiveInt(values, "--max-seconds", 120)
        val realtime = positiveInt(values, "--realtime-seconds", 90)
        val attempts = positiveInt(values, "--max-attempts", 50)
        val bytes = positiveLong(values, "--max-bytes", 512L * 1024L * 1024L)
        val static = positiveInt(values, "--static-downloads", 3)
        for
          selected <- datasets
          sampleCount <- samples
          seconds <- duration
          realtimeSeconds <- realtime
          attemptLimit <- attempts
          byteLimit <- bytes
          staticLimit <- static
          config = KrakowValidationSessionConfig(
            selected,
            sampleCount,
            seconds.seconds,
            realtimeSeconds.seconds,
            attemptLimit,
            byteLimit,
            staticLimit
          )
          _ <- config.validationError.toLeft(())
        yield config

  private def parseDatasets(
      value: String
  ): Either[String, Set[KrakowDatasetCode]] =
    val parts = value.split(",", -1).toVector
    val codes = parts.map(_.trim.toUpperCase(java.util.Locale.ROOT)).map {
      case "A" => Some(KrakowDatasetCode.A)
      case "M" => Some(KrakowDatasetCode.M)
      case "T" => Some(KrakowDatasetCode.T)
      case _   => None
    }
    if parts.isEmpty || parts.exists(_.isEmpty) || codes.exists(_.isEmpty) ||
      codes.flatten.distinct.size != parts.size
    then Left("datasets must be a comma-separated subset of A, M, and T")
    else Right(codes.flatten.toSet)

  private def positiveInt(
      values: Map[String, String],
      key: String,
      default: Int
  ): Either[String, Int] =
    values.get(key).fold[Either[String, Int]](Right(default)) { raw =>
      raw.toIntOption.filter(_ > 0).toRight(s"$key must be a positive integer")
    }

  private def positiveLong(
      values: Map[String, String],
      key: String,
      default: Long
  ): Either[String, Long] =
    values.get(key).fold[Either[String, Long]](Right(default)) { raw =>
      raw.toLongOption
        .filter(_ > 0L)
        .toRight(s"$key must be a positive integer")
    }

  val usage: String =
    "Usage: run krakow-validate --datasets A[,M,T] [--samples 1..3] " +
      "[--max-seconds 1..1800] [--realtime-seconds 1..300] " +
      "[--max-attempts 1..50] [--max-bytes 1..536870912] " +
      "[--static-downloads 1..3]"

final case class KrakowValidationFeedResult(
    dataset: String,
    feedKind: String,
    attempts: Int,
    bytes: Long,
    httpStatus: Option[Int],
    elapsed: FiniteDuration,
    outcome: String,
    normalizedEntities: Option[Long],
    parseDuration: FiniteDuration = Duration.Zero,
    fetchDuration: FiniteDuration = Duration.Zero
)

final case class KrakowValidationSessionReport(
    elapsed: FiniteDuration,
    attempts: Int,
    bytes: Long,
    maxConcurrency: Int,
    stopReason: String,
    feeds: Vector[KrakowValidationFeedResult],
    operationalStates: Vector[KrakowFeedOperationalState]
)

/** One manually invoked, finite, read-only acquisition session. The provider
  * and its HTTP client only live for the surrounding Resource.
  */
final class KrakowValidationSession private[krakow] (
    config: KrakowValidationSessionConfig,
    provider: KrakowTransitProvider,
    monotonic: IO[FiniteDuration],
    wallClock: IO[Instant],
    sleep: FiniteDuration => IO[Unit],
    limits: GtfsLimits
):
  private final case class State(
      attempts: Int = 0,
      bytes: Long = 0L,
      staticDownloads: Int = 0,
      results: Vector[KrakowValidationFeedResult] = Vector.empty,
      stopReason: Option[String] = None,
      originCooldownUntil: Option[FiniteDuration] = None,
      feedOperationalStates: Map[FeedId, KrakowFeedOperationalState] =
        Map.empty,
      acceptedFingerprints: Map[FeedId, String] = Map.empty
  )

  private final case class OperationBudget(
      attempts: Int,
      bodyBytes: Long
  )

  private final case class CandidateQuality(
      oldestObservedAt: Option[Instant] = None,
      newestObservedAt: Option[Instant] = None,
      missingObservedAt: Long = 0L,
      resolvedReferences: Long = 0L,
      unresolvedReferences: Long = 0L,
      knownOptionalFields: Long = 0L,
      unknownOptionalFields: Long = 0L
  )

  private final case class SnapshotFacts(
      publishedAt: Option[Instant],
      quality: CandidateQuality,
      entityCount: Long,
      completeness: SnapshotCompleteness,
      rejectedEntityCount: Option[Long],
      omittedEntityCount: Option[Long]
  )

  private final case class StaticNormalizationResult(
      outcome: String,
      entities: Option[Long],
      error: Option[ProviderError],
      effectivePeriod: Option[EffectivePeriod] = None,
      timeZone: Option[ZoneId] = None
  )

  private val feeds =
    config.datasets.toVector.sortBy(_.value).flatMap { dataset =>
      Vector(
        KrakowFeedKind.VehiclePositions,
        KrakowFeedKind.TripUpdates,
        KrakowFeedKind.ServiceAlerts
      ).map(dataset -> _)
    }

  def run: IO[KrakowValidationSessionReport] =
    config.validationError match
      case Some(error) => IO.raiseError(new IllegalArgumentException(error))
      case None        =>
        val claimedFeeds = config.datasets.toVector.flatMap { dataset =>
          KrakowFeedKind.values.toVector.flatMap(kind =>
            KrakowProviderCatalog
              .feed(KrakowProviderCatalog.datasetIdFor(dataset), kind)
              .map(_.id)
          )
        }
        Resource
          .make(KrakowValidationSession.claim(claimedFeeds))(_ =>
            KrakowValidationSession.release(claimedFeeds)
          )
          .use(_ => runOwned)

  private def runOwned: IO[KrakowValidationSessionReport] =
    for
      started <- monotonic
      initialFeedStates = config.datasets.toVector
        .flatMap { dataset =>
          KrakowFeedKind.values.toVector.flatMap { kind =>
            KrakowProviderCatalog
              .feed(KrakowProviderCatalog.datasetIdFor(dataset), kind)
              .map(feed => initialOperationalState(feed))
          }
        }
        .map(value => value.feedId -> value)
        .toMap
      state <- cats.effect.Ref.of[IO, State](
        State(feedOperationalStates = initialFeedStates)
      )
      _ <- config.datasets.toVector.sortBy(_.value).traverse_ { dataset =>
        shouldContinue(state).flatMap {
          case true  => acquireStatic(dataset, started, state)
          case false => IO.unit
        }
      }
      realtimeStarted <- monotonic
      _ <- rounds(1, realtimeStarted, started, state)
      completed <- monotonic
      finalState <- state.get
    yield KrakowValidationSessionReport(
      (completed - started).max(Duration.Zero),
      finalState.attempts,
      finalState.bytes,
      maxConcurrency = 1,
      finalState.stopReason.getOrElse("completed"),
      finalState.results,
      finalState.feedOperationalStates.values.toVector.sortBy(state =>
        (state.dataset, state.feedKind)
      )
    )

  private def acquireStatic(
      dataset: KrakowDatasetCode,
      started: FiniteDuration,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    val datasetId = KrakowProviderCatalog.datasetIdFor(dataset)
    val feed =
      KrakowProviderCatalog.feed(datasetId, KrakowFeedKind.StaticSchedule).get
    val request = ScheduleRequest.from(
      KrakowProviderCatalog.metadata,
      feed.id,
      datasetId,
      feed.identityNamespace,
      purpose = AdmissionPurpose.ControlledValidation,
      region = Some(KrakowProviderCatalog.regionId),
      network = Some(KrakowProviderCatalog.networkId)
    )
    request match
      case Left(_) =>
        IO.raiseError(
          new IllegalStateException("catalog static scope is invalid")
        )
      case Right(authorized) =>
        for
          current <- state.get
          _ <-
            if current.staticDownloads >= config.maxStaticDownloads then
              recordSkipped(feed, "static_download_cap", state)
            else
              shouldContinue(state).flatMap {
                case false => IO.unit
                case true  =>
                  awaitOriginCooldown(state, started).flatMap {
                    case false => IO.unit
                    case true  =>
                      remainingDuration(started).flatMap { remaining =>
                        reserveBudget(feed, state).flatMap {
                          case None         => IO.unit
                          case Some(budget) =>
                            state.update(value =>
                              value.copy(staticDownloads =
                                value.staticDownloads + 1
                              )
                            ) *>
                              runStatic(
                                feed,
                                authorized,
                                budget,
                                remaining,
                                state
                              )
                        }
                      }
                  }
              }
        yield ()

  private def runStatic(
      feed: KrakowFeed,
      request: ScheduleRequest,
      budget: OperationBudget,
      remaining: FiniteDuration,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    for
      began <- monotonic
      statisticsRef <- cats.effect.Ref.of[IO, Option[KrakowHttpStatistics]](
        None
      )
      measured <- provider
        .fetchStaticScheduleMeasured(
          request,
          Some(remaining),
          budget.attempts,
          Some(budget.bodyBytes)
        )
        .use { observed =>
          statisticsRef.set(Some(observed.statistics)) *> monotonic.flatMap {
            fetchedAt =>
              val parseBudget =
                (remaining - (fetchedAt - began)).max(Duration.Zero)
              val stopped = StaticNormalizationResult(
                "session_time_cap",
                None,
                None
              )
              if parseBudget <= Duration.Zero then
                IO.pure((stopped, observed.contentFingerprint))
              else
                normalizeStatic(request, observed.value)
                  .map(result => (result, observed.contentFingerprint))
                  .timeoutTo(
                    parseBudget,
                    IO.pure((stopped, observed.contentFingerprint))
                  )
          }
        }
      ended <- monotonic
      statistics <- statisticsRef.get.map(
        _.getOrElse(KrakowValidationSession.noStatistics)
      )
      _ <- record(
        feed,
        statistics,
        ended - began,
        measured._1.outcome,
        measured._1.entities,
        parseDuration = (ended - began - statistics.elapsed).max(Duration.Zero),
        snapshot = None,
        fingerprint = measured._2,
        state = state,
        staticEffectivePeriod = measured._1.effectivePeriod,
        staticTimeZone = measured._1.timeZone
      )
      _ <- updateCooldown(measured._1.error, state)
      _ <-
        if measured._1.outcome == "session_time_cap" then
          state.update(_.copy(stopReason = Some("session_time_cap")))
        else IO.unit
    yield ()

  private def normalizeStatic(
      request: ScheduleRequest,
      fetched: KrakowStaticScheduleFetch
  ): IO[StaticNormalizationResult] = fetched match
    case KrakowStaticScheduleFetch.NotModified =>
      IO.pure(StaticNormalizationResult("not_modified", None, None))
    case KrakowStaticScheduleFetch.Failed(error) =>
      IO.pure(
        StaticNormalizationResult(errorCategory(error), None, Some(error))
      )
    case value: KrakowStaticScheduleFetch.Modified =>
      value.input.source.open.use(_.compile.to(Array)).flatMap { bytes =>
        GtfsSchedulePreparation
          .prepare[IO](request, bytes, value.retrievedAt, limits)
          .flatMap {
            case Left(_) =>
              IO.pure(
                StaticNormalizationResult("normalization_failed", None, None)
              )
            case Right(prepared) =>
              prepared.acquisition match
                case Left(error) =>
                  IO.pure(
                    StaticNormalizationResult(
                      errorCategory(error),
                      None,
                      Some(error)
                    )
                  )
                case Right(acquisition) =>
                  acquisition.chunks.compile
                    .fold((0L, Option.empty[String])) {
                      case ((count, failure), Left(_)) =>
                        (count, Some("normalization_failed"))
                      case ((count, failure), Right(chunk)) =>
                        (count + chunk.records.size, failure)
                    }
                    .flatMap { case (count, failure) =>
                      failure match
                        case Some(category) =>
                          IO.pure(
                            StaticNormalizationResult(
                              category,
                              Some(count),
                              None
                            )
                          )
                        case None =>
                          value.acceptAfterImport.as(
                            StaticNormalizationResult(
                              "normalized",
                              Some(count),
                              None,
                              prepared.version.effectivePeriod,
                              prepared.version.timeZone
                            )
                          )
                    }
          }
      }

  private def rounds(
      sample: Int,
      realtimeStarted: FiniteDuration,
      sessionStarted: FiniteDuration,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    if sample > config.realtimeSamples then IO.unit
    else
      for
        timedOut <- realtimeTimeExpired(realtimeStarted)
        _ <-
          if timedOut then
            state.update(_.copy(stopReason = Some("realtime_time_cap")))
          else IO.unit
        _ <- Stream
          .emits(feeds)
          .covary[IO]
          .evalMap { case (dataset, kind) =>
            shouldContinue(state).flatMap {
              case true =>
                acquireRealtime(
                  dataset,
                  kind,
                  realtimeStarted,
                  sessionStarted,
                  state
                )
              case false => IO.unit
            }
          }
          .compile
          .drain
        continue <- shouldContinue(state)
        _ <-
          if continue && sample < config.realtimeSamples then
            boundedRoundDelay(realtimeStarted, sessionStarted, state) *> rounds(
              sample + 1,
              realtimeStarted,
              sessionStarted,
              state
            )
          else IO.unit
      yield ()

  private def acquireRealtime(
      dataset: KrakowDatasetCode,
      kind: KrakowFeedKind,
      realtimeStarted: FiniteDuration,
      sessionStarted: FiniteDuration,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    val datasetId = KrakowProviderCatalog.datasetIdFor(dataset)
    val feed = KrakowProviderCatalog.feed(datasetId, kind).get
    for
      withinSession <- remainingDuration(sessionStarted)
      realtimeElapsed <- monotonic.map(_ - realtimeStarted)
      withinRealtime = (config.maxRealtimeDuration - realtimeElapsed).max(
        Duration.Zero
      )
      _ <-
        if withinSession <= Duration.Zero || withinRealtime <= Duration.Zero
        then
          state.update(
            _.copy(stopReason = Some(if withinSession <= Duration.Zero then
              "session_time_cap"
            else "realtime_time_cap"))
          )
        else IO.unit
      canContinue <- shouldContinue(state)
      _ <-
        if !canContinue then IO.unit
        else
          awaitOriginCooldown(state, sessionStarted, Some(realtimeStarted))
            .flatMap {
              case false => IO.unit
              case true  =>
                (
                  remainingDuration(sessionStarted),
                  remainingRealtimeDuration(realtimeStarted)
                )
                  .mapN((sessionLeft, realtimeLeft) =>
                    sessionLeft.min(realtimeLeft)
                  )
                  .flatMap { remaining =>
                    if remaining <= 1.millis then
                      state.update(
                        _.copy(stopReason = Some("realtime_time_cap"))
                      )
                    else
                      reserveBudget(feed, state).flatMap {
                        case None         => IO.unit
                        case Some(budget) =>
                          for
                            scope <- realtimeScope(dataset, kind)
                            requestAt <- wallClock
                            request <- IO.fromEither(
                              makeRealtimeRequest(scope, kind, requestAt)
                                .leftMap(error =>
                                  new IllegalArgumentException(error.message)
                                )
                            )
                            began <- monotonic
                            statisticsRef <- cats.effect.Ref
                              .of[IO, Option[KrakowHttpStatistics]](None)
                            measured <- provider
                              .fetchRealtimeForValidation(
                                request,
                                kind,
                                Some(remaining - 1.millis),
                                budget.attempts,
                                Some(budget.bodyBytes),
                                statistics =>
                                  statisticsRef.set(Some(statistics))
                              )
                              .timeoutTo(
                                remaining,
                                for statistics <- statisticsRef.get.map(
                                    _.getOrElse(
                                      KrakowValidationSession.noStatistics
                                    )
                                  )
                                yield KrakowMeasured(
                                  Left(
                                    ProviderError.Timeout(
                                      KrakowProviderCatalog.providerId,
                                      feed.id
                                    )
                                  ),
                                  statistics
                                )
                              )
                            ended <- monotonic
                            outcome = measured.value.fold(
                              errorCategory,
                              snapshotCategory
                            )
                            entities = measured.value.toOption.map(
                              snapshotEntityCount
                            )
                            _ <- record(
                              feed,
                              measured.statistics,
                              ended - began,
                              outcome,
                              entities,
                              parseDuration =
                                (ended - began - measured.statistics.elapsed)
                                  .max(Duration.Zero),
                              snapshot = measured.value.toOption,
                              fingerprint = measured.contentFingerprint,
                              state = state
                            )
                            _ <- updateCooldown(
                              measured.value.left.toOption,
                              state
                            )
                            sessionLeft <- remainingDuration(sessionStarted)
                            phaseLeft <- remainingRealtimeDuration(
                              realtimeStarted
                            )
                            _ <-
                              if sessionLeft <= Duration.Zero then
                                state.update(
                                  _.copy(stopReason = Some("session_time_cap"))
                                )
                              else if phaseLeft <= Duration.Zero then
                                state.update(
                                  _.copy(stopReason = Some("realtime_time_cap"))
                                )
                              else IO.unit
                          yield ()
                      }
                  }
            }
    yield ()

  private def realtimeScope(
      dataset: KrakowDatasetCode,
      kind: KrakowFeedKind
  ): IO[RealtimeFeedScope] =
    val datasetId = KrakowProviderCatalog.datasetIdFor(dataset)
    val feed = KrakowProviderCatalog.feed(datasetId, kind).get
    IO.fromEither(
      RealtimeFeedScope
        .from(
          KrakowProviderCatalog.metadata,
          feed.id,
          datasetId,
          feed.identityNamespace,
          kind.capability,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId),
          purpose = AdmissionPurpose.ControlledValidation
        )
        .leftMap(error => new IllegalArgumentException(error.message))
    )

  private def makeRealtimeRequest(
      scope: RealtimeFeedScope,
      kind: KrakowFeedKind,
      requestedAt: Instant
  ): Either[DomainError, RealtimeRequest] = kind match
    case KrakowFeedKind.VehiclePositions =>
      VehicleObservationsRequest.from(scope, requestedAt)
    case KrakowFeedKind.TripUpdates =>
      TripUpdatesRequest.from(scope, requestedAt)
    case KrakowFeedKind.ServiceAlerts =>
      ServiceAlertsRequest.from(scope, requestedAt)
    case KrakowFeedKind.StaticSchedule =>
      Left(InvalidSchedule("static is not realtime"))

  private def reserveBudget(
      feed: KrakowFeed,
      state: cats.effect.Ref[IO, State]
  ): IO[Option[OperationBudget]] =
    state.get.flatMap { current =>
      val attemptsLeft = config.maxHttpAttempts - current.attempts
      val bytesLeft = config.maxWireBytes - current.bytes
      if attemptsLeft <= 0 then
        state.update(_.copy(stopReason = Some("http_attempt_cap"))).as(None)
      else if bytesLeft <= KrakowValidationSession.BodyChunkSafetyMargin then
        state.update(_.copy(stopReason = Some("wire_byte_cap"))).as(None)
      else
        val hardLimit = if feed.feedKind == KrakowFeedKind.StaticSchedule then
          limits.maxCompressedZipBytes
        else limits.maxRealtimeBytes
        IO.pure(
          Some(
            OperationBudget(
              attemptsLeft.min(2),
              hardLimit.min(
                bytesLeft - KrakowValidationSession.BodyChunkSafetyMargin
              )
            )
          )
        )
    }

  private def record(
      feed: KrakowFeed,
      statistics: KrakowHttpStatistics,
      elapsed: FiniteDuration,
      outcome: String,
      entities: Option[Long],
      parseDuration: FiniteDuration,
      snapshot: Option[GtfsRealtimeSnapshot],
      fingerprint: Option[String],
      state: cats.effect.Ref[IO, State],
      staticEffectivePeriod: Option[EffectivePeriod] = None,
      staticTimeZone: Option[ZoneId] = None
  ): IO[Unit] =
    wallClock.flatMap { now =>
      state.update { current =>
        val previous = current.feedOperationalStates.getOrElse(
          feed.id,
          initialOperationalState(feed)
        )
        val facts = snapshot.flatMap(snapshotFacts)
        val accepted = facts.nonEmpty ||
          (feed.feedKind == KrakowFeedKind.StaticSchedule &&
            outcome == "normalized")
        val newContent = accepted && fingerprint.exists(hash =>
          !current.acceptedFingerprints.get(feed.id).contains(hash)
        )
        val successfulTransport =
          statistics.lastStatusCode.exists(code => code == 200 || code == 304)
        val sourceFeedTimestamp =
          facts.fold(previous.sourceFeedTimestamp)(_.publishedAt)
        val sourceTimestampAge = sourceFeedTimestamp.flatMap(ageAt(_, now))
        val retainedEntityAge = previous.oldestEntityObservedAt.flatMap(
          ageAt(_, now)
        )
        val (freshness, timestampQuality, age) = facts match
          case Some(value) =>
            classifyFreshness(feed, previous, value, now)
          case None
              if feed.feedKind == KrakowFeedKind.StaticSchedule && accepted =>
            (KrakowFeedFreshness.Unknown, KrakowTimestampQuality.Missing, None)
          case None if outcome == "not_modified" =>
            classifyUnchanged(feed, previous, retainedEntityAge, now)
          case None if isAvailabilityFailure(outcome) =>
            (
              KrakowFeedFreshness.Unavailable,
              previous.timestampQuality,
              retainedEntityAge
            )
          case None =>
            (
              KrakowFeedFreshness.Unknown,
              previous.timestampQuality,
              retainedEntityAge
            )
        val newState = previous.copy(
          lastAttemptAt = Some(now),
          lastSuccessfulTransportAt =
            if successfulTransport then Some(now)
            else previous.lastSuccessfulTransportAt,
          lastTransportSucceeded =
            if statistics.requestCount > 0 then successfulTransport
            else previous.lastTransportSucceeded,
          lastHttpStatus =
            if statistics.requestCount > 0 then statistics.lastStatusCode
            else previous.lastHttpStatus,
          lastAcceptedParseAt =
            if accepted then Some(now) else previous.lastAcceptedParseAt,
          lastNewAcceptedSnapshotAt =
            if newContent then Some(now)
            else previous.lastNewAcceptedSnapshotAt,
          sourceFeedTimestamp = sourceFeedTimestamp,
          sourceTimestampAge = sourceTimestampAge,
          staticServiceStart = staticEffectivePeriod.fold(
            previous.staticServiceStart
          )(period => Some(period.start)),
          staticServiceEnd = staticEffectivePeriod.fold(
            previous.staticServiceEnd
          )(period => Some(period.end)),
          staticTimeZone = staticTimeZone.fold(previous.staticTimeZone)(zone =>
            Some(zone.getId)
          ),
          staticDateCoverage = staticEffectivePeriod
            .zip(staticTimeZone)
            .fold(
              previous.staticDateCoverage
            ) { case (period, zone) =>
              val serviceDate = now.atZone(zone).toLocalDate
              if serviceDate.isBefore(period.start) || serviceDate
                  .isAfter(period.end)
              then KrakowStaticDateCoverage.OutsideServiceDateRange
              else KrakowStaticDateCoverage.WithinServiceDateRange
            },
          oldestEntityObservedAt = facts.fold(previous.oldestEntityObservedAt)(
            _.quality.oldestObservedAt
          ),
          newestEntityObservedAt = facts.fold(previous.newestEntityObservedAt)(
            _.quality.newestObservedAt
          ),
          entityCount = facts.fold(entities.getOrElse(previous.entityCount))(
            _.entityCount
          ),
          freshnessAge = age,
          freshness = freshness,
          lastGoodFreshness =
            if accepted then Some(freshness) else previous.lastGoodFreshness,
          timestampQuality = timestampQuality,
          completeness =
            facts.map(_.completeness).orElse(previous.completeness),
          resolvedReferenceCount = facts.fold(previous.resolvedReferenceCount)(
            _.quality.resolvedReferences
          ),
          unresolvedReferenceCount =
            facts.fold(previous.unresolvedReferenceCount)(
              _.quality.unresolvedReferences
            ),
          knownOptionalFieldCount =
            facts.fold(previous.knownOptionalFieldCount)(
              _.quality.knownOptionalFields
            ),
          unknownOptionalFieldCount =
            facts.fold(previous.unknownOptionalFieldCount)(
              _.quality.unknownOptionalFields
            ),
          rejectedEntityCount = facts.fold(previous.rejectedEntityCount)(
            _.rejectedEntityCount
          ),
          omittedEntityCount = facts.fold(previous.omittedEntityCount)(
            _.omittedEntityCount
          ),
          bytes = statistics.bodyBytesRead,
          fetchDuration = statistics.elapsed,
          parseDuration = parseDuration.max(Duration.Zero),
          lastOutcome = outcome,
          possibleDuplicateScopeEvidence =
            previous.possibleDuplicateScopeEvidence ||
              isPossibleDuplicate(
                feed,
                entities.getOrElse(0L),
                fingerprint,
                current
              )
        )
        val acceptedFingerprints =
          if accepted then
            fingerprint.fold(current.acceptedFingerprints) { hash =>
              current.acceptedFingerprints.updated(feed.id, hash)
            }
          else current.acceptedFingerprints
        val updatedStates =
          current.feedOperationalStates.updated(feed.id, newState)
        val statesWithDuplicateEvidence =
          if newState.possibleDuplicateScopeEvidence then
            updatedStates.map { case (id, value) =>
              val matching = id != feed.id &&
                value.feedKind == feed.feedKind.key &&
                value.dataset != feed.datasetCode.value &&
                fingerprint.exists(hash =>
                  acceptedFingerprints.get(id).contains(hash)
                ) &&
                value.entityCount > 0L
              id -> (if matching then
                       value.copy(possibleDuplicateScopeEvidence = true)
                     else value)
            }
          else updatedStates
        val result = KrakowValidationFeedResult(
          feed.datasetCode.value,
          feed.feedKind.key,
          statistics.requestCount,
          statistics.bodyBytesRead,
          statistics.lastStatusCode,
          elapsed.max(Duration.Zero),
          outcome,
          entities,
          parseDuration.max(Duration.Zero),
          statistics.elapsed.max(Duration.Zero)
        )
        val attempts = current.attempts + statistics.requestCount
        val bytes = current.bytes + statistics.bodyBytesRead
        val reason =
          if attempts >= config.maxHttpAttempts then Some("http_attempt_cap")
          else if bytes >= config.maxWireBytes then Some("wire_byte_cap")
          else current.stopReason
        current.copy(
          attempts = attempts,
          bytes = bytes,
          results = current.results :+ result,
          stopReason = reason,
          feedOperationalStates = statesWithDuplicateEvidence,
          acceptedFingerprints = acceptedFingerprints
        )
      }
    }

  private def updateCooldown(
      error: Option[ProviderError],
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] = error match
    case Some(ProviderError.RateLimited(_, _, retryAfter)) =>
      wallClock.flatMap { now =>
        monotonic.flatMap { monotonicNow =>
          val delay = retryAfter.fold(5.seconds) { until =>
            val nanos = try java.time.Duration.between(now, until).toNanos
            catch case scala.util.control.NonFatal(_) => Long.MaxValue
            nanos.max(0L).nanos
          }
          val until = KrakowValidationSession.saturatedAdd(monotonicNow, delay)
          KrakowValidationSession.extendOriginCooldown(until)
          state.update { current =>
            val next = current.originCooldownUntil.fold(until)(_.max(until))
            current.copy(originCooldownUntil = Some(next))
          }
        }
      }
    case _ => IO.unit

  private def awaitOriginCooldown(
      state: cats.effect.Ref[IO, State],
      sessionStarted: FiniteDuration,
      realtimeStarted: Option[FiniteDuration] = None
  ): IO[Boolean] =
    val available = realtimeStarted match
      case Some(started) =>
        (remainingDuration(sessionStarted), remainingRealtimeDuration(started))
          .mapN((sessionRemaining, realtimeRemaining) =>
            (sessionRemaining, realtimeRemaining)
          )
      case None =>
        remainingDuration(sessionStarted).map(remaining =>
          (remaining, remaining)
        )
    (state.get, monotonic, available)
      .mapN { (current, now, remaining) =>
        val (sessionRemaining, realtimeRemaining) = remaining
        val shared = KrakowValidationSession.sharedOriginCooldown
        val until = current.originCooldownUntil.fold(shared) { local =>
          local.max(shared)
        }
        val delay = (until - now).max(Duration.Zero)
        (delay, sessionRemaining, realtimeRemaining)
      }
      .flatMap { case (delay, sessionRemaining, realtimeRemaining) =>
        val available = sessionRemaining.min(realtimeRemaining)
        if delay <= Duration.Zero then IO.pure(true)
        else if delay >= available then
          val reason =
            if sessionRemaining <= realtimeRemaining then "session_time_cap"
            else "realtime_time_cap"
          state.update(_.copy(stopReason = Some(reason))).as(false)
        else sleep(delay).as(true)
      }

  private def boundedRoundDelay(
      realtimeStarted: FiniteDuration,
      sessionStarted: FiniteDuration,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    for
      realtimeElapsed <- monotonic.map(_ - realtimeStarted)
      sessionElapsed <- monotonic.map(_ - sessionStarted)
      realtimeLeft = config.maxRealtimeDuration - realtimeElapsed
      sessionLeft = config.maxSessionDuration - sessionElapsed
      delay = 60.seconds
      _ <-
        if realtimeLeft <= delay then
          state.update(_.copy(stopReason = Some("realtime_time_cap")))
        else if sessionLeft <= delay then
          state.update(_.copy(stopReason = Some("session_time_cap")))
        else sleep(delay)
    yield ()

  private def realtimeTimeExpired(started: FiniteDuration): IO[Boolean] =
    monotonic.map(now => now - started >= config.maxRealtimeDuration)

  private def remainingDuration(started: FiniteDuration): IO[FiniteDuration] =
    monotonic.map(now =>
      (config.maxSessionDuration - (now - started)).max(Duration.Zero)
    )

  private def remainingRealtimeDuration(
      started: FiniteDuration
  ): IO[FiniteDuration] =
    monotonic.map(now =>
      (config.maxRealtimeDuration - (now - started)).max(Duration.Zero)
    )

  private def shouldContinue(state: cats.effect.Ref[IO, State]): IO[Boolean] =
    state.get.map(_.stopReason.isEmpty)

  private def initialOperationalState(
      feed: KrakowFeed
  ): KrakowFeedOperationalState =
    KrakowFeedOperationalState(
      feed.id,
      feed.datasetCode.value,
      feed.feedKind.key,
      lastAttemptAt = None,
      lastSuccessfulTransportAt = None,
      lastTransportSucceeded = false,
      lastHttpStatus = None,
      lastAcceptedParseAt = None,
      lastNewAcceptedSnapshotAt = None,
      sourceFeedTimestamp = None,
      sourceTimestampAge = None,
      staticServiceStart = None,
      staticServiceEnd = None,
      staticTimeZone = None,
      staticDateCoverage =
        if feed.feedKind == KrakowFeedKind.StaticSchedule then
          KrakowStaticDateCoverage.Unknown
        else KrakowStaticDateCoverage.NotApplicable,
      oldestEntityObservedAt = None,
      newestEntityObservedAt = None,
      entityCount = 0L,
      freshnessAge = None,
      freshnessPolicy = freshnessPolicy(feed.feedKind),
      freshness = KrakowFeedFreshness.Unknown,
      lastGoodFreshness = None,
      timestampQuality = KrakowTimestampQuality.Missing,
      completeness = None,
      resolvedReferenceCount = 0L,
      unresolvedReferenceCount = 0L,
      knownOptionalFieldCount = 0L,
      unknownOptionalFieldCount = 0L,
      rejectedEntityCount = None,
      omittedEntityCount = None,
      bytes = 0L,
      fetchDuration = Duration.Zero,
      parseDuration = Duration.Zero,
      resolutionDuration = None,
      lastOutcome = "unmeasured",
      possibleDuplicateScopeEvidence = false
    )

  private def freshnessPolicy(
      kind: KrakowFeedKind
  ): Option[FiniteDuration] = kind match
    case KrakowFeedKind.VehiclePositions | KrakowFeedKind.TripUpdates =>
      Some(90.seconds)
    case KrakowFeedKind.ServiceAlerts  => Some(10.minutes)
    case KrakowFeedKind.StaticSchedule => None

  private def isAvailabilityFailure(outcome: String): Boolean =
    Set(
      "unavailable",
      "rate_limited",
      "timeout",
      "unauthorized",
      "forbidden"
    ).contains(outcome)

  private def isPossibleDuplicate(
      feed: KrakowFeed,
      entityCount: Long,
      fingerprint: Option[String],
      current: State
  ): Boolean =
    entityCount > 0L && fingerprint.exists { hash =>
      current.acceptedFingerprints.exists { case (feedId, existingHash) =>
        feedId != feed.id && existingHash == hash &&
        current.feedOperationalStates.get(feedId).exists { state =>
          state.feedKind == feed.feedKind.key &&
          state.dataset != feed.datasetCode.value && state.entityCount > 0L
        }
      }
    }

  private def snapshotFacts(
      snapshot: GtfsRealtimeSnapshot
  ): Option[SnapshotFacts] = snapshot match
    case GtfsRealtimeSnapshot.VehiclePositions(value) =>
      snapshotFacts(value.publishedAt, value.result)
    case GtfsRealtimeSnapshot.TripUpdates(value) =>
      snapshotFacts(value.publishedAt, value.result)
    case GtfsRealtimeSnapshot.ServiceAlerts(value) =>
      snapshotFacts(value.publishedAt, value.result)

  private def snapshotFacts[A <: RealtimeCandidate](
      publishedAt: Option[Instant],
      result: AdmittedFeedSnapshotResult[A]
  ): Option[SnapshotFacts] = result match
    case records: AdmittedFeedSnapshotResult.Records[A] =>
      val quality = records.upserts.foldLeft(CandidateQuality()) {
        case (current, record) => addCandidateQuality(current, record.value)
      }
      Some(
        SnapshotFacts(
          publishedAt,
          quality,
          records.upserts.size.toLong,
          records.completeness,
          records.diagnostics.flatMap(_.rejectedRecordCount),
          records.diagnostics.flatMap(_.omittedRecordCount)
        )
      )
    case AdmittedFeedSnapshotResult.Unchanged => None

  private def addCandidateQuality(
      current: CandidateQuality,
      candidate: RealtimeCandidate
  ): CandidateQuality =
    val observed = candidate.metadata.observedAt
    val oldest = observed match
      case None        => current.oldestObservedAt
      case Some(value) =>
        Some(current.oldestObservedAt.fold(value)(earlier(_, value)))
    val newest = observed match
      case None        => current.newestObservedAt
      case Some(value) =>
        Some(current.newestObservedAt.fold(value)(later(_, value)))
    val references = tripReferences(candidate)
    val (known, unknown) = optionalFieldCounts(candidate)
    current.copy(
      oldestObservedAt = oldest,
      newestObservedAt = newest,
      missingObservedAt =
        current.missingObservedAt + observed.fold(1L)(_ => 0L),
      resolvedReferences = current.resolvedReferences + references.count {
        _.status.isInstanceOf[TripReferenceStatus.Resolved]
      },
      unresolvedReferences = current.unresolvedReferences + references.count {
        case ref if ref.status.isInstanceOf[TripReferenceStatus.Unresolved] =>
          true
        case ref if ref.status.isInstanceOf[TripReferenceStatus.Ambiguous] =>
          true
        case _ => false
      },
      knownOptionalFields = current.knownOptionalFields + known,
      unknownOptionalFields = current.unknownOptionalFields + unknown
    )

  private def tripReferences(
      candidate: RealtimeCandidate
  ): Vector[TripReference] =
    candidate match
      case value: VehicleObservation => value.tripReference.toVector
      case value: TripUpdate         =>
        value.tripReference.toVector
      case value: ServiceAlert =>
        value.selectors.toVector.flatten.flatMap(_.targets.collect {
          case AlertTarget.Trip(reference) => reference
        })
      case _ => Vector.empty

  private def optionalFieldCounts(
      candidate: RealtimeCandidate
  ): (Long, Long) = candidate match
    case value: VehicleObservation =>
      val common = Vector(
        value.vehicleId.nonEmpty,
        value.tripReference.nonEmpty,
        value.stopId.nonEmpty,
        value.stopSequence.nonEmpty
      ).count(identity).toLong
      val status = value.stopStatus match
        case Some(_: VehicleStopStatus.Unknown) => (0L, 1L)
        case Some(_)                            => (1L, 0L)
        case None                               => (0L, 0L)
      val vehicleFields = value match
        case positioned: PositionedVehicleObservation =>
          val occupancy = positioned.occupancy match
            case Some(_: OccupancyStatus.Unknown) => (0L, 1L)
            case Some(_)                          => (1L, 0L)
            case None                             => (0L, 0L)
          (
            Vector(
              positioned.label.nonEmpty,
              positioned.fleetNumber.nonEmpty,
              positioned.speed.nonEmpty,
              positioned.bearing.nonEmpty
            ).count(identity).toLong + occupancy._1,
            occupancy._2
          )
        case positionless: PositionlessVehicleUpdate =>
          val occupancy = positionless.occupancy match
            case Some(_: OccupancyStatus.Unknown) => (0L, 1L)
            case Some(_)                          => (1L, 0L)
            case None                             => (0L, 0L)
          occupancy
      (common + status._1 + vehicleFields._1, status._2 + vehicleFields._2)
    case value: TripUpdate =>
      val known = Vector(
        value.tripReference.nonEmpty,
        value.vehicleId.nonEmpty,
        value.tripDelay.nonEmpty,
        value.calculatedAt.nonEmpty,
        value.stopUpdates.nonEmpty
      ).count(identity).toLong
      value.relationship match
        case _: SourceTripRelationship.Unknown => 0L -> 1L
        case _                                 => known + 1L -> 0L
    case value: ServiceAlert =>
      val cause = value.cause match
        case Some(AlertCause.Unknown | AlertCause.Other(_)) => (0L, 1L)
        case Some(_)                                        => (1L, 0L)
        case None                                           => (0L, 0L)
      val effect = value.effect match
        case Some(AlertEffect.Unknown | AlertEffect.Other(_)) => (0L, 1L)
        case Some(_)                                          => (1L, 0L)
        case None                                             => (0L, 0L)
      val known = Vector(
        value.id.nonEmpty,
        value.selectors.nonEmpty,
        value.headerText.nonEmpty,
        value.descriptionText.nonEmpty
      ).count(identity).toLong
      (known + cause._1 + effect._1, cause._2 + effect._2)
    case _ => 0L -> 0L

  private def classifyFreshness(
      feed: KrakowFeed,
      previous: KrakowFeedOperationalState,
      facts: SnapshotFacts,
      now: Instant
  ): (KrakowFeedFreshness, KrakowTimestampQuality, Option[FiniteDuration]) =
    val future = facts.publishedAt.exists(_.isAfter(now)) ||
      facts.quality.newestObservedAt.exists(_.isAfter(now))
    val sourceOutOfOrder = facts.publishedAt.exists(value =>
      previous.sourceFeedTimestamp.exists(value.isBefore)
    )
    val entityOutOfOrder = facts.quality.newestObservedAt.exists(value =>
      previous.newestEntityObservedAt.exists(value.isBefore)
    )
    val quality =
      if future then KrakowTimestampQuality.Future
      else if sourceOutOfOrder || entityOutOfOrder then
        KrakowTimestampQuality.OutOfOrder
      else if facts.entityCount == 0L || facts.quality.missingObservedAt > 0L
      then KrakowTimestampQuality.Missing
      else KrakowTimestampQuality.Valid
    val age = facts.quality.oldestObservedAt.flatMap(ageAt(_, now))
    val freshness =
      if facts.completeness == SnapshotCompleteness.Partial then
        KrakowFeedFreshness.Partial
      else if facts.entityCount == 0L then KrakowFeedFreshness.ValidEmpty
      else
        quality match
          case KrakowTimestampQuality.Future | KrakowTimestampQuality.Missing =>
            KrakowFeedFreshness.Unknown
          case KrakowTimestampQuality.OutOfOrder => KrakowFeedFreshness.Stale
          case KrakowTimestampQuality.Valid      =>
            (freshnessPolicy(feed.feedKind), age) match
              case (Some(threshold), Some(value)) if value <= threshold =>
                KrakowFeedFreshness.Fresh
              case _ => KrakowFeedFreshness.Stale
    (freshness, quality, age)

  private def classifyUnchanged(
      feed: KrakowFeed,
      previous: KrakowFeedOperationalState,
      age: Option[FiniteDuration],
      now: Instant
  ): (KrakowFeedFreshness, KrakowTimestampQuality, Option[FiniteDuration]) =
    val freshness =
      if previous.completeness.contains(SnapshotCompleteness.Partial) then
        KrakowFeedFreshness.Partial
      else if previous.completeness.contains(SnapshotCompleteness.Complete) &&
        previous.entityCount == 0L
      then KrakowFeedFreshness.ValidEmpty
      else if previous.sourceFeedTimestamp.exists(_.isAfter(now)) then
        KrakowFeedFreshness.Unknown
      else
        previous.timestampQuality match
          case KrakowTimestampQuality.Future | KrakowTimestampQuality.Missing =>
            KrakowFeedFreshness.Unknown
          case KrakowTimestampQuality.OutOfOrder => KrakowFeedFreshness.Stale
          case KrakowTimestampQuality.Valid      =>
            (previous.freshnessPolicy, age) match
              case (Some(threshold), Some(value)) if value <= threshold =>
                KrakowFeedFreshness.Fresh
              case (Some(_), Some(_)) => KrakowFeedFreshness.Stale
              case _                  => KrakowFeedFreshness.Unknown
    (freshness, previous.timestampQuality, age)

  private def ageAt(value: Instant, now: Instant): Option[FiniteDuration] =
    if value.isAfter(now) then None
    else
      val nanos = try java.time.Duration.between(value, now).toNanos
      catch case scala.util.control.NonFatal(_) => Long.MaxValue
      Some(nanos.max(0L).nanos)

  private def earlier(left: Instant, right: Instant): Instant =
    if left.isBefore(right) then left else right

  private def later(left: Instant, right: Instant): Instant =
    if left.isAfter(right) then left else right

  private def recordSkipped(
      feed: KrakowFeed,
      reason: String,
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    state.update { current =>
      current.copy(
        results = current.results :+ KrakowValidationFeedResult(
          feed.datasetCode.value,
          feed.feedKind.key,
          attempts = 0,
          bytes = 0L,
          httpStatus = None,
          elapsed = Duration.Zero,
          outcome = reason,
          normalizedEntities = None
        )
      )
    }

  private def snapshotCategory(snapshot: GtfsRealtimeSnapshot): String =
    snapshot match
      case GtfsRealtimeSnapshot.VehiclePositions(value) =>
        snapshotResultCategory(value.result)
      case GtfsRealtimeSnapshot.TripUpdates(value) =>
        snapshotResultCategory(value.result)
      case GtfsRealtimeSnapshot.ServiceAlerts(value) =>
        snapshotResultCategory(value.result)

  private def snapshotResultCategory[A <: RealtimeCandidate](
      result: AdmittedFeedSnapshotResult[A]
  ): String = result match
    case records: AdmittedFeedSnapshotResult.Records[A] =>
      if records.completeness == SnapshotCompleteness.Complete then
        if records.upserts.isEmpty then "valid_empty" else "normalized"
      else "partial"
    case AdmittedFeedSnapshotResult.Unchanged => "unchanged"

  private def snapshotEntityCount(snapshot: GtfsRealtimeSnapshot): Long =
    snapshot match
      case GtfsRealtimeSnapshot.VehiclePositions(value) => count(value.result)
      case GtfsRealtimeSnapshot.TripUpdates(value)      => count(value.result)
      case GtfsRealtimeSnapshot.ServiceAlerts(value)    => count(value.result)

  private def count[A <: RealtimeCandidate](
      result: AdmittedFeedSnapshotResult[A]
  ): Long = result match
    case records: AdmittedFeedSnapshotResult.Records[A] =>
      records.upserts.size.toLong
    case AdmittedFeedSnapshotResult.Unchanged => 0L

  private def errorCategory(error: ProviderError): String = error match
    case _: ProviderError.InvalidPayload           => "invalid_payload"
    case _: ProviderError.Unavailable              => "unavailable"
    case _: ProviderError.RateLimited              => "rate_limited"
    case _: ProviderError.Timeout                  => "timeout"
    case _: ProviderError.Unauthorized             => "unauthorized"
    case _: ProviderError.Forbidden                => "forbidden"
    case _: ProviderError.CapabilityUnverified     => "capability_unverified"
    case _: ProviderError.UnsupportedCapability    => "unsupported_capability"
    case _: ProviderError.UnsupportedFeedSemantics =>
      "unsupported_feed_semantics"

object KrakowValidationSession:
  private val BodyChunkSafetyMargin = 16L * 1024L
  private[krakow] val noStatistics =
    KrakowHttpStatistics(Vector.empty, Duration.Zero)
  private val activeFeedOwners =
    new AtomicReference[Vector[Set[FeedId]]](Vector.empty)
  private val sharedCooldown =
    new AtomicReference[FiniteDuration](Duration.Zero)

  def resource(
      config: KrakowValidationSessionConfig,
      limits: GtfsLimits = GtfsLimits.defaults
  ): Resource[IO, KrakowValidationSession] =
    require(config != null && config.validationError.isEmpty && limits != null)
    KrakowTransitProvider.resource(limits).map { provider =>
      new KrakowValidationSession(
        config,
        provider,
        Clock[IO].monotonic,
        Clock[IO].realTimeInstant,
        IO.sleep,
        limits
      )
    }

  private[krakow] def injected(
      config: KrakowValidationSessionConfig,
      provider: KrakowTransitProvider,
      monotonic: IO[FiniteDuration],
      wallClock: IO[Instant],
      sleep: FiniteDuration => IO[Unit],
      limits: GtfsLimits = GtfsLimits.defaults
  ): IO[KrakowValidationSession] =
    if config == null || config.validationError.nonEmpty || provider == null ||
      monotonic == null || wallClock == null || sleep == null || limits == null
    then
      IO.raiseError(
        new IllegalArgumentException("invalid validation session configuration")
      )
    else
      IO.pure(
        new KrakowValidationSession(
          config,
          provider,
          monotonic,
          wallClock,
          sleep,
          limits
        )
      )

  private def claim(feedIds: Vector[FeedId]): IO[Unit] = IO.defer {
    @tailrec
    def update(): Either[Unit, Unit] =
      val current = activeFeedOwners.get()
      val selected = feedIds.toSet
      if current.nonEmpty || current.exists(_.exists(selected.contains)) then
        Left(())
      else if activeFeedOwners.compareAndSet(current, current :+ selected) then
        Right(())
      else update()
    update() match
      case Right(()) => IO.unit
      case Left(())  =>
        IO.raiseError(
          new IllegalStateException(
            "a controlled validation session is already active in this process"
          )
        )
  }

  private def release(feedIds: Vector[FeedId]): IO[Unit] = IO {
    val selected = feedIds.toSet
    activeFeedOwners.updateAndGet(_.filterNot(_ == selected))
    ()
  }

  private[krakow] def sharedOriginCooldown: FiniteDuration =
    sharedCooldown.get()

  private[krakow] def extendOriginCooldown(until: FiniteDuration): Unit =
    @tailrec
    def update(): Unit =
      val current = sharedCooldown.get()
      if until > current && !sharedCooldown.compareAndSet(current, until) then
        update()
    update()

  private[krakow] def saturatedAdd(
      start: FiniteDuration,
      delay: FiniteDuration
  ): FiniteDuration =
    val startNanos = start.toNanos
    val delayNanos = delay.toNanos
    if delayNanos > 0L && startNanos > Long.MaxValue - delayNanos then
      Long.MaxValue.nanos
    else (startNanos + delayNanos).nanos
