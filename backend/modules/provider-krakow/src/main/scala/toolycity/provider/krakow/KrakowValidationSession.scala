package toolycity.provider.krakow

import cats.effect.{Clock, IO, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import java.time.{Instant, ZoneId}
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.{
  GtfsParserConcurrency,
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
    fetchDuration: FiniteDuration = Duration.Zero,
    compatibility: Option[KrakowReferenceCompatibility] = None
)

final case class KrakowCompatibilityCounts(
    matched: Long = 0L,
    mismatched: Long = 0L,
    missing: Long = 0L,
    ambiguous: Long = 0L,
    insufficient: Long = 0L
):
  def total: Long = matched + mismatched + missing + ambiguous + insufficient

final case class KrakowReferenceCompatibility(
    status: String,
    reason: Option[String],
    tripIds: KrakowCompatibilityCounts,
    tripRelationships: KrakowCompatibilityCounts,
    routeIds: KrakowCompatibilityCounts,
    directionIds: KrakowCompatibilityCounts,
    stopIds: KrakowCompatibilityCounts,
    serviceDateRange: KrakowCompatibilityCounts,
    serviceCalendar: KrakowCompatibilityCounts,
    scheduleVersion: KrakowCompatibilityCounts
)

final case class KrakowValidationSessionReport(
    elapsed: FiniteDuration,
    attempts: Int,
    bytes: Long,
    maxConcurrency: Int,
    stopReason: String,
    feeds: Vector[KrakowValidationFeedResult],
    operationalStates: Vector[KrakowFeedOperationalState],
    outcome: KrakowValidationOutcome = KrakowValidationOutcome.Failed
)

enum KrakowValidationOutcome:
  case Accepted, Partial, Failed

  def key: String = this match
    case Accepted => "accepted"
    case Partial  => "partial"
    case Failed   => "failed"

/** One manually invoked, finite, read-only acquisition session. The provider
  * and its HTTP client only live for the surrounding Resource.
  */
final class KrakowValidationSession private[krakow] (
    config: KrakowValidationSessionConfig,
    provider: KrakowTransitProvider,
    monotonic: IO[FiniteDuration],
    wallClock: IO[Instant],
    sleep: FiniteDuration => IO[Unit],
    limits: GtfsLimits,
    compatibilityIdentifierLimit: Long = 100000L,
    compatibilityByteLimit: Long = 4L * 1024L * 1024L
):
  private final case class State(
      attempts: Int = 0,
      bytes: Long = 0L,
      staticDownloads: Int = 0,
      results: Vector[KrakowValidationFeedResult] = Vector.empty,
      stopReason: Option[String] = None,
      feedOperationalStates: Map[FeedId, KrakowFeedOperationalState] =
        Map.empty,
      acceptedFingerprints: Map[FeedId, String] = Map.empty,
      staticEvidence: Map[String, StaticCompatibilityEvidence] = Map.empty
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
      timeZone: Option[ZoneId] = None,
      evidence: Option[StaticCompatibilityEvidence] = None
  )

  private final case class StaticCompatibilityEvidence(
      tripIds: Set[String],
      routeIds: Set[String],
      directionIds: Set[String],
      stopIds: Set[String],
      tripRelations: Map[String, Set[StaticTripRelation]],
      serviceCalendars: Map[String, StaticServiceCalendarEvidence],
      feedVersion: Option[String],
      effectivePeriod: Option[EffectivePeriod],
      retainedIdentifiers: Long,
      retainedBytes: Long,
      truncated: Boolean
  )

  private final case class StaticTripRelation(
      routeId: String,
      directionId: Option[String],
      serviceId: String
  )

  private final case class StaticServiceCalendarEvidence(
      weekly: Option[
        (java.time.LocalDate, java.time.LocalDate, Set[java.time.DayOfWeek])
      ],
      exceptions: Map[java.time.LocalDate, Boolean]
  ):
    def runsOn(date: java.time.LocalDate): Boolean =
      exceptions.get(date).getOrElse {
        weekly.exists { case (start, end, days) =>
          !date.isBefore(start) && !date.isAfter(end) && days.contains(
            date.getDayOfWeek
          )
        }
      }

  private final case class EvidenceBudget(
      maxIdentifiers: Long,
      maxBytes: Long
  )

  private final case class CompatibilityAccumulator(
      tripIds: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      tripRelationships: KrakowCompatibilityCounts =
        KrakowCompatibilityCounts(),
      routeIds: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      directionIds: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      stopIds: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      serviceDateRange: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      serviceCalendar: KrakowCompatibilityCounts = KrakowCompatibilityCounts(),
      scheduleVersion: KrakowCompatibilityCounts = KrakowCompatibilityCounts()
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
          .eval(IO.delay(s"validation-${UUID.randomUUID()}"))
          .flatMap { validatorScope =>
            provider.validatorContextResource(validatorScope).flatMap { _ =>
              Resource
                .make(KrakowValidationSession.claim(claimedFeeds))(_ =>
                  KrakowValidationSession.release(claimedFeeds)
                )
                .as(validatorScope)
            }
          }
          .use(runOwned)

  private def runOwned(
      validatorScope: String
  ): IO[KrakowValidationSessionReport] =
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
          case true  => acquireStatic(dataset, started, state, validatorScope)
          case false => IO.unit
        }
      }
      realtimeStarted <- monotonic
      _ <- rounds(1, realtimeStarted, started, state)
      _ <- completeRequestedCoverage(state)
      completed <- monotonic
      finalState <- state.get
      outcome = validationOutcome(finalState)
    yield KrakowValidationSessionReport(
      (completed - started).max(Duration.Zero),
      finalState.attempts,
      finalState.bytes,
      maxConcurrency = 1,
      finalState.stopReason.getOrElse("completed"),
      finalState.results,
      finalState.feedOperationalStates.values.toVector.sortBy(state =>
        (state.dataset, state.feedKind)
      ),
      outcome
    )

  private def requestedFeedPlan: Vector[(String, String)] =
    config.datasets.toVector.sortBy(_.value).flatMap { dataset =>
      val static = Vector(dataset.value -> KrakowFeedKind.StaticSchedule.key)
      val realtime = Vector(
        KrakowFeedKind.VehiclePositions,
        KrakowFeedKind.TripUpdates,
        KrakowFeedKind.ServiceAlerts
      ).flatMap(kind =>
        Vector.fill(config.realtimeSamples)(dataset.value -> kind.key)
      )
      static ++ realtime
    }

  private def completeRequestedCoverage(
      state: cats.effect.Ref[IO, State]
  ): IO[Unit] =
    state.update { current =>
      val planned = requestedFeedPlan
      val expected = planned.groupMapReduce(identity)(_ => 1)(_ + _)
      val observed = current.results
        .map(result => result.dataset -> result.feedKind)
        .groupMapReduce(identity)(_ => 1)(_ + _)
      val reason = current.stopReason.getOrElse("not_attempted")
      val missing = planned.distinct.flatMap { key =>
        val count = (expected(key) - observed.getOrElse(key, 0)).max(0)
        Vector.fill(count) {
          val dataset = KrakowDatasetCode.values.find(_.value == key._1).get
          val kind = KrakowFeedKind.values.find(_.key == key._2).get
          KrakowValidationFeedResult(
            dataset.value,
            kind.key,
            attempts = 0,
            bytes = 0L,
            httpStatus = None,
            elapsed = Duration.Zero,
            outcome = reason,
            normalizedEntities = None,
            compatibility = Option.when(kind != KrakowFeedKind.StaticSchedule)(
              unavailableCompatibility(reason)
            )
          )
        }
      }
      current.copy(results = current.results ++ missing)
    }

  private def validationOutcome(current: State): KrakowValidationOutcome =
    val plannedCount = requestedFeedPlan.size
    val acceptedCount = current.results.count { result =>
      if result.feedKind == KrakowFeedKind.StaticSchedule.key then
        Set("normalized", "not_modified").contains(result.outcome)
      else
        Set("normalized", "valid_empty", "unchanged").contains(result.outcome)
    }
    val incompleteCompatibility = current.results.exists(
      _.compatibility.exists(_.status != "assessed")
    )
    val stale = current.feedOperationalStates.values.exists(
      _.freshness == KrakowFeedFreshness.Stale
    )
    if acceptedCount == plannedCount && !incompleteCompatibility && !stale then
      KrakowValidationOutcome.Accepted
    else if acceptedCount > 0 then KrakowValidationOutcome.Partial
    else KrakowValidationOutcome.Failed

  private def acquireStatic(
      dataset: KrakowDatasetCode,
      started: FiniteDuration,
      state: cats.effect.Ref[IO, State],
      validatorScope: String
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
                  remainingDuration(started).flatMap { remaining =>
                    reserveBudget(feed, state).flatMap {
                      case None         => IO.unit
                      case Some(budget) =>
                        state.update(value =>
                          value
                            .copy(staticDownloads = value.staticDownloads + 1)
                        ) *>
                          runStatic(
                            feed,
                            authorized,
                            budget,
                            remaining,
                            state,
                            validatorScope
                          )
                    }
                  }
              }
        yield ()

  private def runStatic(
      feed: KrakowFeed,
      request: ScheduleRequest,
      budget: OperationBudget,
      remaining: FiniteDuration,
      state: cats.effect.Ref[IO, State],
      validatorScope: String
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
          Some(budget.bodyBytes),
          acceptanceScope = validatorScope,
          allowConditionals = true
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
                state.get.flatMap { current =>
                  val usedIdentifiers = current.staticEvidence.valuesIterator
                    .map(_.retainedIdentifiers)
                    .sum
                  val usedBytes = current.staticEvidence.valuesIterator
                    .map(_.retainedBytes)
                    .sum
                  val evidenceBudget = EvidenceBudget(
                    (this.compatibilityIdentifierLimit - usedIdentifiers)
                      .max(0L),
                    (this.compatibilityByteLimit - usedBytes).max(0L)
                  )
                  normalizeStatic(
                    request,
                    observed.value,
                    evidenceBudget,
                    parseBudget
                  )
                    .map(result => (result, observed.contentFingerprint))
                    .timeoutTo(
                      parseBudget,
                      IO.pure((stopped, observed.contentFingerprint))
                    )
                }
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
        staticTimeZone = measured._1.timeZone,
        staticEvidence = measured._1.evidence
      )
      _ <-
        if measured._1.outcome == "session_time_cap" then
          state.update(_.copy(stopReason = Some("session_time_cap")))
        else IO.unit
    yield ()

  private def normalizeStatic(
      request: ScheduleRequest,
      fetched: KrakowStaticScheduleFetch,
      evidenceBudget: EvidenceBudget,
      remainingBudget: FiniteDuration
  ): IO[StaticNormalizationResult] = fetched match
    case KrakowStaticScheduleFetch.NotModified =>
      IO.pure(StaticNormalizationResult("not_modified", None, None))
    case KrakowStaticScheduleFetch.Failed(error) =>
      IO.pure(
        StaticNormalizationResult(errorCategory(error), None, Some(error))
      )
    case value: KrakowStaticScheduleFetch.Modified =>
      val timedOut = StaticNormalizationResult("session_time_cap", None, None)
      val budget = remainingBudget.min(limits.maxElapsed)
      if budget <= Duration.Zero then IO.pure(timedOut)
      else
        GtfsParserConcurrency
          .permit[IO](limits.maxConcurrentAcquisitions, budget)
          .use { ownership =>
            ownership.within(
              value.input.source.open.use(_.compile.to(Array)).flatMap {
                bytes =>
                  GtfsSchedulePreparation
                    .prepare[IO](
                      request,
                      bytes,
                      value.retrievedAt,
                      limits,
                      ownership
                    )
                    .flatMap {
                      case Left(_) =>
                        IO.pure(
                          StaticNormalizationResult(
                            "normalization_failed",
                            None,
                            None
                          )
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
                              .fold(
                                (
                                  0L,
                                  Option.empty[String],
                                  emptyEvidence(evidenceBudget)
                                )
                              ) {
                                case (
                                      (count, failure, evidence),
                                      Left(error)
                                    ) =>
                                  val category = error match
                                    case _: ProviderError.Timeout =>
                                      "session_time_cap"
                                    case _ => errorCategory(error)
                                  (count, Some(category), evidence)
                                case (
                                      (count, failure, evidence),
                                      Right(chunk)
                                    ) =>
                                  val nextEvidence =
                                    chunk.records.foldLeft(evidence)(
                                      addScheduleEvidence(_, _, evidenceBudget)
                                    )
                                  (
                                    count + chunk.records.size,
                                    failure,
                                    nextEvidence
                                  )
                              }
                              .flatMap { case (count, failure, evidence) =>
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
                                        prepared.version.timeZone,
                                        Some(
                                          evidence.copy(
                                            feedVersion =
                                              prepared.version.sourceVersionLabel,
                                            effectivePeriod =
                                              prepared.version.effectivePeriod
                                          )
                                        )
                                      )
                                    )
                              }
                    }
              },
              IO.pure(timedOut)
            )
          }
          .handleErrorWith {
            case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
              IO.pure(timedOut)
            case error => IO.raiseError(error)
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
          (
            remainingDuration(sessionStarted),
            remainingRealtimeDuration(realtimeStarted)
          )
            .mapN((sessionLeft, realtimeLeft) => sessionLeft.min(realtimeLeft))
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
                          statistics => statisticsRef.set(Some(statistics))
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
      staticTimeZone: Option[ZoneId] = None,
      staticEvidence: Option[StaticCompatibilityEvidence] = None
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
        val acceptedStaticEvidence =
          if feed.feedKind == KrakowFeedKind.StaticSchedule &&
            outcome == "normalized"
          then
            staticEvidence.fold(current.staticEvidence)(evidence =>
              current.staticEvidence.updated(feed.datasetCode.value, evidence)
            )
          else current.staticEvidence
        val compatibility =
          if feed.feedKind == KrakowFeedKind.StaticSchedule then None
          else
            Some(
              snapshot.fold(unavailableCompatibility(outcome))(value =>
                assessCompatibility(
                  value,
                  acceptedStaticEvidence.get(feed.datasetCode.value)
                )
              )
            )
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
          statistics.elapsed.max(Duration.Zero),
          compatibility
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
          acceptedFingerprints = acceptedFingerprints,
          staticEvidence = acceptedStaticEvidence
        )
      }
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

  private def emptyEvidence(
      budget: EvidenceBudget
  ): StaticCompatibilityEvidence =
    StaticCompatibilityEvidence(
      Set.empty,
      Set.empty,
      Set.empty,
      Set.empty,
      Map.empty,
      Map.empty,
      None,
      None,
      0L,
      0L,
      truncated = budget.maxIdentifiers <= 0L || budget.maxBytes <= 0L
    )

  private def addScheduleEvidence(
      current: StaticCompatibilityEvidence,
      record: ScheduleRecord,
      budget: EvidenceBudget
  ): StaticCompatibilityEvidence = record match
    case ScheduleRecord.TripValue(trip) =>
      val withTrip = addIdentifier(current, "trip", trip.id.value, budget)
      val withRoute =
        addIdentifier(withTrip, "route", trip.routeId.value, budget)
      val withDirection = trip.directionId.fold(withRoute)(direction =>
        addIdentifier(withRoute, "direction", direction.value, budget)
      )
      val withStops = trip.stopTimes.foldLeft(withDirection) {
        (evidence, stop) =>
          addIdentifier(evidence, "stop", stop.stopId.value, budget)
      }
      addTripRelation(
        withStops,
        trip.id.value,
        trip.routeId.value,
        trip.directionId.map(_.value),
        trip.serviceId.value,
        budget
      )
    case ScheduleRecord.RouteValue(route) =>
      addIdentifier(current, "route", route.id.value, budget)
    case ScheduleRecord.StopValue(stop) =>
      addIdentifier(current, "stop", stop.id.value, budget)
    case ScheduleRecord.CalendarValue(calendar) =>
      addCalendarEvidence(current, calendar, budget)
    case _ => current

  private def addIdentifier(
      current: StaticCompatibilityEvidence,
      kind: String,
      value: String,
      budget: EvidenceBudget
  ): StaticCompatibilityEvidence =
    val existing = kind match
      case "trip"      => current.tripIds
      case "route"     => current.routeIds
      case "direction" => current.directionIds
      case "stop"      => current.stopIds
      case _           => Set.empty[String]
    if existing.contains(value) then current
    else
      val bytes = value.getBytes(StandardCharsets.UTF_8).length.toLong + 8L
      if current.retainedIdentifiers >= budget.maxIdentifiers ||
        bytes > budget.maxBytes - current.retainedBytes
      then current.copy(truncated = true)
      else
        val next = existing + value
        val updated = kind match
          case "trip"      => current.copy(tripIds = next)
          case "route"     => current.copy(routeIds = next)
          case "direction" => current.copy(directionIds = next)
          case "stop"      => current.copy(stopIds = next)
          case _           => current
        updated.copy(
          retainedIdentifiers = current.retainedIdentifiers + 1L,
          retainedBytes = current.retainedBytes + bytes
        )

  private def addTripRelation(
      current: StaticCompatibilityEvidence,
      tripId: String,
      routeId: String,
      directionId: Option[String],
      serviceId: String,
      budget: EvidenceBudget
  ): StaticCompatibilityEvidence =
    val existing = current.tripRelations.getOrElse(tripId, Set.empty)
    val relation = StaticTripRelation(routeId, directionId, serviceId)
    if existing.contains(relation) then current
    else
      val relationBytes =
        tripId.getBytes(StandardCharsets.UTF_8).length.toLong +
          routeId.getBytes(StandardCharsets.UTF_8).length.toLong +
          serviceId.getBytes(StandardCharsets.UTF_8).length.toLong +
          directionId
            .fold(0)(_.getBytes(StandardCharsets.UTF_8).length)
            .toLong +
          16L
      if current.retainedIdentifiers >= budget.maxIdentifiers ||
        relationBytes > budget.maxBytes - current.retainedBytes
      then current.copy(truncated = true)
      else
        current.copy(
          tripRelations = current.tripRelations.updated(
            tripId,
            existing + relation
          ),
          retainedIdentifiers = current.retainedIdentifiers + 1L,
          retainedBytes = current.retainedBytes + relationBytes
        )

  private def addCalendarEvidence(
      current: StaticCompatibilityEvidence,
      calendar: ServiceCalendar,
      budget: EvidenceBudget
  ): StaticCompatibilityEvidence =
    val serviceId = calendar.serviceId.value
    val weekly = calendar.weekly.map(value =>
      (value.startDate.value, value.endDate.value, value.daysOfWeek)
    )
    val exceptions = calendar.exceptions.map { value =>
      value.date.value -> (value.exception == ServiceException.Added)
    }.toMap
    val evidence = StaticServiceCalendarEvidence(weekly, exceptions)
    val retained = current.serviceCalendars.get(serviceId)
    if retained.contains(evidence) then current
    else
      val exceptionBytes = exceptions.size.toLong * 16L
      val bytes = serviceId.getBytes(StandardCharsets.UTF_8).length.toLong +
        24L + exceptionBytes
      val identifiers = 1L + exceptions.size.toLong
      if identifiers > budget.maxIdentifiers - current.retainedIdentifiers ||
        bytes > budget.maxBytes - current.retainedBytes
      then current.copy(truncated = true)
      else
        current.copy(
          serviceCalendars =
            current.serviceCalendars.updated(serviceId, evidence),
          retainedIdentifiers = current.retainedIdentifiers + identifiers,
          retainedBytes = current.retainedBytes + bytes
        )

  private def assessCompatibility(
      snapshot: GtfsRealtimeSnapshot,
      evidence: Option[StaticCompatibilityEvidence]
  ): KrakowReferenceCompatibility =
    val (candidates, completeness, versionHint) = snapshot match
      case GtfsRealtimeSnapshot.VehiclePositions(value) =>
        snapshotCompatibilityInput(value)
      case GtfsRealtimeSnapshot.TripUpdates(value) =>
        snapshotCompatibilityInput(value)
      case GtfsRealtimeSnapshot.ServiceAlerts(value) =>
        snapshotCompatibilityInput(value)
    if snapshotIsUnchanged(snapshot) then
      unavailableCompatibility("realtime_snapshot_unchanged")
    else
      evidence match
        case None =>
          unavailableCompatibility("static_evidence_not_accepted_in_session")
        case Some(static) =>
          val initial = CompatibilityAccumulator(
            scheduleVersion = versionHint match
              case None          => KrakowCompatibilityCounts(missing = 1L)
              case Some(version) =>
                static.feedVersion match
                  case None => KrakowCompatibilityCounts(insufficient = 1L)
                  case Some(expected) if expected == version.value =>
                    KrakowCompatibilityCounts(matched = 1L)
                  case Some(_) => KrakowCompatibilityCounts(mismatched = 1L)
          )
          val assessed = candidates.foldLeft(initial) { (counts, candidate) =>
            assessCandidate(candidate, static, counts)
          }
          val status =
            if static.truncated || completeness.contains(
                SnapshotCompleteness.Partial
              )
            then "partial"
            else "assessed"
          KrakowReferenceCompatibility(
            status,
            Option.when(static.truncated)("static_evidence_bound_reached"),
            assessed.tripIds,
            assessed.tripRelationships,
            assessed.routeIds,
            assessed.directionIds,
            assessed.stopIds,
            assessed.serviceDateRange,
            assessed.serviceCalendar,
            assessed.scheduleVersion
          )

  private def snapshotIsUnchanged(snapshot: GtfsRealtimeSnapshot): Boolean =
    snapshot match
      case GtfsRealtimeSnapshot.VehiclePositions(value) =>
        value.result == AdmittedFeedSnapshotResult.Unchanged
      case GtfsRealtimeSnapshot.TripUpdates(value) =>
        value.result == AdmittedFeedSnapshotResult.Unchanged
      case GtfsRealtimeSnapshot.ServiceAlerts(value) =>
        value.result == AdmittedFeedSnapshotResult.Unchanged

  private def unavailableCompatibility(
      reason: String
  ): KrakowReferenceCompatibility =
    KrakowReferenceCompatibility(
      "unavailable",
      Some(reason),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts(),
      KrakowCompatibilityCounts()
    )

  private def snapshotCompatibilityInput[A <: RealtimeCandidate](
      snapshot: FeedSnapshot[A]
  ): (
      Vector[RealtimeCandidate],
      Option[SnapshotCompleteness],
      Option[SourceReferenceValue]
  ) =
    snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[A] =>
        (
          records.upserts.map(_.value),
          Some(records.completeness),
          snapshot.sourceScheduleVersionHint
        )
      case AdmittedFeedSnapshotResult.Unchanged =>
        (Vector.empty, None, snapshot.sourceScheduleVersionHint)

  private def assessCandidate(
      candidate: RealtimeCandidate,
      evidence: StaticCompatibilityEvidence,
      current: CompatibilityAccumulator
  ): CompatibilityAccumulator = candidate match
    case vehicle: VehicleObservation =>
      val withTrip = vehicle.tripReference match
        case Some(reference) =>
          assessTripReference(reference, evidence, current)
        case None => current.copy(tripIds = addMissing(current.tripIds))
      val withStop = vehicle.stopId match
        case Some(stop) =>
          withTrip.copy(stopIds =
            checkId(
              withTrip.stopIds,
              stop.value,
              evidence.stopIds,
              evidence.truncated
            )
          )
        case None => withTrip.copy(stopIds = addMissing(withTrip.stopIds))
      withStop
    case update: TripUpdate =>
      val withTrip = update.tripReference match
        case Some(reference) =>
          assessTripReference(reference, evidence, current)
        case None => current.copy(tripIds = addMissing(current.tripIds))
      update.stopUpdates.foldLeft(withTrip) { (counts, stopUpdate) =>
        stopUpdate.stop.stopId match
          case Some(stop) =>
            counts.copy(stopIds =
              checkId(
                counts.stopIds,
                stop.value,
                evidence.stopIds,
                evidence.truncated
              )
            )
          case None => counts.copy(stopIds = addMissing(counts.stopIds))
      }
    case alert: ServiceAlert =>
      alert.selectors.toVector.flatten.flatMap(_.targets).foldLeft(current) {
        case (counts, AlertTarget.Trip(reference)) =>
          assessTripReference(reference, evidence, counts)
        case (counts, AlertTarget.Route(route)) =>
          counts.copy(routeIds =
            checkId(
              counts.routeIds,
              route.value,
              evidence.routeIds,
              evidence.truncated
            )
          )
        case (counts, AlertTarget.Stop(stop)) =>
          counts.copy(stopIds =
            checkId(
              counts.stopIds,
              stop.value,
              evidence.stopIds,
              evidence.truncated
            )
          )
        case (counts, _) => counts
      }
    case _ => current

  private def assessTripReference(
      reference: TripReference,
      evidence: StaticCompatibilityEvidence,
      current: CompatibilityAccumulator
  ): CompatibilityAccumulator =
    val source = reference.source
    val tripCounts = source.tripId match
      case Some(trip) =>
        checkId(
          current.tripIds,
          trip.value,
          evidence.tripIds,
          evidence.truncated
        )
      case None => addMissing(current.tripIds)
    val newTripCounts = source.newOccurrenceTripId.fold(tripCounts)(trip =>
      checkId(tripCounts, trip.value, evidence.tripIds, evidence.truncated)
    )
    val routes = source.routeId.fold(current.routeIds)(route =>
      checkId(
        current.routeIds,
        route.value,
        evidence.routeIds,
        evidence.truncated
      )
    )
    val directions = source.directionId.fold(current.directionIds)(direction =>
      checkId(
        current.directionIds,
        direction.value,
        evidence.directionIds,
        evidence.truncated
      )
    )
    val dateRange = source.serviceDate.fold(
      addMissing(current.serviceDateRange)
    )(checkDateRange(_, evidence.effectivePeriod, current.serviceDateRange))
    val newOccurrenceDateRange = source.newOccurrenceServiceDate.fold(
      dateRange
    )(checkDateRange(_, evidence.effectivePeriod, dateRange))
    val serviceCalendar = (source.tripId, source.serviceDate) match
      case (Some(trip), Some(date)) =>
        checkServiceCalendar(
          current.serviceCalendar,
          trip.value,
          date.value,
          evidence
        )
      case _ => addMissing(current.serviceCalendar)
    val newOccurrenceCalendar =
      (source.newOccurrenceTripId, source.newOccurrenceServiceDate) match
        case (Some(trip), Some(date)) =>
          checkServiceCalendar(
            serviceCalendar,
            trip.value,
            date.value,
            evidence
          )
        case _ => serviceCalendar
    val relationship = source.tripId
      .flatMap(trip => source.routeId.map(route => trip.value -> route.value))
      .fold(current.tripRelationships) { case (tripId, routeId) =>
        evidence.tripRelations.get(tripId) match
          case Some(relations) if relations.size > 1 =>
            addCount(
              current.tripRelationships,
              value => value.copy(ambiguous = value.ambiguous + 1L)
            )
          case Some(relations) if relations.exists(_.routeId == routeId) =>
            val directionMatches = source.directionId.forall(direction =>
              relations.exists(_.directionId.contains(direction.value))
            )
            if directionMatches then
              addCount(
                current.tripRelationships,
                value => value.copy(matched = value.matched + 1L)
              )
            else
              addCount(
                current.tripRelationships,
                value => value.copy(mismatched = value.mismatched + 1L)
              )
          case Some(_) =>
            addCount(
              current.tripRelationships,
              value => value.copy(mismatched = value.mismatched + 1L)
            )
          case None if evidence.truncated =>
            addCount(
              current.tripRelationships,
              value => value.copy(insufficient = value.insufficient + 1L)
            )
          case None =>
            addCount(
              current.tripRelationships,
              value => value.copy(mismatched = value.mismatched + 1L)
            )
      }
    current.copy(
      tripIds = newTripCounts,
      tripRelationships = relationship,
      routeIds = routes,
      directionIds = directions,
      serviceDateRange = newOccurrenceDateRange,
      serviceCalendar = newOccurrenceCalendar
    )

  private def checkServiceCalendar(
      counts: KrakowCompatibilityCounts,
      tripId: String,
      date: java.time.LocalDate,
      evidence: StaticCompatibilityEvidence
  ): KrakowCompatibilityCounts =
    evidence.tripRelations.get(tripId) match
      case Some(relations) if relations.size > 1 =>
        addCount(counts, value => value.copy(ambiguous = value.ambiguous + 1L))
      case Some(relations) =>
        relations.headOption.flatMap(relation =>
          evidence.serviceCalendars.get(relation.serviceId)
        ) match
          case Some(calendar) if calendar.runsOn(date) =>
            addCount(counts, value => value.copy(matched = value.matched + 1L))
          case Some(_) =>
            addCount(
              counts,
              value => value.copy(mismatched = value.mismatched + 1L)
            )
          case None =>
            addCount(
              counts,
              value => value.copy(insufficient = value.insufficient + 1L)
            )
      case None if evidence.truncated =>
        addCount(
          counts,
          value => value.copy(insufficient = value.insufficient + 1L)
        )
      case None =>
        addCount(
          counts,
          value => value.copy(mismatched = value.mismatched + 1L)
        )

  private def checkDateRange(
      date: ServiceDate,
      period: Option[EffectivePeriod],
      counts: KrakowCompatibilityCounts
  ): KrakowCompatibilityCounts = period match
    case None =>
      addCount(
        counts,
        value => value.copy(insufficient = value.insufficient + 1L)
      )
    case Some(range)
        if !date.value
          .isBefore(range.start) && !date.value.isAfter(range.end) =>
      addCount(counts, value => value.copy(matched = value.matched + 1L))
    case Some(_) =>
      addCount(counts, value => value.copy(mismatched = value.mismatched + 1L))

  private def checkId(
      counts: KrakowCompatibilityCounts,
      value: String,
      known: Set[String],
      truncated: Boolean
  ): KrakowCompatibilityCounts =
    if known.contains(value) then
      addCount(counts, current => current.copy(matched = current.matched + 1L))
    else if truncated then
      addCount(
        counts,
        current => current.copy(insufficient = current.insufficient + 1L)
      )
    else
      addCount(
        counts,
        current => current.copy(mismatched = current.mismatched + 1L)
      )

  private def addMissing(
      counts: KrakowCompatibilityCounts
  ): KrakowCompatibilityCounts =
    addCount(counts, current => current.copy(missing = current.missing + 1L))

  private def addCount(
      counts: KrakowCompatibilityCounts,
      update: KrakowCompatibilityCounts => KrakowCompatibilityCounts
  ): KrakowCompatibilityCounts = update(counts)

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
          normalizedEntities = None,
          compatibility = Option.when(
            feed.feedKind != KrakowFeedKind.StaticSchedule
          )(unavailableCompatibility(reason))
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
      limits: GtfsLimits = GtfsLimits.defaults,
      compatibilityIdentifierLimit: Long = 100000L,
      compatibilityByteLimit: Long = 4L * 1024L * 1024L
  ): IO[KrakowValidationSession] =
    if config == null || config.validationError.nonEmpty || provider == null ||
      monotonic == null || wallClock == null || sleep == null || limits == null ||
      compatibilityIdentifierLimit < 1L || compatibilityByteLimit < 1L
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
          limits,
          compatibilityIdentifierLimit,
          compatibilityByteLimit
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
