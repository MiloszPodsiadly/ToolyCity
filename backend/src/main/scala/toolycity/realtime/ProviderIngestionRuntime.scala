package toolycity.realtime

import cats.effect.{Clock, IO, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import java.time.{Duration as JavaDuration, Instant}
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import toolycity.provider.ProviderError
import toolycity.domain.{
  AdmittedFeedSnapshotResult,
  FeedSnapshot,
  SnapshotCompleteness
}
import toolycity.persistence.*

enum ProviderIngestionFeedState:
  case Starting
  case WaitingForReadiness
  case Polling
  case Published
  case Unchanged
  case Backoff
  case Blocked

enum ProviderIngestionPublicationResult:
  case Published
  case Unchanged

final case class ProviderIngestionCompletePublication(
    validatedAt: Instant,
    sourceObservedAt: Option[Instant],
    observationCount: Int,
    result: ProviderIngestionPublicationResult,
    publishedEventCount: Int
)

final case class ProviderIngestionFeedStatus(
    state: ProviderIngestionFeedState,
    consecutiveFailures: Int,
    lastSuccessfulPoll: Option[Instant],
    lastSourceSignal: Option[Instant],
    lastValidObservationCount: Int,
    reason: Option[String],
    lastRejectedObservationCount: Long = 0L,
    lastOmittedObservationCount: Long = 0L,
    lastPartial: Boolean = false,
    lastSourceSignalOutOfOrder: Boolean = false,
    lastSourceSignalFuture: Boolean = false,
    lastPublicationResult: Option[ProviderIngestionPublicationResult] = None,
    lastPublishedEventCount: Int = 0,
    totalPolls: Long = 0L,
    totalRetries: Long = 0L,
    totalPublishedSnapshots: Long = 0L,
    totalUnchangedSnapshots: Long = 0L,
    totalValidObservations: Long = 0L,
    totalRejectedObservations: Long = 0L,
    totalOmittedObservations: Long = 0L,
    totalPartialSnapshots: Long = 0L,
    totalPublishedEvents: Long = 0L,
    lastCompletePublication: Option[ProviderIngestionCompletePublication] = None
)

final case class ProviderIngestionFeed(
    id: String,
    initialDelay: FiniteDuration,
    poll: IO[Either[ProviderError, FeedSnapshot[?]]]
)

final class ProviderIngestionRuntime private (
    statuses: Ref[IO, Map[String, ProviderIngestionFeedStatus]]
):
  def feedStatuses: IO[Map[String, ProviderIngestionFeedStatus]] =
    statuses.get

object ProviderIngestionRuntime:
  private val MaximumFeeds = 15
  private val MaximumConcurrentPolls = 4
  private val InitialBackoff = 1.second
  private val MaximumBackoff = 5.minutes
  private val JitterRatio = 0.2

  private[toolycity] final case class Settings(
      pollInterval: FiniteDuration,
      initialBackoff: FiniteDuration,
      maximumBackoff: FiniteDuration
  )

  private val productionSettings = Settings(
    10.seconds,
    InitialBackoff,
    MaximumBackoff
  )

  def resource(
      feeds: Vector[ProviderIngestionFeed],
      publish: FeedSnapshot[?] => IO[RealtimePublicationOutcome],
      logger: Logger[IO],
      pollInterval: FiniteDuration,
      beforePoll: IO[Unit] = IO.unit,
      awaitReadiness: IO[Unit] = IO.unit
  ): Resource[IO, ProviderIngestionRuntime] =
    resourceWithStatus(
      feeds,
      publish,
      logger,
      pollInterval,
      beforePoll,
      awaitReadiness,
      (_, _) => IO.unit
    )

  private[toolycity] def resourceWithStatus(
      feeds: Vector[ProviderIngestionFeed],
      publish: FeedSnapshot[?] => IO[RealtimePublicationOutcome],
      logger: Logger[IO],
      pollInterval: FiniteDuration,
      beforePoll: IO[Unit],
      awaitReadiness: IO[Unit],
      statusChanged: (String, ProviderIngestionFeedStatus) => IO[Unit]
  ): Resource[IO, ProviderIngestionRuntime] =
    if pollInterval < 10.seconds || pollInterval > 300.seconds then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "provider polling interval must be between 10 and 300 seconds"
          )
        )
      )
    else
      resourceWith(
        feeds,
        publish,
        logger,
        productionSettings.copy(pollInterval = pollInterval),
        IO.sleep,
        IO.delay(java.util.concurrent.ThreadLocalRandom.current().nextDouble()),
        beforePoll,
        awaitReadiness,
        statusChanged
      )

  private[toolycity] def resourceWith(
      feeds: Vector[ProviderIngestionFeed],
      publish: FeedSnapshot[?] => IO[RealtimePublicationOutcome],
      logger: Logger[IO],
      settings: Settings,
      sleep: FiniteDuration => IO[Unit],
      jitter: IO[Double],
      beforePoll: IO[Unit] = IO.unit,
      awaitReadiness: IO[Unit] = IO.unit,
      statusChanged: (String, ProviderIngestionFeedStatus) => IO[Unit] =
        (_, _) => IO.unit
  ): Resource[IO, ProviderIngestionRuntime] =
    val invalid =
      feeds == null || publish == null || logger == null || settings == null ||
        sleep == null || jitter == null || beforePoll == null ||
        awaitReadiness == null || statusChanged == null || feeds.isEmpty ||
        feeds.size > MaximumFeeds || feeds.exists(feed =>
          feed == null || feed.id == null ||
            !feed.id.matches("[a-z0-9][a-z0-9-]{0,62}") ||
            feed.initialDelay < scala.concurrent.duration.Duration.Zero ||
            feed.poll == null
        ) || feeds.map(_.id).distinct.size != feeds.size ||
        settings.pollInterval < 10.seconds ||
        settings.maximumBackoff < settings.initialBackoff ||
        settings.initialBackoff <= scala.concurrent.duration.Duration.Zero
    if invalid then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("provider ingestion runtime is invalid")
        )
      )
    else
      for
        statuses <- Resource.eval(
          Ref.of[IO, Map[String, ProviderIngestionFeedStatus]](
            feeds
              .map(feed =>
                feed.id -> ProviderIngestionFeedStatus(
                  ProviderIngestionFeedState.Starting,
                  0,
                  None,
                  None,
                  0,
                  None
                )
              )
              .toMap
          )
        )
        concurrency <- Resource.eval(
          Semaphore[IO](MaximumConcurrentPolls.toLong)
        )
        fibers <- Resource.make(
          feeds.traverse(feed =>
            runFeed(
              feed,
              publish,
              logger,
              statuses,
              concurrency,
              settings,
              sleep,
              jitter,
              beforePoll,
              awaitReadiness,
              statusChanged
            ).start
          )
        )(_.traverse_(_.cancel))
        _ <- Resource.eval(
          logger.info(
            s"Provider ingestion runtime started feeds=${feeds.map(_.id).sorted.mkString(",")} " +
              s"maxConcurrent=$MaximumConcurrentPolls"
          )
        )
      yield new ProviderIngestionRuntime(statuses)

  private def runFeed(
      feed: ProviderIngestionFeed,
      publish: FeedSnapshot[?] => IO[RealtimePublicationOutcome],
      logger: Logger[IO],
      statuses: Ref[IO, Map[String, ProviderIngestionFeedStatus]],
      concurrency: Semaphore[IO],
      settings: Settings,
      sleep: FiniteDuration => IO[Unit],
      jitter: IO[Double],
      beforePoll: IO[Unit],
      awaitReadiness: IO[Unit],
      statusChanged: (String, ProviderIngestionFeedStatus) => IO[Unit]
  ): IO[Unit] =
    def update(
        state: ProviderIngestionFeedState,
        failures: Int,
        lastSuccess: Option[Instant],
        lastSignal: Option[Instant],
        observationCount: Int,
        reason: Option[String],
        summary: Option[SnapshotSummary] = None,
        sourceSignalOutOfOrder: Boolean = false,
        sourceSignalFuture: Boolean = false,
        pollAttempt: Boolean = false,
        publishedEventCount: Int = 0
    ): IO[Unit] =
      statuses
        .modify { current =>
          val previous = current(feed.id)
          val publicationResult = summary.map(_ =>
            state match
              case ProviderIngestionFeedState.Published =>
                ProviderIngestionPublicationResult.Published
              case _ => ProviderIngestionPublicationResult.Unchanged
          )
          val next = ProviderIngestionFeedStatus(
            state = state,
            consecutiveFailures = failures,
            lastSuccessfulPoll = lastSuccess,
            lastSourceSignal = lastSignal,
            lastValidObservationCount = observationCount,
            reason = reason,
            lastRejectedObservationCount = summary
              .map(_.rejectedObservationCount)
              .getOrElse(previous.lastRejectedObservationCount),
            lastOmittedObservationCount = summary
              .map(_.omittedObservationCount)
              .getOrElse(previous.lastOmittedObservationCount),
            lastPartial =
              summary.map(_.partial).getOrElse(previous.lastPartial),
            lastSourceSignalOutOfOrder = summary
              .map(_ => sourceSignalOutOfOrder)
              .getOrElse(previous.lastSourceSignalOutOfOrder),
            lastSourceSignalFuture = summary
              .map(_ => sourceSignalFuture)
              .getOrElse(previous.lastSourceSignalFuture),
            lastPublicationResult = publicationResult.orElse(
              previous.lastPublicationResult
            ),
            lastPublishedEventCount = summary.fold(
              previous.lastPublishedEventCount
            )(_ => publishedEventCount.max(0)),
            totalPolls = previous.totalPolls + (if pollAttempt then 1L else 0L),
            totalRetries = previous.totalRetries +
              (if state == ProviderIngestionFeedState.Backoff then 1L else 0L),
            totalPublishedSnapshots = previous.totalPublishedSnapshots +
              (if publicationResult.contains(
                   ProviderIngestionPublicationResult.Published
                 )
               then 1L
               else 0L),
            totalUnchangedSnapshots = previous.totalUnchangedSnapshots +
              (if publicationResult.contains(
                   ProviderIngestionPublicationResult.Unchanged
                 )
               then 1L
               else 0L),
            totalValidObservations = previous.totalValidObservations +
              summary.fold(0L)(_.validObservationCount.toLong),
            totalRejectedObservations = previous.totalRejectedObservations +
              summary.fold(0L)(_.rejectedObservationCount),
            totalOmittedObservations = previous.totalOmittedObservations +
              summary.fold(0L)(_.omittedObservationCount),
            totalPartialSnapshots = previous.totalPartialSnapshots +
              (if summary.exists(_.partial) then 1L else 0L),
            totalPublishedEvents = previous.totalPublishedEvents +
              summary.fold(0L)(_ => publishedEventCount.max(0).toLong),
            lastCompletePublication = summary
              .filterNot(_.partial)
              .flatMap { _ =>
                lastSuccess.map { validatedAt =>
                  ProviderIngestionCompletePublication(
                    validatedAt,
                    lastSignal,
                    observationCount.max(0),
                    publicationResult.getOrElse(
                      ProviderIngestionPublicationResult.Unchanged
                    ),
                    publishedEventCount.max(0)
                  )
                }
              }
              .orElse(previous.lastCompletePublication)
          )
          current.updated(feed.id, next) -> next
        }
        .flatMap(status => statusChanged(feed.id, status).attempt.void)

    def blocked(
        reason: String,
        lastSuccess: Option[Instant],
        lastSignal: Option[Instant],
        observationCount: Int
    ): IO[Unit] =
      update(
        ProviderIngestionFeedState.Blocked,
        0,
        lastSuccess,
        lastSignal,
        observationCount,
        Some(reason)
      ) *>
        logger.error(s"Provider feed blocked feed=${feed.id} reason=$reason")

    def pause(base: FiniteDuration, floor: FiniteDuration): IO[Unit] =
      jitter.flatMap { sample =>
        val normalized = sample.max(0.0).min(1.0)
        val multiplier = 1.0 + ((normalized * 2.0) - 1.0) * JitterRatio
        val jittered = FiniteDuration(
          (base.toNanos.toDouble * multiplier).toLong.max(1L),
          NANOSECONDS
        )
        sleep(jittered.max(floor))
      }

    def backoff(failures: Int): FiniteDuration =
      (0 until (failures.max(1).min(64) - 1))
        .foldLeft(settings.initialBackoff) { case (delay, _) =>
          (delay * 2).min(settings.maximumBackoff)
        }
        .min(settings.maximumBackoff)

    def retry(
        failures: Int,
        reason: String,
        retryAfter: Option[Instant] = None,
        lastSuccess: Option[Instant],
        lastSignal: Option[Instant],
        observationCount: Int
    ): IO[Unit] =
      clockDelayFloor(retryAfter).flatMap { floor =>
        val minimum = settings.pollInterval.max(floor)
        val delay = backoff(failures).max(minimum.min(settings.maximumBackoff))
        update(
          ProviderIngestionFeedState.Backoff,
          failures,
          lastSuccess,
          lastSignal,
          observationCount,
          Some(reason)
        ) *>
          logger.warn(
            s"Provider feed backoff feed=${feed.id} reason=$reason " +
              s"failures=$failures delay_ms=${delay.toMillis.max(minimum.toMillis)}"
          ) *>
          pause(delay, minimum)
      }

    def loop(
        failures: Int,
        lastSuccess: Option[Instant],
        lastSignal: Option[Instant],
        observationCount: Int
    ): IO[Unit] =
      update(
        ProviderIngestionFeedState.WaitingForReadiness,
        failures,
        lastSuccess,
        lastSignal,
        observationCount,
        None
      ) *>
        awaitReadiness *> update(
          ProviderIngestionFeedState.Polling,
          failures,
          lastSuccess,
          lastSignal,
          observationCount,
          None
        ) *> beforePoll.attempt.flatMap {
          case Left(failure: ScheduleImportFailure)
              if failure.storageAdmissionFailure.exists(_.recoverable) =>
            val nextFailures = failures + 1
            retry(
              nextFailures,
              "storage_evidence_unavailable",
              lastSuccess = lastSuccess,
              lastSignal = lastSignal,
              observationCount = observationCount
            ) *>
              loop(nextFailures, lastSuccess, lastSignal, observationCount)
          case Left(failure: PersistenceError)
              if failure.kind == PersistenceFailureKind.ConnectionUnavailable ||
                failure.kind == PersistenceFailureKind.Timeout =>
            val nextFailures = failures + 1
            retry(
              nextFailures,
              "storage_evidence_unavailable",
              lastSuccess = lastSuccess,
              lastSignal = lastSignal,
              observationCount = observationCount
            ) *>
              loop(nextFailures, lastSuccess, lastSignal, observationCount)
          case Left(_) =>
            blocked(
              "storage_evidence_invalid",
              lastSuccess,
              lastSignal,
              observationCount
            )
          case Right(_) =>
            concurrency.permit
              .use { _ =>
                update(
                  ProviderIngestionFeedState.Polling,
                  failures,
                  lastSuccess,
                  lastSignal,
                  observationCount,
                  None,
                  pollAttempt = true
                ) *> feed.poll
              }
              .attempt
              .flatMap {
                case Left(_) =>
                  val nextFailures = failures + 1
                  retry(
                    nextFailures,
                    "poll_failed",
                    lastSuccess = lastSuccess,
                    lastSignal = lastSignal,
                    observationCount = observationCount
                  ) *>
                    loop(
                      nextFailures,
                      lastSuccess,
                      lastSignal,
                      observationCount
                    )
                case Right(Left(error)) =>
                  error match
                    case ProviderError.Unavailable(_, _) |
                        ProviderError.Timeout(_, _) =>
                      val nextFailures = failures + 1
                      retry(
                        nextFailures,
                        "source_unavailable",
                        lastSuccess = lastSuccess,
                        lastSignal = lastSignal,
                        observationCount = observationCount
                      ) *>
                        loop(
                          nextFailures,
                          lastSuccess,
                          lastSignal,
                          observationCount
                        )
                    case ProviderError.RateLimited(_, _, retryAfter) =>
                      val nextFailures = failures + 1
                      retry(
                        nextFailures,
                        "rate_limited",
                        retryAfter,
                        lastSuccess,
                        lastSignal,
                        observationCount
                      ) *>
                        loop(
                          nextFailures,
                          lastSuccess,
                          lastSignal,
                          observationCount
                        )
                    case ProviderError.Unauthorized(_, _) =>
                      blocked(
                        "unauthorized",
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case ProviderError.Forbidden(_, _) =>
                      blocked(
                        "forbidden",
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case ProviderError.CapabilityUnverified(_, _, _) =>
                      blocked(
                        "capability_unverified",
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case ProviderError.UnsupportedCapability(_, _, _) =>
                      blocked(
                        "unsupported_capability",
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case ProviderError.InvalidPayload(_, _, _) =>
                      val nextFailures = failures + 1
                      retry(
                        nextFailures,
                        "invalid_payload",
                        lastSuccess = lastSuccess,
                        lastSignal = lastSignal,
                        observationCount = observationCount
                      ) *> loop(
                        nextFailures,
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case ProviderError.UnsupportedFeedSemantics(_, _) =>
                      blocked(
                        "unsupported_feed_semantics",
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                case Right(Right(snapshot)) =>
                  publish(snapshot).attempt.flatMap {
                    case Left(failure: RealtimePublicationFailure)
                        if isPermanentPublicationFailure(failure.kind) =>
                      blocked(
                        failure.kind.toString
                          .toLowerCase(java.util.Locale.ROOT),
                        lastSuccess,
                        lastSignal,
                        observationCount
                      )
                    case Left(_) =>
                      val nextFailures = failures + 1
                      retry(
                        nextFailures,
                        "publication_unavailable",
                        lastSuccess = lastSuccess,
                        lastSignal = lastSignal,
                        observationCount = observationCount
                      ) *>
                        loop(
                          nextFailures,
                          lastSuccess,
                          lastSignal,
                          observationCount
                        )
                    case Right(outcome) =>
                      Clock[IO].realTimeInstant.flatMap { now =>
                        val summary = summarize(snapshot, now)
                        val sourceSignal = summary.latestSourceSignal
                        val sourceSignalOutOfOrder = sourceSignal.exists(
                          current => lastSignal.exists(current.isBefore)
                        )
                        val nextSignal = sourceSignal.fold(lastSignal) {
                          current =>
                            Some(
                              lastSignal.fold(current) { previous =>
                                if current.isAfter(previous) then current
                                else previous
                              }
                            )
                        }
                        val signalReason =
                          if summary.sourceSignalFutureSeen then
                            Some("source_signal_future")
                          else
                            Option.when(sourceSignalOutOfOrder)(
                              "source_signal_older"
                            )
                        val state = outcome.state match
                          case RealtimePublicationState.Unchanged |
                              RealtimePublicationState.EmptyComplete |
                              RealtimePublicationState.EmptyPartial =>
                            ProviderIngestionFeedState.Unchanged
                          case _ => ProviderIngestionFeedState.Published
                        update(
                          state,
                          0,
                          Some(now),
                          nextSignal,
                          summary.validObservationCount,
                          signalReason,
                          Some(summary),
                          sourceSignalOutOfOrder,
                          summary.sourceSignalFutureSeen,
                          publishedEventCount = outcome.events.size
                        ) *>
                          logger.info(
                            s"Provider feed poll feed=${feed.id} state=${state.toString.toLowerCase(java.util.Locale.ROOT)} " +
                              s"valid_observations=${summary.validObservationCount} " +
                              s"rejected_observations=${summary.rejectedObservationCount} " +
                              s"omitted_observations=${summary.omittedObservationCount} " +
                              s"partial=${summary.partial} published_events=${outcome.events.size} " +
                              s"source_signal_age_seconds=${nextSignal.map(signal => java.time.Duration.between(signal, now).toSeconds.max(0L)).fold("unknown")(_.toString)}"
                          ) *>
                          sleep(settings.pollInterval) *>
                          loop(
                            0,
                            Some(now),
                            nextSignal,
                            summary.validObservationCount
                          )
                      }
                  }
              }
        }

    sleep(feed.initialDelay) *> loop(0, None, None, 0)

  private final case class SnapshotSummary(
      validObservationCount: Int,
      rejectedObservationCount: Long,
      omittedObservationCount: Long,
      partial: Boolean,
      latestSourceSignal: Option[Instant],
      sourceSignalFutureSeen: Boolean
  )

  private val MaximumSourceSignalFutureSkew = JavaDuration.ofMinutes(2L)

  private def summarize(
      snapshot: FeedSnapshot[?],
      now: Instant
  ): SnapshotSummary =
    snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[?] =>
        val sourceSignals = records.upserts.flatMap(
          _.value.metadata.observedAt
        )
        val latestAllowedSignal =
          try Some(now.plus(MaximumSourceSignalFutureSkew))
          catch case _: java.time.DateTimeException => None
        val trustworthySignals = sourceSignals.filter(signal =>
          !signal.isAfter(now) &&
            latestAllowedSignal.forall(allowed => !signal.isAfter(allowed))
        )
        SnapshotSummary(
          records.upserts.size,
          records.diagnostics.flatMap(_.rejectedRecordCount).getOrElse(0L),
          records.diagnostics.flatMap(_.omittedRecordCount).getOrElse(0L),
          records.completeness == SnapshotCompleteness.Partial,
          trustworthySignals.maxOption,
          sourceSignals.exists(signal =>
            latestAllowedSignal.exists(signal.isAfter)
          )
        )
      case AdmittedFeedSnapshotResult.Unchanged =>
        SnapshotSummary(0, 0L, 0L, false, None, false)

  private def isPermanentPublicationFailure(
      kind: RealtimePublicationFailureKind
  ): Boolean =
    kind match
      case RealtimePublicationFailureKind.ControlledValidation |
          RealtimePublicationFailureKind.CatalogRejected |
          RealtimePublicationFailureKind.InvalidSnapshot |
          RealtimePublicationFailureKind.InvalidEvent =>
        true
      case _ => false

  private def clockDelayFloor(retryAfter: Option[Instant]): IO[FiniteDuration] =
    Clock[IO].realTimeInstant.map { now =>
      retryAfter
        .flatMap { instant =>
          try
            val nanos = JavaDuration.between(now, instant).toNanos
            Option.when(nanos > 0L)(FiniteDuration(nanos, NANOSECONDS))
          catch case _: ArithmeticException => None
        }
        .getOrElse(Duration.Zero)
    }
