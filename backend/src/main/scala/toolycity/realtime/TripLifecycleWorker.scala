package toolycity.realtime

import cats.effect.{Deferred, IO, Ref, Resource}
import org.typelevel.log4cats.Logger
import java.time.{Duration as JavaDuration}
import scala.concurrent.duration.*
import toolycity.{Database, RuntimeMetrics}
import toolycity.domain.TripLifecyclePolicy
import toolycity.persistence.TripLifecycleCycleResult

private[toolycity] final case class TripLifecycleWorkerSettings private (
    pollInterval: FiniteDuration,
    claimLimit: Int,
    cycleDeadline: FiniteDuration,
    retryDelay: FiniteDuration,
    policy: TripLifecyclePolicy
):
  def maximumWorkPerCycle: Int = claimLimit * 3

private[toolycity] object TripLifecycleWorkerSettings:
  def from(
      pollInterval: FiniteDuration,
      claimLimit: Int,
      cycleDeadline: FiniteDuration,
      retryDelay: FiniteDuration,
      policy: TripLifecyclePolicy
  ): Either[IllegalArgumentException, TripLifecycleWorkerSettings] =
    val policyDurations =
      Option(policy).toVector.flatMap(value =>
        Vector(
          value.staleAfter,
          value.unresolvedOrphanLifetime,
          value.delayedServiceGrace,
          value.maximumActiveAge,
          value.detailRetentionGrace,
          value.replayProtectionHorizon,
          value.maximumFutureSkew
        )
      )
    val validPolicyPrecision =
      policyDurations.forall(value => value.getNano % 1000 == 0)
    if pollInterval <= scala.concurrent.duration.Duration.Zero ||
      pollInterval > 1.minute || claimLimit <= 0 || claimLimit > 100 ||
      cycleDeadline <= scala.concurrent.duration.Duration.Zero ||
      cycleDeadline > 1.minute || retryDelay <= Duration.Zero ||
      retryDelay > 1.minute || policy == null || !validPolicyPrecision
    then
      Left(
        new IllegalArgumentException(
          "trip lifecycle worker settings are invalid"
        )
      )
    else
      Right(
        new TripLifecycleWorkerSettings(
          pollInterval,
          claimLimit,
          cycleDeadline,
          retryDelay,
          policy
        )
      )

final class TripLifecycleWorker private (
    runningHealthy: Ref[IO, Boolean],
    failureCount: Ref[IO, Long],
    firstCycle: Deferred[IO, Unit]
):
  def healthy: IO[Boolean] = runningHealthy.get
  def failures: IO[Long] = failureCount.get
  def awaitFirstCycle: IO[Unit] = firstCycle.get

object TripLifecycleWorker:
  private val DefaultPolicy =
    TripLifecyclePolicy
      .from(
        staleAfter = JavaDuration.ofMinutes(5),
        unresolvedOrphanLifetime = JavaDuration.ofHours(24),
        delayedServiceGrace = JavaDuration.ofHours(12),
        maximumActiveAge = JavaDuration.ofHours(72),
        detailRetentionGrace = TripLifecyclePolicy.TerminalDataGrace,
        replayProtectionHorizon =
          TripLifecyclePolicy.DefaultReplayProtectionHorizon,
        maximumFutureSkew = JavaDuration.ofMinutes(2)
      )
      .fold(error => throw new IllegalStateException(error.message), identity)

  private val DefaultSettings =
    TripLifecycleWorkerSettings
      .from(10.seconds, 64, 5.seconds, 2.seconds, DefaultPolicy)
      .fold(throw _, identity)

  def resource(
      database: Database,
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, TripLifecycleWorker] =
    resourceWithSettings(database, logger, DefaultSettings, metrics)

  private[toolycity] def resourceWithSettings(
      database: Database,
      logger: Logger[IO],
      pollInterval: FiniteDuration,
      batchSize: Int,
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, TripLifecycleWorker] =
    TripLifecycleWorkerSettings
      .from(pollInterval, batchSize, 5.seconds, 2.seconds, DefaultPolicy)
      .fold(
        error => Resource.eval(IO.raiseError(error)),
        settings => resourceWithSettings(database, logger, settings, metrics)
      )

  private[toolycity] def resourceWithSettings(
      database: Database,
      logger: Logger[IO],
      settings: TripLifecycleWorkerSettings,
      metrics: Option[RuntimeMetrics]
  ): Resource[IO, TripLifecycleWorker] =
    if database == null || logger == null || settings == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "trip lifecycle worker settings are invalid"
          )
        )
      )
    else
      for
        runningHealthy <- Resource.eval(Ref.of[IO, Boolean](false))
        failureCount <- Resource.eval(Ref.of[IO, Long](0L))
        firstCycle <- Resource.eval(Deferred[IO, Unit])
        _ <- Resource.make(
          supervise(
            database,
            logger,
            runningHealthy,
            failureCount,
            settings,
            firstCycle,
            metrics
          ).start
        )(_.cancel)
      yield new TripLifecycleWorker(runningHealthy, failureCount, firstCycle)

  private def supervise(
      database: Database,
      logger: Logger[IO],
      runningHealthy: Ref[IO, Boolean],
      failureCount: Ref[IO, Long],
      settings: TripLifecycleWorkerSettings,
      firstCycle: Deferred[IO, Unit],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    def reportHealthy: IO[Unit] =
      runningHealthy.getAndSet(true).flatMap {
        case true  => IO.unit
        case false =>
          IO(
            metrics
              .foreach(_.realtimeWorkerEvent("trip_lifecycle", "recovered"))
          ) *>
            logger.info("Trip lifecycle worker recovered")
      }

    def recordCycle(
        batch: TripLifecycleCycleResult,
        elapsed: FiniteDuration
    ): IO[Unit] = IO {
      metrics.foreach(
        _.tripLifecycleCycleCompleted(
          batch.markedStale,
          batch.expired,
          batch.finalized,
          batch.workRemains,
          batch.oldestDueAgeSeconds,
          elapsed.toNanos
        )
      )
    }

    def cycle: IO[Unit] =
      IO.monotonic.flatMap { started =>
        database.realtime
          .processDueTripLifecycles(settings.claimLimit, settings.policy)
          .timeoutTo(
            settings.cycleDeadline,
            IO.raiseError(
              new java.util.concurrent.TimeoutException(
                "trip lifecycle worker cycle exceeded its deadline"
              )
            )
          )
          .flatMap { batch =>
            IO.monotonic.flatMap { finished =>
              recordCycle(batch, finished - started) *> reportHealthy *>
                firstCycle.complete(()).void *>
                IO.sleep(settings.pollInterval)
            }
          }
      }

    def failed(error: Throwable): IO[Unit] =
      failureCount.update(value =>
        if value == Long.MaxValue then value else value + 1L
      ) *> runningHealthy.set(false) *>
        IO(
          metrics.foreach(
            _.realtimeWorkerEvent("trip_lifecycle", "temporary_failure")
          )
        ) *>
        logger.warn(
          s"Trip lifecycle worker cycle failed: ${error.getMessage}"
        ) *>
        IO.sleep(settings.retryDelay)

    def loop: IO[Unit] =
      IO.defer(cycle).handleErrorWith(failed) *> IO.defer(loop)

    loop
