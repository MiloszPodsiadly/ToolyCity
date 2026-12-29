package toolycity.realtime

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import java.time.Instant
import java.time.temporal.ChronoUnit
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import toolycity.{Database, RuntimeMetrics}
import toolycity.persistence.{
  RetentionPolicy,
  RetentionRunResult,
  TripLifecycleRetentionBatch
}

private[toolycity] final case class RetentionWorkerSettings private (
    pollInterval: FiniteDuration,
    backlogDelay: FiniteDuration,
    cycleDeadline: FiniteDuration,
    retryDelay: FiniteDuration,
    policy: RetentionPolicy
)

private[toolycity] object RetentionWorkerSettings:
  def from(
      pollInterval: FiniteDuration,
      backlogDelay: FiniteDuration,
      cycleDeadline: FiniteDuration,
      retryDelay: FiniteDuration,
      policy: RetentionPolicy
  ): Either[IllegalArgumentException, RetentionWorkerSettings] =
    if pollInterval <= Duration.Zero || pollInterval > 1.day ||
      backlogDelay <= Duration.Zero || backlogDelay > pollInterval ||
      cycleDeadline <= Duration.Zero || cycleDeadline > 1.minute ||
      retryDelay <= Duration.Zero || retryDelay > 1.minute ||
      policy == null || policy.validate.isLeft
    then
      Left(
        new IllegalArgumentException("retention worker settings are invalid")
      )
    else
      Right(
        new RetentionWorkerSettings(
          pollInterval,
          backlogDelay,
          cycleDeadline,
          retryDelay,
          policy
        )
      )

final class RetentionWorker private (
    runningHealthy: Ref[IO, Boolean],
    failureCount: Ref[IO, Long],
    firstCycle: Deferred[IO, Unit]
):
  def healthy: IO[Boolean] = runningHealthy.get
  def failures: IO[Long] = failureCount.get
  def awaitFirstCycle: IO[Unit] = firstCycle.get

object RetentionWorker:
  private val DefaultSettings =
    RetentionWorkerSettings
      .from(5.minutes, 1.second, 20.seconds, 5.seconds, RetentionPolicy())
      .fold(throw _, identity)

  def resource(
      database: Database,
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RetentionWorker] =
    resourceWithSettings(database, logger, DefaultSettings, metrics)

  private[toolycity] def resourceWithSettings(
      database: Database,
      logger: Logger[IO],
      settings: RetentionWorkerSettings,
      metrics: Option[RuntimeMetrics]
  ): Resource[IO, RetentionWorker] =
    if database == null || logger == null || settings == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("retention worker settings are invalid")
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
            settings,
            runningHealthy,
            failureCount,
            firstCycle,
            metrics
          ).start
        )(_.cancel)
      yield new RetentionWorker(runningHealthy, failureCount, firstCycle)

  private def supervise(
      database: Database,
      logger: Logger[IO],
      settings: RetentionWorkerSettings,
      runningHealthy: Ref[IO, Boolean],
      failureCount: Ref[IO, Long],
      firstCycle: Deferred[IO, Unit],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    def reportHealthy: IO[Unit] =
      runningHealthy.getAndSet(true).flatMap {
        case true  => IO.unit
        case false =>
          IO(
            metrics.foreach(_.realtimeWorkerEvent("retention", "recovered"))
          ) *>
            logger.info("Retention worker recovered")
      }

    def recordCycle(
        result: RetentionRunResult,
        lifecycle: TripLifecycleRetentionBatch,
        elapsed: FiniteDuration
    ): IO[Unit] =
      val workRemains = result.workRemains || lifecycle.workRemains
      IO(
        metrics.foreach(
          _.retentionWorkerCycleCompleted(
            workRemains,
            elapsed.toNanos,
            lifecycle.vehicleStateReferencesExpired,
            lifecycle.detailRowsDeleted,
            lifecycle.summariesDeleted,
            lifecycle.markersDeleted,
            lifecycle.oldestDueAgeSeconds,
            lifecycle.storageBlocked.nonEmpty
          )
        )
      ) *>
        IO.whenA(
          lifecycle.detailRowsDeleted > 0 ||
            lifecycle.vehicleStateReferencesExpired > 0 ||
            lifecycle.summariesDeleted > 0 || lifecycle.markersDeleted > 0
        )(
          logger.info(
            s"Trip lifecycle retention expired vehicle references=${lifecycle.vehicleStateReferencesExpired}, " +
              s"removed details=${lifecycle.detailRowsDeleted}, " +
              s"summaries=${lifecycle.summariesDeleted}, markers=${lifecycle.markersDeleted}"
          )
        )

    def cycle: IO[Unit] =
      IO.monotonic.flatMap { started =>
        IO(Instant.now().truncatedTo(ChronoUnit.MICROS)).flatMap { now =>
          database.retention
            .cleanup(settings.policy, now)
            .flatMap { result =>
              database.realtime
                .cleanupTripLifecycleRetention(settings.policy.batchRows)
                .map(result -> _)
            }
            .timeoutTo(
              settings.cycleDeadline,
              IO.raiseError(
                new java.util.concurrent.TimeoutException(
                  "retention worker cycle exceeded its deadline"
                )
              )
            )
            .flatMap { (result, lifecycle) =>
              IO.monotonic.flatMap { finished =>
                val workRemains = result.workRemains || lifecycle.workRemains
                recordCycle(result, lifecycle, finished - started) *>
                  firstCycle.complete(()).void *>
                  (lifecycle.storageBlocked match
                    case Some(reason) =>
                      runningHealthy.set(false) *>
                        IO(
                          metrics.foreach(
                            _.realtimeWorkerEvent(
                              "retention",
                              "temporary_failure"
                            )
                          )
                        ) *>
                        logger.warn(
                          s"Retention worker storage admission is blocked: ${reason.toString}"
                        ) *>
                        IO.sleep(settings.retryDelay)
                    case None =>
                      reportHealthy *>
                        IO.sleep(
                          if workRemains then settings.backlogDelay
                          else settings.pollInterval
                        ))
              }
            }
        }
      }

    def failed(error: Throwable): IO[Unit] =
      failureCount.update(value =>
        if value == Long.MaxValue then value else value + 1L
      ) *> runningHealthy.set(false) *>
        IO(
          metrics.foreach(
            _.realtimeWorkerEvent("retention", "temporary_failure")
          )
        ) *>
        logger.warn(s"Retention worker cycle failed: ${error.getMessage}") *>
        IO.sleep(settings.retryDelay)

    def loop: IO[Unit] =
      IO.defer(cycle).handleErrorWith(failed) *> IO.defer(loop)

    loop
