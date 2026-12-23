package toolycity.realtime

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import dev.profunktor.redis4cats.RedisCommands
import dev.profunktor.redis4cats.effects.ScriptOutputType
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import toolycity.{Database, RuntimeMetrics}
import toolycity.persistence.*

final class RealtimeProjectionWorker private (
    runningHealthy: Ref[IO, Boolean],
    failureCount: Ref[IO, Long]
):
  def healthy: IO[Boolean] = runningHealthy.get
  def failures: IO[Long] = failureCount.get

object RealtimeProjectionWorker:
  private val BatchSize = 64
  private val MaximumRedisWritesInFlight = 8
  private val IdleDelay = 250.millis
  private val RetryDelay = 1.second
  private val BacklogMetricsInterval = 2.seconds
  private val MaximumPayloadBytes = 80 * 1024
  private val MarkerTtlSeconds = RealtimeReceiptLimits.snapshotRetentionSeconds
  private val ReconciliationPageSize = 256
  private val ReconciliationPageInterval = 250.millis
  private val ReconciliationInterval = 1.minute

  private final case class ProjectionAttempt(
      work: RealtimeProjectionWork,
      redisResult: Long
  )

  private final case class ReconciliationState(
      vehicleCursor: Option[RealtimeVehicleProjectionCursor],
      typedCursor: Option[RealtimeTypedProjectionCursor],
      vehicleDone: Boolean,
      typedDone: Boolean,
      nextVehicle: Boolean,
      nextPageAt: FiniteDuration
  )

  private def measuredStage[A](
      metrics: Option[RuntimeMetrics],
      stage: String
  )(operation: IO[A]): IO[A] =
    metrics match
      case None        => operation
      case Some(value) =>
        IO.monotonic.flatMap { started =>
          operation.guarantee(
            IO.monotonic.flatMap { finished =>
              IO(
                value.realtimeStageCompleted(
                  stage,
                  (finished - started).toNanos
                )
              )
            }
          )
        }

  private def measuredRedisWrite(
      metrics: Option[RuntimeMetrics],
      redis: RedisCommands[IO, String, String],
      work: RealtimeProjectionWork
  ): IO[ProjectionAttempt] =
    val operation = measuredStage(metrics, "redis_lua_write")(
      writeProjection(redis, work)
    )
    metrics match
      case None        => operation
      case Some(value) =>
        IO(value.realtimeProjectionWriteStarted()) *>
          operation.guarantee(IO(value.realtimeProjectionWriteFinished()))

  private val revisionSafeWrite =
    """local current = redis.call('GET', KEYS[1])
      |if current and current > ARGV[1] then
      |  return 0
      |end
      |local reconciled = current and current == ARGV[1]
      |redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
      |if ARGV[3] == '1' and tonumber(ARGV[4]) > 0 then
      |  redis.call('SET', KEYS[2], ARGV[5], 'EX', ARGV[4])
      |else
      |  redis.call('DEL', KEYS[2])
      |end
      |if reconciled then
      |  return 2
      |end
      |return 1""".stripMargin

  def resource(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeProjectionWorker] =
    configuredResource(
      database,
      redis,
      logger,
      metrics,
      ReconciliationInterval
    )

  private[realtime] def resourceWithReconciliationInterval(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      interval: FiniteDuration,
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeProjectionWorker] =
    if interval <= Duration.Zero then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("projection repair interval is invalid")
        )
      )
    else configuredResource(database, redis, logger, metrics, interval)

  private def configuredResource(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics],
      reconciliationInterval: FiniteDuration
  ): Resource[IO, RealtimeProjectionWorker] =
    for
      runningHealthy <- Resource.eval(Ref.of[IO, Boolean](false))
      failureCount <- Resource.eval(Ref.of[IO, Long](0L))
      lastBacklogUpdate <- Resource.eval(
        Ref.of[IO, FiniteDuration](Duration.Zero)
      )
      reconciliation <- Resource.eval(
        Ref.of[IO, ReconciliationState](
          ReconciliationState(None, None, false, false, true, Duration.Zero)
        )
      )
      _ <- Resource.make(
        run(
          database,
          redis,
          logger,
          runningHealthy,
          failureCount,
          lastBacklogUpdate,
          reconciliation,
          reconciliationInterval,
          metrics
        ).start
      )(_.cancel)
    yield new RealtimeProjectionWorker(runningHealthy, failureCount)

  private def run(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      runningHealthy: Ref[IO, Boolean],
      failureCount: Ref[IO, Long],
      lastBacklogUpdate: Ref[IO, FiniteDuration],
      reconciliation: Ref[IO, ReconciliationState],
      reconciliationInterval: FiniteDuration,
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    def reportHealthy(value: Boolean): IO[Unit] =
      runningHealthy.getAndSet(value).flatMap {
        case previous if previous == value => IO.unit
        case _ if value => logger.info("Realtime projection worker recovered")
        case _          => logger.warn("Realtime projection worker is degraded")
      }

    def updateBacklog: IO[Unit] =
      IO.monotonic.flatMap { now =>
        lastBacklogUpdate
          .modify { previous =>
            if now - previous >= BacklogMetricsInterval then now -> true
            else previous -> false
          }
          .flatMap { due =>
            if !due then IO.unit
            else
              database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
                val ageNanos = backlog.oldestRequestedAt.map { requestedAt =>
                  math.max(
                    0L,
                    java.time.Duration
                      .between(requestedAt, java.time.Instant.now())
                      .toNanos
                  )
                }
                IO(
                  metrics.foreach(
                    _.realtimeProjectionBacklog(backlog.pendingKeys, ageNanos)
                  )
                )
              }
          }
      }

    def processBatch: IO[Int] =
      measuredStage(metrics, "projection_read_batch")(
        database.realtime.readRealtimeProjectionBatch(BatchSize)
      ).flatMap { batch =>
        projectBatch(database, redis, batch, metrics) *>
          updateBacklog *> reconcileOnePage.as(batch.size)
      }

    def reconcileOnePage: IO[Unit] =
      IO.monotonic.flatMap { now =>
        reconciliation.get.flatMap { current =>
          if now < current.nextPageAt then IO.unit
          else if current.vehicleDone && current.typedDone then
            reconciliation.set(
              ReconciliationState(
                None,
                None,
                vehicleDone = false,
                typedDone = false,
                nextVehicle = true,
                nextPageAt = now + reconciliationInterval
              )
            )
          else
            val readVehicles = !current.vehicleDone &&
              (current.typedDone || current.nextVehicle)
            if readVehicles then
              database.realtime
                .readRealtimeVehicleProjectionRepairPage(
                  current.vehicleCursor,
                  ReconciliationPageSize
                )
                .flatMap { works =>
                  projectRepairBatch(redis, works, metrics) *>
                    IO(
                      metrics.foreach(
                        _.realtimeProjectionReconciliationCompleted(works.size)
                      )
                    ) *>
                    reconciliation.set(
                      current.copy(
                        vehicleCursor = works.lastOption.flatMap {
                          _.target match
                            case RealtimeProjectionTarget.Vehicle(
                                  providerId,
                                  namespaceKind,
                                  namespaceValue,
                                  vehicleId
                                ) =>
                              Some(
                                RealtimeVehicleProjectionCursor(
                                  providerId,
                                  namespaceKind,
                                  namespaceValue,
                                  vehicleId
                                )
                              )
                            case _ => current.vehicleCursor
                        },
                        vehicleDone = works.size < ReconciliationPageSize,
                        nextVehicle = false,
                        nextPageAt = now + ReconciliationPageInterval
                      )
                    )
                }
            else
              database.realtime
                .readRealtimeTypedProjectionRepairPage(
                  current.typedCursor,
                  ReconciliationPageSize
                )
                .flatMap { works =>
                  projectRepairBatch(redis, works, metrics) *>
                    IO(
                      metrics.foreach(
                        _.realtimeProjectionReconciliationCompleted(works.size)
                      )
                    ) *>
                    reconciliation.set(
                      current.copy(
                        typedCursor = works.lastOption.flatMap {
                          _.target match
                            case RealtimeProjectionTarget.Typed(
                                  providerId,
                                  datasetId,
                                  feedId,
                                  feedScopeId,
                                  capability,
                                  entityKey
                                ) =>
                              Some(
                                RealtimeTypedProjectionCursor(
                                  providerId,
                                  datasetId,
                                  feedId,
                                  feedScopeId,
                                  capability,
                                  entityKey
                                )
                              )
                            case _ => current.typedCursor
                        },
                        typedDone = works.size < ReconciliationPageSize,
                        nextVehicle = true,
                        nextPageAt = now + ReconciliationPageInterval
                      )
                    )
                }
        }
      }

    def loop: IO[Unit] =
      processBatch.attempt.flatMap {
        case Right(count) =>
          reportHealthy(true) *>
            (if count == 0 then IO.sleep(IdleDelay) else IO.cede) *> loop
        case Left(error) =>
          metrics.foreach(_.realtimeProjectionCompleted("failed"))
          failureCount.update(value =>
            if value == Long.MaxValue then value else value + 1L
          ) *> reportHealthy(false) *>
            IO.sleep(RetryDelay) *> loop
      }
    loop

  private def projectBatch(
      database: Database,
      redis: RedisCommands[IO, String, String],
      works: Vector[RealtimeProjectionWork],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    if works.isEmpty then IO.unit
    else
      Stream
        .emits(works)
        .covary[IO]
        .parEvalMapUnordered(MaximumRedisWritesInFlight)(work =>
          measuredRedisWrite(metrics, redis, work)
        )
        .compile
        .toVector
        .flatMap { attempts =>
          measuredStage(metrics, "projection_acknowledgement_batch")(
            database.realtime
              .acknowledgeRealtimeProjections(attempts.map(_.work))
          ).flatMap { acknowledged =>
            IO {
              attempts.zip(acknowledged).foreach {
                case (attempt, wasAcknowledged) =>
                  val outcome =
                    if attempt.redisResult == 0L || !wasAcknowledged then
                      "superseded"
                    else if attempt.redisResult == 2L then "reconciled"
                    else "projected"
                  metrics.foreach(_.realtimeProjectionCompleted(outcome))
              }
            }
          }
        }

  private def projectRepairBatch(
      redis: RedisCommands[IO, String, String],
      works: Vector[RealtimeProjectionWork],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    if works.isEmpty then IO.unit
    else
      Stream
        .emits(works)
        .covary[IO]
        .parEvalMapUnordered(MaximumRedisWritesInFlight)(work =>
          measuredRedisWrite(metrics, redis, work)
        )
        .compile
        .toVector
        .flatMap { attempts =>
          IO {
            attempts.foreach { attempt =>
              metrics.foreach(
                _.realtimeProjectionCompleted(
                  if attempt.redisResult == 0L then "superseded"
                  else "reconciled"
                )
              )
            }
          }
        }

  private def writeProjection(
      redis: RedisCommands[IO, String, String],
      work: RealtimeProjectionWork
  ): IO[ProjectionAttempt] =
    val operation =
      val serializedBytes =
        work.payload.fold(0)(_.getBytes(StandardCharsets.UTF_8).length)
      if work.revision <= 0L || work.intentRevision <= 0L ||
        work.payloadTtlSeconds < 0L || serializedBytes > MaximumPayloadBytes
      then
        IO.raiseError(
          new IllegalStateException("realtime projection item is invalid")
        )
      else
        val (revisionKey, payloadKey) = redisKeys(work.target)
        val revision = f"${work.revision}%019d"
        redis
          .eval(
            revisionSafeWrite,
            ScriptOutputType.Integer,
            List(revisionKey, payloadKey),
            List(
              revision,
              MarkerTtlSeconds.toString,
              if work.payload.nonEmpty && work.payloadTtlSeconds > 0L then "1"
              else "0",
              work.payloadTtlSeconds.toString,
              work.payload.getOrElse("")
            )
          )
          .map(result => result)
    operation.map(result => ProjectionAttempt(work, result))

  private[realtime] def redisKeys(
      target: RealtimeProjectionTarget
  ): (String, String) =
    val digest = targetDigest(target)
    val base = s"toolycity:realtime:v1:{$digest}"
    s"$base:revision" -> s"$base:value"

  private def targetDigest(target: RealtimeProjectionTarget): String =
    val identity = target match
      case RealtimeProjectionTarget.Vehicle(
            providerId,
            namespaceKind,
            namespaceValue,
            vehicleId
          ) =>
        Vector("vehicle", providerId, namespaceKind, namespaceValue, vehicleId)
      case RealtimeProjectionTarget.Typed(
            providerId,
            datasetId,
            feedId,
            scopeId,
            capability,
            entityKey
          ) =>
        Vector(
          "typed",
          providerId,
          datasetId,
          feedId,
          scopeId.toString,
          capability,
          entityKey
        )
    val hasher = MessageDigest.getInstance("SHA-256")
    val bytes = identity.mkString("\u0000").getBytes(StandardCharsets.UTF_8)
    hasher.digest(bytes).iterator.map(byte => f"${byte & 0xff}%02x").mkString
