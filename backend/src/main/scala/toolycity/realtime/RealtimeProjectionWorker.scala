package toolycity.realtime

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import dev.profunktor.redis4cats.RedisCommands
import dev.profunktor.redis4cats.effects.ScriptOutputType
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import toolycity.{Database, RealtimeProjectionOwnership, RuntimeMetrics}
import toolycity.persistence.*

final class RealtimeProjectionWorker private (
    runningHealthy: Ref[IO, Boolean],
    failureCount: Ref[IO, Long],
    ownerGenerationValue: AtomicLong,
    ownerBackendPidValue: AtomicInteger
):
  def ownerGeneration: Long = ownerGenerationValue.get()
  private[realtime] def ownerBackendPid: IO[Int] = IO.delay {
    val pid = ownerBackendPidValue.get()
    if pid <= 0 then
      throw new IllegalStateException(
        "realtime projection owner backend is unavailable"
      )
    pid
  }
  def healthy: IO[Boolean] = runningHealthy.get
  def failures: IO[Long] = failureCount.get

object RealtimeProjectionWorker:
  private val BatchSize = 64
  private val MaximumRedisWritesInFlight = 8
  private val IdleDelay = 50.millis
  private val RetryDelay = 1.second
  private val BacklogMetricsInterval = 2.seconds
  private val MaximumPayloadBytes = 80 * 1024
  private val MarkerTtlSeconds = RealtimeReceiptLimits.snapshotRetentionSeconds
  private val EqualRevisionPayloadExpiryToleranceMillis = 1000L
  private val MarkerRefreshWindowMillis = 120000L
  private val ReconciliationPageSize = 256
  private val ReconciliationPageInterval = 250.millis
  private val ReconciliationInterval = 1.minute
  private val OwnershipCheckInterval = 1.second

  private final class ProjectionOwnershipLost
      extends IllegalStateException(
        "realtime projection worker lost its PostgreSQL ownership session"
      )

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

  private final case class ProjectionIntentSweep(
      cutoff: Instant,
      cursor: Option[RealtimeProjectionServiceCursor]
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
      work: RealtimeProjectionWork,
      ownerGeneration: Long,
      readStartedAt: FiniteDuration
  ): IO[ProjectionAttempt] =
    val operation = measuredStage(metrics, "redis_lua_write")(
      writeProjection(redis, work, ownerGeneration, readStartedAt)
    ).map(result => ProjectionAttempt(work, result))
    metrics match
      case None        => operation
      case Some(value) =>
        IO(value.realtimeProjectionWriteStarted()) *>
          operation.guarantee(IO(value.realtimeProjectionWriteFinished()))

  private[realtime] val revisionSafeWrite =
    """local current = redis.call('GET', KEYS[1])
      |if current and (#current ~= 19 or not string.match(current, '^%d+$')) then
      |  current = nil
      |end
      |if current and current > ARGV[1] then
      |  return 0
      |end
      |local reconciled = current and current == ARGV[1]
      |local payloadExpected = ARGV[3] == '1'
      |if reconciled then
      |  local payloadMatches = false
      |  if payloadExpected then
      |    local payload = redis.call('GET', KEYS[2])
      |    if payload == ARGV[5] then
      |      local payloadTtl = redis.call('PTTL', KEYS[2])
      |      payloadMatches = payloadTtl > 0 and
      |        math.abs(payloadTtl - tonumber(ARGV[4])) <= tonumber(ARGV[6])
      |    end
      |  else
      |    payloadMatches = redis.call('EXISTS', KEYS[2]) == 0
      |  end
      |  local markerTtl = redis.call('PTTL', KEYS[1])
      |  if payloadMatches and markerTtl > tonumber(ARGV[7]) then
      |    return 3
      |  end
      |  if markerTtl <= tonumber(ARGV[7]) then
      |    redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
      |  end
      |  if not payloadMatches then
      |    if payloadExpected and tonumber(ARGV[4]) > 0 then
      |      redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[4])
      |    else
      |      redis.call('DEL', KEYS[2])
      |    end
      |  end
      |  return 2
      |end
      |redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
      |if payloadExpected and tonumber(ARGV[4]) > 0 then
      |  redis.call('SET', KEYS[2], ARGV[5], 'PX', ARGV[4])
      |else
      |  redis.call('DEL', KEYS[2])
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
      ReconciliationInterval,
      _ => IO.unit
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
    else
      configuredResource(
        database,
        redis,
        logger,
        metrics,
        interval,
        _ => IO.unit
      )

  private[realtime] def resourceWithProjectionBatchHook(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      beforeAcknowledge: Vector[RealtimeProjectionWork] => IO[Unit],
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, RealtimeProjectionWorker] =
    configuredResource(
      database,
      redis,
      logger,
      metrics,
      ReconciliationInterval,
      beforeAcknowledge
    )

  private def configuredResource(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      metrics: Option[RuntimeMetrics],
      reconciliationInterval: FiniteDuration,
      beforeAcknowledge: Vector[RealtimeProjectionWork] => IO[Unit]
  ): Resource[IO, RealtimeProjectionWorker] =
    for
      runningHealthy <- Resource.eval(Ref.of[IO, Boolean](false))
      failureCount <- Resource.eval(Ref.of[IO, Long](0L))
      ownerGeneration <- Resource.eval(IO(new AtomicLong(0L)))
      ownerBackendPid <- Resource.eval(IO(new AtomicInteger(0)))
      _ <- Resource.make(
        supervise(
          database,
          redis,
          logger,
          runningHealthy,
          failureCount,
          ownerGeneration,
          ownerBackendPid,
          reconciliationInterval,
          beforeAcknowledge,
          metrics
        ).start
      )(_.cancel)
    yield new RealtimeProjectionWorker(
      runningHealthy,
      failureCount,
      ownerGeneration,
      ownerBackendPid
    )

  private def supervise(
      database: Database,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      runningHealthy: Ref[IO, Boolean],
      failureCount: Ref[IO, Long],
      ownerGeneration: AtomicLong,
      ownerBackendPid: AtomicInteger,
      reconciliationInterval: FiniteDuration,
      beforeAcknowledge: Vector[RealtimeProjectionWork] => IO[Unit],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    def failedAcquisition: IO[Unit] =
      failureCount.update(value =>
        if value == Long.MaxValue then value else value + 1L
      ) *> runningHealthy.set(false) *>
        logger.warn("Realtime projection worker ownership is unavailable") *>
        IO.sleep(RetryDelay) *> acquire

    def acquire: IO[Unit] =
      database.realtimeProjectionOwnership
        .use {
          case None =>
            IO.raiseError(
              new IllegalStateException(
                "another realtime projection worker owns the database lease"
              )
            )
          case Some(ownership) =>
            IO(ownerGeneration.set(ownership.generation)) *>
              ownership.session.backendPid.flatMap { pid =>
                IO(ownerBackendPid.set(pid)) *> (for
                  lastBacklogUpdate <- Ref.of[IO, FiniteDuration](Duration.Zero)
                  reconciliation <- Ref.of[IO, ReconciliationState](
                    ReconciliationState(
                      None,
                      None,
                      false,
                      false,
                      true,
                      Duration.Zero
                    )
                  )
                  intentSweep <- Ref.of[IO, Option[ProjectionIntentSweep]](None)
                  now <- IO.monotonic
                  lastOwnershipCheck <- Ref.of[IO, FiniteDuration](now)
                  _ <- run(
                    database,
                    ownership,
                    redis,
                    logger,
                    runningHealthy,
                    failureCount,
                    lastBacklogUpdate,
                    reconciliation,
                    intentSweep,
                    lastOwnershipCheck,
                    reconciliationInterval,
                    beforeAcknowledge,
                    metrics
                  )
                yield ())
              }
        }
        .attempt
        .flatMap {
          case Right(_) => IO.unit
          case Left(_)  => failedAcquisition
        }

    acquire

  private def run(
      database: Database,
      ownership: RealtimeProjectionOwnership,
      redis: RedisCommands[IO, String, String],
      logger: Logger[IO],
      runningHealthy: Ref[IO, Boolean],
      failureCount: Ref[IO, Long],
      lastBacklogUpdate: Ref[IO, FiniteDuration],
      reconciliation: Ref[IO, ReconciliationState],
      intentSweep: Ref[IO, Option[ProjectionIntentSweep]],
      lastOwnershipCheck: Ref[IO, FiniteDuration],
      reconciliationInterval: FiniteDuration,
      beforeAcknowledge: Vector[RealtimeProjectionWork] => IO[Unit],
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

    def assertOwnership: IO[Unit] =
      IO.monotonic.flatMap { now =>
        lastOwnershipCheck
          .modify { previous =>
            if now - previous >= OwnershipCheckInterval then now -> true
            else previous -> false
          }
          .flatMap { due =>
            if !due then IO.unit
            else
              ownership.session.isHealthy.flatMap { held =>
                if held then IO.unit
                else IO.raiseError(new ProjectionOwnershipLost)
              }
          }
      }

    def readProjectionBatch: IO[Vector[RealtimeProjectionWork]] =
      intentSweep.get.flatMap {
        case Some(sweep) =>
          database.realtime
            .readRealtimeProjectionServicePage(
              sweep.cursor,
              Some(sweep.cutoff),
              BatchSize
            )
            .flatMap { page =>
              page.works.lastOption match
                case Some(last) =>
                  intentSweep
                    .set(
                      Some(
                        sweep.copy(
                          cursor = Some(
                            RealtimeProjectionServiceCursor(
                              last.requestedAt,
                              last.target
                            )
                          )
                        )
                      )
                    )
                    .as(page.works)
                case None => intentSweep.set(None).as(Vector.empty)
            }
        case None =>
          database.realtime
            .readRealtimeProjectionServicePage(None, None, BatchSize)
            .flatMap { page =>
              page.works.lastOption match
                case Some(last) =>
                  intentSweep
                    .set(
                      Some(
                        ProjectionIntentSweep(
                          page.cutoff,
                          Some(
                            RealtimeProjectionServiceCursor(
                              last.requestedAt,
                              last.target
                            )
                          )
                        )
                      )
                    )
                    .as(page.works)
                case None => IO.pure(Vector.empty)
            }
      }

    def processBatch: IO[Int] =
      assertOwnership *> IO.monotonic.flatMap { readStartedAt =>
        measuredStage(metrics, "projection_read_batch")(
          readProjectionBatch
        ).flatMap { batch =>
          projectBatch(
            database,
            redis,
            batch,
            ownership.generation,
            readStartedAt,
            beforeAcknowledge,
            metrics
          ) *>
            updateBacklog *> reconcileOnePage.as(batch.size)
        }
      }

    def reconcileOnePage: IO[Unit] =
      assertOwnership *> IO.monotonic.flatMap { now =>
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
                  projectRepairBatch(
                    redis,
                    works,
                    ownership.generation,
                    now,
                    metrics
                  ) *>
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
                  projectRepairBatch(
                    redis,
                    works,
                    ownership.generation,
                    now,
                    metrics
                  ) *>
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
        case Left(_: ProjectionOwnershipLost) =>
          metrics.foreach(_.realtimeProjectionCompleted("failed"))
          failureCount.update(value =>
            if value == Long.MaxValue then value else value + 1L
          ) *> reportHealthy(false) *>
            logger.error(
              "Realtime projection worker stopped after losing its ownership session"
            )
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
      ownerGeneration: Long,
      readStartedAt: FiniteDuration,
      beforeAcknowledge: Vector[RealtimeProjectionWork] => IO[Unit],
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    if works.isEmpty then IO.unit
    else
      Stream
        .emits(works)
        .covary[IO]
        .parEvalMapUnordered(MaximumRedisWritesInFlight)(work =>
          measuredRedisWrite(
            metrics,
            redis,
            work,
            ownerGeneration,
            readStartedAt
          )
        )
        .compile
        .toVector
        .flatMap { attempts =>
          val ackable = attempts.filter(attempt =>
            attempt.redisResult == 1L || attempt.redisResult == 2L ||
              attempt.redisResult == 3L
          )
          beforeAcknowledge(works) *>
            measuredStage(metrics, "projection_acknowledgement_batch")(
              database.realtime
                .acknowledgeRealtimeProjections(
                  ackable.map(_.work),
                  ownerGeneration
                )
            ).flatMap { acknowledged =>
              val acknowledgedByTarget = ackable
                .map(_.work.target)
                .zip(acknowledged)
                .toMap
              IO {
                attempts.foreach { attempt =>
                  val outcome =
                    if attempt.redisResult == 0L then "deferred"
                    else if !acknowledgedByTarget.getOrElse(
                        attempt.work.target,
                        false
                      )
                    then "deferred"
                    else if attempt.redisResult == 3L then "unchanged"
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
      ownerGeneration: Long,
      readStartedAt: FiniteDuration,
      metrics: Option[RuntimeMetrics]
  ): IO[Unit] =
    if works.isEmpty then IO.unit
    else
      Stream
        .emits(works)
        .covary[IO]
        .parEvalMapUnordered(MaximumRedisWritesInFlight)(work =>
          measuredRedisWrite(
            metrics,
            redis,
            work,
            ownerGeneration,
            readStartedAt
          )
        )
        .compile
        .toVector
        .flatMap { attempts =>
          IO {
            attempts.foreach { attempt =>
              metrics.foreach(
                _.realtimeProjectionCompleted(
                  if attempt.redisResult == 0L then "deferred"
                  else if attempt.redisResult == 3L then "unchanged"
                  else "reconciled"
                )
              )
            }
          }
        }

  private[realtime] def writeProjection(
      redis: RedisCommands[IO, String, String],
      work: RealtimeProjectionWork,
      ownerGeneration: Long,
      readStartedAt: FiniteDuration
  ): IO[Long] =
    val operation =
      val serializedBytes =
        work.payload.fold(0)(_.getBytes(StandardCharsets.UTF_8).length)
      if ownerGeneration <= 0L || work.revision <= 0L ||
        work.intentRevision <= 0L ||
        work.payloadTtlMillis < 0L || serializedBytes > MaximumPayloadBytes
      then
        IO.raiseError(
          new IllegalStateException("realtime projection item is invalid")
        )
      else
        IO.monotonic.flatMap { applyStartedAt =>
          val elapsedMillis =
            math.max(0L, (applyStartedAt - readStartedAt).toMillis)
          val payloadTtlMillis = remainingPayloadTtlMillis(
            work.payloadTtlMillis,
            elapsedMillis
          )
          val (revisionKey, payloadKey) =
            redisKeys(work.target, ownerGeneration)
          val revision = f"${work.revision}%019d"
          redis
            .eval(
              revisionSafeWrite,
              ScriptOutputType.Integer,
              List(revisionKey, payloadKey),
              List(
                revision,
                MarkerTtlSeconds.toString,
                if work.payload.nonEmpty && payloadTtlMillis > 0L then "1"
                else "0",
                payloadTtlMillis.toString,
                work.payload.getOrElse(""),
                EqualRevisionPayloadExpiryToleranceMillis.toString,
                MarkerRefreshWindowMillis.toString
              )
            )
            .flatMap { result =>
              if result == 0L || result == 1L || result == 2L || result == 3L
              then IO.pure(result)
              else
                IO.raiseError(
                  new IllegalStateException(
                    s"Redis projection returned unknown result $result"
                  )
                )
            }
            .handleErrorWith(error =>
              // PING shares the Redis command connection and fences any eval whose
              // response was unknown before this worker reads and retries state.
              redis.ping *> IO.raiseError(error)
            )
        }
    operation

  private[realtime] def remainingPayloadTtlMillis(
      payloadTtlMillis: Long,
      elapsedMillis: Long
  ): Long =
    math.max(0L, payloadTtlMillis - math.max(0L, elapsedMillis))

  private[realtime] def redisKeys(
      target: RealtimeProjectionTarget,
      ownerGeneration: Long
  ): (String, String) =
    require(ownerGeneration > 0L)
    val digest = targetDigest(target)
    val base = s"toolycity:realtime:v2:g$ownerGeneration:{$digest}"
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
