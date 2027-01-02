package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.std.Mutex
import cats.syntax.all.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, ResultSet, Timestamp}
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Using
import scala.concurrent.duration.*
import toolycity.persistence.*

private final case class StorageRealtimeSharedPool(
    reservation: RealtimeStorageReservation,
    remainingRows: Long,
    remainingBytes: Long,
    activeLeases: Int,
    changed: Deferred[IO, Unit],
    renewedAt: FiniteDuration,
    lane: Option[String],
    valid: Boolean = true,
    renewal: Option[StorageRealtimePoolRenewal] = None
)

private final case class StorageRealtimePoolRenewal(
    result: Deferred[IO, Either[Throwable, Boolean]]
)

private final case class StorageRealtimePoolCreation(
    replaceReservationId: Option[UUID],
    rows: Long,
    bytes: Long,
    now: FiniteDuration,
    lane: Option[String],
    releaseReplaced: Boolean = true
)

private enum StorageRealtimePoolDecision:
  case Acquired(reservation: RealtimeStorageReservation)
  case Wait(changed: Deferred[IO, Unit])
  case AwaitRenewal(renewal: StorageRealtimePoolRenewal)
  case Renew(
      reservation: RealtimeStorageReservation,
      renewal: StorageRealtimePoolRenewal
  )
  case Create(request: StorageRealtimePoolCreation)

private final case class StorageKafkaAdmissionFlight(
    maximumRetainedBytes: Long,
    result: Deferred[IO, Either[Throwable, Unit]]
)

final class StorageAdmissionController private (
    transactions: JdbcTransactionRunner,
    expectedProjectName: String,
    measurementPath: Path,
    telemetry: StorageAdmissionTelemetry,
    sharedPoolMutex: Mutex[IO],
    sharedPoolCreationMutex: Mutex[IO],
    sharedPools: Ref[IO, Vector[StorageRealtimeSharedPool]],
    kafkaAdmissionMutex: Mutex[IO],
    kafkaAdmissionFlight: Ref[IO, Option[StorageKafkaAdmissionFlight]]
) extends ScheduleStorageAdmission
    with RealtimeStorageAdmission:
  private val scheduleMaxRows = 100_000_001L
  private val scheduleMaxBytes = 14_000_000_000L
  private val realtimeMaxRows = RealtimeStorageAdmission.MaxOperationRows
  private val realtimeMaxBytes = RealtimeStorageAdmission.MaxOperationBytes
  private val sharedPoolCount = 15
  private val sharedPoolRows = realtimeMaxRows
  private val sharedPoolBytes = realtimeMaxBytes
  private val sharedPoolRenewalInterval = 20.minutes
  private val reservationLease = "45 minutes"
  private val terminalRetention = "1 day"

  private def measuredAdmissionStage[A](stage: String)(
      operation: IO[A]
  ): IO[A] =
    IO.monotonic.flatMap { started =>
      operation.guarantee(
        IO.monotonic.flatMap { finished =>
          IO.delay(
            telemetry.stageCompleted(stage, (finished - started).toNanos)
          ).handleError(_ => ())
        }
      )
    }

  private def withTimedMutex[A](
      mutex: Mutex[IO],
      stage: String
  )(operation: IO[A]): IO[A] =
    IO.monotonic.flatMap { started =>
      mutex.lock.use { _ =>
        IO.monotonic.flatMap { acquired =>
          IO.delay(
            telemetry.stageCompleted(stage, (acquired - started).toNanos)
          ).handleError(_ => ()) *> operation
        }
      }
    }

  private[toolycity] def markSharedPoolRenewalDueForTest(
      lane: String
  ): IO[Unit] =
    IO.monotonic.flatMap { now =>
      val dueAt = now - sharedPoolRenewalInterval - 1.second
      withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
        sharedPools.get.flatMap { pools =>
          pools.indexWhere(_.lane.contains(lane)) match
            case -1 =>
              IO.raiseError(
                new IllegalStateException(
                  "test shared storage pool is missing"
                )
              )
            case index =>
              sharedPools.update(
                _.updated(index, pools(index).copy(renewedAt = dueAt))
              )
        }
      }
    }

  def reserve(
      attemptId: UUID,
      datasetId: toolycity.domain.DatasetId,
      maxRows: Long,
      maxBytes: Long
  ): IO[ScheduleStorageReservation] =
    if attemptId == null || datasetId == null then
      IO.raiseError(rejected("schedule import reservation is invalid"))
    else
      reserveDurably(
        attemptId,
        "schedule_import",
        attemptId.toString,
        StorageGrowthKind.ScheduleImport,
        maxRows,
        maxBytes,
        scheduleMaxRows,
        scheduleMaxBytes
      )

  override def reserveForAttempt(
      attemptId: UUID,
      datasetId: toolycity.domain.DatasetId,
      maxRows: Long,
      maxBytes: Long
  ): IO[ScheduleStorageReservation] =
    if attemptId == null || datasetId == null then
      IO.raiseError(rejected("schedule import reservation is invalid"))
    else
      reserveDurably(
        UUID.randomUUID(),
        "schedule_import",
        attemptId.toString,
        StorageGrowthKind.ScheduleImport,
        maxRows,
        maxBytes,
        scheduleMaxRows,
        scheduleMaxBytes
      )

  override def reserve(
      reservationId: UUID,
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation] =
    Resource
      .make(
        reserveDurably(
          reservationId,
          "realtime_history",
          reservationId.toString,
          StorageGrowthKind.RealtimeHistory,
          rows,
          estimatedBytes,
          realtimeMaxRows,
          realtimeMaxBytes
        )
      )(_.release)
      .map(identity)

  override private[toolycity] def reserveRetentionRecovery(
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation] =
    val reservationId = UUID.randomUUID()
    Resource
      .make(
        reserveDurably(
          reservationId,
          "realtime_retention",
          reservationId.toString,
          StorageGrowthKind.RetentionRecovery,
          rows,
          estimatedBytes,
          realtimeMaxRows,
          realtimeMaxBytes
        )
      )(_.release)
      .map(identity)

  override def reservePooled(
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation] =
    reservePooledForLane(rows, estimatedBytes, None)

  override def reservePooled(
      rows: Long,
      estimatedBytes: Long,
      lane: String
  ): Resource[IO, RealtimeStorageReservation] =
    if lane == null || !lane.matches("[a-z0-9._-]{1,120}:[0-9]{1,2}") then
      Resource.eval(
        IO.raiseError(rejected("storage admission lane is invalid"))
      )
    else reservePooledForLane(rows, estimatedBytes, Some(lane))

  private def reservePooledForLane(
      rows: Long,
      estimatedBytes: Long,
      lane: Option[String]
  ): Resource[IO, RealtimeStorageReservation] =
    if rows <= 0L || estimatedBytes <= 0L ||
      rows > sharedPoolRows || estimatedBytes > sharedPoolBytes
    then reserve(UUID.randomUUID(), rows, estimatedBytes)
    else
      Resource
        .make(acquireSharedPool(rows, estimatedBytes, lane))(_.release)
        .map(identity)

  private def acquireSharedPool(
      rows: Long,
      bytes: Long,
      lane: Option[String]
  ): IO[RealtimeStorageReservation] =
    def inspect: IO[StorageRealtimePoolDecision] =
      withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
        IO.monotonic.flatMap { now =>
          sharedPools.get.flatMap { pools =>
            val lanePools =
              lane.fold(pools)(value => pools.filter(_.lane.contains(value)))
            val eligible = lanePools.filter(pool =>
              pool.valid && pool.remainingRows >= rows &&
                pool.remainingBytes >= bytes
            )
            val idleEligible = eligible.filter(_.activeLeases == 0)
            def create(replaceIndex: Option[Int]) =
              StorageRealtimePoolDecision.Create(
                StorageRealtimePoolCreation(
                  replaceIndex.map(index =>
                    pools(index).reservation.reservationId
                  ),
                  rows,
                  bytes,
                  now,
                  lane,
                  releaseReplaced = replaceIndex.forall(pools(_).valid)
                )
              )
            if lane.nonEmpty && eligible.nonEmpty then
              val pool = eligible.minBy(_.activeLeases)
              allocateFromSharedPool(
                pools,
                pools.indexOf(pool),
                rows,
                bytes,
                now
              )
            else if lane.nonEmpty && lanePools.nonEmpty then
              val index = pools.indexOf(lanePools.head)
              if lanePools.head.activeLeases == 0 then
                IO.pure(create(Some(index)))
              else
                IO.pure(
                  StorageRealtimePoolDecision.Wait(lanePools.head.changed)
                )
            else if lane.nonEmpty && pools.size < sharedPoolCount then
              IO.pure(create(None))
            else if lane.nonEmpty then
              val idleIndex = pools.indexWhere(_.activeLeases == 0)
              if idleIndex >= 0 then IO.pure(create(Some(idleIndex)))
              else
                IO.pure(
                  StorageRealtimePoolDecision.Wait(
                    pools.minBy(_.activeLeases).changed
                  )
                )
            else if idleEligible.nonEmpty then
              allocateFromSharedPool(
                pools,
                pools.indexOf(idleEligible.head),
                rows,
                bytes,
                now
              )
            else if pools.size < sharedPoolCount then IO.pure(create(None))
            else if eligible.nonEmpty then
              val pool = eligible.minBy(_.activeLeases)
              allocateFromSharedPool(
                pools,
                pools.indexOf(pool),
                rows,
                bytes,
                now
              )
            else
              val idleInvalidIndex =
                pools.indexWhere(pool => !pool.valid && pool.activeLeases == 0)
              val idleIndex =
                if idleInvalidIndex >= 0 then idleInvalidIndex
                else pools.indexWhere(_.activeLeases == 0)
              if idleIndex >= 0 then IO.pure(create(Some(idleIndex)))
              else
                IO.pure(
                  StorageRealtimePoolDecision.Wait(
                    pools.minBy(_.activeLeases).changed
                  )
                )
          }
        }
      }

    def loop: IO[RealtimeStorageReservation] =
      inspect.flatMap {
        case StorageRealtimePoolDecision.Acquired(reservation) =>
          IO.pure(reservation)
        case StorageRealtimePoolDecision.Wait(changed) => changed.get *> loop
        case StorageRealtimePoolDecision.AwaitRenewal(renewal) =>
          renewal.result.get.flatMap(_.liftTo[IO]) *> loop
        case StorageRealtimePoolDecision.Renew(reservation, renewal) =>
          runSharedPoolRenewal(reservation, renewal) *> loop
        case StorageRealtimePoolDecision.Create(_) =>
          sharedPoolCreationMutex.lock
            .use { _ =>
              inspect.flatMap {
                case StorageRealtimePoolDecision.Create(request) =>
                  createSharedPool(request)
                case StorageRealtimePoolDecision.Acquired(reservation) =>
                  IO.pure(Right(Some(reservation)))
                case StorageRealtimePoolDecision.Wait(changed) =>
                  IO.pure(Left(changed))
                case StorageRealtimePoolDecision.AwaitRenewal(renewal) =>
                  renewal.result.get.flatMap(_.liftTo[IO]).as(Right(None))
                case StorageRealtimePoolDecision.Renew(reservation, renewal) =>
                  runSharedPoolRenewal(reservation, renewal).as(Right(None))
              }
            }
            .flatMap {
              case Left(changed)            => changed.get *> loop
              case Right(Some(reservation)) => IO.pure(reservation)
              case Right(None)              => loop
            }
      }
    loop

  private def allocateFromSharedPool(
      pools: Vector[StorageRealtimeSharedPool],
      index: Int,
      rows: Long,
      bytes: Long,
      now: FiniteDuration
  ): IO[StorageRealtimePoolDecision] =
    val pool = pools(index)
    val renewed = now - pool.renewedAt >= sharedPoolRenewalInterval
    if !pool.valid then
      if pool.activeLeases == 0 then
        IO.pure(
          StorageRealtimePoolDecision.Create(
            StorageRealtimePoolCreation(
              Some(pool.reservation.reservationId),
              rows,
              bytes,
              now,
              pool.lane,
              releaseReplaced = false
            )
          )
        )
      else IO.pure(StorageRealtimePoolDecision.Wait(pool.changed))
    else if renewed then
      pool.renewal match
        case Some(inFlight) =>
          IO.pure(StorageRealtimePoolDecision.AwaitRenewal(inFlight))
        case None =>
          Deferred[IO, Either[Throwable, Boolean]].flatMap { result =>
            val inFlight = StorageRealtimePoolRenewal(result)
            val claimed = pool.copy(renewal = Some(inFlight))
            sharedPools
              .update(_.updated(index, claimed))
              .as(
                StorageRealtimePoolDecision.Renew(pool.reservation, inFlight)
              )
          }
    else
      val current = pool
      val nextChanged =
        if current.activeLeases == 0 then Deferred[IO, Unit]
        else IO.pure(current.changed)
      nextChanged.flatMap { changed =>
        val allocated = current.copy(
          remainingRows = current.remainingRows - rows,
          remainingBytes = current.remainingBytes - bytes,
          activeLeases = current.activeLeases + 1,
          changed = changed
        )
        sharedPools.update(_.updated(index, allocated)) *>
          IO.pure(
            StorageRealtimePoolDecision.Acquired(
              new PooledReservation(current.reservation, rows, bytes)
            )
          )
      }

  private def runSharedPoolRenewal(
      reservation: RealtimeStorageReservation,
      renewal: StorageRealtimePoolRenewal
  ): IO[Unit] =
    def finish(
        result: Either[Throwable, Boolean]
    ): IO[Unit] =
      IO.monotonic.flatMap { finishedAt =>
        withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
          sharedPools.get.flatMap { pools =>
            pools.indexWhere(
              _.reservation.reservationId == reservation.reservationId
            ) match
              case -1    => IO.unit
              case index =>
                val pool = pools(index)
                if !pool.renewal.contains(renewal) then IO.unit
                else
                  val updated = result match
                    case Right(true) =>
                      pool.copy(renewedAt = finishedAt, renewal = None)
                    case Right(false) =>
                      pool.copy(valid = false, renewal = None)
                    case Left(_) => pool.copy(renewal = None)
                  sharedPools.update(_.updated(index, updated))
          }
        } *> renewal.result.complete(result).void
      }

    val canceled = new java.util.concurrent.CancellationException(
      "shared realtime pool renewal was canceled"
    )
    IO.uncancelable { poll =>
      poll(
        measuredAdmissionStage("storage_shared_pool_renewal") {
          renewSharedReservation(reservation)
        }
      ).attempt
        .flatMap { result =>
          finish(result) *> result.liftTo[IO].void
        }
        .onCancel(finish(Left(canceled)).handleError(_ => ()))
    }

  private def createSharedPool(
      request: StorageRealtimePoolCreation
  ): IO[Either[Deferred[IO, Unit], Option[RealtimeStorageReservation]]] =
    measuredAdmissionStage("storage_shared_pool_replenishment") {
      IO.uncancelable { _ =>
        val claim: IO[
          Either[
            Deferred[IO, Unit],
            Option[Option[StorageRealtimeSharedPool]]
          ]
        ] = withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
          sharedPools.get.flatMap { pools =>
            request.replaceReservationId match
              case Some(reservationId) =>
                pools.indexWhere(
                  _.reservation.reservationId == reservationId
                ) match
                  case -1 => IO.pure(Right(None))
                  case index if pools(index).activeLeases > 0 =>
                    IO.pure(Left(pools(index).changed))
                  case index =>
                    val replaced = pools(index)
                    sharedPools
                      .set(pools.patch(index, Nil, 1))
                      .as(
                        Right(Some(Some(replaced)))
                      )
              case None if pools.size < sharedPoolCount =>
                IO.pure(Right(Some(None)))
              case None => IO.pure(Right(None))
          }
        }
        claim.flatMap {
          case Left(changed)         => IO.pure(Left(changed))
          case Right(None)           => IO.pure(Right(None))
          case Right(Some(replaced)) =>
            replaced
              .filter(_ => request.releaseReplaced)
              .traverse_(_.reservation.release)
              *>
                IO(UUID.randomUUID()).flatMap { reservationId =>
                  reserveDurably(
                    reservationId,
                    "realtime_history",
                    reservationId.toString,
                    StorageGrowthKind.RealtimeHistory,
                    sharedPoolRows,
                    sharedPoolBytes,
                    realtimeMaxRows,
                    realtimeMaxBytes
                  ).flatMap { durable =>
                    Deferred[IO, Unit].flatMap { changed =>
                      val pool = StorageRealtimeSharedPool(
                        durable,
                        sharedPoolRows - request.rows,
                        sharedPoolBytes - request.bytes,
                        1,
                        changed,
                        request.now,
                        request.lane
                      )
                      withTimedMutex(
                        sharedPoolMutex,
                        "storage_shared_pool_mutex_wait"
                      ) {
                        sharedPools.update(_ :+ pool)
                      } *> IO.pure(
                        Right(
                          Some(
                            new PooledReservation(
                              durable,
                              request.rows,
                              request.bytes
                            )
                          )
                        )
                      )
                    }
                  }
                }
        }
      }
    }

  private def releaseSharedLease(
      reservationId: UUID,
      unusedRows: Long,
      unusedBytes: Long
  ): IO[Unit] =
    withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
      sharedPools.get.flatMap { pools =>
        pools.indexWhere(_.reservation.reservationId == reservationId) match
          case -1    => IO.unit
          case index =>
            val pool = pools(index)
            if pool.activeLeases <= 0 then
              IO.raiseError(
                new IllegalStateException(
                  "shared storage lease was released twice"
                )
              )
            else
              val remainingRows =
                if pool.valid then Math.addExact(pool.remainingRows, unusedRows)
                else pool.remainingRows
              val remainingBytes =
                if pool.valid then
                  Math.addExact(pool.remainingBytes, unusedBytes)
                else pool.remainingBytes
              if remainingRows > sharedPoolRows ||
                remainingBytes > sharedPoolBytes
              then
                IO.raiseError(
                  new IllegalStateException(
                    "shared storage lease refund exceeded its pool"
                  )
                )
              else
                val updated = pool.copy(
                  remainingRows = remainingRows,
                  remainingBytes = remainingBytes,
                  activeLeases = pool.activeLeases - 1
                )
                sharedPools.update(_.updated(index, updated)) *>
                  (if updated.activeLeases == 0 then
                     pool.changed.complete(()).void
                   else IO.unit)
      }
    }

  private def renewSharedReservation(
      reservation: RealtimeStorageReservation
  ): IO[Boolean] =
    transactions.transaction { connection =>
      Using.resource(connection.createStatement()) { statement =>
        statement.execute("SET LOCAL lock_timeout = '2s'")
        statement.execute("SET LOCAL statement_timeout = '5s'")
      }
      execute(
        connection,
        """UPDATE toolycity.storage_reservation
          |SET heartbeat_at = clock_timestamp(),
          |    expires_at = clock_timestamp() + interval '45 minutes'
          |WHERE reservation_id = ? AND operation_kind = 'realtime_history'
          |  AND owner_id = ? AND fence_epoch = ? AND state = 'active'
          |  AND expires_at > clock_timestamp()""".stripMargin
      ) { statement =>
        statement.setObject(1, reservation.reservationId)
        statement.setString(2, reservation.ownerId)
        statement.setLong(3, reservation.fenceEpoch)
      } == 1
    }

  private def closeSharedPools: IO[Unit] =
    def loop: IO[Unit] =
      withTimedMutex(sharedPoolMutex, "storage_shared_pool_mutex_wait") {
        sharedPools.get.flatMap { pools =>
          pools.find(_.activeLeases > 0) match
            case Some(pool) => IO.pure(Left(pool.changed.get))
            case None       =>
              pools.find(_.renewal.nonEmpty) match
                case Some(pool) =>
                  IO.pure(
                    Left(pool.renewal.get.result.get.void)
                  )
                case None =>
                  sharedPools
                    .set(Vector.empty)
                    .as(
                      Right(
                        pools.filter(_.valid).map(_.reservation)
                      )
                    )
        }
      }
        .flatMap {
          case Left(waiting)       => waiting *> loop
          case Right(reservations) =>
            reservations.traverse(_.release.attempt).flatMap { results =>
              results.collectFirst { case Left(error) => error } match
                case Some(error) => IO.raiseError(error)
                case None        => IO.unit
            }
        }
    loop

  private final class PooledReservation(
      underlying: RealtimeStorageReservation,
      leasedRows: Long,
      leasedBytes: Long
  ) extends RealtimeStorageReservation:
    private var released = false
    private var completionRecorded = false
    private var committedUsage: Option[(Long, Long)] = None

    val reservationId: UUID = underlying.reservationId
    val ownerId: String = underlying.ownerId
    val fenceEpoch: Long = underlying.fenceEpoch

    def beforeWrite: IO[Unit] = IO.unit

    def commit(rows: Long, bytes: Long): IO[Unit] =
      if rows < 0L || bytes < 0L || rows > leasedRows || bytes > leasedBytes
      then IO.raiseError(rejected("storage reservation completion is invalid"))
      else
        IO.delay {
          synchronized {
            if released then
              throw rejected("storage reservation has already been released")
            if completionRecorded then
              throw rejected(
                "storage reservation completion was already recorded"
              )
            completionRecorded = true
            if rows > 0L || bytes > 0L then committedUsage = Some(rows -> bytes)
          }
        }

    def release: IO[Unit] = IO.defer {
      val refund = synchronized {
        if released then None
        else
          released = true
          Some(
            committedUsage.fold((0L, 0L)) { (rows, bytes) =>
              (leasedRows - rows, leasedBytes - bytes)
            }
          )
      }
      refund.traverse_ { (rows, bytes) =>
        releaseSharedLease(reservationId, rows, bytes)
      }
    }

  def admitKafkaRetention(maximumRetainedBytes: Long): IO[Unit] =
    val operation =
      if maximumRetainedBytes <= 0L then
        IO.raiseError(rejected("Kafka retention estimate must be positive"))
      else
        readMeasurement.flatMap { measurement =>
          transactions
            .transaction { connection =>
              lockState(connection)
              expireReservations(connection)
              refreshMeasurement(connection, measurement)
              val currentBudget = loadBudget(connection)
              val consumed = stateConsumedBytes(connection)
              currentBudget
                .projectKafkaRetention(
                  measurement,
                  expectedProjectName,
                  maximumRetainedBytes,
                  consumed,
                  outstandingBytes(connection, None)
                )
                .fold(denial => throw rejected(denial), _ => ())
              activeReservationMetrics(connection, consumed)
            }
            .flatMap { active =>
              IO.delay(
                telemetry.measurementAccepted(
                  StorageGrowthKind.KafkaRetention,
                  measurement,
                  active
                )
              ).handleError(_ => ())
            }
        }
    observeAdmission(
      StorageGrowthKind.KafkaRetention,
      coalesceKafkaAdmission(maximumRetainedBytes, operation)
    )

  /** Refreshes and validates the current physical measurement without reserving
    * capacity. Provider pollers use this to stay quiet while storage evidence
    * is stale or unavailable; integrity failures remain typed.
    */
  private[toolycity] def verifyRealtimeEvidence: IO[Unit] =
    readMeasurement.flatMap { measurement =>
      transactions.transaction { connection =>
        lockState(connection)
        refreshMeasurement(connection, measurement)
      }
    }

  private[toolycity] def cleanupTerminalReservations: IO[Unit] =
    transactions.transaction { connection =>
      lockState(connection)
      cleanupTerminalReservations(connection)
    }

  private def coalesceKafkaAdmission(
      maximumRetainedBytes: Long,
      operation: IO[Unit]
  ): IO[Unit] =
    Deferred[IO, Either[Throwable, Unit]].flatMap { candidate =>
      def clear(flight: StorageKafkaAdmissionFlight): IO[Unit] =
        withTimedMutex(
          kafkaAdmissionMutex,
          "storage_kafka_admission_mutex_wait"
        ) {
          kafkaAdmissionFlight.update(_.filterNot(_ == flight))
        }

      def run(flight: StorageKafkaAdmissionFlight): IO[Unit] =
        operation.attempt
          .flatMap { result =>
            flight.result.complete(result).void *> clear(flight) *>
              result.liftTo[IO]
          }
          .onCancel {
            flight.result
              .complete(
                Left(
                  new java.util.concurrent.CancellationException(
                    "Kafka retention admission was canceled"
                  )
                )
              )
              .void *> clear(flight)
          }

      def loop: IO[Unit] =
        val candidateFlight = StorageKafkaAdmissionFlight(
          maximumRetainedBytes,
          candidate
        )
        withTimedMutex(
          kafkaAdmissionMutex,
          "storage_kafka_admission_mutex_wait"
        ) {
          kafkaAdmissionFlight.get.flatMap {
            case Some(existing) => IO.pure(Left(existing))
            case None           =>
              kafkaAdmissionFlight
                .set(Some(candidateFlight))
                .as(
                  Right(candidateFlight)
                )
          }
        }
          .flatMap {
            case Right(flight)  => run(flight)
            case Left(existing) =>
              existing.result.get.flatMap { result =>
                if existing.maximumRetainedBytes == maximumRetainedBytes then
                  result.liftTo[IO]
                else loop
              }
          }

      loop
    }

  private def reserveDurably(
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      growthKind: StorageGrowthKind,
      rows: Long,
      bytes: Long,
      hardMaxRows: Long,
      hardMaxBytes: Long
  ): IO[DurableReservation] =
    val operation =
      if reservationId == null || ownerId == null || rows <= 0L ||
        bytes <= 0L || rows > hardMaxRows || bytes > hardMaxBytes
      then IO.raiseError(rejected("operation exceeds its finite storage limit"))
      else
        readMeasurement.flatMap { measurement =>
          transactions
            .transaction { connection =>
              lockState(connection)
              expireReservations(connection)
              cleanupTerminalReservations(connection)
              refreshMeasurement(connection, measurement)
              val currentBudget = loadBudget(connection)
              val existing = findReservation(connection, reservationId)
              val outstanding =
                outstandingBytes(connection, Some(reservationId))
              val consumed = stateConsumedBytes(connection)
              val reservation = existing match
                case Some(value)
                    if value.operationKind != operationKind || value.ownerId != ownerId =>
                  throw rejected("storage reservation ownership conflicts")
                case Some(value) if value.state == "committed" =>
                  new DurableReservation(
                    reservationId,
                    operationKind,
                    ownerId,
                    value.fenceEpoch,
                    growthKind,
                    value.reservedRows,
                    value.reservedBytes
                  )
                case Some(value) if value.state == "released" =>
                  throw rejected("storage reservation has been released")
                case Some(value) if value.state == "active" =>
                  if value.reservedRows < rows || value.reservedBytes < bytes
                  then
                    throw rejected(
                      "storage reservation is below the operation limit"
                    )
                  assess(
                    measurement,
                    growthKind,
                    value.reservedRows,
                    value.reservedBytes,
                    value.reservedRows,
                    value.reservedBytes,
                    currentBudget,
                    consumed,
                    outstanding
                  )
                  renewReservation(
                    connection,
                    reservationId,
                    value.fenceEpoch,
                    measurement
                  )
                  new DurableReservation(
                    reservationId,
                    operationKind,
                    ownerId,
                    value.fenceEpoch,
                    growthKind,
                    value.reservedRows,
                    value.reservedBytes
                  )
                case Some(value)
                    if value.state == "expired" &&
                      operationKind == "schedule_import" &&
                      value.reservedRows >= rows && value.reservedBytes >= bytes =>
                  val remainingRows = value.reservedRows - value.consumedRows
                  val remainingBytes = value.reservedBytes - value.consumedBytes
                  assess(
                    measurement,
                    growthKind,
                    math.max(remainingRows, 0L),
                    math.max(remainingBytes, 0L),
                    value.reservedRows,
                    value.reservedBytes,
                    currentBudget,
                    consumed,
                    outstanding
                  )
                  reactivateReservation(
                    connection,
                    reservationId,
                    value.fenceEpoch,
                    measurement
                  )
                  new DurableReservation(
                    reservationId,
                    operationKind,
                    ownerId,
                    value.fenceEpoch,
                    growthKind,
                    value.reservedRows,
                    value.reservedBytes
                  )
                case Some(_) =>
                  throw rejected("storage reservation cannot be resumed")
                case None =>
                  assess(
                    measurement,
                    growthKind,
                    rows,
                    bytes,
                    hardMaxRows,
                    hardMaxBytes,
                    currentBudget,
                    consumed,
                    outstanding
                  )
                  insertReservation(
                    connection,
                    reservationId,
                    operationKind,
                    ownerId,
                    measurement,
                    rows,
                    bytes
                  )
                  new DurableReservation(
                    reservationId,
                    operationKind,
                    ownerId,
                    1L,
                    growthKind,
                    rows,
                    bytes
                  )
              val active = activeReservationMetrics(connection, consumed)
              (reservation, active)
            }
            .flatMap { (reservation, active) =>
              IO.delay(
                telemetry.measurementAccepted(growthKind, measurement, active)
              ).handleError(_ => ())
                .as(reservation)
            }
        }
    observeAdmission(
      growthKind,
      measuredAdmissionStage("storage_reservation_admission")(operation)
    )

  private def observeAdmission[A](
      growthKind: StorageGrowthKind,
      operation: IO[A]
  ): IO[A] = operation.handleErrorWith { error =>
    IO.delay(telemetry.admissionDenied(growthKind, denialReason(error)))
      .handleError(_ => ()) *> IO.raiseError(error)
  }

  private def denialReason(error: Throwable): StorageAdmissionDenial =
    error match
      case persistence: PersistenceError
          if persistence.kind == PersistenceFailureKind.ConnectionUnavailable =>
        StorageAdmissionDenial.DatabaseUnavailable
      case rejected: ScheduleImportFailure =>
        rejected.storageAdmissionFailure match
          case Some(StorageAdmissionFailureKind.MeasurementUnavailable) =>
            StorageAdmissionDenial.MeasurementUnavailable
          case Some(StorageAdmissionFailureKind.MeasurementStale) =>
            StorageAdmissionDenial.MeasurementStale
          case Some(StorageAdmissionFailureKind.MeasurementIncomplete) =>
            StorageAdmissionDenial.MeasurementIncomplete
          case Some(StorageAdmissionFailureKind.MeasurementInvalid) =>
            StorageAdmissionDenial.MeasurementInvalid
          case Some(StorageAdmissionFailureKind.CapacityLimited) =>
            StorageAdmissionDenial.CapacityLimit
          case Some(StorageAdmissionFailureKind.InvalidRequest) =>
            StorageAdmissionDenial.InvalidRequest
          case Some(StorageAdmissionFailureKind.IdentityMismatch) =>
            StorageAdmissionDenial.IdentityMismatch
          case Some(StorageAdmissionFailureKind.IntegrityViolation) | None =>
            StorageAdmissionDenial.Other
      case _ => StorageAdmissionDenial.Other

  private def assess(
      measurement: StorageMeasurement,
      kind: StorageGrowthKind,
      rows: Long,
      bytes: Long,
      maximumRows: Long,
      maximumBytes: Long,
      currentBudget: StorageBudget,
      consumed: Long,
      outstanding: Long
  ): Unit =
    val request =
      if rows == 0L || bytes == 0L then
        StorageGrowthRequest(kind, 0L, 0L, maximumRows, maximumBytes)
      else
        StorageGrowthRequest(
          kind,
          rows,
          bytes,
          maximumRows,
          maximumBytes
        )
    currentBudget
      .projectGrowth(
        measurement,
        expectedProjectName,
        request,
        consumed,
        outstanding
      )
      .fold(denial => throw rejected(denial), _ => ())

  private def rejected(denial: StorageGrowthRejection): ScheduleImportFailure =
    val kind =
      denial.kind match
        case StorageGrowthRejectionKind.EvidenceUnavailable =>
          StorageAdmissionFailureKind.MeasurementUnavailable
        case StorageGrowthRejectionKind.EvidenceStale =>
          StorageAdmissionFailureKind.MeasurementStale
        case StorageGrowthRejectionKind.EvidenceIncomplete =>
          StorageAdmissionFailureKind.MeasurementIncomplete
        case StorageGrowthRejectionKind.EvidenceInvalid =>
          StorageAdmissionFailureKind.MeasurementInvalid
        case StorageGrowthRejectionKind.CapacityLimited =>
          StorageAdmissionFailureKind.CapacityLimited
        case StorageGrowthRejectionKind.InvalidRequest =>
          StorageAdmissionFailureKind.InvalidRequest
        case StorageGrowthRejectionKind.IdentityMismatch =>
          StorageAdmissionFailureKind.IdentityMismatch
        case StorageGrowthRejectionKind.IntegrityViolation =>
          StorageAdmissionFailureKind.IntegrityViolation
    rejected(denial.message, kind)

  private def readMeasurement: IO[StorageMeasurement] =
    IO.blocking(Files.readString(measurementPath, StandardCharsets.UTF_8))
      .handleErrorWith(_ =>
        IO.raiseError(
          rejected(
            "fresh storage evidence is unavailable",
            StorageAdmissionFailureKind.MeasurementUnavailable
          )
        )
      )
      .flatMap { content =>
        StorageMeasurement.parseDetailed(content) match
          case Right(measurement) => IO.pure(measurement)
          case Left(failure)      =>
            val kind =
              failure.kind match
                case StorageMeasurementParseKind.Stale |
                    StorageMeasurementParseKind.Future =>
                  StorageAdmissionFailureKind.MeasurementStale
                case StorageMeasurementParseKind.Invalid =>
                  StorageAdmissionFailureKind.MeasurementInvalid
            IO.raiseError(rejected(failure.message, kind))
      }

  private def lockState(connection: Connection): Unit =
    Using.resource(
      connection.prepareStatement(
        "SELECT singleton FROM toolycity.storage_budget_state WHERE singleton FOR UPDATE"
      )
    ) { statement =>
      val result = statement.executeQuery()
      try
        if !result.next() then
          throw rejected("storage budget state is unavailable")
      finally result.close()
    }

  private def expireReservations(connection: Connection): Unit =
    val expired = Using.resource(
      connection.prepareStatement(
        """SELECT reservation_id, consumed_bytes, watermarked_bytes
          |FROM toolycity.storage_reservation
          |WHERE state = 'active' AND expires_at <= clock_timestamp()
          |ORDER BY reservation_id FOR UPDATE""".stripMargin
      )
    ) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        val reservations = Vector.newBuilder[ExpiredReservation]
        while result.next() do
          reservations += ExpiredReservation(
            result.getObject(1, classOf[UUID]),
            result.getLong(2),
            result.getLong(3)
          )
        reservations.result()
      }
    }
    val consumed = expired.foldLeft(0L) { (total, reservation) =>
      try
        Math.addExact(
          total,
          reservation.consumedBytes - reservation.watermarkedBytes
        )
      catch
        case _: ArithmeticException =>
          throw rejected(
            "expired storage reservations exceed the supported range"
          )
    }
    advanceCommittedGrowth(connection, consumed)
    expired.foreach { reservation =>
      val changed = execute(
        connection,
        """UPDATE toolycity.storage_reservation
          |SET state = 'expired', watermarked_bytes = consumed_bytes,
          |    fence_epoch = fence_epoch + 1
          |WHERE reservation_id = ? AND state = 'active'""".stripMargin
      )(_.setObject(1, reservation.reservationId))
      if changed != 1 then
        throw rejected(
          "expired storage reservation changed during reconciliation"
        )
    }

  private def advanceCommittedGrowth(
      connection: Connection,
      bytes: Long
  ): Unit =
    if bytes < 0L then throw rejected("storage consumption state is invalid")
    val changed = execute(
      connection,
      """UPDATE toolycity.storage_budget_state
        |SET committed_growth_watermark = committed_growth_watermark + ?,
        |    updated_at = clock_timestamp()
        |WHERE singleton AND committed_growth_watermark <= ?""".stripMargin
    ) { statement =>
      statement.setLong(1, bytes)
      statement.setLong(2, Long.MaxValue - bytes)
    }
    if changed != 1 then throw rejected("storage consumption state is invalid")

  private def cleanupTerminalReservations(connection: Connection): Unit =
    execute(
      connection,
      s"""WITH stale AS (
         |  SELECT reservation_id FROM toolycity.storage_reservation
         |  WHERE state <> 'active'
         |    AND heartbeat_at < clock_timestamp() - interval '$terminalRetention'
         |  ORDER BY heartbeat_at, reservation_id
         |  LIMIT 1000
         |)
         |DELETE FROM toolycity.storage_reservation AS reservation
         |USING stale WHERE reservation.reservation_id = stale.reservation_id""".stripMargin
    )(_ => ())

  private def refreshMeasurement(
      connection: Connection,
      measurement: StorageMeasurement
  ): Unit =
    val current = Using.resource(
      connection.prepareStatement(
        """SELECT sampled_at, project_name, storage_identity,
          |database_incarnation_id::text, persistent_inventory_identity,
          |observed_bytes, postgres_bytes, available_bytes,
          |committed_growth_watermark, covered_growth_watermark
          |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
      )
    ) { statement =>
      val result = statement.executeQuery()
      try
        if !result.next() then
          throw rejected("storage budget state is unavailable")
        val sampled = result.getTimestamp(1)
        (
          Option(sampled).map(_.toInstant),
          Option(result.getString(2)),
          Option(result.getString(3)),
          Option(result.getString(4)),
          Option(result.getString(5)),
          Option.when(result.getObject(6) != null)(result.getLong(6)),
          Option.when(result.getObject(7) != null)(result.getLong(7)),
          Option.when(result.getObject(8) != null)(result.getLong(8)),
          result.getLong(9),
          result.getLong(10)
        )
      finally result.close()
    }

    val sample = current._1
    if sample.exists(_.isAfter(measurement.sampledAt)) then
      throw rejected(
        "storage measurement is older than the accepted sample",
        StorageAdmissionFailureKind.MeasurementStale
      )
    if current._2.exists(_ != measurement.projectName) then
      throw rejected(
        "storage measurement belongs to a different storage incarnation"
      )

    if current._4.exists(existing =>
        measurement.databaseIncarnationId.exists(_ != existing)
      ) ||
      current._5.exists(existing =>
        measurement.persistentInventoryIdentity.exists(_ != existing)
      )
    then
      throw rejected(
        "storage measurement belongs to a different storage incarnation"
      )

    val evidence = validatedStorageEvidence(measurement)
    val databaseIncarnation = evidence.databaseIncarnationId
    val persistentInventory = evidence.persistentInventoryIdentity
    val covered = evidence.coveredGrowthWatermark

    // The collector's composite hash includes "unavailable" placeholders when
    // it cannot read either identity. Compare that hash only after validating
    // complete evidence, while still rejecting any separately verified direct
    // database or inventory identity conflict above.
    if current._5.nonEmpty && current._3.exists(
        _ != measurement.storageIdentity
      )
    then throw rejected("storage measurement identity is inconsistent")

    // V12 gives existing databases a new incarnation id but cannot reconstruct
    // their previous Compose mount inventory. Bind it only from an explicitly
    // marked complete snapshot for this same project and database.
    val legacyIdentity = current._3.nonEmpty && current._5.isEmpty
    if legacyIdentity && !measurement.legacyIdentityReconciliation then
      throw rejected(
        "legacy storage identity requires explicit reconciliation"
      )
    if covered < current._10 then
      throw rejected(
        "storage measurement growth coverage is stale",
        StorageAdmissionFailureKind.MeasurementStale
      )
    if covered > current._9 then
      throw rejected("storage measurement growth coverage is inconsistent")
    if sample.contains(measurement.sampledAt) &&
      (current._2 != Some(measurement.projectName) ||
        current._3 != Some(measurement.storageIdentity) ||
        current._4 != Some(databaseIncarnation) ||
        current._5 != Some(persistentInventory) ||
        current._6 != Some(evidence.observedAllocatedBytes) ||
        current._7 != Some(evidence.postgresAllocatedBytes) ||
        current._8 != Some(evidence.availableBytes) ||
        covered != current._10)
    then throw rejected("storage measurement changed without a newer sample")

    val isNewer = sample.forall(_.isBefore(measurement.sampledAt))
    if isNewer then
      execute(
        connection,
        """UPDATE toolycity.storage_budget_state
          |SET project_name = ?, storage_identity = ?, sampled_at = ?,
          |database_incarnation_id = ?, persistent_inventory_identity = ?,
          |observed_bytes = ?, postgres_bytes = ?, available_bytes = ?,
          |covered_growth_watermark = ?,
          |updated_at = clock_timestamp()
          |WHERE singleton""".stripMargin
      ) { statement =>
        statement.setString(1, measurement.projectName)
        statement.setString(2, measurement.storageIdentity)
        statement.setTimestamp(3, Timestamp.from(measurement.sampledAt))
        statement.setObject(4, UUID.fromString(databaseIncarnation))
        statement.setString(5, persistentInventory)
        statement.setLong(6, evidence.observedAllocatedBytes)
        statement.setLong(7, evidence.postgresAllocatedBytes)
        statement.setLong(8, evidence.availableBytes)
        statement.setLong(9, covered)
      }

  private def validatedStorageEvidence(
      measurement: StorageMeasurement
  ): ValidatedStorageEvidence =
    def incomplete(reason: String): Nothing =
      throw rejected(reason, StorageAdmissionFailureKind.MeasurementIncomplete)

    measurement.completeness match
      case MeasurementCompleteness.Invalid =>
        throw rejected(
          "storage measurement contains invalid evidence",
          StorageAdmissionFailureKind.MeasurementInvalid
        )
      case MeasurementCompleteness.Unavailable =>
        throw rejected(
          "storage evidence is unavailable",
          StorageAdmissionFailureKind.MeasurementUnavailable
        )
      case MeasurementCompleteness.Partial =>
        incomplete("complete storage evidence is required for growth")
      case MeasurementCompleteness.Complete => ()

    val databaseIncarnation = measurement.databaseIncarnationId.getOrElse(
      incomplete("storage measurement database identity is unavailable")
    )
    val persistentInventory = measurement.persistentInventoryIdentity.getOrElse(
      incomplete("storage measurement inventory identity is unavailable")
    )
    if measurement.inventoryStatus != "complete"
    then incomplete("complete storage evidence is required for growth")

    if measurement.spaceAvailability.status == "unavailable" then
      throw rejected(
        "filesystem free-space evidence is unavailable",
        StorageAdmissionFailureKind.MeasurementUnavailable
      )
    if measurement.spaceAvailability.status != "available" ||
      measurement.spaceAvailability.coveredVolumes !=
        measurement.spaceAvailability.expectedVolumes
    then incomplete("complete filesystem free-space evidence is required")

    val observed = measurement.observedAllocatedBytes.getOrElse(
      incomplete("complete allocated storage total is unavailable")
    )
    val postgres = measurement.allocatedBytesByService.getOrElse(
      "postgres",
      incomplete("PostgreSQL storage allocation is unavailable")
    )
    val available = measurement.spaceAvailability.availableBytes.getOrElse(
      incomplete("filesystem free-space evidence is unavailable")
    )
    val covered = measurement.coveredGrowthWatermark.getOrElse(
      incomplete("storage growth coverage is unavailable")
    )
    ValidatedStorageEvidence(
      databaseIncarnation,
      persistentInventory,
      observed,
      postgres,
      available,
      covered
    )

  private def findReservation(
      connection: Connection,
      reservationId: UUID
  ): Option[ReservationRow] =
    queryOne(
      connection,
      """SELECT operation_kind, owner_id, reserved_rows, reserved_bytes,
        |consumed_rows, consumed_bytes, watermarked_bytes, fence_epoch, state
        |FROM toolycity.storage_reservation
        |WHERE reservation_id = ? FOR UPDATE""".stripMargin
    )(_.setObject(1, reservationId)) { result =>
      ReservationRow(
        result.getString(1),
        result.getString(2),
        result.getLong(3),
        result.getLong(4),
        result.getLong(5),
        result.getLong(6),
        result.getLong(7),
        result.getLong(8),
        result.getString(9)
      )
    }

  private def stateConsumedBytes(connection: Connection): Long =
    queryOne(
      connection,
      """SELECT (committed_growth_watermark - covered_growth_watermark)::numeric
        |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
    )(_ => ())(result => result.getBigDecimal(1).longValueExact()).getOrElse(
      throw rejected("storage budget state is unavailable")
    )

  private def loadBudget(connection: Connection): StorageBudget =
    val values = queryOne(
      connection,
      """SELECT total_budget_bytes, postgres_budget_bytes,
        |kafka_budget_bytes, redis_budget_bytes, logs_budget_bytes,
        |free_space_reserve_bytes
        |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
    )(_ => ()) { result =>
      (
        result.getLong(1),
        result.getLong(2),
        result.getLong(3),
        result.getLong(4),
        result.getLong(5),
        result.getLong(6)
      )
    }.getOrElse(throw rejected("storage budget state is unavailable"))
    val (total, postgres, kafka, redis, logs, reserve) = values
    StorageBudget
      .configured(
        StorageAllocation(postgres, kafka, redis, logs, reserve),
        total
      )
      .fold(
        _ => throw rejected("stored storage budget allocations are invalid"),
        identity
      )

  private def outstandingBytes(
      connection: Connection,
      excluding: Option[UUID]
  ): Long =
    val value = queryOne(
      connection,
      """SELECT COALESCE(sum(reserved_bytes), 0)::numeric
        |FROM toolycity.storage_reservation
        |WHERE state = 'active' AND expires_at > clock_timestamp()
        |AND (?::uuid IS NULL OR reservation_id <> ?)""".stripMargin
    ) { statement =>
      statement.setObject(1, excluding.orNull)
      statement.setObject(2, excluding.orNull)
    }(_.getBigDecimal(1))
    value
      .flatMap(number => scala.util.Try(number.longValueExact()).toOption)
      .getOrElse(
        throw rejected("storage reservations exceed the supported range")
      )

  private def activeReservationMetrics(
      connection: Connection,
      uncoveredGrowthBytes: Long
  ): StorageReservationMetrics =
    val totals = queryOne(
      connection,
      """SELECT COALESCE(sum(reserved_bytes), 0)::numeric,
        |COALESCE(sum(consumed_bytes - watermarked_bytes), 0)::numeric
        |FROM toolycity.storage_reservation
        |WHERE state = 'active' AND expires_at > clock_timestamp()""".stripMargin
    )(_ => ()) { result =>
      (result.getBigDecimal(1), result.getBigDecimal(2))
    }
    totals match
      case Some((reserved, consumed)) =>
        try
          StorageReservationMetrics(
            reserved.longValueExact(),
            consumed.longValueExact(),
            uncoveredGrowthBytes
          )
        catch
          case _: ArithmeticException =>
            throw rejected("storage reservations exceed the supported range")
      case None =>
        throw rejected("storage reservations exceed the supported range")

  private def insertReservation(
      connection: Connection,
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      measurement: StorageMeasurement,
      rows: Long,
      bytes: Long
  ): Unit =
    execute(
      connection,
      s"""INSERT INTO toolycity.storage_reservation
         |(reservation_id, operation_kind, owner_id, project_name,
         |storage_identity, sampled_at, reserved_rows, reserved_bytes,
         |state, expires_at)
         |VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active',
         |clock_timestamp() + interval '$reservationLease')""".stripMargin
    ) { statement =>
      statement.setObject(1, reservationId)
      statement.setString(2, operationKind)
      statement.setString(3, ownerId)
      statement.setString(4, measurement.projectName)
      statement.setString(5, measurement.storageIdentity)
      statement.setTimestamp(6, Timestamp.from(measurement.sampledAt))
      statement.setLong(7, rows)
      statement.setLong(8, bytes)
    }

  private def renewReservation(
      connection: Connection,
      reservationId: UUID,
      epoch: Long,
      measurement: StorageMeasurement
  ): Unit =
    execute(
      connection,
      s"""UPDATE toolycity.storage_reservation
         |SET project_name = ?, storage_identity = ?, sampled_at = ?,
         |heartbeat_at = clock_timestamp(),
         |expires_at = clock_timestamp() + interval '$reservationLease'
         |WHERE reservation_id = ? AND fence_epoch = ? AND state = 'active'""".stripMargin
    ) { statement =>
      statement.setString(1, measurement.projectName)
      statement.setString(2, measurement.storageIdentity)
      statement.setTimestamp(3, Timestamp.from(measurement.sampledAt))
      statement.setObject(4, reservationId)
      statement.setLong(5, epoch)
    }

  private def reactivateReservation(
      connection: Connection,
      reservationId: UUID,
      epoch: Long,
      measurement: StorageMeasurement
  ): Unit =
    execute(
      connection,
      s"""UPDATE toolycity.storage_reservation
         |SET project_name = ?, storage_identity = ?, sampled_at = ?,
         |state = 'active', heartbeat_at = clock_timestamp(),
         |expires_at = clock_timestamp() + interval '$reservationLease'
         |WHERE reservation_id = ? AND fence_epoch = ? AND state = 'expired'""".stripMargin
    ) { statement =>
      statement.setString(1, measurement.projectName)
      statement.setString(2, measurement.storageIdentity)
      statement.setTimestamp(3, Timestamp.from(measurement.sampledAt))
      statement.setObject(4, reservationId)
      statement.setLong(5, epoch)
    }

  private def beforeBatch(
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      epoch: Long,
      growthKind: StorageGrowthKind,
      maximumRows: Long,
      maximumBytes: Long,
      rows: Long,
      bytes: Long
  ): IO[Unit] =
    val scheduleOperation = operationKind == "schedule_import"
    val requiredRows =
      try Math.multiplyExact(rows, if scheduleOperation then 2L else 1L)
      catch case _: ArithmeticException => Long.MaxValue
    val requiredBytes =
      try
        val phaseEstimate =
          if scheduleOperation then
            Math.addExact(
              bytes,
              Math.multiplyExact(
                rows,
                StorageReservationGate.ScheduleRowOverheadBytes
              )
            )
          else bytes
        Math.multiplyExact(phaseEstimate, if scheduleOperation then 2L else 1L)
      catch case _: ArithmeticException => Long.MaxValue
    if rows < 0L || bytes < 0L || requiredRows > maximumRows ||
      requiredBytes > maximumBytes
    then IO.raiseError(rejected("storage batch exceeds its reservation"))
    else
      readMeasurement.flatMap { measurement =>
        transactions
          .transaction { connection =>
            lockState(connection)
            expireReservations(connection)
            refreshMeasurement(connection, measurement)
            val currentBudget = loadBudget(connection)
            val current = findReservation(connection, reservationId)
              .filter(row =>
                row.operationKind == operationKind &&
                  row.ownerId == ownerId && row.fenceEpoch == epoch &&
                  row.state == "active"
              )
              .getOrElse(
                throw rejected("storage reservation is no longer active")
              )
            if requiredRows > current.reservedRows - current.consumedRows ||
              requiredBytes > current.reservedBytes - current.consumedBytes
            then
              throw rejected("storage batch exceeds the remaining reservation")
            val consumed = stateConsumedBytes(connection)
            assess(
              measurement,
              growthKind,
              0L,
              0L,
              current.reservedRows,
              current.reservedBytes,
              currentBudget,
              consumed,
              outstandingBytes(connection, None)
            )
            renewReservation(connection, reservationId, epoch, measurement)
            activeReservationMetrics(connection, consumed)
          }
          .flatMap { active =>
            IO.delay(telemetry.measurementRefreshed(measurement, active))
              .handleError(_ => ())
          }
      }

  private def finish(
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      epoch: Long,
      state: String,
      actualRows: Long,
      actualBytes: Long
  ): IO[Unit] =
    if actualRows < 0L || actualBytes < 0L then
      IO.raiseError(rejected("storage reservation completion is invalid"))
    else
      transactions
        .transaction { connection =>
          lockState(connection)
          val prior = findReservation(connection, reservationId)
          val changed = execute(
            connection,
            s"""UPDATE toolycity.storage_reservation
             |SET state = '$state', heartbeat_at = clock_timestamp(),
             |expires_at = clock_timestamp()
             |WHERE reservation_id = ? AND operation_kind = ? AND owner_id = ?
             |AND fence_epoch = ? AND state = 'active'
             |AND consumed_rows <= reserved_rows
             |AND consumed_bytes <= reserved_bytes
             |AND ? <= reserved_rows AND ? <= reserved_bytes
             |AND ('$state' <> 'committed' OR
             |     (? <= consumed_rows AND ? <= consumed_bytes))""".stripMargin
          ) { statement =>
            statement.setObject(1, reservationId)
            statement.setString(2, operationKind)
            statement.setString(3, ownerId)
            statement.setLong(4, epoch)
            statement.setLong(5, actualRows)
            statement.setLong(6, actualBytes)
            statement.setLong(7, actualRows)
            statement.setLong(8, actualBytes)
          }
          if changed == 1 then
            advanceCommittedGrowth(
              connection,
              prior.fold(throw rejected("storage reservation is missing"))(
                row => row.consumedBytes - row.watermarkedBytes
              )
            )
          else
            val alreadyFinished = prior.exists(row =>
              row.operationKind == operationKind &&
                row.ownerId == ownerId &&
                (row.fenceEpoch == epoch &&
                  (row.state == state ||
                    (state == "released" &&
                      Set("committed", "released", "expired")
                        .contains(row.state))) ||
                  (state == "released" && row.fenceEpoch != epoch &&
                    row.state != "active"))
            )
            if !alreadyFinished then
              val reason = prior match
                case None => "storage reservation is missing"
                case Some(row)
                    if row.operationKind != operationKind ||
                      row.ownerId != ownerId || row.fenceEpoch != epoch =>
                  "storage reservation ownership conflicts"
                case Some(row) if row.state != "active" =>
                  "storage reservation is no longer active"
                case Some(row) if actualBytes > row.consumedBytes =>
                  "reported schedule bytes exceed reservation consumption"
                case Some(_) => "storage reservation could not be completed"
              throw rejected(reason)
          activeReservationMetrics(connection, stateConsumedBytes(connection))
        }
        .flatMap { snapshot =>
          IO.delay(telemetry.reservationSnapshot(snapshot)).handleError(_ => ())
        }

  private def execute(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
    }

  private def queryOne[A](
      connection: Connection,
      sql: String
  )(
      bind: java.sql.PreparedStatement => Unit
  )(read: ResultSet => A): Option[A] =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      val result = statement.executeQuery()
      try if result.next() then Some(read(result)) else None
      finally result.close()
    }

  private def rejected(
      reason: String,
      kind: StorageAdmissionFailureKind =
        StorageAdmissionFailureKind.IntegrityViolation
  ): ScheduleImportFailure =
    new ScheduleImportFailure("storage_rejected", reason, Some(kind))

  private final case class ReservationRow(
      operationKind: String,
      ownerId: String,
      reservedRows: Long,
      reservedBytes: Long,
      consumedRows: Long,
      consumedBytes: Long,
      watermarkedBytes: Long,
      fenceEpoch: Long,
      state: String
  )

  private final case class ValidatedStorageEvidence(
      databaseIncarnationId: String,
      persistentInventoryIdentity: String,
      observedAllocatedBytes: Long,
      postgresAllocatedBytes: Long,
      availableBytes: Long,
      coveredGrowthWatermark: Long
  )

  private final case class ExpiredReservation(
      reservationId: UUID,
      consumedBytes: Long,
      watermarkedBytes: Long
  )

  private final class DurableReservation(
      val reservationId: UUID,
      operationKind: String,
      val ownerId: String,
      val fenceEpoch: Long,
      growthKind: StorageGrowthKind,
      maximumRows: Long,
      maximumBytes: Long
  ) extends ScheduleStorageReservation
      with RealtimeStorageReservation:
    private val finished = new AtomicBoolean(false)

    def beforeBatch(rows: Long, approximateBytes: Long): IO[Unit] =
      StorageAdmissionController.this.observeAdmission(
        growthKind,
        StorageAdmissionController.this.beforeBatch(
          reservationId,
          operationKind,
          ownerId,
          fenceEpoch,
          growthKind,
          maximumRows,
          maximumBytes,
          rows,
          approximateBytes
        )
      )

    def beforeWrite: IO[Unit] =
      beforeBatch(0L, 0L)

    def commit(actualRows: Long, approximateBytes: Long): IO[Unit] =
      IO.defer {
        if finished.get() then IO.unit
        else
          StorageAdmissionController.this
            .finish(
              reservationId,
              operationKind,
              ownerId,
              fenceEpoch,
              "committed",
              actualRows,
              approximateBytes
            )
            .flatTap(_ => IO.delay(finished.set(true)))
      }

    def release: IO[Unit] = IO.defer {
      if !finished.compareAndSet(false, true) then IO.unit
      else
        StorageAdmissionController.this
          .finish(
            reservationId,
            operationKind,
            ownerId,
            fenceEpoch,
            "released",
            0L,
            0L
          )
          .onError { case _ => IO.delay(finished.set(false)) }
    }

object StorageAdmissionController:
  def resource(
      transactions: JdbcTransactionRunner,
      telemetry: StorageAdmissionTelemetry = StorageAdmissionTelemetry.noop
  ): Resource[IO, StorageAdmissionController] =
    val expectedProject = sys.props
      .get("toolycity.storage.project.name")
      .orElse(sys.env.get("TOOLYCITY_STORAGE_PROJECT_NAME"))
      .getOrElse("toolycity")
    val measurementPath = sys.props
      .get("toolycity.storage.measurement.path")
      .orElse(sys.env.get("TOOLYCITY_STORAGE_MEASUREMENT_PATH"))
      .getOrElse("/run/toolycity/storage/measurement.json")
    require(expectedProject.matches("[a-z0-9][a-z0-9_-]{0,62}"))
    Resource.make {
      for
        mutex <- Mutex[IO]
        creationMutex <- Mutex[IO]
        pools <- Ref.of[IO, Vector[StorageRealtimeSharedPool]](Vector.empty)
        kafkaMutex <- Mutex[IO]
        kafkaFlight <- Ref.of[IO, Option[StorageKafkaAdmissionFlight]](None)
      yield new StorageAdmissionController(
        transactions,
        expectedProject,
        Paths.get(measurementPath),
        telemetry,
        mutex,
        creationMutex,
        pools,
        kafkaMutex,
        kafkaFlight
      )
    }(_.closeSharedPools)
