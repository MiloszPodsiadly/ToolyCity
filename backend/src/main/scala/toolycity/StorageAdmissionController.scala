package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, ResultSet, Timestamp}
import java.time.Instant
import java.util.UUID
import scala.util.Using
import toolycity.persistence.*

final class StorageAdmissionController private (
    transactions: JdbcTransactionRunner,
    expectedProjectName: String,
    measurementPath: Path
) extends ScheduleStorageAdmission
    with RealtimeStorageAdmission:
  private val scheduleMaxRows = 100_000_001L
  private val scheduleMaxBytes = 10_737_418_240L
  private val realtimeMaxRows = 1000L
  private val realtimeMaxBytes = 5_000_000L
  private val reservationLease = "45 minutes"
  private val terminalRetention = "1 day"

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
    if reservationId == null || ownerId == null || rows <= 0L ||
      bytes <= 0L || rows > hardMaxRows || bytes > hardMaxBytes
    then IO.raiseError(rejected("operation exceeds its finite storage limit"))
    else
      readMeasurement.flatMap { measurement =>
        transactions.transaction { connection =>
          lockState(connection)
          expireReservations(connection)
          cleanupTerminalReservations(connection)
          refreshMeasurement(connection, measurement)
          val currentBudget = loadBudget(connection)
          val existing = findReservation(connection, reservationId)
          val outstanding = outstandingBytes(connection, Some(reservationId))
          val consumed = stateConsumedBytes(connection)
          existing match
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
              if value.reservedRows < rows || value.reservedBytes < bytes then
                throw rejected(
                  "storage reservation is below the operation limit"
                )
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
        }
      }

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
      .fold(message => throw rejected(message), _ => ())

  private def readMeasurement: IO[StorageMeasurement] =
    IO.blocking {
      val content = Files.readString(measurementPath, StandardCharsets.UTF_8)
      StorageMeasurement.parse(content)
    }.flatMap {
      case Right(measurement) => IO.pure(measurement)
      case Left(_)            =>
        IO.raiseError(rejected("fresh storage evidence is invalid"))
    }.handleErrorWith(_ =>
      IO.raiseError(rejected("fresh storage evidence is unavailable"))
    )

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
    execute(
      connection,
      """UPDATE toolycity.storage_reservation
        |SET state = 'expired', fence_epoch = fence_epoch + 1
        |WHERE state = 'active' AND expires_at <= clock_timestamp()""".stripMargin
    )(_ => ())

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
        """SELECT sampled_at, project_name, storage_identity, observed_bytes,
          |postgres_bytes, available_bytes, consumed_since_sample_bytes,
          |last_consumed_at
          |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
      )
    ) { statement =>
      val result = statement.executeQuery()
      try
        if !result.next() then
          throw rejected("storage budget state is unavailable")
        val sampled = result.getTimestamp(1)
        val lastConsumed = result.getTimestamp(8)
        (
          Option(sampled).map(_.toInstant),
          Option(result.getString(2)),
          Option(result.getString(3)),
          Option.when(result.getObject(4) != null)(result.getLong(4)),
          Option.when(result.getObject(5) != null)(result.getLong(5)),
          Option.when(result.getObject(6) != null)(result.getLong(6)),
          result.getLong(7),
          Option(lastConsumed).map(_.toInstant)
        )
      finally result.close()
    }

    val sample = current._1
    if sample.exists(_.isAfter(measurement.sampledAt)) then
      throw rejected("storage measurement is older than the accepted sample")
    if sample.contains(measurement.sampledAt) &&
      (current._2 != Some(measurement.projectName) ||
        current._3 != Some(measurement.storageIdentity) ||
        current._4 != measurement.observedAllocatedBytes ||
        current._5 != measurement.allocatedBytesByService.get("postgres") ||
        current._6 != measurement.spaceAvailability.availableBytes)
    then throw rejected("storage measurement changed without a newer sample")

    val isNewer = sample.forall(_.isBefore(measurement.sampledAt))
    if isNewer then
      val measurementIncludesWrites = current._8.forall(
        !measurement.sampledAt.isBefore(_)
      )
      val consumed = if measurementIncludesWrites then 0L else current._7
      val lastConsumed = if measurementIncludesWrites then null
      else current._8.map(Timestamp.from).orNull
      execute(
        connection,
        """UPDATE toolycity.storage_budget_state
          |SET project_name = ?, storage_identity = ?, sampled_at = ?,
          |observed_bytes = ?, postgres_bytes = ?, available_bytes = ?,
          |consumed_since_sample_bytes = ?, last_consumed_at = ?,
          |updated_at = clock_timestamp()
          |WHERE singleton""".stripMargin
      ) { statement =>
        statement.setString(1, measurement.projectName)
        statement.setString(2, measurement.storageIdentity)
        statement.setTimestamp(3, Timestamp.from(measurement.sampledAt))
        statement.setLong(4, measurement.observedAllocatedBytes.get)
        statement.setLong(
          5,
          measurement.allocatedBytesByService
            .get("postgres")
            .getOrElse(
              throw rejected("PostgreSQL storage allocation is unavailable")
            )
        )
        statement.setLong(
          6,
          measurement.spaceAvailability.availableBytes.get
        )
        statement.setLong(7, consumed)
        if lastConsumed == null then
          statement.setNull(8, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
        else statement.setTimestamp(8, lastConsumed)
      }

  private def findReservation(
      connection: Connection,
      reservationId: UUID
  ): Option[ReservationRow] =
    queryOne(
      connection,
      """SELECT operation_kind, owner_id, reserved_rows, reserved_bytes,
        |consumed_rows, consumed_bytes, fence_epoch, state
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
        result.getString(8)
      )
    }

  private def stateConsumedBytes(connection: Connection): Long =
    queryOne(
      connection,
      "SELECT consumed_since_sample_bytes FROM toolycity.storage_budget_state WHERE singleton"
    )(_ => ())(_.getLong(1)).getOrElse(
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
      """SELECT COALESCE(sum(reserved_bytes - consumed_bytes), 0)::numeric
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
    val requiredRows =
      try Math.multiplyExact(rows, 2L)
      catch case _: ArithmeticException => Long.MaxValue
    val requiredBytes =
      try Math.multiplyExact(bytes, 2L)
      catch case _: ArithmeticException => Long.MaxValue
    if rows < 0L || bytes < 0L || requiredRows > maximumRows ||
      requiredBytes > maximumBytes
    then IO.raiseError(rejected("storage batch exceeds its reservation"))
    else
      readMeasurement.flatMap { measurement =>
        transactions.transaction { connection =>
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
          then throw rejected("storage batch exceeds the remaining reservation")
          assess(
            measurement,
            growthKind,
            0L,
            0L,
            current.reservedRows,
            current.reservedBytes,
            currentBudget,
            stateConsumedBytes(connection),
            outstandingBytes(connection, None)
          )
          renewReservation(connection, reservationId, epoch, measurement)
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
      transactions.transaction { connection =>
        val changed = execute(
          connection,
          s"""UPDATE toolycity.storage_reservation
             |SET consumed_rows = CASE WHEN '$state' = 'committed' THEN ? ELSE consumed_rows END,
             |    state = '$state', heartbeat_at = clock_timestamp(),
             |expires_at = clock_timestamp()
             |WHERE reservation_id = ? AND operation_kind = ? AND owner_id = ?
             |AND fence_epoch = ? AND state = 'active'
             |AND consumed_rows <= reserved_rows
             |AND consumed_bytes <= reserved_bytes
             |AND ? <= reserved_rows AND ? <= reserved_bytes
             |AND ('$state' <> 'committed' OR
             |     (? <= consumed_bytes))""".stripMargin
        ) { statement =>
          statement.setLong(1, actualRows)
          statement.setObject(2, reservationId)
          statement.setString(3, operationKind)
          statement.setString(4, ownerId)
          statement.setLong(5, epoch)
          statement.setLong(6, actualRows)
          statement.setLong(7, actualBytes)
          statement.setLong(8, actualBytes)
        }
        if changed != 1 then
          val prior = findReservation(connection, reservationId)
          val alreadyFinished = prior.exists(row =>
            row.operationKind == operationKind &&
              row.ownerId == ownerId &&
              row.fenceEpoch == epoch &&
              (row.state == state ||
                (state == "released" &&
                  Set("committed", "released", "expired").contains(row.state)))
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

  private def rejected(reason: String): ScheduleImportFailure =
    new ScheduleImportFailure("storage_rejected", reason)

  private final case class ReservationRow(
      operationKind: String,
      ownerId: String,
      reservedRows: Long,
      reservedBytes: Long,
      consumedRows: Long,
      consumedBytes: Long,
      fenceEpoch: Long,
      state: String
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
    def beforeBatch(rows: Long, approximateBytes: Long): IO[Unit] =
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

    def beforeWrite: IO[Unit] =
      beforeBatch(0L, 0L)

    def commit(actualRows: Long, approximateBytes: Long): IO[Unit] =
      finish(
        reservationId,
        operationKind,
        ownerId,
        fenceEpoch,
        "committed",
        actualRows,
        approximateBytes
      )

    def release: IO[Unit] =
      finish(
        reservationId,
        operationKind,
        ownerId,
        fenceEpoch,
        "released",
        0L,
        0L
      )

object StorageAdmissionController:
  def apply(transactions: JdbcTransactionRunner): StorageAdmissionController =
    val expectedProject = sys.props
      .get("toolycity.storage.project.name")
      .orElse(sys.env.get("TOOLYCITY_STORAGE_PROJECT_NAME"))
      .getOrElse("toolycity")
    val measurementPath = sys.props
      .get("toolycity.storage.measurement.path")
      .orElse(sys.env.get("TOOLYCITY_STORAGE_MEASUREMENT_PATH"))
      .getOrElse("/run/toolycity/storage/measurement.json")
    require(expectedProject.matches("[a-z0-9][a-z0-9_-]{0,62}"))
    new StorageAdmissionController(
      transactions,
      expectedProject,
      Paths.get(measurementPath)
    )
