package toolycity.persistence

import java.sql.Connection
import java.time.Instant
import java.util.UUID
import scala.util.Using

/** Enforces the durable reservation at the same commit point as each writer. */
object StorageReservationGate:
  val ScheduleRowOverheadBytes = 12L

  // Storage-state transactions always lock budget_state before reservations.
  // Schedule lifecycle transactions first lock dataset control, then attempt,
  // and only then enter this storage order. Storage-only paths never acquire
  // dataset or attempt locks after taking the budget row.

  def assertActive(
      connection: Connection,
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      fenceEpoch: Long
  ): Unit =
    lockBudget(connection)
    val updated = Using.resource(
      connection.prepareStatement(
        """UPDATE toolycity.storage_reservation
          |SET heartbeat_at = clock_timestamp(),
          |    expires_at = clock_timestamp() + interval '45 minutes'
          |WHERE reservation_id = ? AND operation_kind = ? AND owner_id = ?
          |  AND fence_epoch = ? AND state = 'active'
          |  AND expires_at > clock_timestamp()""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, reservationId)
      statement.setString(2, operationKind)
      statement.setString(3, ownerId)
      statement.setLong(4, fenceEpoch)
      statement.executeUpdate()
    }
    if updated != 1 then
      throw new IllegalStateException(
        "storage reservation is missing, expired, or fenced"
      )
    assertBudget(connection, reservationId, operationKind)

  def consume(
      connection: Connection,
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      fenceEpoch: Long,
      rows: Long,
      bytes: Long,
      phase: String = "staging"
  ): Unit =
    if reservationId == null || operationKind == null || ownerId == null ||
      fenceEpoch <= 0L || rows < 0L || bytes < 0L ||
      (rows == 0L && bytes == 0L) ||
      !Set("staging", "materialization", "realtime").contains(phase)
    then
      throw new IllegalArgumentException("storage reservation use is invalid")

    lockBudget(connection)
    val phaseRows = s"${phase}_consumed_rows"
    val phaseBytes = s"${phase}_consumed_bytes"
    val updated = Using.resource(
      connection.prepareStatement(
        s"""UPDATE toolycity.storage_reservation
          |SET consumed_rows = consumed_rows + ?,
          |    consumed_bytes = consumed_bytes + ?,
          |    $phaseRows = $phaseRows + ?,
          |    $phaseBytes = $phaseBytes + ?,
          |    heartbeat_at = clock_timestamp(),
          |    expires_at = clock_timestamp() + interval '45 minutes'
          |WHERE reservation_id = ? AND operation_kind = ? AND owner_id = ?
          |  AND fence_epoch = ? AND state = 'active'
          |  AND expires_at > clock_timestamp()
          |  AND consumed_rows <= reserved_rows - ?
          |  AND consumed_bytes <= reserved_bytes - ?
          |  AND $phaseRows <= reserved_rows - ?
          |  AND $phaseBytes <= reserved_bytes - ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, rows)
      statement.setLong(2, bytes)
      statement.setLong(3, rows)
      statement.setLong(4, bytes)
      statement.setObject(5, reservationId)
      statement.setString(6, operationKind)
      statement.setString(7, ownerId)
      statement.setLong(8, fenceEpoch)
      statement.setLong(9, rows)
      statement.setLong(10, bytes)
      statement.setLong(11, rows)
      statement.setLong(12, bytes)
      statement.executeUpdate()
    }
    if updated != 1 then
      throw new IllegalStateException(
        "storage reservation is missing, expired, fenced, or exhausted"
      )

    val budgetUpdated = Using.resource(
      connection.prepareStatement(
        """UPDATE toolycity.storage_budget_state
          |SET committed_growth_watermark = committed_growth_watermark + ?,
          |    updated_at = clock_timestamp()
          |WHERE singleton AND committed_growth_watermark <= ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, bytes)
      statement.setLong(2, Long.MaxValue - bytes)
      statement.executeUpdate()
    }
    if budgetUpdated != 1 then
      throw new IllegalStateException("storage consumption state is invalid")
    assertBudget(connection, reservationId, operationKind)

  private def assertBudget(
      connection: Connection,
      reservationId: UUID,
      operationKind: String
  ): Unit =
    val values = Using.resource(
      connection.prepareStatement(
        """SELECT sampled_at, observed_bytes, postgres_bytes, available_bytes,
          |committed_growth_watermark, covered_growth_watermark,
          |total_budget_bytes,
          |postgres_budget_bytes, free_space_reserve_bytes,
          |COALESCE((SELECT sum(reserved_bytes - consumed_bytes)
          |  FROM toolycity.storage_reservation
          |  WHERE state = 'active' AND expires_at > clock_timestamp()), 0)::numeric
          |FROM toolycity.storage_budget_state budget
          |WHERE singleton
          |  AND sampled_at >= clock_timestamp() - interval '5 minutes'
          |  AND EXISTS (
          |    SELECT 1 FROM toolycity.storage_reservation reservation
          |    WHERE reservation.reservation_id = ?
          |      AND reservation.project_name = budget.project_name
          |  )""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, reservationId)
      val result = statement.executeQuery()
      try
        if !result.next() then
          throw new IllegalStateException("storage measurement is stale")
        val sampledAt = result.getTimestamp(1).toInstant
        if sampledAt.isAfter(Instant.now()) then
          throw new IllegalStateException("storage measurement is invalid")
        (
          result.getLong(2),
          result.getLong(3),
          result.getLong(4),
          result.getLong(5),
          result.getLong(6),
          result.getLong(7),
          result.getLong(8),
          result.getLong(9),
          result.getBigDecimal(10).longValueExact()
        )
      finally result.close()
    }

    val (
      observed,
      postgres,
      available,
      committed,
      covered,
      totalBudget,
      postgresBudget,
      freeReserve,
      outstanding
    ) = values
    val uncovered = BigInt(committed) - covered
    val projected = BigInt(observed) + uncovered + outstanding
    val projectedPostgres = BigInt(postgres) + uncovered + outstanding
    val freeAfter = BigInt(available) - uncovered - outstanding
    val normalTarget = BigInt(totalBudget) * 6 / 10
    val warningLimit = BigInt(totalBudget) * 7 / 10
    val elevatedLimit = BigInt(totalBudget) * 8 / 10
    val criticalLimit = BigInt(totalBudget) * 9 / 10
    val severity =
      if projected <= normalTarget then "normal"
      else if projected <= warningLimit then "warning"
      else if projected <= elevatedLimit then "elevated"
      else if projected <= criticalLimit then "critical"
      else "emergency"
    val allowedPressure = operationKind match
      case "schedule_import"  => severity == "normal" || severity == "warning"
      case "realtime_history" =>
        severity == "normal" || severity == "warning" || severity == "elevated"
      case _ => false

    if projected < 0 || projected >= BigInt(totalBudget) ||
      projectedPostgres > BigInt(postgresBudget) ||
      freeAfter < BigInt(freeReserve) || !allowedPressure
    then
      throw new IllegalStateException(
        s"storage pressure denies $operationKind"
      )

  private def lockBudget(connection: Connection): Unit =
    Using.resource(
      connection.prepareStatement(
        "SELECT singleton FROM toolycity.storage_budget_state WHERE singleton FOR UPDATE"
      )
    ) { statement =>
      val result = statement.executeQuery()
      try
        if !result.next() then
          throw new IllegalStateException("storage budget state is unavailable")
      finally result.close()
    }
