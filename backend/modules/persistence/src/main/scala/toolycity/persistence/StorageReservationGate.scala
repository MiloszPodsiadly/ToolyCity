package toolycity.persistence

import java.sql.Connection
import java.time.Instant
import java.util.UUID
import scala.util.Using

/** Enforces the durable reservation at the same commit point as each writer. */
object StorageReservationGate:
  def assertActive(
      connection: Connection,
      reservationId: UUID,
      operationKind: String,
      ownerId: String,
      fenceEpoch: Long
  ): Unit =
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
      bytes: Long
  ): Unit =
    if reservationId == null || operationKind == null || ownerId == null ||
      fenceEpoch <= 0L || rows < 0L || bytes < 0L ||
      (rows == 0L && bytes == 0L)
    then
      throw new IllegalArgumentException("storage reservation use is invalid")

    val updated = Using.resource(
      connection.prepareStatement(
        """UPDATE toolycity.storage_reservation
          |SET consumed_rows = consumed_rows + ?,
          |    consumed_bytes = consumed_bytes + ?,
          |    heartbeat_at = clock_timestamp(),
          |    expires_at = clock_timestamp() + interval '45 minutes'
          |WHERE reservation_id = ? AND operation_kind = ? AND owner_id = ?
          |  AND fence_epoch = ? AND state = 'active'
          |  AND expires_at > clock_timestamp()
          |  AND consumed_rows <= reserved_rows - ?
          |  AND consumed_bytes <= reserved_bytes - ?""".stripMargin
      )
    ) { statement =>
      statement.setLong(1, rows)
      statement.setLong(2, bytes)
      statement.setObject(3, reservationId)
      statement.setString(4, operationKind)
      statement.setString(5, ownerId)
      statement.setLong(6, fenceEpoch)
      statement.setLong(7, rows)
      statement.setLong(8, bytes)
      statement.executeUpdate()
    }
    if updated != 1 then
      throw new IllegalStateException(
        "storage reservation is missing, expired, fenced, or exhausted"
      )

    val budgetUpdated = Using.resource(
      connection.prepareStatement(
        """UPDATE toolycity.storage_budget_state
          |SET consumed_since_sample_bytes = consumed_since_sample_bytes + ?,
          |    last_consumed_at = clock_timestamp(),
          |    updated_at = clock_timestamp()
          |WHERE singleton AND consumed_since_sample_bytes <= ?""".stripMargin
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
          |consumed_since_sample_bytes, total_budget_bytes,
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
          result.getBigDecimal(9).longValueExact()
        )
      finally result.close()
    }

    val (
      observed,
      postgres,
      available,
      consumed,
      totalBudget,
      postgresBudget,
      freeReserve,
      outstanding
    ) = values
    val projected = BigInt(observed) + consumed + outstanding
    val projectedPostgres = BigInt(postgres) + consumed + outstanding
    val freeAfter = BigInt(available) - consumed - outstanding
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
