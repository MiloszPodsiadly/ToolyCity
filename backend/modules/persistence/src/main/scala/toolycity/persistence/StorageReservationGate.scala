package toolycity.persistence

import java.sql.Connection
import java.util.UUID
import scala.util.Using

/** Enforces the durable reservation at the same commit point as each writer. */
object StorageReservationGate:
  val ScheduleRowOverheadBytes = 12L

  // Admission and finalization lock budget_state before reservation rows.
  // Writers update only their reserved row; its full capacity remains charged
  // until finalization or expiry transfers consumed bytes to the watermark.
  // Schedule lifecycle transactions first lock dataset control, then attempt,
  // and only then enter this storage order.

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
