package toolycity.persistence

import cats.effect.{IO, Resource}
import java.util.UUID

object RealtimeStorageAdmission:
  val MaxOperationRows = 1000L
  val MaxOperationBytes = 5_000_000L

trait RealtimeStorageAdmission:
  def reserve(
      reservationId: UUID,
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation]

  def reservePooled(
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation] =
    reserve(UUID.randomUUID(), rows, estimatedBytes)

  def reservePooled(
      rows: Long,
      estimatedBytes: Long,
      lane: String
  ): Resource[IO, RealtimeStorageReservation] =
    reservePooled(rows, estimatedBytes)

  private[toolycity] def reserveRetentionRecovery(
      rows: Long,
      estimatedBytes: Long
  ): Resource[IO, RealtimeStorageReservation]

trait RealtimeStorageReservation:
  def reservationId: UUID
  def ownerId: String
  def fenceEpoch: Long
  def beforeWrite: IO[Unit]
  def commit(rows: Long, bytes: Long): IO[Unit]
  def release: IO[Unit]
