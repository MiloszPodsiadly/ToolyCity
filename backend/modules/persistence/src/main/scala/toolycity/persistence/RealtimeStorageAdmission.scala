package toolycity.persistence

import cats.effect.{IO, Resource}
import java.util.UUID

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

trait RealtimeStorageReservation:
  def reservationId: UUID
  def ownerId: String
  def fenceEpoch: Long
  def beforeWrite: IO[Unit]
  def commit(rows: Long, bytes: Long): IO[Unit]
  def release: IO[Unit]
