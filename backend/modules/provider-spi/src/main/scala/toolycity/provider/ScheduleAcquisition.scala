package toolycity.provider

import fs2.Stream
import toolycity.domain.*

sealed trait ScheduleRecord

object ScheduleRecord:
  final case class AgencyValue(value: Agency) extends ScheduleRecord
  final case class OperatorValue(value: Operator) extends ScheduleRecord
  final case class RouteValue(value: Route) extends ScheduleRecord
  final case class StopAreaValue(value: StopArea) extends ScheduleRecord
  final case class StopValue(value: Stop) extends ScheduleRecord
  final case class TripValue(value: Trip) extends ScheduleRecord
  final case class CalendarValue(value: ServiceCalendar) extends ScheduleRecord
  final case class ShapeValue(value: RouteShape) extends ScheduleRecord

final class ScheduleRequest private (val datasetId: DatasetId)

object ScheduleRequest:
  def from(
      metadata: ProviderMetadata,
      datasetId: DatasetId
  ): Either[DomainError, ScheduleRequest] =
    if metadata == null || datasetId == null then
      Left(InconsistentReference("schedule request fields"))
    else if datasetId.providerId != metadata.providerId ||
      !metadata.datasets.exists(_.id == datasetId)
    then Left(InconsistentReference("schedule request dataset"))
    else Right(new ScheduleRequest(datasetId))

final class ScheduleChunk private (val records: Vector[ScheduleRecord])

object ScheduleChunk:
  val MaxRecords: Int = 1000

  def from(
      records: Vector[ScheduleRecord]
  ): Either[DomainError, ScheduleChunk] =
    if records == null || records.exists(_ == null) then
      Left(InvalidSchedule("schedule chunk records must be present"))
    else if records.exists(hasMissingValue) then
      Left(InvalidSchedule("schedule chunk values must not be null"))
    else if records.size > MaxRecords then
      Left(InvalidSchedule("schedule chunk exceeds the record limit"))
    else Right(new ScheduleChunk(records))

  private def hasMissingValue(record: ScheduleRecord): Boolean =
    record match
      case ScheduleRecord.AgencyValue(value)   => value == null
      case ScheduleRecord.OperatorValue(value) => value == null
      case ScheduleRecord.RouteValue(value)    => value == null
      case ScheduleRecord.StopAreaValue(value) => value == null
      case ScheduleRecord.StopValue(value)     => value == null
      case ScheduleRecord.TripValue(value)     => value == null
      case ScheduleRecord.CalendarValue(value) => value == null
      case ScheduleRecord.ShapeValue(value)    => value == null

final class ScheduleAcquisition[F[_]] private (
    val version: ScheduleVersion,
    val chunks: Stream[F, Either[ProviderError, ScheduleChunk]]
)

object ScheduleAcquisition:
  def from[F[_]](
      request: ScheduleRequest,
      version: ScheduleVersion,
      chunks: Stream[F, Either[ProviderError, ScheduleChunk]]
  ): Either[DomainError, ScheduleAcquisition[F]] =
    if request == null || version == null || chunks == null then
      Left(InvalidSchedule("schedule acquisition fields must be present"))
    else if version.datasetId != request.datasetId then
      Left(InconsistentReference("schedule acquisition version dataset"))
    else Right(new ScheduleAcquisition(version, chunks))
