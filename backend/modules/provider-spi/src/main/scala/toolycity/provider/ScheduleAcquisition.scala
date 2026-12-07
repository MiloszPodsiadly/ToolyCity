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

final class ScheduleRequest private (
    val providerId: ProviderId,
    val feedId: FeedId,
    val datasetId: DatasetId,
    val identityNamespace: SourceNamespace
)

object ScheduleRequest:
  def from(
      metadata: ProviderMetadata,
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace
  ): Either[DomainError, ScheduleRequest] =
    if metadata == null || feedId == null || datasetId == null || identityNamespace == null
    then Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else if feedId.providerId != metadata.providerId ||
      datasetId.providerId != metadata.providerId ||
      identityNamespace.providerId != metadata.providerId ||
      !metadata.datasets.exists(_.id == datasetId)
    then Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else
      metadata.feeds.find(_.id == feedId) match
        case None =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
        case Some(feed) =>
          feed.capabilities.find(
            _.capability == TransitCapability.StaticSchedule
          ) match
            case None =>
              Left(
                RequestNotAdmitted(RequestAdmissionProblem.UnknownCapability)
              )
            case Some(declaration)
                if declaration.support == CapabilitySupport.Unsupported =>
              Left(
                RequestNotAdmitted(
                  RequestAdmissionProblem.UnsupportedCapability
                )
              )
            case Some(declaration)
                if declaration.support == CapabilitySupport.Unknown ||
                  feed.kind.isInstanceOf[FeedKind.Other] ||
                  feed.format == SourceFormat.Unknown ||
                  feed.format.isInstanceOf[SourceFormat.Other] =>
              Left(
                RequestNotAdmitted(
                  RequestAdmissionProblem.CapabilityUnverified
                )
              )
            case Some(declaration)
                if declaration.support != CapabilitySupport.Supported =>
              Left(
                RequestNotAdmitted(
                  RequestAdmissionProblem.CapabilityUnverified
                )
              )
            case Some(_)
                if feed.kind != FeedKind.StaticSchedule ||
                  feed.format != SourceFormat.GtfsSchedule ||
                  feed.updateSemantics != FeedUpdateSemantics.NotApplicable =>
              Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
            case Some(_)
                if !feed.scopes.exists(scope =>
                  scope.namespace == identityNamespace &&
                    scope.datasetIds.contains(datasetId)
                ) =>
              Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
            case Some(_)
                if identityNamespace != SourceNamespace.forDataset(datasetId) =>
              Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
            case Some(_)
                if metadata.operationalState == ProviderOperationalState.Unavailable ||
                  metadata.operationalState == ProviderOperationalState.Disabled =>
              Left(
                RequestNotAdmitted(RequestAdmissionProblem.ProviderUnavailable)
              )
            case Some(_) =>
              Right(
                new ScheduleRequest(
                  metadata.providerId,
                  feedId,
                  datasetId,
                  identityNamespace
                )
              )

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
    else
      val validated = chunks
        .map {
          case null =>
            Left(
              ProviderError.InvalidPayload(
                request.providerId,
                request.feedId,
                PayloadProblem.Malformed
              )
            )
          case Left(error) => Left(error)
          case Right(null) =>
            Left(
              ProviderError.InvalidPayload(
                request.providerId,
                request.feedId,
                PayloadProblem.Malformed
              )
            )
          case Right(chunk) => validateChunk(request, version, chunk)
        }
        .takeThrough(_.isRight)
      Right(new ScheduleAcquisition(version, validated))

  private def validateChunk(
      request: ScheduleRequest,
      version: ScheduleVersion,
      chunk: ScheduleChunk
  ): Either[ProviderError, ScheduleChunk] =
    val datasetNamespace = SourceNamespace.forDataset(request.datasetId)
    if chunk.records.exists(record =>
        !belongsToAcquisition(record, datasetNamespace, version.id)
      )
    then
      Left(
        ProviderError.InvalidPayload(
          request.providerId,
          request.feedId,
          PayloadProblem.InvalidReference
        )
      )
    else Right(chunk)

  private def belongsToAcquisition(
      record: ScheduleRecord,
      datasetNamespace: SourceNamespace,
      versionId: ScheduleVersionId
  ): Boolean =
    record match
      case ScheduleRecord.AgencyValue(value) =>
        value.id.namespace == datasetNamespace
      case ScheduleRecord.OperatorValue(value) =>
        value.id.namespace == datasetNamespace
      case ScheduleRecord.RouteValue(value) =>
        value.id.namespace == datasetNamespace &&
        value.agencyId.forall(_.namespace == datasetNamespace) &&
        value.directionId.forall(_.namespace == datasetNamespace)
      case ScheduleRecord.StopAreaValue(value) =>
        value.id.namespace == datasetNamespace
      case ScheduleRecord.StopValue(value) =>
        value.id.namespace == datasetNamespace &&
        value.parentAreaId.forall(_.namespace == datasetNamespace)
      case ScheduleRecord.TripValue(value) =>
        value.scheduleVersionId == versionId &&
        value.id.namespace == datasetNamespace &&
        value.routeId.namespace == datasetNamespace &&
        value.serviceId.namespace == datasetNamespace &&
        value.directionId.forall(_.namespace == datasetNamespace) &&
        value.shapeId.forall(_.namespace == datasetNamespace) &&
        value.stopTimes.forall(_.stopId.namespace == datasetNamespace)
      case ScheduleRecord.CalendarValue(value) =>
        value.serviceId.namespace == datasetNamespace
      case ScheduleRecord.ShapeValue(value) =>
        value.scheduleVersionId == versionId &&
        value.id.namespace == datasetNamespace
