package toolycity.provider

import fs2.Stream
import java.time.ZoneId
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
    val sourceScope: AuthorizedSourceScope
):
  def providerId: ProviderId = sourceScope.providerId
  def feedId: FeedId = sourceScope.feedId
  def datasetId: DatasetId = sourceScope.datasetId
  def datasetTimeZone: Option[ZoneId] = sourceScope.datasetTimeZone
  def identityNamespace: SourceNamespace = sourceScope.identityNamespace
  def purpose: AdmissionPurpose = sourceScope.purpose

object ScheduleRequest:
  def from(
      metadata: ProviderMetadata,
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      purpose: AdmissionPurpose = AdmissionPurpose.Production,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None
  ): Either[DomainError, ScheduleRequest] =
    if metadata == null then
      Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else
      // No selectors means the complete dataset; admission must prove full coverage.
      metadata
        .admitSourceScope(
          feedId,
          datasetId,
          identityNamespace,
          TransitCapability.StaticSchedule,
          region = region,
          network = network,
          purpose = purpose
        )
        .map(new ScheduleRequest(_))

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
    val request: ScheduleRequest,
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
          case Left(error) => Left(validateProviderError(request, error))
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
      Right(new ScheduleAcquisition(request, version, validated))

  private def validateProviderError(
      request: ScheduleRequest,
      error: ProviderError
  ): ProviderError =
    val malformed = ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )
    val invalidReference = ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.InvalidReference
    )

    def validProviderId(providerId: ProviderId): Boolean =
      ProviderId.from(providerId.value).isRight

    def exactScope(providerId: ProviderId, feedId: FeedId): Boolean =
      providerId == request.providerId && feedId == request.feedId

    def scopedError(
        providerId: ProviderId,
        feedId: FeedId,
        original: ProviderError
    ): ProviderError =
      if !validProviderId(providerId) || feedId == null then malformed
      else if exactScope(providerId, feedId) then original
      else invalidReference

    def optionalCapabilityScope(
        providerId: ProviderId,
        capability: TransitCapability,
        feedId: Option[FeedId],
        original: ProviderError
    ): ProviderError =
      if !validProviderId(providerId) || feedId == null || feedId.exists(
          _ == null
        ) ||
        capability == null
      then malformed
      else if providerId != request.providerId ||
        capability != TransitCapability.StaticSchedule ||
        feedId.exists(_ != request.feedId)
      then invalidReference
      else original

    error match
      case null => malformed
      case value @ ProviderError.UnsupportedCapability(
            providerId,
            capability,
            feedId
          ) =>
        optionalCapabilityScope(providerId, capability, feedId, value)
      case value @ ProviderError.CapabilityUnverified(
            providerId,
            capability,
            feedId
          ) =>
        optionalCapabilityScope(providerId, capability, feedId, value)
      case value @ ProviderError.InvalidPayload(providerId, feedId, problem) =>
        if problem == null then malformed
        else scopedError(providerId, feedId, value)
      case value @ ProviderError.Unavailable(providerId, feedId) =>
        scopedError(providerId, feedId, value)
      case value @ ProviderError.RateLimited(
            providerId,
            feedId,
            retryAfter
          ) =>
        if retryAfter == null || retryAfter.exists(_ == null) then malformed
        else scopedError(providerId, feedId, value)
      case value @ ProviderError.Timeout(providerId, feedId) =>
        scopedError(providerId, feedId, value)
      case value @ ProviderError.Unauthorized(providerId, feedId) =>
        scopedError(providerId, feedId, value)
      case value @ ProviderError.Forbidden(providerId, feedId) =>
        scopedError(providerId, feedId, value)
      case value @ ProviderError.UnsupportedFeedSemantics(providerId, feedId) =>
        scopedError(providerId, feedId, value)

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
        value.scheduleVersionId == versionId &&
        value.serviceId.namespace == datasetNamespace
      case ScheduleRecord.ShapeValue(value) =>
        value.scheduleVersionId == versionId &&
        value.id.namespace == datasetNamespace
