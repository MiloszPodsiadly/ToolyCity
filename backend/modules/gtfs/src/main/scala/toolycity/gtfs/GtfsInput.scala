package toolycity.gtfs

import cats.effect.Resource
import fs2.Stream
import toolycity.domain.ScheduleSourceProvenance
import toolycity.provider.*

enum GtfsInputError:
  case MissingAuthorization
  case MissingSource

/** A caller-owned immutable ZIP source. Each `open` must replay the same bytes;
  * the parser verifies that invariant when it performs multiple passes.
  */
trait ReplayableZipInput[F[_]]:
  def open: Resource[F, Stream[F, Byte]]

object ReplayableZipInput:
  def from[F[_]](
      openSource: () => Resource[F, Stream[F, Byte]]
  ): Either[GtfsInputError, ReplayableZipInput[F]] =
    if openSource == null then Left(GtfsInputError.MissingSource)
    else
      Right(new ReplayableZipInput[F]:
        def open: Resource[F, Stream[F, Byte]] = openSource())

final class GtfsScheduleInput[F[_]] private (
    val request: ScheduleRequest,
    val source: ReplayableZipInput[F],
    val sourceProvenance: Option[ScheduleSourceProvenance]
)

object GtfsScheduleInput:
  def from[F[_]](
      request: ScheduleRequest,
      source: ReplayableZipInput[F],
      sourceProvenance: Option[ScheduleSourceProvenance] = None
  ): Either[GtfsInputError, GtfsScheduleInput[F]] =
    if request == null then Left(GtfsInputError.MissingAuthorization)
    else if source == null then Left(GtfsInputError.MissingSource)
    else if sourceProvenance == null || sourceProvenance.exists(_ == null) then
      Left(GtfsInputError.MissingSource)
    else Right(new GtfsScheduleInput(request, source, sourceProvenance))

final class GtfsRealtimeInput[F[_]] private (
    val request: RealtimeRequest,
    val bytes: Resource[F, Stream[F, Byte]]
):
  def scope = request.scope
  def receivedAt = request.receivedAt

object GtfsRealtimeInput:
  def from[F[_]](
      request: RealtimeRequest,
      bytes: Resource[F, Stream[F, Byte]]
  ): Either[GtfsInputError, GtfsRealtimeInput[F]] =
    if request == null then Left(GtfsInputError.MissingAuthorization)
    else if bytes == null then Left(GtfsInputError.MissingSource)
    else Right(new GtfsRealtimeInput(request, bytes))

enum GtfsFailureCategory:
  case Malformed
  case UnsupportedEncoding
  case InvalidReference
  case UnsupportedSemantics
  case LimitExceeded
  case DeadlineExceeded

final case class GtfsDiagnostic(
    file: Option[String],
    record: Option[Long],
    field: Option[String],
    category: GtfsFailureCategory
)

object GtfsDiagnostic:
  val MaxFileNameLength = 64
  val MaxFieldNameLength = 64

  def from(
      file: Option[String],
      record: Option[Long],
      field: Option[String],
      category: GtfsFailureCategory
  ): Either[GtfsInputError, GtfsDiagnostic] =
    val safeName = (value: String, maximum: Int) =>
      value != null && value.length <= maximum &&
        value.forall(character =>
          character.isLetterOrDigit || character == '_' || character == '.' ||
            character == '-'
        )
    if file == null || record == null || field == null || category == null ||
      file.exists(value => !safeName(value, MaxFileNameLength)) ||
      record.exists(value => value <= 0) ||
      field.exists(value => !safeName(value, MaxFieldNameLength))
    then Left(GtfsInputError.MissingSource)
    else Right(GtfsDiagnostic(file, record, field, category))

final case class GtfsParseFailure(diagnostic: GtfsDiagnostic):
  def toProviderError(
      providerId: toolycity.domain.ProviderId,
      feedId: toolycity.domain.FeedId
  ): ProviderError =
    diagnostic.category match
      case GtfsFailureCategory.UnsupportedSemantics =>
        ProviderError.UnsupportedFeedSemantics(providerId, feedId)
      case GtfsFailureCategory.UnsupportedEncoding =>
        ProviderError.InvalidPayload(
          providerId,
          feedId,
          PayloadProblem.UnsupportedEncoding
        )
      case GtfsFailureCategory.InvalidReference =>
        ProviderError.InvalidPayload(
          providerId,
          feedId,
          PayloadProblem.InvalidReference
        )
      case GtfsFailureCategory.DeadlineExceeded =>
        ProviderError.Timeout(providerId, feedId)
      case GtfsFailureCategory.Malformed | GtfsFailureCategory.LimitExceeded =>
        ProviderError.InvalidPayload(
          providerId,
          feedId,
          PayloadProblem.Malformed
        )
