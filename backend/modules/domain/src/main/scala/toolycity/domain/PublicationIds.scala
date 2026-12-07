package toolycity.domain

final class FeedId private (val providerId: ProviderId, val value: String):
  override def equals(other: Any): Boolean =
    other match
      case that: FeedId => providerId == that.providerId && value == that.value
      case _            => false

  override def hashCode(): Int = (providerId, value).hashCode()

object FeedId:
  def from(providerId: ProviderId, value: String): Either[DomainError, FeedId] =
    if IdentifierValidation.isNull(providerId) then
      Left(InvalidIdentifier("feed provider id", IdentifierProblem.Empty))
    else
      IdentifierValidation
        .validate(value, "feed id")
        .map(new FeedId(providerId, _))

final class ScheduleVersionId private (
    val datasetId: DatasetId,
    val value: String
):
  override def equals(other: Any): Boolean =
    other match
      case that: ScheduleVersionId =>
        datasetId == that.datasetId && value == that.value
      case _ => false

  override def hashCode(): Int = (datasetId, value).hashCode()

object ScheduleVersionId:
  def from(
      datasetId: DatasetId,
      value: String
  ): Either[DomainError, ScheduleVersionId] =
    if datasetId == null then
      Left(
        InvalidIdentifier(
          "schedule version dataset id",
          IdentifierProblem.Empty
        )
      )
    else
      IdentifierValidation
        .validate(value, "schedule version id")
        .map(new ScheduleVersionId(datasetId, _))
