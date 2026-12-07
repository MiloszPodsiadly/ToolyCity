package toolycity.domain

sealed trait SourceNamespace:
  def providerId: ProviderId
  def value: String
  private[domain] def authorityKind: String

  final override def equals(other: Any): Boolean =
    other match
      case that: SourceNamespace =>
        authorityKind == that.authorityKind && providerId == that.providerId && value == that.value
      case _ => false

  final override def hashCode(): Int =
    (authorityKind, providerId, value).hashCode()

final class DatasetId private (val providerId: ProviderId, val value: String)
    extends SourceNamespace:
  override private[domain] val authorityKind: String = "dataset"

object DatasetId:
  def from(
      providerId: ProviderId,
      value: String
  ): Either[DomainError, DatasetId] =
    if IdentifierValidation.isNull(providerId) then
      Left(InvalidIdentifier("dataset provider id", IdentifierProblem.Empty))
    else
      IdentifierValidation
        .validate(value, "dataset id")
        .map(new DatasetId(providerId, _))

final class IdentityAuthorityId private (
    val providerId: ProviderId,
    val value: String
) extends SourceNamespace:
  override private[domain] val authorityKind: String = "identity authority"

object IdentityAuthorityId:
  def from(
      providerId: ProviderId,
      value: String
  ): Either[DomainError, IdentityAuthorityId] =
    if IdentifierValidation.isNull(providerId) then
      Left(
        InvalidIdentifier(
          "identity authority provider id",
          IdentifierProblem.Empty
        )
      )
    else
      IdentifierValidation
        .validate(value, "identity authority id")
        .map(new IdentityAuthorityId(providerId, _))

object SourceNamespace:
  def forDataset(datasetId: DatasetId): SourceNamespace = datasetId

  def forIdentityAuthority(authorityId: IdentityAuthorityId): SourceNamespace =
    authorityId
