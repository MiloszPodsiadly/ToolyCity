package toolycity.domain

import java.time.Instant

final class LocalizedText private (
    val language: Option[String],
    val value: String
)

object LocalizedText:
  def from(
      language: Option[String],
      value: String
  ): Either[DomainError, LocalizedText] =
    if language == null || value == null then
      Left(InvalidServiceAlert("alert text fields must be present"))
    else if language.exists(_ == null) then
      Left(InvalidServiceAlert("alert language must not be null"))
    else if value.trim.isEmpty then
      Left(InvalidServiceAlert("alert text must not be blank"))
    else Right(new LocalizedText(language, value))

final class AlertActivePeriod private (
    val start: Option[Instant],
    val end: Option[Instant]
)

object AlertActivePeriod:
  def from(
      start: Option[Instant],
      end: Option[Instant]
  ): Either[DomainError, AlertActivePeriod] =
    if start == null || end == null then
      Left(InvalidServiceAlert("alert active period fields must be present"))
    else if start.exists(IdentifierValidation.isNull) || end.exists(
        IdentifierValidation.isNull
      )
    then
      Left(InvalidServiceAlert("alert active period values must not be null"))
    else if start.exists(startAt => end.exists(_.isBefore(startAt))) then
      Left(
        InvalidServiceAlert("alert active period start must not be after end")
      )
    else Right(new AlertActivePeriod(start, end))

enum AlertCause:
  case NoService
  case ReducedService
  case SignificantDelays
  case Detour
  case AdditionalService
  case ModifiedService
  case Other(sourceCode: String)
  case Unknown

object AlertCause:
  private[domain] def containsNullValue(value: AlertCause): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

enum AlertEffect:
  case NoService
  case ReducedService
  case SignificantDelays
  case Detour
  case AdditionalService
  case ModifiedService
  case StopMoved
  case Other(sourceCode: String)
  case Unknown

object AlertEffect:
  private[domain] def containsNullValue(value: AlertEffect): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

enum AlertTarget:
  case Network(value: NetworkId)
  case Agency(value: AgencyId)
  case Route(value: RouteId)
  case Trip(value: TripReference)
  case Stop(value: StopId)

final class AlertSelector private (val targets: Vector[AlertTarget])

object AlertSelector:
  def from(targets: Vector[AlertTarget]): Either[DomainError, AlertSelector] =
    if targets == null || targets.isEmpty then
      Left(
        InvalidServiceAlert(
          "an alert selector must include at least one target"
        )
      )
    else if targets.exists(IdentifierValidation.isNull) then
      Left(InvalidServiceAlert("alert selector targets must not be null"))
    else if targets.exists(targetValueIsNull) then
      Left(InvalidServiceAlert("alert selector target values must not be null"))
    else Right(new AlertSelector(targets))

  private def targetValueIsNull(target: AlertTarget): Boolean =
    target match
      case AlertTarget.Network(value) => IdentifierValidation.isNull(value)
      case AlertTarget.Agency(value)  => IdentifierValidation.isNull(value)
      case AlertTarget.Route(value)   => IdentifierValidation.isNull(value)
      case AlertTarget.Trip(value)    => value == null
      case AlertTarget.Stop(value)    => IdentifierValidation.isNull(value)

final class ServiceAlert private (
    val metadata: ObservationMetadata,
    val id: Option[AlertId],
    val activePeriods: Vector[AlertActivePeriod],
    /** Combined text retained for callers that predate role-aware alert text.
      */
    val text: Vector[LocalizedText],
    val headerText: Vector[LocalizedText],
    val descriptionText: Vector[LocalizedText],
    val cause: Option[AlertCause],
    val effect: Option[AlertEffect],
    val selectors: Option[Vector[AlertSelector]]
) extends RealtimeCandidate:
  def source: RealtimeSourceContext = metadata.source

object ServiceAlert:
  def from(
      metadata: ObservationMetadata,
      id: Option[AlertId],
      activePeriods: Vector[AlertActivePeriod],
      text: Vector[LocalizedText],
      cause: Option[AlertCause],
      effect: Option[AlertEffect],
      selectors: Option[Vector[AlertSelector]],
      headerText: Vector[LocalizedText] = Vector.empty,
      descriptionText: Vector[LocalizedText] = Vector.empty
  ): Either[DomainError, ServiceAlert] =
    val optionalFields = Vector(id, cause, effect, selectors)
    if metadata == null || activePeriods == null || text == null ||
      headerText == null || descriptionText == null || optionalFields.exists(
        _ == null
      )
    then Left(InvalidServiceAlert("service alert fields must be present"))
    else if optionalFields.exists(_.exists(IdentifierValidation.isNull)) ||
      activePeriods.exists(IdentifierValidation.isNull) ||
      (text ++ headerText ++ descriptionText).exists(
        IdentifierValidation.isNull
      )
    then Left(InvalidServiceAlert("service alert values must not be null"))
    else if cause.exists(AlertCause.containsNullValue) || effect.exists(
        AlertEffect.containsNullValue
      )
    then Left(InvalidServiceAlert("alert source codes must not be null"))
    else if selectors.exists(_.exists(IdentifierValidation.isNull)) then
      Left(InvalidServiceAlert("alert selectors must not contain null values"))
    else if selectors.exists(_.isEmpty) then
      Left(
        InvalidServiceAlert("an explicit alert selector list must not be empty")
      )
    else if id.exists(_.namespace.providerId != metadata.source.providerId) then
      Left(InconsistentReference("service alert source identity"))
    else if selectors.toVector.flatten
        .flatMap(_.targets)
        .exists(targetProviderMismatch(_, metadata.source.providerId))
    then Left(InconsistentReference("service alert selector source identity"))
    else
      Right(
        new ServiceAlert(
          metadata,
          id,
          activePeriods,
          text,
          headerText,
          descriptionText,
          cause,
          effect,
          selectors
        )
      )

  private def targetProviderMismatch(
      target: AlertTarget,
      providerId: ProviderId
  ): Boolean =
    target match
      case AlertTarget.Network(_)    => false
      case AlertTarget.Agency(value) => value.namespace.providerId != providerId
      case AlertTarget.Route(value)  => value.namespace.providerId != providerId
      case AlertTarget.Trip(value)   =>
        value.source.namespace.providerId != providerId
      case AlertTarget.Stop(value) => value.namespace.providerId != providerId
