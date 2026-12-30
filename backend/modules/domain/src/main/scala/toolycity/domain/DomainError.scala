package toolycity.domain

trait DomainError extends Product with Serializable:
  def message: String

enum IdentifierProblem:
  case Empty
  case WhitespaceOnly
  case ContainsControlCharacter

final case class InvalidIdentifier(field: String, problem: IdentifierProblem)
    extends DomainError:
  override def message: String =
    val detail = problem match
      case IdentifierProblem.Empty          => "must not be empty"
      case IdentifierProblem.WhitespaceOnly =>
        "must not contain only whitespace"
      case IdentifierProblem.ContainsControlCharacter =>
        "must not contain control characters"
    s"$field $detail"

enum GeoPositionProblem:
  case NotFinite
  case OutOfRange

final case class InvalidGeoPosition(axis: String, problem: GeoPositionProblem)
    extends DomainError:
  override def message: String =
    val detail = problem match
      case GeoPositionProblem.NotFinite  => "must be finite"
      case GeoPositionProblem.OutOfRange => "is outside the WGS84 range"
    s"$axis $detail"

enum SpatialValueProblem:
  case NotFinite
  case Negative
  case OutOfRange

final case class InvalidSpatialValue(
    field: String,
    problem: SpatialValueProblem
) extends DomainError:
  override def message: String =
    val detail = problem match
      case SpatialValueProblem.NotFinite  => "must be finite"
      case SpatialValueProblem.Negative   => "must not be negative"
      case SpatialValueProblem.OutOfRange => "is outside its supported range"
    s"$field $detail"

final case class InvalidSchedule(reason: String) extends DomainError:
  override def message: String = reason

final case class InconsistentReference(field: String) extends DomainError:
  override def message: String =
    s"$field is inconsistent with its declared context"

enum BoundingBoxProblem:
  case MissingAxis
  case SouthAfterNorth
  case AntimeridianCrossingUnsupported

final case class InvalidBoundingBox(problem: BoundingBoxProblem)
    extends DomainError:
  override def message: String =
    problem match
      case BoundingBoxProblem.MissingAxis =>
        "bounding box axes must be present"
      case BoundingBoxProblem.SouthAfterNorth =>
        "bounding box south must not exceed north"
      case BoundingBoxProblem.AntimeridianCrossingUnsupported =>
        "bounding boxes crossing the antimeridian are unsupported"

enum ServiceTimeProblem:
  case InvalidFormat
  case NegativeOffset
  case Overflow

final case class InvalidServiceTime(problem: ServiceTimeProblem)
    extends DomainError:
  override def message: String =
    problem match
      case ServiceTimeProblem.InvalidFormat =>
        "service time must use H:MM:SS or HH:MM:SS"
      case ServiceTimeProblem.NegativeOffset =>
        "service time offset must not be negative"
      case ServiceTimeProblem.Overflow =>
        "service time offset exceeds the supported range"

enum ServiceDayProblem:
  case InvalidDate
  case InvalidZone
  case OutOfRange

final case class InvalidServiceDay(problem: ServiceDayProblem)
    extends DomainError:
  override def message: String =
    problem match
      case ServiceDayProblem.InvalidDate => "service date is invalid"
      case ServiceDayProblem.InvalidZone => "service time zone must be present"
      case ServiceDayProblem.OutOfRange  =>
        "service date and offset exceed the supported instant range"

enum LocalWallClockProblem:
  case NonexistentLocalTime
  case OffsetNotValidForZone

final case class InvalidLocalWallClockTime(problem: LocalWallClockProblem)
    extends DomainError:
  override def message: String =
    problem match
      case LocalWallClockProblem.NonexistentLocalTime =>
        "local timestamp does not exist in the source time zone"
      case LocalWallClockProblem.OffsetNotValidForZone =>
        "the supplied offset is not valid for the source time zone at this local timestamp"

final case class InvalidObservation(reason: String) extends DomainError:
  override def message: String = reason

enum TripLifecycleProblem:
  case InconsistentTripIdentity
  case InvalidTimeline
  case NotActualEvidence
  case ConflictingEvidence
  case EvidenceTooFarInFuture
  case TerminalOutcomeAlreadyChosen
  case LateEvidenceAfterCutoff
  case FinalizationNotDue
  case PurgeNotDue
  case InvalidPolicy

final case class InvalidTripLifecycle(problem: TripLifecycleProblem)
    extends DomainError:
  override def message: String =
    problem match
      case TripLifecycleProblem.InconsistentTripIdentity =>
        "trip lifecycle evidence does not match the tracked trip instance"
      case TripLifecycleProblem.InvalidTimeline =>
        "trip lifecycle timestamps are inconsistent"
      case TripLifecycleProblem.NotActualEvidence =>
        "trip lifecycle progression requires accepted actual position evidence"
      case TripLifecycleProblem.ConflictingEvidence =>
        "trip lifecycle evidence conflicts with accepted evidence"
      case TripLifecycleProblem.EvidenceTooFarInFuture =>
        "trip lifecycle evidence exceeds the allowed future clock skew"
      case TripLifecycleProblem.TerminalOutcomeAlreadyChosen =>
        "trip lifecycle already has a different terminal outcome"
      case TripLifecycleProblem.LateEvidenceAfterCutoff =>
        "trip lifecycle evidence arrived at or after its terminal cutoff"
      case TripLifecycleProblem.FinalizationNotDue =>
        "trip lifecycle terminal grace has not elapsed"
      case TripLifecycleProblem.PurgeNotDue =>
        "trip lifecycle detail retention grace has not elapsed"
      case TripLifecycleProblem.InvalidPolicy =>
        "trip lifecycle policy is invalid"

final case class InvalidFreshnessPolicy(reason: String) extends DomainError:
  override def message: String = reason

final case class InvalidServiceAlert(reason: String) extends DomainError:
  override def message: String = reason

final case class InvalidProviderMetadata(reason: String) extends DomainError:
  override def message: String = reason

enum RequestAdmissionProblem:
  case InvalidScope
  case UnknownCapability
  case UnsupportedCapability
  case CapabilityUnverified
  case OutOfDeclaredCoverage
  case CertificationRequired
  case CertificationRejected
  case ProviderUnavailable

final case class RequestNotAdmitted(problem: RequestAdmissionProblem)
    extends DomainError:
  override def message: String =
    problem match
      case RequestAdmissionProblem.InvalidScope =>
        "feed request scope is not declared"
      case RequestAdmissionProblem.UnknownCapability =>
        "feed capability is not declared"
      case RequestAdmissionProblem.UnsupportedCapability =>
        "feed capability is declared unsupported"
      case RequestAdmissionProblem.CapabilityUnverified =>
        "feed capability has not been verified"
      case RequestAdmissionProblem.OutOfDeclaredCoverage =>
        "feed request is outside declared coverage"
      case RequestAdmissionProblem.CertificationRequired =>
        "provider certification is required for production admission"
      case RequestAdmissionProblem.CertificationRejected =>
        "provider certification has been rejected"
      case RequestAdmissionProblem.ProviderUnavailable =>
        "provider is currently unavailable"

final case class InvalidCatalog(field: String) extends DomainError:
  override def message: String = s"$field must be present and non-null"

final case class InvalidFeedSnapshot(reason: String) extends DomainError:
  override def message: String = reason

private[domain] object IdentifierValidation:
  def isNull(value: Any): Boolean = value.asInstanceOf[AnyRef] eq null

  def validate(value: String, field: String): Either[DomainError, String] =
    if value == null || value.isEmpty then
      Left(InvalidIdentifier(field, IdentifierProblem.Empty))
    else
      val codePoints = value.codePoints().toArray
      if codePoints.forall(point =>
          Character.isWhitespace(point) || Character.isSpaceChar(point)
        )
      then Left(InvalidIdentifier(field, IdentifierProblem.WhitespaceOnly))
      else if codePoints.exists(Character.isISOControl(_)) then
        Left(
          InvalidIdentifier(field, IdentifierProblem.ContainsControlCharacter)
        )
      else Right(value)
