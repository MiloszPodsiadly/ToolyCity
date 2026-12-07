package toolycity.domain

final class VersionedTripReference private (
    val scheduleVersionId: ScheduleVersionId,
    val tripId: TripId
):
  def datasetId: DatasetId = scheduleVersionId.datasetId

  override def equals(other: Any): Boolean =
    other match
      case that: VersionedTripReference =>
        scheduleVersionId == that.scheduleVersionId && tripId == that.tripId
      case _ => false

  override def hashCode(): Int = (scheduleVersionId, tripId).hashCode()

object VersionedTripReference:
  def from(
      scheduleVersionId: ScheduleVersionId,
      tripId: TripId
  ): Either[DomainError, VersionedTripReference] =
    if scheduleVersionId == null || IdentifierValidation.isNull(tripId) then
      Left(InvalidSchedule("versioned trip reference fields must be present"))
    else if tripId.namespace != SourceNamespace.forDataset(
        scheduleVersionId.datasetId
      )
    then Left(InconsistentReference("versioned trip"))
    else Right(new VersionedTripReference(scheduleVersionId, tripId))

enum TripOccurrence:
  case Scheduled
  case Frequency(startTime: ServiceTime)

final class TripInstanceKey private (
    val trip: VersionedTripReference,
    val serviceDate: ServiceDate,
    val occurrence: TripOccurrence
):
  override def equals(other: Any): Boolean =
    other match
      case that: TripInstanceKey =>
        trip == that.trip && serviceDate == that.serviceDate && occurrence == that.occurrence
      case _ => false

  override def hashCode(): Int = (trip, serviceDate, occurrence).hashCode()

object TripInstanceKey:
  def from(
      trip: Trip,
      serviceDate: ServiceDate,
      reportedStartTime: Option[ServiceTime]
  ): Either[DomainError, TripInstanceKey] =
    if trip == null || serviceDate == null || reportedStartTime == null then
      Left(InvalidSchedule("trip instance fields must be present"))
    else if reportedStartTime.exists(IdentifierValidation.isNull) then
      Left(InvalidSchedule("trip occurrence start must not be null"))
    else
      VersionedTripReference.from(trip.scheduleVersionId, trip.id).flatMap {
        reference =>
          if trip.frequencyWindows.nonEmpty then
            reportedStartTime match
              case Some(startTime)
                  if trip.frequencyWindows.exists(window =>
                    startTime >= window.start && startTime < window.end
                  ) =>
                Right(
                  new TripInstanceKey(
                    reference,
                    serviceDate,
                    TripOccurrence.Frequency(startTime)
                  )
                )
              case Some(_) =>
                Left(
                  InvalidSchedule(
                    "frequency occurrence start must fall within a declared window"
                  )
                )
              case None =>
                Left(
                  InvalidSchedule(
                    "frequency trip occurrence requires an explicit start time"
                  )
                )
          else
            val scheduledStart =
              trip.stopTimes.head.departure.orElse(trip.stopTimes.head.arrival)
            reportedStartTime match
              case None =>
                Right(
                  new TripInstanceKey(
                    reference,
                    serviceDate,
                    TripOccurrence.Scheduled
                  )
                )
              case Some(startTime) if scheduledStart.contains(startTime) =>
                Right(
                  new TripInstanceKey(
                    reference,
                    serviceDate,
                    TripOccurrence.Scheduled
                  )
                )
              case Some(_) if scheduledStart.isEmpty =>
                Left(
                  InvalidSchedule(
                    "reported start time cannot be matched to the scheduled trip"
                  )
                )
              case Some(_) =>
                Left(
                  InvalidSchedule(
                    "reported start time conflicts with the scheduled trip"
                  )
                )
      }

final class SourceReferenceValue private (val value: String):
  override def equals(other: Any): Boolean =
    other match
      case that: SourceReferenceValue => value == that.value
      case _                          => false

  override def hashCode(): Int = value.hashCode()

object SourceReferenceValue:
  def from(value: String): Either[DomainError, SourceReferenceValue] =
    IdentifierValidation
      .validate(value, "source reference")
      .map(new SourceReferenceValue(_))

enum SourceTripRelationship:
  case Scheduled
  case Unscheduled
  case Added
  case Replacement
  case Duplicated
  case Canceled
  case Unknown(sourceCode: Option[String])

object SourceTripRelationship:
  private[domain] def containsNullValue(
      value: SourceTripRelationship
  ): Boolean =
    value match
      case Unknown(sourceCode) =>
        sourceCode == null || sourceCode.exists(_ == null)
      case _ => false

final class SourceTripReference private (
    val namespace: SourceNamespace,
    val tripId: Option[TripId],
    val routeId: Option[RouteId],
    val routeLabel: Option[SourceReferenceValue],
    val serviceDate: Option[ServiceDate],
    val startTime: Option[ServiceTime],
    val directionId: Option[DirectionId],
    val blockOrBrigade: Option[SourceReferenceValue],
    val relationship: SourceTripRelationship
)

object SourceTripReference:
  def from(
      namespace: SourceNamespace,
      tripId: Option[TripId],
      routeId: Option[RouteId],
      routeLabel: Option[SourceReferenceValue],
      serviceDate: Option[ServiceDate],
      startTime: Option[ServiceTime],
      directionId: Option[DirectionId],
      blockOrBrigade: Option[SourceReferenceValue],
      relationship: SourceTripRelationship
  ): Either[DomainError, SourceTripReference] =
    val optionalValues = Vector(
      tripId,
      routeId,
      routeLabel,
      serviceDate,
      startTime,
      directionId,
      blockOrBrigade
    )
    if IdentifierValidation.isNull(namespace) || optionalValues.exists(
        _ == null
      ) || relationship == null
    then Left(InvalidSchedule("source trip reference fields must be present"))
    else if SourceTripRelationship.containsNullValue(relationship) then
      Left(InvalidSchedule("source trip relationship value must not be null"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) then
      Left(InvalidSchedule("source trip reference values must not be null"))
    else if !optionalValues.exists(_.nonEmpty) then
      Left(
        InvalidSchedule("source trip reference must include at least one hint")
      )
    else
      val namespaces = tripId.toVector.map(_.namespace) ++
        routeId.toVector.map(_.namespace) ++
        directionId.toVector.map(_.namespace)
      if namespaces.exists(_ != namespace) then
        Left(InconsistentReference("source trip hints"))
      else
        Right(
          new SourceTripReference(
            namespace,
            tripId,
            routeId,
            routeLabel,
            serviceDate,
            startTime,
            directionId,
            blockOrBrigade,
            relationship
          )
        )

enum TripResolutionReason:
  case MissingServiceDate
  case InsufficientIdentity
  case MultipleMatchingTrips
  case ConflictingHints

enum TripReferenceStatus:
  case Unresolved(reason: TripResolutionReason)
  case Ambiguous(reason: TripResolutionReason, candidatesAtLeast: Int)
  case Resolved(key: TripInstanceKey)

final class TripReference private (
    val source: SourceTripReference,
    val status: TripReferenceStatus
)

object TripReference:
  def unresolved(
      source: SourceTripReference,
      reason: TripResolutionReason
  ): Either[DomainError, TripReference] =
    if source == null || reason == null then
      Left(InvalidSchedule("unresolved trip reference fields must be present"))
    else
      Right(new TripReference(source, TripReferenceStatus.Unresolved(reason)))

  def ambiguous(
      source: SourceTripReference,
      reason: TripResolutionReason,
      candidatesAtLeast: Int
  ): Either[DomainError, TripReference] =
    if source == null || reason == null || candidatesAtLeast < 2 then
      Left(
        InvalidSchedule(
          "ambiguous trip references require at least two candidates"
        )
      )
    else
      Right(
        new TripReference(
          source,
          TripReferenceStatus.Ambiguous(reason, candidatesAtLeast)
        )
      )

  def resolved(
      source: SourceTripReference,
      trip: Trip
  ): Either[DomainError, TripReference] =
    if source == null || trip == null then
      Left(InvalidSchedule("resolved trip reference fields must be present"))
    else if source.relationship == SourceTripRelationship.Unscheduled then
      Left(InconsistentReference("unscheduled source trip"))
    else if source.namespace != trip.id.namespace || source.tripId.exists(
        _ != trip.id
      ) ||
      source.routeId.exists(_ != trip.routeId) || source.directionId.exists(
        id => !trip.directionId.contains(id)
      )
    then Left(InconsistentReference("resolved source trip hints"))
    else
      source.serviceDate match
        case None =>
          Left(
            InvalidSchedule("a resolved trip requires an explicit service date")
          )
        case Some(date) =>
          TripInstanceKey.from(trip, date, source.startTime).map { key =>
            new TripReference(source, TripReferenceStatus.Resolved(key))
          }
