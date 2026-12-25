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
                  if trip.frequencyWindows
                    .exists(window => window.containsOccurrence(startTime)) =>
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

  /** Rebuilds the structural identity carried by a serialized realtime
    * reference. Callers must still authorize the resulting key against the
    * currently admitted schedule before using it for persistence.
    */
  def fromEvidence(
      trip: VersionedTripReference,
      serviceDate: ServiceDate,
      occurrence: TripOccurrence
  ): Either[DomainError, TripInstanceKey] =
    if trip == null || serviceDate == null || occurrence == null then
      Left(InvalidSchedule("trip instance evidence fields must be present"))
    else if occurrence match
        case TripOccurrence.Frequency(startTime) => startTime == null
        case TripOccurrence.Scheduled            => false
    then Left(InvalidSchedule("trip instance occurrence is invalid"))
    else Right(new TripInstanceKey(trip, serviceDate, occurrence))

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
  case New
  case Added
  case Replacement
  case Duplicated
  case Canceled
  case Deleted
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
    val relationship: SourceTripRelationship,
    val newOccurrenceTripId: Option[TripId],
    val newOccurrenceServiceDate: Option[ServiceDate],
    val newOccurrenceStartTime: Option[ServiceTime]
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
      relationship: SourceTripRelationship,
      newOccurrenceTripId: Option[TripId] = None,
      newOccurrenceServiceDate: Option[ServiceDate] = None,
      newOccurrenceStartTime: Option[ServiceTime] = None
  ): Either[DomainError, SourceTripReference] =
    val optionalValues = Vector(
      tripId,
      routeId,
      routeLabel,
      serviceDate,
      startTime,
      directionId,
      blockOrBrigade,
      newOccurrenceTripId,
      newOccurrenceServiceDate,
      newOccurrenceStartTime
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
        directionId.toVector.map(_.namespace) ++
        newOccurrenceTripId.toVector.map(_.namespace)
      if namespaces.exists(_ != namespace) then
        Left(InconsistentReference("source trip hints"))
      else if relationship == SourceTripRelationship.Duplicated &&
        newOccurrenceTripId.exists(id => tripId.contains(id))
      then Left(InconsistentReference("duplicated trip identity"))
      else if relationship != SourceTripRelationship.Duplicated &&
        (newOccurrenceTripId.nonEmpty || newOccurrenceServiceDate.nonEmpty ||
          newOccurrenceStartTime.nonEmpty)
      then
        Left(
          InvalidSchedule(
            "new occurrence details are only valid for duplicated trips"
          )
        )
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
            relationship,
            newOccurrenceTripId,
            newOccurrenceServiceDate,
            newOccurrenceStartTime
          )
        )

enum TripResolutionReason:
  case MissingServiceDate
  case MissingScheduleEvidence
  case InsufficientIdentity
  case MultipleMatchingTrips
  case MultipleMatchingVersions
  case ConflictingHints
  case RelationshipRequiresResolution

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

  /** Rebuilds a resolved reference from serialized identity evidence. This
    * validates internal identity consistency, but does not prove that the
    * schedule version or trip is currently authorized; consumers must reload
    * and check that evidence against the active catalog.
    */
  def resolvedFromEvidence(
      source: SourceTripReference,
      key: TripInstanceKey
  ): Either[DomainError, TripReference] =
    if source == null || key == null then
      Left(InvalidSchedule("resolved trip reference evidence must be present"))
    else if source.tripId != Some(key.trip.tripId) ||
      source.serviceDate != Some(key.serviceDate) ||
      source.namespace != key.trip.tripId.namespace ||
      (source.relationship match
        case SourceTripRelationship.Scheduled |
            SourceTripRelationship.Unscheduled |
            SourceTripRelationship.Canceled | SourceTripRelationship.Deleted =>
          false
        case SourceTripRelationship.New | SourceTripRelationship.Added |
            SourceTripRelationship.Replacement |
            SourceTripRelationship.Duplicated |
            SourceTripRelationship.Unknown(_) =>
          true) ||
      (key.occurrence match
        case TripOccurrence.Frequency(startTime) =>
          source.startTime != Some(startTime)
        case TripOccurrence.Scheduled => false)
    then Left(InconsistentReference("resolved trip reference evidence"))
    else Right(new TripReference(source, TripReferenceStatus.Resolved(key)))

  def resolved(
      source: SourceTripReference,
      trip: Trip,
      scheduleVersion: Option[ScheduleVersion],
      serviceCalendar: Option[ServiceCalendar]
  ): Either[DomainError, TripReference] =
    if source == null || trip == null || scheduleVersion == null ||
      serviceCalendar == null || scheduleVersion.exists(_ == null) ||
      serviceCalendar.exists(_ == null)
    then Left(InvalidSchedule("resolved trip reference fields must be present"))
    else if source.namespace != trip.id.namespace ||
      source.tripId.exists(_.namespace != source.namespace) ||
      source.routeId.exists(_.namespace != source.namespace) ||
      source.directionId.exists(_.namespace != source.namespace)
    then Left(InconsistentReference("resolved source trip scope"))
    else
      val unresolved = (reason: TripResolutionReason) =>
        Right(new TripReference(source, TripReferenceStatus.Unresolved(reason)))
      if source.tripId.isEmpty then
        unresolved(TripResolutionReason.InsufficientIdentity)
      else if !source.tripId.contains(trip.id) ||
        source.routeId.exists(_ != trip.routeId) ||
        source.directionId.exists(id => !trip.directionId.contains(id))
      then unresolved(TripResolutionReason.ConflictingHints)
      else
        source.serviceDate match
          case None       => unresolved(TripResolutionReason.MissingServiceDate)
          case Some(date) =>
            (scheduleVersion, serviceCalendar) match
              case (Some(version), Some(calendar)) =>
                if version.id != trip.scheduleVersionId ||
                  calendar.scheduleVersionId != version.id ||
                  calendar.serviceId != trip.serviceId ||
                  version.timeZone.exists(zone =>
                    trip.scheduleTimezone.exists(_ != zone)
                  )
                then unresolved(TripResolutionReason.ConflictingHints)
                else if version.effectivePeriod.exists(period =>
                    date.value.isBefore(period.start) ||
                      date.value.isAfter(period.end)
                  ) || !calendar.runsOn(date)
                then unresolved(TripResolutionReason.ConflictingHints)
                else
                  val matchedWindow = source.startTime.flatMap { startTime =>
                    trip.frequencyWindows.find(_.containsOccurrence(startTime))
                  }
                  val relationshipCanResolve = source.relationship match
                    case SourceTripRelationship.Scheduled =>
                      trip.frequencyWindows.isEmpty || matchedWindow.exists(
                        _.semantics == FrequencySemantics.ExactHeadwaySchedule
                      )
                    case SourceTripRelationship.Unscheduled =>
                      matchedWindow.exists(
                        _.semantics == FrequencySemantics.HeadwayBased
                      )
                    case SourceTripRelationship.Canceled |
                        SourceTripRelationship.Deleted =>
                      true
                    case SourceTripRelationship.New |
                        SourceTripRelationship.Added |
                        SourceTripRelationship.Replacement |
                        SourceTripRelationship.Duplicated |
                        SourceTripRelationship.Unknown(_) =>
                      false
                  if !relationshipCanResolve then
                    unresolved(
                      TripResolutionReason.RelationshipRequiresResolution
                    )
                  else
                    TripInstanceKey.from(trip, date, source.startTime) match
                      case Left(_) =>
                        unresolved(TripResolutionReason.ConflictingHints)
                      case Right(key) =>
                        Right(
                          new TripReference(
                            source,
                            TripReferenceStatus.Resolved(key)
                          )
                        )
              case _ => unresolved(TripResolutionReason.MissingScheduleEvidence)
