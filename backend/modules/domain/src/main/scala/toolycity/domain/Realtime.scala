package toolycity.domain

import java.time.{Instant, ZoneId}

/** Structural realtime data; a capability-specific FeedSnapshot admits it. */
trait RealtimeCandidate:
  def metadata: ObservationMetadata

enum Evidence[+A]:
  case Observed(value: A)
  case Scheduled(value: A)
  case Estimated(value: A)
  case Unavailable
  case Unknown

enum ScheduledEventKind:
  case Arrival
  case Departure

final class ScheduledStopOccurrence private (
    val tripInstance: TripInstanceKey,
    val stopSequence: StopSequence,
    val stopId: StopId,
    val eventKind: ScheduledEventKind,
    val scheduleTimezone: ZoneId,
    val scheduledAt: Instant,
    private val stopIdIsUnique: Boolean
):
  def stopIdIsUniqueEvidence: Boolean = stopIdIsUnique

  private[domain] def matchesSourceStop(stop: SourceStopReference): Boolean =
    stop.sequence match
      case Some(sequence) =>
        sequence == stopSequence && stop.stopId.forall(_ == stopId)
      case None => stop.stopId.contains(stopId) && stopIdIsUnique

  private[domain] def matchesDeparture(
      sourceStopId: StopId,
      sourceSequence: Option[StopSequence]
  ): Boolean =
    sourceSequence match
      case Some(sequence) =>
        sequence == stopSequence && sourceStopId == stopId
      case None => sourceStopId == stopId && stopIdIsUnique

object ScheduledStopOccurrence:
  /** Rebuilds the structural evidence transported with a realtime prediction.
    * Consumers must verify the trip, stop, timezone and scheduled instant
    * against the currently authorized schedule before persisting it.
    */
  def fromEvidence(
      tripReference: TripReference,
      tripInstance: TripInstanceKey,
      stopSequence: StopSequence,
      stopId: StopId,
      eventKind: ScheduledEventKind,
      scheduleTimezone: ZoneId,
      scheduledAt: Instant,
      stopIdIsUnique: Boolean
  ): Either[DomainError, ScheduledStopOccurrence] =
    if tripReference == null || tripInstance == null || stopSequence == null ||
      IdentifierValidation.isNull(stopId) || eventKind == null ||
      scheduleTimezone == null || scheduledAt == null
    then
      Left(
        InvalidObservation("scheduled stop occurrence evidence is incomplete")
      )
    else
      tripReference.status match
        case TripReferenceStatus.Resolved(key) if key == tripInstance =>
          if tripReference.source.tripId != Some(tripInstance.trip.tripId) ||
            tripReference.source.serviceDate != Some(tripInstance.serviceDate)
          then Left(InconsistentReference("scheduled stop occurrence evidence"))
          else
            Right(
              new ScheduledStopOccurrence(
                tripInstance,
                stopSequence,
                stopId,
                eventKind,
                scheduleTimezone,
                scheduledAt,
                stopIdIsUnique
              )
            )
        case _ =>
          Left(
            InconsistentReference("scheduled stop occurrence trip evidence")
          )

  def from(
      tripReference: TripReference,
      trip: Trip,
      sourceStop: SourceStopReference,
      eventKind: ScheduledEventKind
  ): Either[DomainError, ScheduledStopOccurrence] =
    if trip == null then
      Left(
        InvalidObservation("scheduled stop occurrence fields must be present")
      )
    else
      trip.scheduleTimezone match
        case Some(scheduleTimezone) =>
          fromWithTimezoneEvidence(
            tripReference,
            trip,
            sourceStop,
            eventKind,
            scheduleTimezone
          )
        case None =>
          Left(
            InvalidObservation(
              "scheduled stop occurrence requires an authoritative timezone"
            )
          )

  private[domain] def from(
      tripReference: TripReference,
      trip: Trip,
      sourceStop: SourceStopReference,
      eventKind: ScheduledEventKind,
      scheduleTimezone: ZoneId
  ): Either[DomainError, ScheduledStopOccurrence] =
    fromWithTimezoneEvidence(
      tripReference,
      trip,
      sourceStop,
      eventKind,
      scheduleTimezone
    )

  private[domain] def fromWithTimezoneEvidence(
      tripReference: TripReference,
      trip: Trip,
      sourceStop: SourceStopReference,
      eventKind: ScheduledEventKind,
      scheduleTimezone: ZoneId
  ): Either[DomainError, ScheduledStopOccurrence] =
    if tripReference == null || trip == null || sourceStop == null ||
      eventKind == null || scheduleTimezone == null
    then
      Left(
        InvalidObservation("scheduled stop occurrence fields must be present")
      )
    else if !trip.scheduleTimezone.contains(scheduleTimezone) then
      Left(
        InvalidObservation(
          "scheduled stop occurrence timezone does not match the schedule"
        )
      )
    else
      tripReference.status match
        case TripReferenceStatus.Resolved(key) =>
          val activeRelationship = tripReference.source.relationship match
            case SourceTripRelationship.Scheduled |
                SourceTripRelationship.Unscheduled =>
              true
            case _ => false
          if !activeRelationship ||
            key.trip.tripId != trip.id ||
            key.trip.scheduleVersionId != trip.scheduleVersionId ||
            tripReference.source.tripId != Some(trip.id) ||
            tripReference.source.serviceDate != Some(key.serviceDate)
          then Left(InconsistentReference("scheduled stop trip occurrence"))
          else
            val candidates = sourceStop.sequence match
              case Some(sequence) =>
                trip.stopTimes.filter(_.sequence == sequence)
              case None =>
                sourceStop.stopId.toVector.flatMap(stopId =>
                  trip.stopTimes.filter(_.stopId == stopId)
                )
            if candidates.size != 1 then
              Left(InvalidObservation("stop reference is missing or ambiguous"))
            else
              val stopTime = candidates.head
              if sourceStop.stopId.exists(_ != stopTime.stopId) then
                Left(
                  InvalidObservation(
                    "stop ID does not match the scheduled sequence"
                  )
                )
              else
                val eventTime = eventKind match
                  case ScheduledEventKind.Arrival   => stopTime.arrival
                  case ScheduledEventKind.Departure => stopTime.departure
                eventTime match
                  case None =>
                    Left(
                      InvalidObservation(
                        "scheduled stop event has no applicable baseline time"
                      )
                    )
                  case Some(templateTime) =>
                    scheduledServiceTime(trip, key, templateTime).flatMap {
                      scheduledTime =>
                        ServiceDay
                          .from(key.serviceDate, scheduleTimezone)
                          .flatMap(_.instantFor(scheduledTime))
                          .map { instant =>
                            new ScheduledStopOccurrence(
                              key,
                              stopTime.sequence,
                              stopTime.stopId,
                              eventKind,
                              scheduleTimezone,
                              instant,
                              trip.stopTimes
                                .count(_.stopId == stopTime.stopId) == 1
                            )
                          }
                    }
        case _ =>
          Left(
            InvalidObservation(
              "scheduled stop occurrence requires a resolved trip reference"
            )
          )

  private def scheduledServiceTime(
      trip: Trip,
      key: TripInstanceKey,
      templateTime: ServiceTime
  ): Either[DomainError, ServiceTime] =
    key.occurrence match
      case TripOccurrence.Scheduled if trip.frequencyWindows.isEmpty =>
        Right(templateTime)
      case TripOccurrence.Frequency(start) =>
        val matchingWindow = trip.frequencyWindows.find(
          _.containsOccurrence(start)
        )
        val firstDeparture = trip.stopTimes.headOption.flatMap(_.departure)
        if !matchingWindow.exists(
            _.semantics == FrequencySemantics.ExactHeadwaySchedule
          ) || firstDeparture.isEmpty
        then
          Left(
            InvalidObservation(
              "frequency stop time requires an exact schedule and first departure anchor"
            )
          )
        else
          try
            val offset = Math.subtractExact(
              templateTime.seconds,
              firstDeparture.get.seconds
            )
            val occurrenceTime = Math.addExact(start.seconds, offset)
            ServiceTime.fromSeconds(occurrenceTime)
          catch
            case _: ArithmeticException =>
              Left(
                InvalidServiceDay(ServiceDayProblem.OutOfRange)
              )
      case _ =>
        Left(
          InvalidObservation(
            "trip occurrence does not match its schedule frequency"
          )
        )

final class RealtimeSourceContext private (
    val datasetId: DatasetId,
    val namespace: SourceNamespace,
    val feedId: FeedId
):
  def providerId: ProviderId = namespace.providerId

object RealtimeSourceContext:
  def from(
      datasetId: DatasetId,
      namespace: SourceNamespace,
      feedId: FeedId
  ): Either[DomainError, RealtimeSourceContext] =
    if datasetId == null || IdentifierValidation.isNull(namespace) ||
      feedId == null
    then
      Left(InvalidObservation("realtime source context fields must be present"))
    else if datasetId.providerId != namespace.providerId ||
      feedId.providerId != namespace.providerId
    then Left(InconsistentReference("realtime feed provider"))
    else Right(new RealtimeSourceContext(datasetId, namespace, feedId))

final class FeedEntityId private (val feedId: FeedId, val value: String):
  override def equals(other: Any): Boolean =
    other match
      case that: FeedEntityId => feedId == that.feedId && value == that.value
      case _                  => false

  override def hashCode(): Int = (feedId, value).hashCode()

object FeedEntityId:
  def from(feedId: FeedId, value: String): Either[DomainError, FeedEntityId] =
    if feedId == null then
      Left(InvalidObservation("feed entity feed id must be present"))
    else
      IdentifierValidation
        .validate(value, "feed entity id")
        .map(new FeedEntityId(feedId, _))

final class SourceObservationId private (val feedId: FeedId, val value: String):
  override def equals(other: Any): Boolean =
    other match
      case that: SourceObservationId =>
        feedId == that.feedId && value == that.value
      case _ => false

  override def hashCode(): Int = (feedId, value).hashCode()

object SourceObservationId:
  def from(
      feedId: FeedId,
      value: String
  ): Either[DomainError, SourceObservationId] =
    if feedId == null then
      Left(InvalidObservation("source observation feed id must be present"))
    else
      IdentifierValidation
        .validate(value, "source observation id")
        .map(new SourceObservationId(feedId, _))

enum ObservationIdentityEvidence:
  case AuthoritativeSourceId(value: SourceObservationId)
  case NoStableId
  case Unknown

object ObservationIdentityEvidence:
  private[domain] def containsNullValue(
      value: ObservationIdentityEvidence
  ): Boolean =
    value match
      case AuthoritativeSourceId(id) => IdentifierValidation.isNull(id)
      case NoStableId | Unknown      => false

final class ObservationMetadata private (
    val source: RealtimeSourceContext,
    val identity: ObservationIdentityEvidence,
    val observedAt: Option[Instant],
    val unresolvedObservedAt: Option[UnresolvedLocalTimestamp],
    val publishedAt: Option[Instant],
    /** Receipt time for this record within its source acquisition. */
    val receivedAt: Instant
)

object ObservationMetadata:
  def from(
      source: RealtimeSourceContext,
      identity: ObservationIdentityEvidence,
      observedAt: Option[Instant],
      unresolvedObservedAt: Option[UnresolvedLocalTimestamp],
      publishedAt: Option[Instant],
      receivedAt: Instant
  ): Either[DomainError, ObservationMetadata] =
    if source == null || identity == null || observedAt == null || unresolvedObservedAt == null || publishedAt == null || receivedAt == null
    then Left(InvalidObservation("observation metadata fields must be present"))
    else if observedAt.exists(IdentifierValidation.isNull) ||
      unresolvedObservedAt.exists(IdentifierValidation.isNull) ||
      publishedAt.exists(IdentifierValidation.isNull)
    then
      Left(InvalidObservation("observation metadata values must not be null"))
    else if observedAt.nonEmpty && unresolvedObservedAt.nonEmpty then
      Left(
        InvalidObservation(
          "an observation cannot have both resolved and unresolved measurement times"
        )
      )
    else if ObservationIdentityEvidence.containsNullValue(identity) then
      Left(InvalidObservation("observation identity evidence must not be null"))
    else
      val identityFeed = identity match
        case ObservationIdentityEvidence.AuthoritativeSourceId(value) =>
          Some(value.feedId)
        case ObservationIdentityEvidence.NoStableId |
            ObservationIdentityEvidence.Unknown =>
          None
      if identityFeed.exists(_ != source.feedId) then
        Left(InconsistentReference("observation identity feed"))
      else
        Right(
          new ObservationMetadata(
            source,
            identity,
            observedAt,
            unresolvedObservedAt,
            publishedAt,
            receivedAt
          )
        )

enum VehicleType:
  case Standard
  case Articulated
  case DoubleDecker
  case Trolleybus
  case Other(sourceCode: String)
  case Unknown

final class Vehicle private (
    val id: VehicleId,
    val label: Option[SourceReferenceValue],
    val fleetNumber: Option[SourceReferenceValue],
    val vehicleType: Option[VehicleType],
    val operatorId: Option[OperatorId]
):
  override def equals(other: Any): Boolean = other match
    case that: Vehicle => id == that.id
    case _             => false
  override def hashCode(): Int = id.hashCode

object Vehicle:
  def from(
      id: VehicleId,
      label: Option[SourceReferenceValue],
      fleetNumber: Option[SourceReferenceValue],
      vehicleType: Option[VehicleType],
      operatorId: Option[OperatorId]
  ): Either[DomainError, Vehicle] =
    val optionalValues = Vector(label, fleetNumber, vehicleType, operatorId)
    if IdentifierValidation.isNull(id) || optionalValues.exists(_ == null) then
      Left(InvalidCatalog("vehicle fields"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) ||
      vehicleType.exists {
        case VehicleType.Other(sourceCode) => sourceCode == null
        case _                             => false
      }
    then Left(InvalidCatalog("vehicle values"))
    else if operatorId.exists(_.namespace.providerId != id.namespace.providerId)
    then Left(InconsistentReference("vehicle operator"))
    else Right(new Vehicle(id, label, fleetNumber, vehicleType, operatorId))

enum OccupancyStatus:
  case Empty
  case ManySeatsAvailable
  case FewSeatsAvailable
  case StandingRoomOnly
  case CrushedStandingRoomOnly
  case Full
  case NotAcceptingPassengers
  case Unknown(sourceCode: Option[String])

object OccupancyStatus:
  private[domain] def containsNullValue(value: OccupancyStatus): Boolean =
    value match
      case Unknown(sourceCode) =>
        sourceCode == null || sourceCode.exists(_ == null)
      case _ => false

enum PositionEvidence:
  case Observed
  case Scheduled
  case Estimated

enum VehicleStopStatus:
  case Incoming
  case At
  case InTransitTo
  case Unknown(sourceCode: String)

object VehicleStopStatus:
  private[domain] def containsNullValue(value: VehicleStopStatus): Boolean =
    value match
      case Unknown(sourceCode) => sourceCode == null
      case _                   => false

sealed trait VehicleObservation extends RealtimeCandidate:
  def vehicleId: Option[VehicleId]
  def tripReference: Option[TripReference]
  def stopId: Option[StopId]
  def stopSequence: Option[StopSequence]
  def stopStatus: Option[VehicleStopStatus]

final class PositionedVehicleObservation private (
    val metadata: ObservationMetadata,
    val position: GeoPosition,
    val positionEvidence: PositionEvidence,
    val vehicleId: Option[VehicleId],
    val tripReference: Option[TripReference],
    val label: Option[SourceReferenceValue],
    val fleetNumber: Option[SourceReferenceValue],
    val speed: Option[Speed],
    val bearing: Option[Bearing],
    val stopId: Option[StopId],
    val stopSequence: Option[StopSequence],
    val occupancy: Option[OccupancyStatus],
    val stopStatus: Option[VehicleStopStatus]
) extends VehicleObservation

object PositionedVehicleObservation:
  def from(
      metadata: ObservationMetadata,
      position: GeoPosition,
      positionEvidence: PositionEvidence,
      vehicleId: Option[VehicleId],
      tripReference: Option[TripReference],
      label: Option[SourceReferenceValue],
      fleetNumber: Option[SourceReferenceValue],
      speed: Option[Speed],
      bearing: Option[Bearing],
      stopId: Option[StopId],
      stopSequence: Option[StopSequence],
      occupancy: Option[OccupancyStatus],
      stopStatus: Option[VehicleStopStatus] = None
  ): Either[DomainError, PositionedVehicleObservation] =
    val optionalValues = Vector(
      vehicleId,
      tripReference,
      label,
      fleetNumber,
      speed,
      bearing,
      stopId,
      stopSequence,
      occupancy,
      stopStatus
    )
    if metadata == null || position == null || positionEvidence == null || optionalValues
        .exists(_ == null)
    then Left(InvalidObservation("position observation fields must be present"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) ||
      occupancy.exists(OccupancyStatus.containsNullValue) ||
      stopStatus.exists(VehicleStopStatus.containsNullValue)
    then
      Left(InvalidObservation("position observation values must not be null"))
    else if vehicleId.exists(
        _.namespace.providerId != metadata.source.providerId
      ) ||
      stopId.exists(_.namespace.providerId != metadata.source.providerId) ||
      tripReference.exists(
        _.source.namespace.providerId != metadata.source.providerId
      )
    then Left(InconsistentReference("position observation source identity"))
    else
      Right(
        new PositionedVehicleObservation(
          metadata,
          position,
          positionEvidence,
          vehicleId,
          tripReference,
          label,
          fleetNumber,
          speed,
          bearing,
          stopId,
          stopSequence,
          occupancy,
          stopStatus
        )
      )

final class PositionlessVehicleUpdate private (
    val metadata: ObservationMetadata,
    val vehicleId: Option[VehicleId],
    val tripReference: Option[TripReference],
    val stopId: Option[StopId],
    val stopSequence: Option[StopSequence],
    val occupancy: Option[OccupancyStatus],
    val stopStatus: Option[VehicleStopStatus]
) extends VehicleObservation

object PositionlessVehicleUpdate:
  def from(
      metadata: ObservationMetadata,
      vehicleId: Option[VehicleId],
      tripReference: Option[TripReference],
      stopId: Option[StopId],
      stopSequence: Option[StopSequence],
      occupancy: Option[OccupancyStatus],
      stopStatus: Option[VehicleStopStatus] = None
  ): Either[DomainError, PositionlessVehicleUpdate] =
    val optionalValues =
      Vector(
        vehicleId,
        tripReference,
        stopId,
        stopSequence,
        occupancy,
        stopStatus
      )
    if metadata == null || optionalValues.exists(_ == null) then
      Left(
        InvalidObservation("positionless vehicle update fields must be present")
      )
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) ||
      occupancy.exists(OccupancyStatus.containsNullValue) ||
      stopStatus.exists(VehicleStopStatus.containsNullValue)
    then
      Left(
        InvalidObservation(
          "positionless vehicle update values must not be null"
        )
      )
    else if vehicleId.exists(
        _.namespace.providerId != metadata.source.providerId
      ) ||
      stopId.exists(_.namespace.providerId != metadata.source.providerId) ||
      tripReference.exists(
        _.source.namespace.providerId != metadata.source.providerId
      )
    then
      Left(InconsistentReference("positionless vehicle update source identity"))
    else
      Right(
        new PositionlessVehicleUpdate(
          metadata,
          vehicleId,
          tripReference,
          stopId,
          stopSequence,
          occupancy,
          stopStatus
        )
      )

final class SignedDelay private (val seconds: Long):
  override def equals(other: Any): Boolean =
    other match
      case that: SignedDelay => seconds == that.seconds
      case _                 => false

  override def hashCode(): Int = java.lang.Long.hashCode(seconds)

object SignedDelay:
  def fromSeconds(seconds: Long): SignedDelay = new SignedDelay(seconds)

final class PredictionUncertainty private (val seconds: Long)

object PredictionUncertainty:
  def fromSeconds(seconds: Long): Either[DomainError, PredictionUncertainty] =
    if seconds < 0 then
      Left(InvalidObservation("prediction uncertainty must not be negative"))
    else Right(new PredictionUncertainty(seconds))

enum TimePrediction:
  case Actual(value: Instant)
  case Estimated(value: Instant)
  case DelayFromSchedule(
      value: SignedDelay,
      occurrence: ScheduledStopOccurrence
  )
  case UnresolvedDelay(value: SignedDelay)

object TimePrediction:
  private[domain] def containsNullValue(value: TimePrediction): Boolean =
    value match
      case Actual(instant)    => IdentifierValidation.isNull(instant)
      case Estimated(instant) => IdentifierValidation.isNull(instant)
      case DelayFromSchedule(delay, occurrence) =>
        IdentifierValidation.isNull(delay) ||
        IdentifierValidation.isNull(occurrence)
      case UnresolvedDelay(delay) => IdentifierValidation.isNull(delay)

final class StopTimeEvent private (
    val scheduledTime: Option[Instant],
    val prediction: Option[TimePrediction],
    val uncertainty: Option[PredictionUncertainty]
)

object StopTimeEvent:
  def from(
      scheduledTime: Option[Instant],
      prediction: Option[TimePrediction],
      uncertainty: Option[PredictionUncertainty]
  ): Either[DomainError, StopTimeEvent] =
    if scheduledTime == null || prediction == null || uncertainty == null then
      Left(InvalidObservation("stop time event fields must be present"))
    else if scheduledTime.exists(IdentifierValidation.isNull) ||
      prediction.exists(value =>
        IdentifierValidation.isNull(value) || TimePrediction.containsNullValue(
          value
        )
      ) ||
      uncertainty.exists(IdentifierValidation.isNull)
    then Left(InvalidObservation("stop time event values must not be null"))
    else if scheduledTime.isEmpty && prediction.isEmpty then
      Left(
        InvalidObservation(
          "stop time event requires a scheduled or predicted time"
        )
      )
    else
      prediction match
        case Some(TimePrediction.DelayFromSchedule(_, occurrence)) =>
          if scheduledTime.exists(_ != occurrence.scheduledAt) then
            Left(
              InvalidObservation(
                "scheduled stop time conflicts with its validated occurrence"
              )
            )
          else
            Right(
              new StopTimeEvent(
                Some(occurrence.scheduledAt),
                prediction,
                uncertainty
              )
            )
        case _ =>
          Right(new StopTimeEvent(scheduledTime, prediction, uncertainty))

final class SourceStopReference private (
    val stopId: Option[StopId],
    val sequence: Option[StopSequence]
)

object SourceStopReference:
  def from(
      stopId: Option[StopId],
      sequence: Option[StopSequence]
  ): Either[DomainError, SourceStopReference] =
    if stopId == null || sequence == null then
      Left(InvalidObservation("source stop reference fields must be present"))
    else if stopId.exists(IdentifierValidation.isNull) || sequence.exists(
        IdentifierValidation.isNull
      )
    then
      Left(InvalidObservation("source stop reference values must not be null"))
    else if stopId.isEmpty && sequence.isEmpty then
      Left(
        InvalidObservation(
          "source stop reference requires a stop id or sequence"
        )
      )
    else Right(new SourceStopReference(stopId, sequence))

enum StopUpdateKind:
  case NoData
  case Skipped
  case Timed

final class StopTimeUpdate private (
    val stop: SourceStopReference,
    val kind: StopUpdateKind,
    val arrival: Option[StopTimeEvent],
    val departure: Option[StopTimeEvent]
)

object StopTimeUpdate:
  def noData(stop: SourceStopReference): Either[DomainError, StopTimeUpdate] =
    if stop == null then
      Left(InvalidObservation("stop update reference must be present"))
    else Right(new StopTimeUpdate(stop, StopUpdateKind.NoData, None, None))

  def skipped(stop: SourceStopReference): Either[DomainError, StopTimeUpdate] =
    if stop == null then
      Left(InvalidObservation("stop update reference must be present"))
    else Right(new StopTimeUpdate(stop, StopUpdateKind.Skipped, None, None))

  def timed(
      stop: SourceStopReference,
      arrival: Option[StopTimeEvent],
      departure: Option[StopTimeEvent]
  ): Either[DomainError, StopTimeUpdate] =
    if stop == null || arrival == null || departure == null then
      Left(InvalidObservation("timed stop update fields must be present"))
    else if arrival.exists(IdentifierValidation.isNull) || departure.exists(
        IdentifierValidation.isNull
      )
    then Left(InvalidObservation("timed stop update values must not be null"))
    else if arrival.isEmpty && departure.isEmpty then
      Left(
        InvalidObservation(
          "timed stop update requires an arrival or departure event"
        )
      )
    else
      Right(new StopTimeUpdate(stop, StopUpdateKind.Timed, arrival, departure))

final class TripUpdate private (
    val metadata: ObservationMetadata,
    val tripReference: Option[TripReference],
    val vehicleId: Option[VehicleId],
    val stopUpdates: Vector[StopTimeUpdate],
    val relationship: SourceTripRelationship,
    val calculatedAt: Option[Instant],
    val tripDelay: Option[SignedDelay]
) extends RealtimeCandidate:
  def source: RealtimeSourceContext = metadata.source

object TripUpdate:
  def from(
      metadata: ObservationMetadata,
      tripReference: Option[TripReference],
      vehicleId: Option[VehicleId],
      stopUpdates: Vector[StopTimeUpdate],
      relationship: SourceTripRelationship,
      calculatedAt: Option[Instant] = None,
      tripDelay: Option[SignedDelay] = None
  ): Either[DomainError, TripUpdate] =
    val optionalValues = Vector(tripReference, vehicleId, tripDelay)
    if metadata == null || optionalValues.exists(
        _ == null
      ) || stopUpdates == null || relationship == null || calculatedAt == null
    then Left(InvalidObservation("trip update fields must be present"))
    else if optionalValues.exists(
        _.exists(IdentifierValidation.isNull)
      ) || stopUpdates.exists(IdentifierValidation.isNull) ||
      calculatedAt.exists(IdentifierValidation.isNull)
    then Left(InvalidObservation("trip update values must not be null"))
    else if SourceTripRelationship.containsNullValue(relationship) ||
      tripReference.exists(reference =>
        SourceTripRelationship.containsNullValue(reference.source.relationship)
      )
    then
      Left(InvalidObservation("trip update relationship values must be valid"))
    else if tripReference.exists(
        _.source.namespace.providerId != metadata.source.providerId
      ) ||
      vehicleId.exists(_.namespace.providerId != metadata.source.providerId) ||
      stopUpdates
        .flatMap(_.stop.stopId)
        .exists(_.namespace.providerId != metadata.source.providerId)
    then Left(InconsistentReference("trip update source identity"))
    else
      val sequences = stopUpdates.flatMap(_.stop.sequence.map(_.value))
      if tripReference.exists(_.source.relationship != relationship) then
        Left(
          InvalidObservation(
            "trip update relationship must match its trip reference"
          )
        )
      else if sequences.distinct.size != sequences.size || sequences
          .sliding(2)
          .exists {
            case Vector(first, second) => first >= second
            case _                     => false
          }
      then
        Left(
          InvalidObservation(
            "trip update stop sequences must be unique and increasing"
          )
        )
      else if !stopDelaysHaveResolvedContext(stopUpdates, tripReference) then
        Left(
          InvalidObservation(
            "resolved stop delay requires a matching trip occurrence, time and sequence"
          )
        )
      else
        Right(
          new TripUpdate(
            metadata,
            tripReference,
            vehicleId,
            stopUpdates,
            relationship,
            calculatedAt,
            tripDelay
          )
        )

  private def stopDelaysHaveResolvedContext(
      stopUpdates: Vector[StopTimeUpdate],
      tripReference: Option[TripReference]
  ): Boolean =
    stopUpdates.forall { update =>
      Vector(
        update.arrival.map(_ -> ScheduledEventKind.Arrival),
        update.departure.map(_ -> ScheduledEventKind.Departure)
      ).flatten.forall { case (event, eventKind) =>
        event.prediction.forall {
          case TimePrediction.DelayFromSchedule(_, occurrence) =>
            event.scheduledTime.contains(occurrence.scheduledAt) &&
            occurrence.eventKind == eventKind &&
            occurrence.matchesSourceStop(update.stop) &&
            tripReference.exists(_.status match
              case TripReferenceStatus.Resolved(key) =>
                key == occurrence.tripInstance
              case _ => false)
          case _ => true
        }
      }
    }

final class ArrivalObservation private (
    val metadata: ObservationMetadata,
    val stopId: StopId,
    val vehicleId: Option[VehicleId],
    val tripReference: Option[TripReference],
    val arrivedAt: Instant
) extends RealtimeCandidate

object ArrivalObservation:
  def candidate(
      metadata: ObservationMetadata,
      stopId: StopId,
      vehicleId: Option[VehicleId],
      tripReference: Option[TripReference],
      arrivedAt: Instant
  ): Either[DomainError, ArrivalObservation] =
    if metadata == null || IdentifierValidation.isNull(
        stopId
      ) || vehicleId == null || tripReference == null || arrivedAt == null
    then Left(InvalidObservation("arrival observation fields must be present"))
    else if vehicleId.exists(IdentifierValidation.isNull) || tripReference
        .exists(IdentifierValidation.isNull)
    then Left(InvalidObservation("arrival observation values must not be null"))
    else if stopId.namespace.providerId != metadata.source.providerId ||
      vehicleId.exists(_.namespace.providerId != metadata.source.providerId) ||
      tripReference.exists(
        _.source.namespace.providerId != metadata.source.providerId
      )
    then Left(InconsistentReference("arrival observation source identity"))
    else
      Right(
        new ArrivalObservation(
          metadata,
          stopId,
          vehicleId,
          tripReference,
          arrivedAt
        )
      )

enum DepartureEstimate:
  case Absolute(value: Instant)
  case DelayFromSchedule(
      value: SignedDelay,
      occurrence: ScheduledStopOccurrence
  )
  case UnresolvedDelay(value: SignedDelay)

object DepartureEstimate:
  private[domain] def containsNullValue(value: DepartureEstimate): Boolean =
    value match
      case Absolute(instant) => IdentifierValidation.isNull(instant)
      case DelayFromSchedule(delay, occurrence) =>
        IdentifierValidation.isNull(delay) ||
        IdentifierValidation.isNull(occurrence)
      case UnresolvedDelay(delay) => IdentifierValidation.isNull(delay)

final class DeparturePrediction private (
    val metadata: ObservationMetadata,
    val stopId: StopId,
    val estimate: DepartureEstimate,
    val vehicleId: Option[VehicleId],
    val tripReference: Option[TripReference],
    val stopSequence: Option[StopSequence]
) extends RealtimeCandidate

object DeparturePrediction:
  def from(
      metadata: ObservationMetadata,
      stopId: StopId,
      estimate: DepartureEstimate,
      vehicleId: Option[VehicleId],
      tripReference: Option[TripReference],
      stopSequence: Option[StopSequence] = None
  ): Either[DomainError, DeparturePrediction] =
    val optionalValues = Vector(vehicleId, tripReference, stopSequence)
    if metadata == null || IdentifierValidation.isNull(stopId) ||
      estimate == null || optionalValues.exists(_ == null)
    then Left(InvalidObservation("departure prediction fields must be present"))
    else if optionalValues.exists(_.exists(IdentifierValidation.isNull)) ||
      DepartureEstimate.containsNullValue(estimate)
    then
      Left(InvalidObservation("departure prediction values must not be null"))
    else if stopId.namespace.providerId != metadata.source.providerId ||
      vehicleId.exists(_.namespace.providerId != metadata.source.providerId) ||
      tripReference.exists(
        _.source.namespace.providerId != metadata.source.providerId
      )
    then Left(InconsistentReference("departure prediction source identity"))
    else if estimate match
        case DepartureEstimate.DelayFromSchedule(_, occurrence) =>
          occurrence.eventKind != ScheduledEventKind.Departure ||
          !occurrence.matchesDeparture(stopId, stopSequence) ||
          !tripReference.exists(_.status match
            case TripReferenceStatus.Resolved(key) =>
              key == occurrence.tripInstance
            case _ => false)
        case _ => false
    then
      Left(
        InvalidObservation(
          "resolved departure delay requires a matching trip occurrence and stop sequence"
        )
      )
    else
      Right(
        new DeparturePrediction(
          metadata,
          stopId,
          estimate,
          vehicleId,
          tripReference,
          stopSequence
        )
      )
