package toolycity.domain

import java.time.ZoneId

enum TimepointPrecision:
  case Exact
  case Approximate

enum StopTimeAccessRule:
  case Regular
  case NotAvailable
  case ArrangeByPhone
  case CoordinateWithDriver
  case Unknown
  case Other(sourceCode: String)

object StopTimeAccessRule:
  private[domain] def containsNullValue(value: StopTimeAccessRule): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

final class StopTime private (
    val sequence: StopSequence,
    val stopId: StopId,
    val arrival: Option[ServiceTime],
    val departure: Option[ServiceTime],
    val precision: Option[TimepointPrecision],
    val pickupRule: Option[StopTimeAccessRule],
    val dropOffRule: Option[StopTimeAccessRule]
)

object StopTime:
  def from(
      sequence: StopSequence,
      stopId: StopId,
      arrival: Option[ServiceTime],
      departure: Option[ServiceTime],
      precision: Option[TimepointPrecision],
      pickupRule: Option[StopTimeAccessRule] = None,
      dropOffRule: Option[StopTimeAccessRule] = None
  ): Either[DomainError, StopTime] =
    if sequence == null || IdentifierValidation.isNull(
        stopId
      ) || arrival == null || departure == null || precision == null ||
      pickupRule == null || dropOffRule == null
    then Left(InvalidSchedule("stop time fields must be present"))
    else if arrival.exists(IdentifierValidation.isNull) || departure.exists(
        IdentifierValidation.isNull
      ) || precision.exists(IdentifierValidation.isNull) ||
      pickupRule.exists(IdentifierValidation.isNull) ||
      dropOffRule.exists(IdentifierValidation.isNull) ||
      pickupRule.exists(StopTimeAccessRule.containsNullValue) ||
      dropOffRule.exists(StopTimeAccessRule.containsNullValue)
    then Left(InvalidSchedule("stop time values must not be null"))
    else if (arrival, departure) match
        case (Some(arrivalTime), Some(departureTime)) =>
          arrivalTime > departureTime
        case _ => false
    then Left(InvalidSchedule("stop arrival must not be after departure"))
    else
      Right(
        new StopTime(
          sequence,
          stopId,
          arrival,
          departure,
          precision,
          pickupRule,
          dropOffRule
        )
      )

enum FrequencySemantics:
  case HeadwayBased
  case ExactHeadwaySchedule

final class FrequencyWindow private (
    val start: ServiceTime,
    val end: ServiceTime,
    val headwaySeconds: Long,
    val semantics: FrequencySemantics
):
  def containsOccurrence(reportedStart: ServiceTime): Boolean =
    reportedStart != null && reportedStart >= start && reportedStart < end &&
      (semantics != FrequencySemantics.ExactHeadwaySchedule ||
        (reportedStart.seconds - start.seconds) % headwaySeconds == 0)

object FrequencyWindow:
  def from(
      start: ServiceTime,
      end: ServiceTime,
      headwaySeconds: Long,
      semantics: FrequencySemantics
  ): Either[DomainError, FrequencyWindow] =
    if start == null || end == null || semantics == null then
      Left(InvalidSchedule("frequency window fields must be present"))
    else if headwaySeconds <= 0 then
      Left(InvalidSchedule("frequency headway must be positive"))
    else if start >= end then
      Left(InvalidSchedule("frequency window start must be before end"))
    else Right(new FrequencyWindow(start, end, headwaySeconds, semantics))

final class ShapePoint private (
    val sequence: ShapeSequence,
    val position: GeoPosition,
    val distance: Option[ShapeDistance]
)

object ShapePoint:
  def from(
      sequence: ShapeSequence,
      position: GeoPosition,
      distance: Option[ShapeDistance]
  ): Either[DomainError, ShapePoint] =
    if sequence == null || position == null || distance == null then
      Left(InvalidSchedule("shape point fields must be present"))
    else if distance.exists(_ == null) then
      Left(InvalidSchedule("shape distance must not be null"))
    else Right(new ShapePoint(sequence, position, distance))

final class RouteShape private (
    val id: ShapeId,
    val scheduleVersionId: ScheduleVersionId,
    val points: Vector[ShapePoint]
)

object RouteShape:
  def from(
      id: ShapeId,
      scheduleVersionId: ScheduleVersionId,
      points: Vector[ShapePoint]
  ): Either[DomainError, RouteShape] =
    if IdentifierValidation.isNull(
        id
      ) || scheduleVersionId == null || points == null
    then Left(InvalidSchedule("route shape fields must be present"))
    else if points.isEmpty || points.exists(IdentifierValidation.isNull) then
      Left(InvalidSchedule("route shape must contain valid ordered points"))
    else if id.namespace != SourceNamespace.forDataset(
        scheduleVersionId.datasetId
      )
    then Left(InconsistentReference("route shape version"))
    else if points.sliding(2).exists {
        case Vector(first, second) =>
          first.sequence.value >= second.sequence.value
        case _ => false
      }
    then Left(InvalidSchedule("shape point sequences must increase"))
    else Right(new RouteShape(id, scheduleVersionId, points))

final class Trip private (
    val id: TripId,
    val scheduleVersionId: ScheduleVersionId,
    val routeId: RouteId,
    val serviceId: ServiceId,
    val directionId: Option[DirectionId],
    val headsign: Option[String],
    val shapeId: Option[ShapeId],
    val stopTimes: Vector[StopTime],
    val frequencyWindows: Vector[FrequencyWindow],
    val scheduleTimezone: Option[ZoneId]
)

object Trip:
  def from(
      id: TripId,
      scheduleVersionId: ScheduleVersionId,
      routeId: RouteId,
      serviceId: ServiceId,
      directionId: Option[DirectionId],
      headsign: Option[String],
      shapeId: Option[ShapeId],
      stopTimes: Vector[StopTime],
      frequencyWindows: Vector[FrequencyWindow],
      scheduleTimezone: Option[ZoneId] = None
  ): Either[DomainError, Trip] =
    if IdentifierValidation.isNull(
        id
      ) || scheduleVersionId == null || IdentifierValidation.isNull(
        routeId
      ) || IdentifierValidation.isNull(serviceId)
    then Left(InvalidSchedule("trip identity and references must be present"))
    else if directionId == null || headsign == null || shapeId == null || stopTimes == null || frequencyWindows == null || scheduleTimezone == null
    then
      Left(
        InvalidSchedule("trip optional fields and collections must be present")
      )
    else if directionId.exists(IdentifierValidation.isNull) || shapeId.exists(
        IdentifierValidation.isNull
      ) || headsign.exists(_ == null) || scheduleTimezone.exists(
        IdentifierValidation.isNull
      )
    then
      Left(
        InvalidSchedule(
          "trip optional references and headsign must not be null"
        )
      )
    else if stopTimes.isEmpty || stopTimes.exists(
        IdentifierValidation.isNull
      ) || frequencyWindows.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidSchedule(
          "trip must contain ordered stop times and valid frequency windows"
        )
      )
    else
      val expectedNamespace =
        SourceNamespace.forDataset(scheduleVersionId.datasetId)
      val references =
        Vector(id.namespace, routeId.namespace, serviceId.namespace) ++
          directionId.toVector.map(_.namespace) ++
          shapeId.toVector.map(_.namespace) ++
          stopTimes.map(_.stopId.namespace)
      if references.exists(_ != expectedNamespace) then
        Left(InconsistentReference("trip schedule version"))
      else if stopTimes.sliding(2).exists {
          case Vector(first, second) =>
            first.sequence.value >= second.sequence.value
          case _ => false
        }
      then Left(InvalidSchedule("stop sequences must increase along the trip"))
      else if knownTimesDecrease(stopTimes) then
        Left(
          InvalidSchedule("known stop times must not decrease along the trip")
        )
      else if frequencyWindowsOverlap(frequencyWindows) then
        Left(InvalidSchedule("frequency windows for a trip must not overlap"))
      else
        Right(
          new Trip(
            id,
            scheduleVersionId,
            routeId,
            serviceId,
            directionId,
            headsign,
            shapeId,
            stopTimes,
            frequencyWindows,
            scheduleTimezone
          )
        )

  private def knownTimesDecrease(stopTimes: Vector[StopTime]): Boolean =
    val known = stopTimes.flatMap(stopTime =>
      stopTime.arrival.toVector ++ stopTime.departure.toVector
    )
    known.sliding(2).exists {
      case Vector(previous, next) => previous > next
      case _                      => false
    }

  private def frequencyWindowsOverlap(
      windows: Vector[FrequencyWindow]
  ): Boolean =
    windows.sortBy(_.start.seconds).sliding(2).exists {
      case Vector(first, second) => first.end > second.start
      case _                     => false
    }
