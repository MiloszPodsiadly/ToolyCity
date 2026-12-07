package toolycity.domain

import java.time.DateTimeException
import java.time.DayOfWeek
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.ZoneId
import java.time.ZoneOffset

final class ServiceDate private (val value: LocalDate)
    extends Ordered[ServiceDate]:
  override def compare(that: ServiceDate): Int = value.compareTo(that.value)

  override def equals(other: Any): Boolean =
    other match
      case that: ServiceDate => value == that.value
      case _                 => false

  override def hashCode(): Int = value.hashCode()

  override def toString: String = value.toString

object ServiceDate:
  def from(value: LocalDate): Either[DomainError, ServiceDate] =
    if value == null then Left(InvalidServiceDay(ServiceDayProblem.InvalidDate))
    else Right(new ServiceDate(value))

  def from(year: Int, month: Int, day: Int): Either[DomainError, ServiceDate] =
    try Right(new ServiceDate(LocalDate.of(year, month, day)))
    catch
      case _: DateTimeException =>
        Left(InvalidServiceDay(ServiceDayProblem.InvalidDate))

final class ServiceDay private (val date: ServiceDate, val zone: ZoneId):
  def instantFor(time: ServiceTime): Either[DomainError, Instant] =
    if time == null then
      Left(InvalidServiceTime(ServiceTimeProblem.InvalidFormat))
    else
      try
        val anchor = date.value
          .atTime(LocalTime.NOON)
          .atZone(zone)
          .toInstant
          .minusSeconds(43200L)
        Right(anchor.plusSeconds(time.seconds))
      catch
        case _: ArithmeticException =>
          Left(InvalidServiceDay(ServiceDayProblem.OutOfRange))
        case _: DateTimeException =>
          Left(InvalidServiceDay(ServiceDayProblem.OutOfRange))

object ServiceDay:
  def from(date: ServiceDate, zone: ZoneId): Either[DomainError, ServiceDay] =
    if date == null then Left(InvalidServiceDay(ServiceDayProblem.InvalidDate))
    else if zone == null then
      Left(InvalidServiceDay(ServiceDayProblem.InvalidZone))
    else Right(new ServiceDay(date, zone))

final class UnresolvedLocalTimestamp private (
    val localDateTime: LocalDateTime,
    val zone: ZoneId
):
  def resolveWith(offset: ZoneOffset): Either[DomainError, Instant] =
    if offset == null then
      Left(
        InvalidLocalWallClockTime(LocalWallClockProblem.OffsetNotValidForZone)
      )
    else
      val validOffsets = zone.getRules.getValidOffsets(localDateTime)
      if validOffsets.isEmpty then
        Left(
          InvalidLocalWallClockTime(LocalWallClockProblem.NonexistentLocalTime)
        )
      else if !validOffsets.contains(offset) then
        Left(
          InvalidLocalWallClockTime(LocalWallClockProblem.OffsetNotValidForZone)
        )
      else Right(localDateTime.toInstant(offset))

object UnresolvedLocalTimestamp:
  def from(
      localDateTime: LocalDateTime,
      zone: ZoneId
  ): Either[DomainError, UnresolvedLocalTimestamp] =
    if localDateTime == null then
      Left(InvalidSchedule("local timestamp must be present"))
    else if zone == null then
      Left(InvalidServiceDay(ServiceDayProblem.InvalidZone))
    else Right(new UnresolvedLocalTimestamp(localDateTime, zone))

final class WeeklyService private (
    val startDate: ServiceDate,
    val endDate: ServiceDate,
    val daysOfWeek: Set[DayOfWeek]
):
  def runsOn(date: ServiceDate): Boolean =
    !date.value.isBefore(startDate.value) &&
      !date.value.isAfter(endDate.value) &&
      daysOfWeek.contains(date.value.getDayOfWeek)

object WeeklyService:
  def from(
      startDate: ServiceDate,
      endDate: ServiceDate,
      daysOfWeek: Set[DayOfWeek]
  ): Either[DomainError, WeeklyService] =
    if startDate == null || endDate == null || daysOfWeek == null then
      Left(InvalidSchedule("weekly service fields must be present"))
    else if daysOfWeek.exists(IdentifierValidation.isNull) then
      Left(InvalidSchedule("weekly service days must not be null"))
    else if startDate > endDate then
      Left(
        InvalidSchedule("weekly service start date must not be after end date")
      )
    else Right(new WeeklyService(startDate, endDate, daysOfWeek))

enum ServiceException:
  case Added
  case Removed

final class ServiceExceptionDate private (
    val date: ServiceDate,
    val exception: ServiceException
)

object ServiceExceptionDate:
  def from(
      date: ServiceDate,
      exception: ServiceException
  ): Either[DomainError, ServiceExceptionDate] =
    if date == null || exception == null then
      Left(InvalidSchedule("service exception fields must be present"))
    else Right(new ServiceExceptionDate(date, exception))

final class ServiceCalendar private (
    val scheduleVersionId: ScheduleVersionId,
    val serviceId: ServiceId,
    val weekly: Option[WeeklyService],
    val exceptions: Vector[ServiceExceptionDate],
    private val exceptionsByDate: Map[ServiceDate, ServiceException]
):
  def datasetId: DatasetId = scheduleVersionId.datasetId

  def runsOn(date: ServiceDate): Boolean =
    exceptionsByDate.get(date) match
      case Some(ServiceException.Added)   => true
      case Some(ServiceException.Removed) => false
      case None                           => weekly.exists(_.runsOn(date))

object ServiceCalendar:
  def from(
      scheduleVersionId: ScheduleVersionId,
      serviceId: ServiceId,
      weekly: Option[WeeklyService],
      exceptions: Vector[ServiceExceptionDate]
  ): Either[DomainError, ServiceCalendar] =
    if scheduleVersionId == null || IdentifierValidation.isNull(serviceId) ||
      weekly == null || exceptions == null
    then Left(InvalidSchedule("service calendar fields must be present"))
    else if weekly.exists(IdentifierValidation.isNull) || exceptions.exists(
        IdentifierValidation.isNull
      )
    then Left(InvalidSchedule("service calendar values must not be null"))
    else if exceptions.groupBy(_.date).exists(_._2.size > 1) then
      Left(
        InvalidSchedule(
          "service calendar must not contain duplicate exception dates"
        )
      )
    else if serviceId.namespace != SourceNamespace.forDataset(
        scheduleVersionId.datasetId
      )
    then Left(InconsistentReference("service calendar schedule version"))
    else
      Right(
        new ServiceCalendar(
          scheduleVersionId,
          serviceId,
          weekly,
          exceptions,
          exceptions.map(value => value.date -> value.exception).toMap
        )
      )
