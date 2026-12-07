package toolycity.domain

final class ServiceTime private (val seconds: Long)
    extends Ordered[ServiceTime]:
  override def compare(that: ServiceTime): Int =
    java.lang.Long.compare(seconds, that.seconds)

  def render: String =
    val hours = seconds / 3600
    val minutes = (seconds % 3600) / 60
    val remainder = seconds % 60
    f"$hours%d:$minutes%02d:$remainder%02d"

  override def equals(other: Any): Boolean =
    other match
      case that: ServiceTime => seconds == that.seconds
      case _                 => false

  override def hashCode(): Int = java.lang.Long.hashCode(seconds)

  override def toString: String = render

object ServiceTime:
  def fromSeconds(seconds: Long): Either[DomainError, ServiceTime] =
    if seconds < 0 then
      Left(InvalidServiceTime(ServiceTimeProblem.NegativeOffset))
    else Right(new ServiceTime(seconds))

  def parse(value: String): Either[DomainError, ServiceTime] =
    if value == null then
      Left(InvalidServiceTime(ServiceTimeProblem.InvalidFormat))
    else
      val firstSeparator = value.indexOf(':')
      val secondSeparator = value.indexOf(':', firstSeparator + 1)
      if firstSeparator < 1 || secondSeparator != firstSeparator + 3 || secondSeparator + 3 != value.length
      then Left(InvalidServiceTime(ServiceTimeProblem.InvalidFormat))
      else
        val hoursPart = value.substring(0, firstSeparator)
        val minutesPart = value.substring(firstSeparator + 1, secondSeparator)
        val secondsPart = value.substring(secondSeparator + 1)
        if !isAsciiDigits(hoursPart) || !isAsciiDigits(
            minutesPart
          ) || !isAsciiDigits(secondsPart)
        then Left(InvalidServiceTime(ServiceTimeProblem.InvalidFormat))
        else
          for
            hours <- parseUnsigned(hoursPart).left.map(InvalidServiceTime.apply)
            minutes <- parseUnsigned(minutesPart).left.map(
              InvalidServiceTime.apply
            )
            seconds <- parseUnsigned(secondsPart).left.map(
              InvalidServiceTime.apply
            )
            _ <- Either.cond(
              minutes <= 59 && seconds <= 59,
              (),
              InvalidServiceTime(ServiceTimeProblem.InvalidFormat)
            )
            total <- checkedTotal(hours, minutes, seconds).left.map(
              InvalidServiceTime.apply
            )
          yield new ServiceTime(total)

  private def isAsciiDigits(value: String): Boolean =
    value.nonEmpty && value.forall(char => char >= '0' && char <= '9')

  private def parseUnsigned(value: String): Either[ServiceTimeProblem, Long] =
    try
      Right(
        value.foldLeft(0L) { (current, char) =>
          Math.addExact(
            Math.multiplyExact(current, 10L),
            char.toLong - '0'.toLong
          )
        }
      )
    catch case _: ArithmeticException => Left(ServiceTimeProblem.Overflow)

  private def checkedTotal(
      hours: Long,
      minutes: Long,
      seconds: Long
  ): Either[ServiceTimeProblem, Long] =
    try
      val hourSeconds = Math.multiplyExact(hours, 3600L)
      val minuteSeconds = Math.multiplyExact(minutes, 60L)
      Right(Math.addExact(Math.addExact(hourSeconds, minuteSeconds), seconds))
    catch case _: ArithmeticException => Left(ServiceTimeProblem.Overflow)
