package toolycity.domain

import java.time.Duration
import java.time.Instant

final class FreshnessPolicy private (
    val maximumAge: Duration,
    val allowedFutureSkew: Duration
)

object FreshnessPolicy:
  def from(
      maximumAge: Duration,
      allowedFutureSkew: Duration
  ): Either[DomainError, FreshnessPolicy] =
    if maximumAge == null || allowedFutureSkew == null then
      Left(InvalidFreshnessPolicy("freshness durations must be present"))
    else if maximumAge.isNegative || allowedFutureSkew.isNegative then
      Left(InvalidFreshnessPolicy("freshness durations must not be negative"))
    else Right(new FreshnessPolicy(maximumAge, allowedFutureSkew))

enum FreshnessStatus:
  case UnknownMeasurementTime
  case Fresh(age: Duration)
  case Stale(age: Duration)
  case FutureWithinTolerance(skew: Duration)
  case ClockSkewBeyondTolerance(skew: Duration)

object Freshness:
  def evaluate(
      measuredAt: Option[Instant],
      referenceTime: Instant,
      policy: FreshnessPolicy
  ): Either[DomainError, FreshnessStatus] =
    if measuredAt == null || referenceTime == null || policy == null then
      Left(
        InvalidFreshnessPolicy("freshness evaluation fields must be present")
      )
    else if measuredAt.exists(IdentifierValidation.isNull) then
      Left(InvalidFreshnessPolicy("measurement timestamp must not be null"))
    else
      measuredAt match
        case None => Right(FreshnessStatus.UnknownMeasurementTime)
        case Some(value) if value.isAfter(referenceTime) =>
          val skew = Duration.between(referenceTime, value)
          if skew.compareTo(policy.allowedFutureSkew) <= 0 then
            Right(FreshnessStatus.FutureWithinTolerance(skew))
          else Right(FreshnessStatus.ClockSkewBeyondTolerance(skew))
        case Some(value) =>
          val age = Duration.between(value, referenceTime)
          if age.compareTo(policy.maximumAge) <= 0 then
            Right(FreshnessStatus.Fresh(age))
          else Right(FreshnessStatus.Stale(age))
