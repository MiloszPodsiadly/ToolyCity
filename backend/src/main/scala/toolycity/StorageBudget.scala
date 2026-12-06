package toolycity

import scala.util.Try

final case class StorageAllocation(
    postgres: Long,
    kafka: Long,
    redis: Long,
    logs: Long,
    reserve: Long
)

enum StorageStatus:
  case Unknown, Invalid, Normal, Warning, Elevated, Critical, Emergency, Ceiling

enum StorageAssessment:
  case Complete(status: StorageStatus, observedBytes: Long)
  case LowerBound(status: Option[StorageStatus], observedBytes: Long)
  case Unavailable, Invalid

final class StorageBudget private (val allocation: StorageAllocation):
  def status(totalBytes: Option[Long]): StorageStatus = totalBytes match
    case None                                          => StorageStatus.Unknown
    case Some(bytes) if bytes < 0                      => StorageStatus.Invalid
    case Some(bytes) if bytes >= StorageBudget.ceiling => StorageStatus.Ceiling
    case Some(bytes) if bytes > 45_000_000_000L => StorageStatus.Emergency
    case Some(bytes) if bytes > 40_000_000_000L => StorageStatus.Critical
    case Some(bytes) if bytes > 35_000_000_000L => StorageStatus.Elevated
    case Some(bytes) if bytes > StorageBudget.normalTarget =>
      StorageStatus.Warning
    case Some(_) => StorageStatus.Normal

  def assess(measurement: StorageMeasurement): StorageAssessment =
    measurement.completeness match
      case MeasurementCompleteness.Complete =>
        measurement.observedAllocatedBytes match
          case Some(bytes) =>
            StorageAssessment.Complete(status(Some(bytes)), bytes)
          case None => StorageAssessment.Invalid
      case MeasurementCompleteness.Partial =>
        measurement.observedAllocatedBytes match
          case Some(bytes) =>
            StorageAssessment.LowerBound(
              Option.when(bytes > StorageBudget.normalTarget)(
                status(Some(bytes))
              ),
              bytes
            )
          case None => StorageAssessment.Invalid
      case MeasurementCompleteness.Unavailable =>
        StorageAssessment.Unavailable
      case MeasurementCompleteness.Invalid => StorageAssessment.Invalid

object StorageBudget:
  val ceiling = 50_000_000_000L
  val normalTarget = 30_000_000_000L

  def decimalGb(value: Long): Option[Long] =
    Option
      .when(value >= 0)(value)
      .flatMap(gigabytes =>
        Try(Math.multiplyExact(gigabytes, 1_000_000_000L)).toOption
      )

  def validate(allocation: StorageAllocation): Either[String, StorageBudget] =
    val parts = List(
      allocation.postgres,
      allocation.kafka,
      allocation.redis,
      allocation.logs,
      allocation.reserve
    )
    if parts.exists(_ < 0) then Left("Storage allocations must be non-negative")
    else
      Try(parts.foldLeft(0L)(Math.addExact)).toEither.left
        .map(_ => "Storage allocations overflow a byte count")
        .flatMap { allocated =>
          Either.cond(
            allocated == ceiling,
            new StorageBudget(allocation),
            s"Storage allocations must total $ceiling bytes"
          )
        }

  val initial: StorageBudget = validate(
    StorageAllocation(16_000_000_000L, 8_000_000_000L, 2_000_000_000L,
      4_000_000_000L, 20_000_000_000L)
  ).fold(message => throw new IllegalStateException(message), identity)
