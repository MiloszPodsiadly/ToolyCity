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

enum StorageGrowthKind:
  case ScheduleImport, RealtimeHistory, RetentionRecovery, KafkaRetention

final case class StorageGrowthRequest(
    kind: StorageGrowthKind,
    rows: Long,
    estimatedBytes: Long,
    maximumRows: Long,
    maximumBytes: Long
)

final case class StorageGrowthProjection(
    totalBytes: Long,
    postgresBytes: Long,
    availableAfterBytes: Long,
    status: StorageStatus
)

enum StorageGrowthRejectionKind:
  case EvidenceUnavailable
  case EvidenceStale
  case EvidenceIncomplete
  case EvidenceInvalid
  case CapacityLimited
  case InvalidRequest
  case IdentityMismatch
  case IntegrityViolation

final case class StorageGrowthRejection(
    kind: StorageGrowthRejectionKind,
    message: String
)

final case class KafkaStorageGrowthProjection(
    totalBytes: Long,
    kafkaBytes: Long,
    availableAfterBytes: Long,
    status: StorageStatus
)

final class StorageBudget private (
    val allocation: StorageAllocation,
    val ceiling: Long,
    val normalTarget: Long,
    warningBoundary: Long,
    elevatedBoundary: Long,
    criticalBoundary: Long
):
  def status(totalBytes: Option[Long]): StorageStatus = totalBytes match
    case None                                    => StorageStatus.Unknown
    case Some(bytes) if bytes < 0                => StorageStatus.Invalid
    case Some(bytes) if bytes >= ceiling         => StorageStatus.Ceiling
    case Some(bytes) if bytes > criticalBoundary => StorageStatus.Emergency
    case Some(bytes) if bytes > elevatedBoundary => StorageStatus.Critical
    case Some(bytes) if bytes > warningBoundary  => StorageStatus.Elevated
    case Some(bytes) if bytes > normalTarget     =>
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
              Option.when(bytes > normalTarget)(
                status(Some(bytes))
              ),
              bytes
            )
          case None => StorageAssessment.Invalid
      case MeasurementCompleteness.Unavailable =>
        StorageAssessment.Unavailable
      case MeasurementCompleteness.Invalid => StorageAssessment.Invalid

  def projectGrowth(
      measurement: StorageMeasurement,
      expectedProjectName: String,
      request: StorageGrowthRequest,
      consumedSinceSample: Long,
      outstandingReservations: Long
  ): Either[StorageGrowthRejection, StorageGrowthProjection] =
    if measurement == null || request == null then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceUnavailable,
        "storage evidence is unavailable"
      )
    else if measurement.projectName != expectedProjectName then
      growthRejection(
        StorageGrowthRejectionKind.IdentityMismatch,
        "storage measurement belongs to a different Compose project"
      )
    else if measurement.completeness == MeasurementCompleteness.Invalid then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceInvalid,
        "storage measurement contains invalid evidence"
      )
    else if measurement.completeness == MeasurementCompleteness.Unavailable
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceUnavailable,
        "storage evidence is unavailable"
      )
    else if measurement.completeness != MeasurementCompleteness.Complete ||
      measurement.inventoryStatus != "complete"
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "complete storage evidence is required for growth"
      )
    else if measurement.coveredGrowthWatermark.isEmpty then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "storage growth coverage is unavailable"
      )
    else if measurement.spaceAvailability.status != "available" ||
      measurement.spaceAvailability.availableBytes.isEmpty ||
      measurement.spaceAvailability.coveredVolumes !=
        measurement.spaceAvailability.expectedVolumes
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "filesystem free-space evidence is incomplete"
      )
    else if request.rows < 0L || request.estimatedBytes < 0L ||
      request.maximumRows <= 0L || request.maximumBytes <= 0L ||
      request.rows > request.maximumRows ||
      request.estimatedBytes > request.maximumBytes ||
      ((request.rows == 0L) != (request.estimatedBytes == 0L))
    then
      growthRejection(
        StorageGrowthRejectionKind.InvalidRequest,
        "operation growth estimate exceeds its finite limit"
      )
    else if consumedSinceSample < 0L || outstandingReservations < 0L then
      growthRejection(
        StorageGrowthRejectionKind.IntegrityViolation,
        "stored storage reservations are invalid"
      )
    else
      val postgresBytes = measurement.allocatedBytesByService.get("postgres")
      val availableBytes = measurement.spaceAvailability.availableBytes
      val projected = for
        current <- measurement.observedAllocatedBytes.toRight(
          StorageGrowthRejection(
            StorageGrowthRejectionKind.EvidenceIncomplete,
            "complete allocated storage total is unavailable"
          )
        )
        postgres <- postgresBytes.toRight(
          StorageGrowthRejection(
            StorageGrowthRejectionKind.EvidenceIncomplete,
            "PostgreSQL storage allocation is unavailable"
          )
        )
        available <- availableBytes.toRight(
          StorageGrowthRejection(
            StorageGrowthRejectionKind.EvidenceIncomplete,
            "filesystem free-space evidence is unavailable"
          )
        )
        total <- checkedSum(
          current,
          consumedSinceSample,
          outstandingReservations,
          request.estimatedBytes
        )
        postgresTotal <- checkedSum(
          postgres,
          consumedSinceSample,
          outstandingReservations,
          request.estimatedBytes
        )
        pendingAndGrowth <- checkedSum(
          consumedSinceSample,
          outstandingReservations,
          request.estimatedBytes
        )
        freeAfter = available - pendingAndGrowth
        status = this.status(Some(total))
        postgresLimit =
          if request.kind == StorageGrowthKind.RetentionRecovery then
            allocation.postgres
          else allocation.postgres - retentionRecoveryReserveBytes
        _ <- Either.cond(
          freeAfter >= allocation.reserve,
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            "filesystem free-space reserve would be breached"
          )
        )
        _ <- Either.cond(
          postgresTotal <= postgresLimit,
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            if request.kind == StorageGrowthKind.RetentionRecovery then
              "PostgreSQL storage allocation would be exceeded"
            else
              "PostgreSQL ordinary-growth limit would consume protected retention capacity"
          )
        )
        _ <- Either.cond(
          allowedStatus(request.kind, status),
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            "projected storage pressure denies this operation"
          )
        )
      yield StorageGrowthProjection(total, postgresTotal, freeAfter, status)
      projected

  def projectKafkaRetention(
      measurement: StorageMeasurement,
      expectedProjectName: String,
      maximumRetainedBytes: Long,
      consumedSinceSample: Long,
      outstandingReservations: Long
  ): Either[StorageGrowthRejection, KafkaStorageGrowthProjection] =
    if measurement == null then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceUnavailable,
        "storage evidence is unavailable"
      )
    else if measurement.projectName != expectedProjectName then
      growthRejection(
        StorageGrowthRejectionKind.IdentityMismatch,
        "storage measurement belongs to a different Compose project"
      )
    else if measurement.completeness == MeasurementCompleteness.Invalid then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceInvalid,
        "storage measurement contains invalid evidence"
      )
    else if measurement.completeness == MeasurementCompleteness.Unavailable
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceUnavailable,
        "storage evidence is unavailable"
      )
    else if measurement.completeness != MeasurementCompleteness.Complete ||
      measurement.inventoryStatus != "complete"
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "complete storage evidence is required for Kafka growth"
      )
    else if measurement.coveredGrowthWatermark.isEmpty then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "storage growth coverage is unavailable"
      )
    else if measurement.spaceAvailability.status != "available" ||
      measurement.spaceAvailability.availableBytes.isEmpty ||
      measurement.spaceAvailability.coveredVolumes !=
        measurement.spaceAvailability.expectedVolumes
    then
      growthRejection(
        StorageGrowthRejectionKind.EvidenceIncomplete,
        "filesystem free-space evidence is incomplete"
      )
    else if maximumRetainedBytes <= 0L then
      growthRejection(
        StorageGrowthRejectionKind.InvalidRequest,
        "Kafka storage growth estimate is invalid"
      )
    else if consumedSinceSample < 0L || outstandingReservations < 0L then
      growthRejection(
        StorageGrowthRejectionKind.IntegrityViolation,
        "stored storage reservations are invalid"
      )
    else
      val projected = for
        current <- measurement.observedAllocatedBytes.toRight(
          StorageGrowthRejection(
            StorageGrowthRejectionKind.EvidenceIncomplete,
            "complete allocated storage total is unavailable"
          )
        )
        kafka <- measurement.allocatedBytesByService
          .get("kafka")
          .toRight(
            StorageGrowthRejection(
              StorageGrowthRejectionKind.EvidenceIncomplete,
              "Kafka storage allocation is unavailable"
            )
          )
        available <- measurement.spaceAvailability.availableBytes.toRight(
          StorageGrowthRejection(
            StorageGrowthRejectionKind.EvidenceIncomplete,
            "filesystem free-space evidence is unavailable"
          )
        )
        total <- checkedSum(
          current,
          consumedSinceSample,
          outstandingReservations,
          maximumRetainedBytes
        )
        kafkaTotal <- checkedSum(kafka, maximumRetainedBytes)
        pendingAndGrowth <- checkedSum(
          consumedSinceSample,
          outstandingReservations,
          maximumRetainedBytes
        )
        freeAfter = available - pendingAndGrowth
        projectedStatus = status(Some(total))
        _ <- Either.cond(
          freeAfter >= allocation.reserve,
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            "filesystem free-space reserve would be breached"
          )
        )
        _ <- Either.cond(
          kafkaTotal <= allocation.kafka,
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            "Kafka storage allocation would be exceeded"
          )
        )
        _ <- Either.cond(
          allowedStatus(StorageGrowthKind.KafkaRetention, projectedStatus),
          (),
          StorageGrowthRejection(
            StorageGrowthRejectionKind.CapacityLimited,
            "projected storage pressure denies Kafka growth"
          )
        )
      yield KafkaStorageGrowthProjection(
        total,
        kafkaTotal,
        freeAfter,
        projectedStatus
      )
      projected

  private def allowedStatus(
      kind: StorageGrowthKind,
      status: StorageStatus
  ): Boolean =
    kind match
      case StorageGrowthKind.ScheduleImport =>
        status == StorageStatus.Normal || status == StorageStatus.Warning
      case StorageGrowthKind.RealtimeHistory =>
        status == StorageStatus.Normal || status == StorageStatus.Warning ||
        status == StorageStatus.Elevated
      case StorageGrowthKind.RetentionRecovery =>
        status == StorageStatus.Normal || status == StorageStatus.Warning ||
        status == StorageStatus.Elevated || status == StorageStatus.Critical ||
        status == StorageStatus.Emergency
      case StorageGrowthKind.KafkaRetention =>
        status == StorageStatus.Normal || status == StorageStatus.Warning ||
        status == StorageStatus.Elevated

  private def growthRejection(
      kind: StorageGrowthRejectionKind,
      message: String
  ): Left[StorageGrowthRejection, Nothing] = Left(
    StorageGrowthRejection(kind, message)
  )

  private def checkedSum(
      values: Long*
  ): Either[StorageGrowthRejection, Long] =
    if values.exists(_ < 0L) then
      growthRejection(
        StorageGrowthRejectionKind.IntegrityViolation,
        "storage byte counts are invalid"
      )
    else
      scala.util
        .Try(values.foldLeft(0L)(Math.addExact))
        .toEither
        .left
        .map(_ =>
          StorageGrowthRejection(
            StorageGrowthRejectionKind.IntegrityViolation,
            "storage byte count overflowed"
          )
        )

  private def retentionRecoveryReserveBytes: Long =
    math.min(
      StorageBudget.RetentionRecoveryReserveMaximumBytes,
      allocation.postgres / 10L
    )

object StorageBudget:
  val ceiling = 50_000_000_000L
  val normalTarget = 30_000_000_000L
  // Holds up to twenty maximum-size realtime recovery leases. Admission still
  // charges every lease against the same committed and outstanding watermarks.
  val RetentionRecoveryReserveMaximumBytes = 100_000_000L

  def decimalGb(value: Long): Option[Long] =
    Option
      .when(value >= 0)(value)
      .flatMap(gigabytes =>
        Try(Math.multiplyExact(gigabytes, 1_000_000_000L)).toOption
      )

  def validate(allocation: StorageAllocation): Either[String, StorageBudget] =
    configured(allocation, ceiling)

  def configured(
      allocation: StorageAllocation,
      ceiling: Long
  ): Either[String, StorageBudget] =
    val parts = List(
      allocation.postgres,
      allocation.kafka,
      allocation.redis,
      allocation.logs,
      allocation.reserve
    )
    if ceiling <= 0L then Left("Storage ceiling must be positive")
    else if parts.exists(_ < 0) then
      Left("Storage allocations must be non-negative")
    else
      Try(parts.foldLeft(0L)(Math.addExact)).toEither.left
        .map(_ => "Storage allocations overflow a byte count")
        .flatMap { allocated =>
          Either.cond(
            allocated == ceiling,
            new StorageBudget(
              allocation,
              ceiling,
              percentage(ceiling, 6),
              percentage(ceiling, 7),
              percentage(ceiling, 8),
              percentage(ceiling, 9)
            ),
            s"Storage allocations must total $ceiling bytes"
          )
        }

  private def percentage(total: Long, tenths: Int): Long =
    ((BigInt(total) * tenths) / 10).longValue

  val initial: StorageBudget = configured(
    StorageAllocation(
      16_000_000_000L, 8_000_000_000L, 2_000_000_000L, 4_000_000_000L,
      20_000_000_000L
    ),
    ceiling
  ).fold(message => throw new IllegalStateException(message), identity)
