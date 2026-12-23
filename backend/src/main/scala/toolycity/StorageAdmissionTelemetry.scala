package toolycity

enum StorageAdmissionDenial:
  case InvalidRequest
  case MeasurementUnavailable
  case MeasurementInvalid
  case MeasurementStale
  case MeasurementIncomplete
  case IdentityMismatch
  case CapacityLimit
  case DatabaseUnavailable
  case Other

final case class StorageReservationMetrics(
    activeReservedBytes: Long,
    activeConsumedBytes: Long,
    uncoveredGrowthBytes: Long
)

trait StorageAdmissionTelemetry:
  def stageCompleted(stage: String, elapsedNanos: Long): Unit = ()
  def measurementAccepted(
      growth: StorageGrowthKind,
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit
  def measurementRefreshed(
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit
  def reservationSnapshot(reservations: StorageReservationMetrics): Unit
  def admissionDenied(
      growth: StorageGrowthKind,
      reason: StorageAdmissionDenial
  ): Unit

object StorageAdmissionTelemetry:
  val noop: StorageAdmissionTelemetry = new StorageAdmissionTelemetry:
    def measurementAccepted(
        growth: StorageGrowthKind,
        measurement: StorageMeasurement,
        reservations: StorageReservationMetrics
    ): Unit = ()
    def measurementRefreshed(
        measurement: StorageMeasurement,
        reservations: StorageReservationMetrics
    ): Unit = ()
    def reservationSnapshot(reservations: StorageReservationMetrics): Unit = ()
    def admissionDenied(
        growth: StorageGrowthKind,
        reason: StorageAdmissionDenial
    ): Unit = ()
