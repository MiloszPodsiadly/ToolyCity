package toolycity.persistence

import java.time.Instant
import toolycity.domain.*

final case class RealtimeBrokerPosition(
    topic: String,
    partition: Int,
    offset: Long,
    appendedAt: Option[Instant]
)

final case class RealtimeEventIdentity(
    eventId: String,
    logicalMeasurementId: String,
    canonicalFingerprint: String,
    position: RealtimeBrokerPosition
)

enum RealtimeProcessingOutcome:
  case Applied(result: RealtimeWriteResult)
  case AppliedSnapshot(result: RealtimeSnapshotWriteResult)
  case Stale
  case Duplicate
  case Conflict
  case ExpiredReplay
  case PermanentlyRejected

enum RealtimeTerminalRejectionOutcome:
  case Recorded
  case Duplicate

final case class RealtimeReceiptCleanupResult(
    deletedRows: Int,
    deletedBytes: Long,
    workRemains: Boolean = false,
    retainedRows: Int = 0,
    retainedBytes: Long = 0L,
    oldestExpiredAt: Option[Instant] = None
)

final case class RealtimeTypedCurrentState(
    entityKey: String,
    capability: TransitCapability,
    payload: String,
    sourceObservedAt: Option[Instant],
    sourcePublishedAt: Option[Instant],
    sourceReceivedAt: Instant,
    sourceQuality: String,
    revision: Long,
    expiresAt: Instant
)

final case class RealtimeTypedFeedState(
    lastSnapshotReceivedAt: Instant,
    lastSnapshotPublishedAt: Option[Instant],
    lastGenerationId: String,
    updateMode: String,
    completeness: String,
    retainedRows: Int,
    scopeAmbiguous: Boolean = false
)

final case class RealtimeTypedCurrentSnapshotPage(
    feedState: Option[RealtimeTypedFeedState],
    values: Vector[RealtimeTypedCurrentState]
)

final case class RealtimeSnapshotWriteResult(
    storedEntities: Int,
    changedEntities: Int,
    removedEntities: Int,
    revision: Long,
    rejectedEntities: Int = 0
)

final case class RealtimeTypedCleanupResult(
    expiredEntities: Int,
    deletedTombstones: Int,
    deletedBytes: Long,
    workRemains: Boolean = false,
    oldestExpiredAt: Option[Instant] = None,
    nextCursor: Option[RealtimeTypedCleanupCursor] = None
)

final case class RealtimeTypedCleanupCursor(
    providerId: String,
    datasetId: String,
    feedId: String,
    feedScopeId: Long,
    capability: String
)

enum RealtimeReceiptCapacityLane:
  case Vehicle, TripUpdate, ServiceAlert, TerminalRejection

enum RealtimeProjectionTarget:
  case Vehicle(
      providerId: String,
      namespaceKind: String,
      namespaceValue: String,
      vehicleId: String
  )
  case Typed(
      providerId: String,
      datasetId: String,
      feedId: String,
      feedScopeId: Long,
      capability: String,
      entityKey: String
  )

final case class RealtimeProjectionWork(
    target: RealtimeProjectionTarget,
    revision: Long,
    intentRevision: Long,
    payload: Option[String],
    payloadTtlMillis: Long,
    requestedAt: Instant
)

final case class RealtimeProjectionServiceCursor(
    requestedAt: Instant,
    target: RealtimeProjectionTarget
)

final case class RealtimeProjectionServicePage(
    cutoff: Instant,
    works: Vector[RealtimeProjectionWork]
)

final case class RealtimeProjectionBacklog(
    pendingKeys: Long,
    oldestRequestedAt: Option[Instant]
)

final case class RealtimeVehicleProjectionCursor(
    providerId: String,
    namespaceKind: String,
    namespaceValue: String,
    vehicleId: String
)

final case class RealtimeTypedProjectionCursor(
    providerId: String,
    datasetId: String,
    feedId: String,
    feedScopeId: Long,
    capability: String,
    entityKey: String
)

final class RealtimeReceiptCapacityExceeded
    extends RuntimeException("Realtime receipt retention capacity is full")

private[persistence] final case class ValidatedRealtimeEventIdentity(
    eventId: String,
    logicalMeasurementId: String,
    canonicalFingerprint: String,
    topic: String,
    partition: Int,
    offset: Long,
    appendedAt: Instant,
    capacityShard: Int
)

private[persistence] enum ExistingRealtimeReceipt:
  case New
  case RecordConflict
  case Durable(outcome: RealtimeProcessingOutcome)

object RealtimeReceiptLimits:
  val Shards = 16
  val VehicleRowsPerShard = 220000
  val TripUpdateRowsPerShard = 12000
  val ServiceAlertRowsPerShard = 12000
  val TerminalRejectionRowsPerShard = 16384
  val RowsPerShard =
    VehicleRowsPerShard + TripUpdateRowsPerShard + ServiceAlertRowsPerShard +
      TerminalRejectionRowsPerShard
  val BytesPerShard = RowsPerShard.toLong * 1024L
  val RowBytes = 1024L
  val CleanupBatchRows = 512

  def lane(capability: TransitCapability): RealtimeReceiptCapacityLane =
    capability match
      case TransitCapability.VehiclePositions =>
        RealtimeReceiptCapacityLane.Vehicle
      case TransitCapability.TripUpdates =>
        RealtimeReceiptCapacityLane.TripUpdate
      case TransitCapability.ServiceAlerts =>
        RealtimeReceiptCapacityLane.ServiceAlert
      case _ =>
        throw new IllegalArgumentException("realtime capability is invalid")

  def laneLimit(lane: RealtimeReceiptCapacityLane): Int =
    lane match
      case RealtimeReceiptCapacityLane.Vehicle      => VehicleRowsPerShard
      case RealtimeReceiptCapacityLane.TripUpdate   => TripUpdateRowsPerShard
      case RealtimeReceiptCapacityLane.ServiceAlert => ServiceAlertRowsPerShard
      case RealtimeReceiptCapacityLane.TerminalRejection =>
        TerminalRejectionRowsPerShard

  def laneCode(lane: RealtimeReceiptCapacityLane): String =
    lane match
      case RealtimeReceiptCapacityLane.Vehicle           => "vehicle_positions"
      case RealtimeReceiptCapacityLane.TripUpdate        => "trip_updates"
      case RealtimeReceiptCapacityLane.ServiceAlert      => "service_alerts"
      case RealtimeReceiptCapacityLane.TerminalRejection => "terminal_rejection"

  def laneColumn(lane: RealtimeReceiptCapacityLane): String =
    lane match
      case RealtimeReceiptCapacityLane.Vehicle    => "retained_vehicle_rows"
      case RealtimeReceiptCapacityLane.TripUpdate => "retained_trip_update_rows"
      case RealtimeReceiptCapacityLane.ServiceAlert =>
        "retained_service_alert_rows"
      case RealtimeReceiptCapacityLane.TerminalRejection =>
        "retained_terminal_rejection_rows"

  def laneFromCode(value: String): RealtimeReceiptCapacityLane =
    value match
      case "vehicle_positions"  => RealtimeReceiptCapacityLane.Vehicle
      case "trip_updates"       => RealtimeReceiptCapacityLane.TripUpdate
      case "service_alerts"     => RealtimeReceiptCapacityLane.ServiceAlert
      case "terminal_rejection" =>
        RealtimeReceiptCapacityLane.TerminalRejection
      case _ =>
        throw new IllegalStateException("receipt capacity lane is invalid")

  def shard(eventId: String): Int =
    Integer.parseInt(eventId.substring(0, 2), 16) % Shards

  def vehicleRetentionSeconds: Long = 2L * 60L * 60L
  def snapshotRetentionSeconds: Long = 26L * 60L * 60L

private[persistence] object RealtimeEventIdentityValidation:
  private val coordinates = Map(
    TransitCapability.VehiclePositions ->
      ("toolycity.vehicle.observed.v1", "VehicleObserved"),
    TransitCapability.TripUpdates ->
      ("toolycity.trip.updated.v1", "TripUpdated"),
    TransitCapability.ServiceAlerts ->
      ("toolycity.service.alerts.v1", "ServiceAlertUpdated")
  )

  def validate(
      snapshot: FeedSnapshot[?],
      identity: RealtimeEventIdentity
  ): Option[ValidatedRealtimeEventIdentity] =
    val expected = Option(snapshot)
      .flatMap(value => Option(value.scope))
      .flatMap(scope => coordinates.get(scope.capability))
    if snapshot == null || snapshot.scope == null || identity == null ||
      identity.position == null || identity.position.topic == null ||
      identity.position.appendedAt == null ||
      identity.position.appendedAt.forall(
        _ == null
      ) || identity.eventId == null ||
      identity.logicalMeasurementId == null ||
      identity.canonicalFingerprint == null || identity.position.partition < 0 ||
      identity.position.partition > 15 || identity.position.offset < 0 ||
      !identity.eventId.matches("[0-9a-f]{64}") ||
      !identity.logicalMeasurementId.matches("[0-9a-f]{64}") ||
      !identity.canonicalFingerprint.matches("[0-9a-f]{64}") ||
      expected.forall(_._1 != identity.position.topic) ||
      snapshot.scope.purpose != AdmissionPurpose.Production
    then None
    else
      Some(
        ValidatedRealtimeEventIdentity(
          identity.eventId,
          identity.logicalMeasurementId,
          identity.canonicalFingerprint,
          identity.position.topic,
          identity.position.partition,
          identity.position.offset,
          identity.position.appendedAt.get,
          RealtimeReceiptLimits.shard(identity.eventId)
        )
      )
