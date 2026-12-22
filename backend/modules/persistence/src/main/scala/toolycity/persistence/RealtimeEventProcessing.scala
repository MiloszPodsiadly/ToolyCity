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
    deletedBytes: Long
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

final case class RealtimeSnapshotWriteResult(
    storedEntities: Int,
    changedEntities: Int,
    removedEntities: Int,
    revision: Long
)

final case class RealtimeTypedCleanupResult(
    expiredEntities: Int,
    deletedTombstones: Int,
    deletedBytes: Long
)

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
    payloadTtlSeconds: Long,
    requestedAt: Instant
)

final case class RealtimeProjectionBacklog(
    pendingKeys: Long,
    oldestRequestedAt: Option[Instant]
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
  val RowsPerShard = 8192
  val BytesPerShard = 16L * 1024L * 1024L
  val RowBytes = 1024L
  val CleanupBatchRows = 256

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
