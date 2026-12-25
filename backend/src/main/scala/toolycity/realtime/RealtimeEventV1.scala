package toolycity.realtime

import java.time.Instant
import toolycity.domain.*

enum RealtimeEventFamily:
  case VehicleObserved
  case TripUpdated
  case ServiceAlertUpdated

sealed trait RealtimeSnapshotPayload[+A]

object RealtimeSnapshotPayload:
  case object Unchanged extends RealtimeSnapshotPayload[Nothing]

  final class Records[A] private[realtime] (
      val mode: SnapshotUpdateMode,
      val completeness: SnapshotCompleteness,
      val upserts: Vector[RealtimeEntityRecord[A]],
      val removals: Vector[FeedEntityId],
      val diagnostics: Option[SnapshotDiagnostics]
  ) extends RealtimeSnapshotPayload[A]

final class RealtimeEntityRecord[A] private[realtime] (
    val entityId: Option[FeedEntityId],
    val value: A
)

sealed trait RealtimeEventPayload:
  def family: RealtimeEventFamily

object RealtimeEventPayload:
  final class VehicleObserved private[realtime] (
      val entityId: Option[FeedEntityId],
      val observation: VehicleObservation
  ) extends RealtimeEventPayload:
    override val family: RealtimeEventFamily =
      RealtimeEventFamily.VehicleObserved

  final class TripUpdated private[realtime] (
      val snapshot: RealtimeSnapshotPayload[TripUpdate]
  ) extends RealtimeEventPayload:
    override val family: RealtimeEventFamily = RealtimeEventFamily.TripUpdated

  final class ServiceAlertUpdated private[realtime] (
      val snapshot: RealtimeSnapshotPayload[ServiceAlert]
  ) extends RealtimeEventPayload:
    override val family: RealtimeEventFamily =
      RealtimeEventFamily.ServiceAlertUpdated

/** Exact claims from the producer. These values are not authorization. */
final class RealtimeEventScope private (
    val providerId: ProviderId,
    val datasetId: DatasetId,
    val feedId: FeedId,
    val identityNamespace: SourceNamespace,
    val region: Option[RegionId],
    val network: Option[NetworkId],
    val mode: Option[TransportMode],
    val capability: TransitCapability,
    val purpose: AdmissionPurpose
)

object RealtimeEventScope:
  def from(
      providerId: ProviderId,
      datasetId: DatasetId,
      feedId: FeedId,
      identityNamespace: SourceNamespace,
      region: Option[RegionId],
      network: Option[NetworkId],
      mode: Option[TransportMode],
      capability: TransitCapability,
      purpose: AdmissionPurpose
  ): Either[RealtimeEventRejection, RealtimeEventScope] =
    if datasetId == null || feedId == null ||
      identityNamespace == null || region == null || network == null ||
      mode == null || capability == null || purpose == null
    then Left(RealtimeEventRejection.InvalidScope)
    else if datasetId.providerId != providerId || feedId.providerId != providerId ||
      identityNamespace.providerId != providerId ||
      mode.exists(_ == null)
    then Left(RealtimeEventRejection.InvalidScope)
    else
      Right(
        new RealtimeEventScope(
          providerId,
          datasetId,
          feedId,
          identityNamespace,
          region,
          network,
          mode,
          capability,
          purpose
        )
      )

  private[realtime] def fromAdmitted(
      scope: FeedSnapshotScope
  ): Either[RealtimeEventRejection, RealtimeEventScope] =
    if scope == null then Left(RealtimeEventRejection.InvalidScope)
    else
      from(
        scope.feedId.providerId,
        scope.datasetId,
        scope.feedId,
        scope.identityNamespace,
        scope.region,
        scope.network,
        scope.mode,
        scope.capability,
        scope.purpose
      )

final class RealtimeEventSnapshotMetadata private[realtime] (
    val mode: Option[SnapshotUpdateMode],
    val completeness: Option[SnapshotCompleteness],
    val diagnostics: Option[SnapshotDiagnostics],
    val generationId: String
)

final class RealtimeEventV1 private[realtime] (
    val eventId: String,
    val logicalMeasurementId: String,
    val logicalEvidenceFingerprint: String,
    val scope: RealtimeEventScope,
    val partitionKey: String,
    val correlationId: String,
    val snapshot: RealtimeEventSnapshotMetadata,
    val publishedAt: Option[Instant],
    val receivedAt: Instant,
    val sourceScheduleVersionHint: Option[SourceReferenceValue],
    val payload: RealtimeEventPayload
):
  val schemaVersion: Int = 1
  def family: RealtimeEventFamily = payload.family

sealed trait RealtimeEventRejection

object RealtimeEventRejection:
  case object Malformed extends RealtimeEventRejection
  case object InvalidScope extends RealtimeEventRejection
  case object ScopePayloadMismatch extends RealtimeEventRejection
  case object InvalidPayload extends RealtimeEventRejection
  case object InvalidIdentity extends RealtimeEventRejection
  case object UnsupportedVersion extends RealtimeEventRejection
  case object UnsupportedFamily extends RealtimeEventRejection
  case object Oversized extends RealtimeEventRejection
  case object UnsupportedVehicleRemoval extends RealtimeEventRejection
  case object SnapshotRecordLimitExceeded extends RealtimeEventRejection
  case object PayloadLimitExceeded extends RealtimeEventRejection
  case object TimestampPrecision extends RealtimeEventRejection

final class RealtimeWireHeader private[realtime] (
    val name: String,
    val value: Array[Byte]
)

final class RealtimeWireRecord private[realtime] (
    val key: Array[Byte],
    val headers: Vector[RealtimeWireHeader],
    val value: Array[Byte],
    val serializedBytes: Long
)

object RealtimeEventV1:
  val MaxSerializedMessageBytes: Int = 768 * 1024
  val MaxSnapshotRecords: Int = 1000

  def encode(
      event: RealtimeEventV1
  ): Either[RealtimeEventRejection, RealtimeWireRecord] =
    RealtimeEventCodec.encode(event)

  def decode(
      record: RealtimeWireRecord
  ): Either[RealtimeEventRejection, RealtimeEventV1] =
    RealtimeEventCodec.decode(record)

  def fromSnapshot(
      snapshot: FeedSnapshot[?]
  ): Either[RealtimeEventRejection, Vector[RealtimeEventV1]] =
    RealtimeEventCodec.fromSnapshot(snapshot)

enum LogicalIdentityDecision:
  case NewMeasurement
  case Duplicate
  case ConflictingEvidence

object RealtimeEventIdentity:
  def compareLogical(
      existingId: String,
      existingFingerprint: String,
      incomingId: String,
      incomingFingerprint: String
  ): LogicalIdentityDecision =
    if existingId != incomingId then LogicalIdentityDecision.NewMeasurement
    else if existingFingerprint == incomingFingerprint then
      LogicalIdentityDecision.Duplicate
    else LogicalIdentityDecision.ConflictingEvidence
