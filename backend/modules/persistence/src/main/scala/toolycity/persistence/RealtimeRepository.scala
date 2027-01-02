package toolycity.persistence

import cats.effect.IO
import cats.syntax.all.*
import java.sql.{
  Connection,
  PreparedStatement,
  ResultSet,
  SQLException,
  Timestamp,
  Types
}
import java.time.{Instant, LocalDate, LocalDateTime, ZoneOffset}
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*

enum RealtimePersistenceRejectionKind:
  case ControlledValidation
  case UnsupportedCapability
  case UnsupportedSnapshotMutation
  case SnapshotTooLarge
  case IncompleteSnapshot
  case MissingAdmittedScope
  case PartitionOutOfRange
  case TimestampPrecision
  case TripEvidenceUnavailable
  case MissingStableEntityKey
  case TypedStateCapacityExceeded
  case VehicleIdentityCapacityExceeded
  case InvalidStoredData

final class RealtimePersistenceRejected(
    val kind: RealtimePersistenceRejectionKind
) extends IllegalArgumentException(
      s"Realtime persistence rejected (${kind.toString.toLowerCase})"
    )

final case class RealtimeWriteResult(
    storedObservations: Int,
    latestPositionsApplied: Int,
    latestStatusesApplied: Int,
    olderOrConflictingLatestWrites: Int,
    orderingUnavailable: Int,
    anonymousObservations: Int,
    changedVehicles: Vector[VehicleId] = Vector.empty,
    newVehicleIdentities: Int = 0
)

final case class LatestVehiclePosition(
    vehicleId: VehicleId,
    position: GeoPosition,
    observedAt: Instant,
    receivedAt: Instant,
    publishedAt: Option[Instant],
    evidence: PositionEvidence,
    datasetId: DatasetId,
    feedId: FeedId,
    regionId: Option[RegionId],
    networkId: Option[NetworkId]
)

final case class LatestVehiclePositionPage(
    positions: Vector[LatestVehiclePosition],
    hasMore: Boolean
)

final case class LatestVehiclePositionSnapshot(
    capturedAt: Instant,
    positions: Vector[LatestVehiclePosition],
    hasMore: Boolean
)

private final case class IdentityRequirement(
    namespace: SourceNamespace,
    role: SourceReferenceRole
)

private final case class VehicleScopeAuthorizationKey(
    scope: FeedSnapshotScope,
    updateMode: SnapshotUpdateMode,
    requirements: Set[IdentityRequirement]
)

private final case class TypedEntityWrite(
    entityKey: String,
    sourceNamespace: SourceNamespace,
    sourceEntityId: String,
    tripReference: Option[TripReference],
    relationship: Option[SourceTripRelationship],
    identityRequirements: Set[IdentityRequirement],
    observedAt: Option[Instant],
    payload: String,
    fingerprint: String,
    quality: String,
    expiresAt: Instant
)

private final case class TypedSnapshotWrite(
    mode: SnapshotUpdateMode,
    completeness: SnapshotCompleteness,
    hasDiagnostics: Boolean,
    entities: Vector[TypedEntityWrite],
    removals: Vector[String]
):
  def mayReplaceFeedMembership: Boolean =
    completeness == SnapshotCompleteness.Complete && !hasDiagnostics

private final case class TypedSnapshotRecords[A <: RealtimeCandidate](
    mode: SnapshotUpdateMode,
    completeness: SnapshotCompleteness,
    hasDiagnostics: Boolean,
    upserts: Vector[AdmittedFeedRecord[A]],
    removals: Vector[FeedEntityKey]
)

private final case class TypedFeedState(
    lastReceivedAt: Instant,
    lastPublishedAt: Option[Instant],
    retainedRows: Int,
    retainedBytes: Long,
    lastProjectionRevision: Long,
    scopeRegionId: Option[String],
    scopeNetworkId: Option[String],
    scopeMode: Option[String],
    scopeModeSourceCode: Option[String],
    scopeAmbiguous: Boolean
)

private final case class VehicleEventDecision(
    transport: ExistingRealtimeReceipt,
    logicalFingerprint: Option[String],
    terminalOutcome: Option[String]
)

private final case class StoredTripLifecycleState(
    state: String,
    trackingStartedAt: Instant,
    terminalOutcome: Option[String],
    terminalAt: Option[Instant],
    terminalCutoffAt: Option[Instant],
    lastActualAt: Option[Instant],
    lastStopSequence: Option[Long],
    lastStopId: Option[String],
    lastStopObservedAt: Option[Instant]
)

private final case class LockedTripReference(
    key: TripInstanceKey,
    entity: TypedEntityWrite,
    previous: Option[StoredTripLifecycleState],
    acceptedAt: Instant
)

private final case class TripLifecycleAdmission(
    acceptedReferences: Vector[LockedTripReference],
    rejectedTripKeys: Set[TripInstanceKey]
)

private final case class DueTripLifecycleFinalization(
    cutoff: Instant,
    count: Int
)

private final case class DueVehicleStateExpiry(
    cutoff: Instant,
    count: Int
)

private final case class VehicleStateExpiryResult(
    referencesExpired: Int,
    accountedRows: Long,
    accountedBytes: Long,
    storageBlocked: Option[StorageAdmissionFailureKind] = None
)

private final case class TypedCleanupScope(
    providerId: String,
    datasetId: String,
    feedId: String,
    scopeId: Long,
    capability: String,
    lastProjectionRevision: Long
)

private final case class ExpiredTypedEntity(
    entityKey: String,
    retainedBytes: Long
)

final case class TripLifecycleFinalizationBatch(
    finalized: Int,
    workRemains: Boolean,
    oldestDueAgeSeconds: Option[Long]
)

final case class TripLifecycleCycleResult(
    markedStale: Int,
    expired: Int,
    finalized: Int,
    workRemains: Boolean,
    oldestDueAgeSeconds: Option[Long]
)

final case class TripLifecycleRetentionBatch(
    vehicleStateReferencesExpired: Int,
    detailRowsDeleted: Int,
    summariesDeleted: Int,
    markersDeleted: Int,
    workRemains: Boolean,
    oldestDueAgeSeconds: Option[Long],
    storageBlocked: Option[StorageAdmissionFailureKind] = None
)

private final case class TypedEntityState(
    revision: Long,
    isActive: Boolean,
    fingerprint: String,
    observedAt: Option[Instant],
    quality: String,
    tripInstanceId: Option[Long],
    retainedBytes: Long
)

final class RealtimeRepository private (
    transactions: JdbcTransactionRunner,
    admission: RealtimeStorageAdmission,
    schedules: ScheduleRepository
):
  private type ReceiptCapacityCharges = scala.collection.mutable.Map[
    (Int, RealtimeReceiptCapacityLane),
    (Int, Long)
  ]
  private type StorageReservationCharges = scala.collection.mutable.Map[
    java.util.UUID,
    (RealtimeStorageReservation, Long, Long)
  ]

  private val receiptCleanupRotation =
    new java.util.concurrent.atomic.AtomicInteger(0)
  import RealtimePersistenceRejectionKind.*

  private val MaxSnapshotRecords = 1000
  private val MaxLatestPositions =
    RealtimeRepository.PublicReadMaxLatestPositions
  private val MaxPublicReadScopes = 16
  private val TypedStateStorageOverheadBytes = 1024L
  private val VehicleStateExpiryStateBytes = 8192L
  private val VehicleStateExpiryIntentBytes = 8192L
  private val VehicleStateExpiryRowsPerCandidate = 2L
  private val VehicleStateExpiryBytesPerCandidate =
    VehicleStateExpiryStateBytes + VehicleStateExpiryIntentBytes
  private val MaxVehicleStateExpiryCandidates = math
    .min(
      RealtimeStorageAdmission.MaxOperationRows /
        VehicleStateExpiryRowsPerCandidate,
      RealtimeStorageAdmission.MaxOperationBytes /
        VehicleStateExpiryBytesPerCandidate
    )
    .toInt
  private val VehicleProjectionPayloadSql =
    """CASE WHEN (
      |  (state.position_observation_id IS NOT NULL
      |    AND state.position_received_at + interval '300 seconds' > clock_timestamp())
      |  OR (state.status_observation_id IS NOT NULL
      |    AND state.status_received_at + interval '300 seconds' > clock_timestamp())
      |) THEN jsonb_strip_nulls(jsonb_build_object(
      |  'providerId', state.provider_id,
      |  'datasetId', CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.position_dataset_id END,
      |  'namespaceKind', state.namespace_kind,
      |  'namespace', state.namespace_value,
      |  'vehicleId', state.vehicle_id,
      |  'position', CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN jsonb_build_object(
      |      'longitude', ST_X(state.position),
      |      'latitude', ST_Y(state.position)
      |    ) END,
      |  'positionObservedAt', CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.position_observed_at END,
      |  'positionReceivedAt', CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.position_received_at END,
      |  'positionEvidence', CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.position_evidence END,
      |  'status', CASE WHEN state.status_observation_id IS NOT NULL
      |      AND state.status_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN jsonb_strip_nulls(jsonb_build_object(
      |      'observedAt', state.status_observed_at,
      |      'receivedAt', state.status_received_at,
      |      'tripInstanceId', state.status_trip_instance_id,
      |      'stopNamespaceKind', state.status_stop_namespace_kind,
      |      'stopNamespace', state.status_stop_namespace_value,
      |      'stopId', state.status_stop_id,
      |      'stopSequence', state.status_stop_sequence,
      |      'occupancy', state.status_occupancy,
      |      'vehicleStopStatus', state.status_vehicle_stop_status
      |    )) END,
      |  'revision', state.projection_revision
      |))::text ELSE NULL END""".stripMargin
  private val VehicleProjectionTtlSql =
    """CASE WHEN GREATEST(
      |  CASE WHEN state.position_observation_id IS NOT NULL
      |      AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.position_received_at + interval '300 seconds'
      |    ELSE '-infinity'::timestamptz END,
      |  CASE WHEN state.status_observation_id IS NOT NULL
      |      AND state.status_received_at + interval '300 seconds' > clock_timestamp()
      |    THEN state.status_received_at + interval '300 seconds'
      |    ELSE '-infinity'::timestamptz END
      |) > clock_timestamp()
      |THEN GREATEST(0, LEAST(300000, FLOOR(EXTRACT(EPOCH FROM (
      |  GREATEST(
      |    CASE WHEN state.position_observation_id IS NOT NULL
      |        AND state.position_received_at + interval '300 seconds' > clock_timestamp()
      |      THEN state.position_received_at + interval '300 seconds'
      |      ELSE '-infinity'::timestamptz END,
      |    CASE WHEN state.status_observation_id IS NOT NULL
      |        AND state.status_received_at + interval '300 seconds' > clock_timestamp()
      |      THEN state.status_received_at + interval '300 seconds'
      |      ELSE '-infinity'::timestamptz END
      |  ) - clock_timestamp()
      |)) * 1000)::bigint)) ELSE 0 END""".stripMargin

  def processDueTripLifecycles(
      maximumRows: Int,
      policy: TripLifecyclePolicy
  ): IO[TripLifecycleCycleResult] =
    if maximumRows <= 0 || maximumRows > 100 || policy == null then
      IO.raiseError(
        new IllegalArgumentException("trip lifecycle cycle limit is invalid")
      )
    else
      markDueTripLifecyclesStale(maximumRows, policy).flatMap { markedStale =>
        expireInactiveTripLifecycles(maximumRows, policy).flatMap { expired =>
          finalizeDueTripLifecycles(maximumRows).flatMap { finalized =>
            countLifecycleWorkRemains(policy).flatMap { workRemains =>
              lifecycleOldestDueAgeSeconds(policy).map { oldestDueAge =>
                TripLifecycleCycleResult(
                  markedStale,
                  expired,
                  finalized.finalized,
                  workRemains,
                  oldestDueAge
                )
              }
            }
          }
        }
      }

  def cleanupTripLifecycleRetention(
      maximumRows: Int
  ): IO[TripLifecycleRetentionBatch] =
    if maximumRows <= 0 || maximumRows > 10000 then
      IO.raiseError(
        new IllegalArgumentException(
          "trip lifecycle retention limit is invalid"
        )
      )
    else
      val expiryBatchRows = math.min(
        maximumRows,
        MaxVehicleStateExpiryCandidates
      )
      countDueVehicleStateExpiry(expiryBatchRows).flatMap { due =>
        expireDueVehicleStateReferences(due).flatMap { expiry =>
          transactions.transaction { connection =>
            val detailsDeleted = deleteEligibleTripLifecycleDetails(
              connection,
              maximumRows
            )
            val markersPurged = markTripLifecycleDetailsPurged(
              connection,
              maximumRows
            )
            val summariesDeleted = deleteExpiredTripLifecycleSummaries(
              connection,
              maximumRows
            )
            val markersDeleted = deleteExpiredTripLifecycleMarkers(
              connection,
              maximumRows
            )
            val workRemains = tripLifecycleRetentionWorkRemains(connection)
            val oldestDueAge = tripLifecycleRetentionOldestDueAge(connection)
            TripLifecycleRetentionBatch(
              expiry.referencesExpired,
              detailsDeleted,
              summariesDeleted,
              markersDeleted,
              workRemains,
              oldestDueAge,
              expiry.storageBlocked
            )
          }
        }
      }

  private def countDueVehicleStateExpiry(
      maximumRows: Int
  ): IO[DueVehicleStateExpiry] =
    transactions.transaction { connection =>
      val cutoff = query(
        connection,
        "SELECT clock_timestamp()"
      )(_ => ())(_.getTimestamp(1).toInstant).head
      val count = query(
        connection,
        """SELECT count(*)::integer
          |FROM (
          |  SELECT provider_id, namespace_kind, namespace_value, vehicle_id
          |  FROM toolycity.realtime_latest_vehicle_state
          |  WHERE (position_observation_id IS NOT NULL
          |         AND position_received_at <= (?::timestamptz - interval '300 seconds'))
          |     OR (status_observation_id IS NOT NULL
          |         AND status_received_at <= (?::timestamptz - interval '300 seconds'))
          |  ORDER BY LEAST(
          |    CASE WHEN position_observation_id IS NOT NULL
          |      THEN position_received_at ELSE 'infinity'::timestamptz END,
          |    CASE WHEN status_observation_id IS NOT NULL
          |      THEN status_received_at ELSE 'infinity'::timestamptz END
          |  ), provider_id COLLATE "C", namespace_kind COLLATE "C",
          |     namespace_value COLLATE "C", vehicle_id COLLATE "C"
          |  LIMIT ?
          |) AS due""".stripMargin
      ) { statement =>
        statement.setTimestamp(1, Timestamp.from(cutoff))
        statement.setTimestamp(2, Timestamp.from(cutoff))
        statement.setInt(3, maximumRows)
      }(_.getInt(1)).headOption.getOrElse(0)
      DueVehicleStateExpiry(cutoff, count)
    }

  private def expireDueVehicleStateReferences(
      due: DueVehicleStateExpiry
  ): IO[VehicleStateExpiryResult] =
    if due.count == 0 then IO.pure(VehicleStateExpiryResult(0, 0L, 0L))
    else
      val reservedRows = Math.multiplyExact(
        due.count.toLong,
        VehicleStateExpiryRowsPerCandidate
      )
      val reservedBytes = Math.multiplyExact(
        due.count.toLong,
        VehicleStateExpiryBytesPerCandidate
      )
      withRetentionAdmission(reservedRows, reservedBytes) {
        (reservation, operationKind) =>
          transactions
            .transaction { connection =>
              StorageReservationGate.assertActive(
                connection,
                reservation.reservationId,
                operationKind,
                reservation.ownerId,
                reservation.fenceEpoch
              )
              val result = query(
                connection,
                """WITH due AS MATERIALIZED (
                  |  SELECT provider_id, namespace_kind, namespace_value,
                  |         vehicle_id,
                  |         position_observation_id IS NOT NULL
                  |           AND position_received_at <=
                  |               (?::timestamptz - interval '300 seconds') AS position_due,
                  |         status_observation_id IS NOT NULL
                  |           AND status_received_at <=
                  |               (?::timestamptz - interval '300 seconds') AS status_due
                  |  FROM toolycity.realtime_latest_vehicle_state
                  |  WHERE (position_observation_id IS NOT NULL
                  |         AND position_received_at <= (?::timestamptz - interval '300 seconds'))
                  |     OR (status_observation_id IS NOT NULL
                  |         AND status_received_at <= (?::timestamptz - interval '300 seconds'))
                  |  ORDER BY LEAST(
                  |    CASE WHEN position_observation_id IS NOT NULL
                  |      THEN position_received_at ELSE 'infinity'::timestamptz END,
                  |    CASE WHEN status_observation_id IS NOT NULL
                  |      THEN status_received_at ELSE 'infinity'::timestamptz END
                  |  ), provider_id COLLATE "C", namespace_kind COLLATE "C",
                  |     namespace_value COLLATE "C", vehicle_id COLLATE "C"
                  |  LIMIT ? FOR UPDATE SKIP LOCKED
                  |), changed AS (
                  |  UPDATE toolycity.realtime_latest_vehicle_state AS state
                  |  SET position = CASE
                  |        WHEN state.position_observation_id IS NOT NULL
                  |          AND state.position_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.position END,
                  |      position_evidence = CASE
                  |        WHEN state.position_observation_id IS NOT NULL
                  |          AND state.position_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.position_evidence END,
                  |      position_observation_id = CASE
                  |        WHEN state.position_observation_id IS NOT NULL
                  |          AND state.position_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.position_observation_id END,
                  |      status_observation_id = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_observation_id END,
                  |      status_trip_instance_id = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_trip_instance_id END,
                  |      status_stop_namespace_kind = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_stop_namespace_kind END,
                  |      status_stop_namespace_value = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_stop_namespace_value END,
                  |      status_stop_id = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_stop_id END,
                  |      status_stop_sequence = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_stop_sequence END,
                  |      status_occupancy = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_occupancy END,
                  |      status_occupancy_source_code = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_occupancy_source_code END,
                  |      status_vehicle_stop_status = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_vehicle_stop_status END,
                  |      status_vehicle_stop_status_source_code = CASE
                  |        WHEN state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')
                  |        THEN NULL ELSE state.status_vehicle_stop_status_source_code END,
                  |      projection_revision = state.projection_revision + 1
                  |  FROM due
                  |  WHERE (state.provider_id, state.namespace_kind,
                  |         state.namespace_value, state.vehicle_id) =
                  |        (due.provider_id, due.namespace_kind,
                  |         due.namespace_value, due.vehicle_id)
                  |    AND ((state.position_observation_id IS NOT NULL
                  |          AND state.position_received_at <= (?::timestamptz - interval '300 seconds'))
                  |      OR (state.status_observation_id IS NOT NULL
                  |          AND state.status_received_at <= (?::timestamptz - interval '300 seconds')))
                  |  RETURNING state.provider_id, state.namespace_kind,
                  |            state.namespace_value, state.vehicle_id,
                  |            state.projection_revision,
                  |            due.position_due, due.status_due
                  |), intents AS (
                  |  INSERT INTO toolycity.realtime_projection_intent
                  |    (provider_id, namespace_kind, namespace_value, vehicle_id,
                  |     projection_revision)
                  |  SELECT provider_id, namespace_kind, namespace_value, vehicle_id,
                  |         projection_revision
                  |  FROM changed
                  |  ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
                  |  DO UPDATE SET projection_revision = EXCLUDED.projection_revision,
                  |                requested_at = clock_timestamp()
                  |  WHERE toolycity.realtime_projection_intent.projection_revision <
                  |        EXCLUDED.projection_revision
                  |  RETURNING 1
                  |)
                  |SELECT (SELECT count(*)::bigint FROM changed),
                  |       (SELECT COALESCE(sum(
                  |          CASE WHEN position_due THEN 1 ELSE 0 END +
                  |          CASE WHEN status_due THEN 1 ELSE 0 END
                  |       ), 0)::integer FROM changed),
                  |       (SELECT count(*)::bigint FROM intents)""".stripMargin
              ) { statement =>
                var index = 1
                def cutoff(): Unit =
                  statement.setTimestamp(index, Timestamp.from(due.cutoff))
                  index += 1
                cutoff()
                cutoff()
                cutoff()
                cutoff()
                statement.setInt(index, due.count)
                index += 1
                (0 until 13).foreach(_ => cutoff())
                cutoff()
                cutoff()
              } { rows =>
                (
                  rows.getLong(1),
                  rows.getInt(2),
                  rows.getLong(3)
                )
              }.headOption.getOrElse((0L, 0, 0L))
              val (changedRows, referencesExpired, intentRows) = result
              if intentRows != changedRows then
                throw new IllegalStateException(
                  "vehicle state expiry did not persist every projection intent"
                )
              val accountedRows = Math.addExact(changedRows, intentRows)
              val accountedBytes = Math.addExact(
                Math.multiplyExact(
                  changedRows,
                  VehicleStateExpiryStateBytes
                ),
                Math.multiplyExact(
                  intentRows,
                  VehicleStateExpiryIntentBytes
                )
              )
              if accountedRows > 0L then
                StorageReservationGate.consume(
                  connection,
                  reservation.reservationId,
                  operationKind,
                  reservation.ownerId,
                  reservation.fenceEpoch,
                  accountedRows,
                  accountedBytes,
                  "realtime"
                )
              VehicleStateExpiryResult(
                referencesExpired,
                accountedRows,
                accountedBytes
              )
            }
            .flatTap(result =>
              reservation.commit(result.accountedRows, result.accountedBytes)
            )
      }.map {
        case Right(result) => result
        case Left(denied)
            if denied.storageAdmissionFailure.exists(_.recoverable) =>
          VehicleStateExpiryResult(
            0,
            0L,
            0L,
            denied.storageAdmissionFailure
          )
        case Left(denied) => throw denied
      }

  private def withRetentionAdmission[A](
      rows: Long,
      bytes: Long
  )(
      operation: (RealtimeStorageReservation, String) => IO[A]
  ): IO[Either[ScheduleImportFailure, A]] =
    def run(recovery: Boolean): IO[Either[ScheduleImportFailure, A]] =
      val operationKind =
        if recovery then "realtime_retention" else "realtime_history"
      val resource =
        if recovery then admission.reserveRetentionRecovery(rows, bytes)
        else admission.reserve(java.util.UUID.randomUUID(), rows, bytes)

      def handleAdmissionFailure(
          error: Throwable
      ): IO[Either[ScheduleImportFailure, A]] =
        error match
          case denied: ScheduleImportFailure
              if denied.storageAdmissionFailure.exists(_.recoverable) =>
            IO.pure(Left(denied))
          case other => IO.raiseError(other)

      cats.effect.Ref.of[IO, Boolean](false).flatMap { operationStarted =>
        resource
          .use { reservation =>
            reservation.beforeWrite.attempt.flatMap {
              case Left(error) => IO.pure(Left(error))
              case Right(_)    =>
                operationStarted.set(true) *>
                  operation(reservation, operationKind).map(Right(_))
            }
          }
          .attempt
          .flatMap {
            case Right(Left(error))  => handleAdmissionFailure(error)
            case Right(Right(value)) => IO.pure(Right(value))
            case Left(error)         =>
              operationStarted.get.flatMap {
                case true  => IO.raiseError(error)
                case false => handleAdmissionFailure(error)
              }
          }
      }

    run(recovery = false).flatMap {
      case Left(denied)
          if denied.storageAdmissionFailure.contains(
            StorageAdmissionFailureKind.CapacityLimited
          ) =>
        run(recovery = true)
      case result => IO.pure(result)
    }

  private def deleteEligibleTripLifecycleDetails(
      connection: Connection,
      maximumRows: Int
  ): Int =
    query(
      connection,
      "SELECT toolycity.delete_eligible_trip_lifecycle_details(?)"
    )(_.setInt(1, maximumRows))(_.getInt(1)).headOption.getOrElse(0)

  private def markTripLifecycleDetailsPurged(
      connection: Connection,
      maximumRows: Int
  ): Int =
    executeUpdate(
      connection,
      """WITH due AS MATERIALIZED (
        |  SELECT lifecycle.lifecycle_id
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  WHERE lifecycle.lifecycle_state = 'finalized'
        |    AND lifecycle.details_eligible_at <= transaction_timestamp()
        |    AND EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |        AND summary.terminal_outcome = lifecycle.terminal_outcome
        |        AND summary.terminal_reason = lifecycle.terminal_reason
        |    )
        |    AND NOT EXISTS (
        |      SELECT 1
        |      FROM toolycity.realtime_trip_instances AS instance
        |      JOIN toolycity.realtime_vehicle_observations AS observation
        |        ON observation.trip_instance_id = instance.trip_instance_id
        |      WHERE instance.provider_id = lifecycle.provider_id
        |        AND instance.dataset_id = lifecycle.dataset_id
        |        AND instance.version_id = lifecycle.version_id
        |        AND instance.trip_id = lifecycle.trip_id
        |        AND instance.service_date = lifecycle.service_date
        |        AND instance.occurrence_kind = lifecycle.occurrence_kind
        |        AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |    )
        |  ORDER BY lifecycle.provider_id, lifecycle.dataset_id,
        |           lifecycle.last_source_feed_id, lifecycle.details_eligible_at,
        |           lifecycle.lifecycle_id
        |  LIMIT ? FOR UPDATE OF lifecycle SKIP LOCKED
        |)
        |UPDATE toolycity.realtime_trip_lifecycle AS lifecycle
        |SET lifecycle_state = 'purged', updated_at = transaction_timestamp()
        |FROM due
        |WHERE lifecycle.lifecycle_id = due.lifecycle_id
        |  AND lifecycle.lifecycle_state = 'finalized'""".stripMargin
    )(_.setInt(1, maximumRows))

  private def deleteExpiredTripLifecycleSummaries(
      connection: Connection,
      maximumRows: Int
  ): Int =
    query(
      connection,
      "SELECT toolycity.delete_expired_trip_lifecycle_summaries(?)"
    )(_.setInt(1, maximumRows))(_.getInt(1)).headOption.getOrElse(0)

  private def deleteExpiredTripLifecycleMarkers(
      connection: Connection,
      maximumRows: Int
  ): Int =
    query(
      connection,
      """WITH due AS MATERIALIZED (
        |  SELECT lifecycle.lifecycle_id, instance.trip_instance_id
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  LEFT JOIN toolycity.realtime_trip_instances AS instance
        |    ON instance.provider_id = lifecycle.provider_id
        |   AND instance.dataset_id = lifecycle.dataset_id
        |   AND instance.version_id = lifecycle.version_id
        |   AND instance.trip_id = lifecycle.trip_id
        |   AND instance.service_date = lifecycle.service_date
        |   AND instance.occurrence_kind = lifecycle.occurrence_kind
        |   AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |       lifecycle.occurrence_start_seconds
        |  WHERE lifecycle.lifecycle_state = 'purged'
        |    AND lifecycle.replay_protection_until <= transaction_timestamp()
        |    AND NOT EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |    )
        |    AND (instance.trip_instance_id IS NULL OR (
        |      NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_vehicle_observations AS observation
        |        WHERE observation.trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        |        WHERE latest.status_trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_typed_entity_state AS current_state
        |        WHERE current_state.trip_instance_id = instance.trip_instance_id
        |      )
        |    ))
        |  ORDER BY lifecycle.replay_protection_until, lifecycle.lifecycle_id
        |  LIMIT ? FOR UPDATE OF lifecycle SKIP LOCKED
        |), removed_lifecycle AS (
        |  DELETE FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  USING due
        |  WHERE lifecycle.lifecycle_id = due.lifecycle_id
        |  RETURNING due.trip_instance_id
        |), removed_instances AS (
        |  DELETE FROM toolycity.realtime_trip_instances AS instance
        |  USING removed_lifecycle
        |  WHERE instance.trip_instance_id = removed_lifecycle.trip_instance_id
        |    AND removed_lifecycle.trip_instance_id IS NOT NULL
        |  RETURNING 1
        |)
        |SELECT count(*)::integer FROM removed_lifecycle""".stripMargin
    )(_.setInt(1, maximumRows))(_.getInt(1)).headOption.getOrElse(0)

  private def tripLifecycleRetentionWorkRemains(
      connection: Connection
  ): Boolean =
    query(
      connection,
      """SELECT EXISTS (
        |  SELECT 1
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  WHERE lifecycle.lifecycle_state = 'finalized'
        |    AND lifecycle.details_eligible_at <= transaction_timestamp()
        |    AND EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |        AND summary.terminal_outcome = lifecycle.terminal_outcome
        |        AND summary.terminal_reason = lifecycle.terminal_reason
        |    )
        |    AND (
        |      EXISTS (
        |        SELECT 1
        |        FROM toolycity.realtime_trip_instances AS instance
        |        JOIN toolycity.realtime_vehicle_observations AS observation
        |          ON observation.trip_instance_id = instance.trip_instance_id
        |        WHERE instance.provider_id = lifecycle.provider_id
        |          AND instance.dataset_id = lifecycle.dataset_id
        |          AND instance.version_id = lifecycle.version_id
        |          AND instance.trip_id = lifecycle.trip_id
        |          AND instance.service_date = lifecycle.service_date
        |          AND instance.occurrence_kind = lifecycle.occurrence_kind
        |          AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |              lifecycle.occurrence_start_seconds
        |          AND NOT EXISTS (
        |            SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        |            WHERE (latest.position_received_at, latest.position_observation_id) =
        |                  (observation.received_at, observation.observation_id)
        |               OR (latest.status_received_at, latest.status_observation_id) =
        |                  (observation.received_at, observation.observation_id)
        |          )
        |      )
        |      OR NOT EXISTS (
        |        SELECT 1
        |        FROM toolycity.realtime_trip_instances AS instance
        |        JOIN toolycity.realtime_vehicle_observations AS observation
        |          ON observation.trip_instance_id = instance.trip_instance_id
        |        WHERE instance.provider_id = lifecycle.provider_id
        |          AND instance.dataset_id = lifecycle.dataset_id
        |          AND instance.version_id = lifecycle.version_id
        |          AND instance.trip_id = lifecycle.trip_id
        |          AND instance.service_date = lifecycle.service_date
        |          AND instance.occurrence_kind = lifecycle.occurrence_kind
        |          AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |              lifecycle.occurrence_start_seconds
        |      )
        |    )
        |) OR EXISTS (
        |  SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |  WHERE summary.expires_at <= transaction_timestamp()
        |    AND EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |      WHERE lifecycle.provider_id = summary.provider_id
        |        AND lifecycle.dataset_id = summary.dataset_id
        |        AND lifecycle.version_id = summary.version_id
        |        AND lifecycle.trip_id = summary.trip_id
        |        AND lifecycle.service_date = summary.service_date
        |        AND lifecycle.occurrence_kind = summary.occurrence_kind
        |        AND lifecycle.occurrence_start_seconds IS NOT DISTINCT FROM
        |            summary.occurrence_start_seconds
        |        AND lifecycle.lifecycle_state = 'purged'
        |    )
        |) OR EXISTS (
        |  SELECT 1
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  LEFT JOIN toolycity.realtime_trip_instances AS instance
        |    ON instance.provider_id = lifecycle.provider_id
        |   AND instance.dataset_id = lifecycle.dataset_id
        |   AND instance.version_id = lifecycle.version_id
        |   AND instance.trip_id = lifecycle.trip_id
        |   AND instance.service_date = lifecycle.service_date
        |   AND instance.occurrence_kind = lifecycle.occurrence_kind
        |   AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |       lifecycle.occurrence_start_seconds
        |  WHERE lifecycle.lifecycle_state = 'purged'
        |    AND lifecycle.replay_protection_until <= transaction_timestamp()
        |    AND NOT EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |    )
        |    AND (instance.trip_instance_id IS NULL OR (
        |      NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_vehicle_observations AS observation
        |        WHERE observation.trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        |        WHERE latest.status_trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_typed_entity_state AS current_state
        |        WHERE current_state.trip_instance_id = instance.trip_instance_id
        |      )
        |    ))
        |) OR EXISTS (
        |  SELECT 1
        |  FROM toolycity.realtime_latest_vehicle_state AS state
        |  WHERE (state.position_observation_id IS NOT NULL
        |         AND state.position_received_at <= clock_timestamp() - interval '300 seconds')
        |     OR (state.status_observation_id IS NOT NULL
        |         AND state.status_received_at <= clock_timestamp() - interval '300 seconds')
        |)""".stripMargin
    )(_ => ())(_.getBoolean(1)).headOption.getOrElse(false)

  private def tripLifecycleRetentionOldestDueAge(
      connection: Connection
  ): Option[Long] =
    query(
      connection,
      """WITH due AS (
        |  SELECT lifecycle.details_eligible_at AS due_at
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  WHERE lifecycle.lifecycle_state = 'finalized'
        |    AND lifecycle.details_eligible_at <= transaction_timestamp()
        |    AND EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |        AND summary.terminal_outcome = lifecycle.terminal_outcome
        |        AND summary.terminal_reason = lifecycle.terminal_reason
        |    )
        |    AND (
        |      EXISTS (
        |        SELECT 1
        |        FROM toolycity.realtime_trip_instances AS instance
        |        JOIN toolycity.realtime_vehicle_observations AS observation
        |          ON observation.trip_instance_id = instance.trip_instance_id
        |        WHERE instance.provider_id = lifecycle.provider_id
        |          AND instance.dataset_id = lifecycle.dataset_id
        |          AND instance.version_id = lifecycle.version_id
        |          AND instance.trip_id = lifecycle.trip_id
        |          AND instance.service_date = lifecycle.service_date
        |          AND instance.occurrence_kind = lifecycle.occurrence_kind
        |          AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |              lifecycle.occurrence_start_seconds
        |          AND NOT EXISTS (
        |            SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        |            WHERE (latest.position_received_at, latest.position_observation_id) =
        |                  (observation.received_at, observation.observation_id)
        |               OR (latest.status_received_at, latest.status_observation_id) =
        |                  (observation.received_at, observation.observation_id)
        |          )
        |      )
        |      OR NOT EXISTS (
        |        SELECT 1
        |        FROM toolycity.realtime_trip_instances AS instance
        |        JOIN toolycity.realtime_vehicle_observations AS observation
        |          ON observation.trip_instance_id = instance.trip_instance_id
        |        WHERE instance.provider_id = lifecycle.provider_id
        |          AND instance.dataset_id = lifecycle.dataset_id
        |          AND instance.version_id = lifecycle.version_id
        |          AND instance.trip_id = lifecycle.trip_id
        |          AND instance.service_date = lifecycle.service_date
        |          AND instance.occurrence_kind = lifecycle.occurrence_kind
        |          AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |              lifecycle.occurrence_start_seconds
        |      )
        |    )
        |  UNION ALL
        |  SELECT lifecycle.replay_protection_until AS due_at
        |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |  LEFT JOIN toolycity.realtime_trip_instances AS instance
        |    ON instance.provider_id = lifecycle.provider_id
        |   AND instance.dataset_id = lifecycle.dataset_id
        |   AND instance.version_id = lifecycle.version_id
        |   AND instance.trip_id = lifecycle.trip_id
        |   AND instance.service_date = lifecycle.service_date
        |   AND instance.occurrence_kind = lifecycle.occurrence_kind
        |   AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
        |       lifecycle.occurrence_start_seconds
        |  WHERE lifecycle.lifecycle_state = 'purged'
        |    AND replay_protection_until <= transaction_timestamp()
        |    AND NOT EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
        |      WHERE summary.provider_id = lifecycle.provider_id
        |        AND summary.dataset_id = lifecycle.dataset_id
        |        AND summary.version_id = lifecycle.version_id
        |        AND summary.trip_id = lifecycle.trip_id
        |        AND summary.service_date = lifecycle.service_date
        |        AND summary.occurrence_kind = lifecycle.occurrence_kind
        |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |            lifecycle.occurrence_start_seconds
        |    )
        |    AND (instance.trip_instance_id IS NULL OR (
        |      NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_vehicle_observations AS observation
        |        WHERE observation.trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
        |        WHERE latest.status_trip_instance_id = instance.trip_instance_id
        |      )
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_typed_entity_state AS current_state
        |        WHERE current_state.trip_instance_id = instance.trip_instance_id
        |      )
        |    ))
        |  UNION ALL
        |  SELECT summary.expires_at AS due_at
        |  FROM toolycity.realtime_trip_summary AS summary
        |  WHERE summary.expires_at <= transaction_timestamp()
        |    AND EXISTS (
        |      SELECT 1 FROM toolycity.realtime_trip_lifecycle AS lifecycle
        |      WHERE lifecycle.provider_id = summary.provider_id
        |        AND lifecycle.dataset_id = summary.dataset_id
        |        AND lifecycle.version_id = summary.version_id
        |        AND lifecycle.trip_id = summary.trip_id
        |        AND lifecycle.service_date = summary.service_date
        |        AND lifecycle.occurrence_kind = summary.occurrence_kind
        |        AND lifecycle.occurrence_start_seconds IS NOT DISTINCT FROM
        |            summary.occurrence_start_seconds
        |        AND lifecycle.lifecycle_state = 'purged'
        |    )
        |  UNION ALL
        |  SELECT LEAST(
        |    CASE WHEN state.position_observation_id IS NOT NULL
        |      THEN state.position_received_at + interval '300 seconds'
        |      ELSE 'infinity'::timestamptz END,
        |    CASE WHEN state.status_observation_id IS NOT NULL
        |      THEN state.status_received_at + interval '300 seconds'
        |      ELSE 'infinity'::timestamptz END
        |  ) AS due_at
        |  FROM toolycity.realtime_latest_vehicle_state AS state
        |  WHERE (state.position_observation_id IS NOT NULL
        |         AND state.position_received_at <= transaction_timestamp() - interval '300 seconds')
        |     OR (state.status_observation_id IS NOT NULL
        |         AND state.status_received_at <= transaction_timestamp() - interval '300 seconds')
        |)
        |SELECT CASE WHEN min(due_at) IS NULL THEN NULL
        |  ELSE floor(greatest(0, extract(epoch FROM
        |    (transaction_timestamp() - min(due_at)))))::bigint END
        |FROM due""".stripMargin
    )(_ => ()) { result =>
      Option(result.getObject(1)).map(_ => result.getLong(1))
    }.headOption.flatten

  private def markDueTripLifecyclesStale(
      maximumRows: Int,
      policy: TripLifecyclePolicy
  ): IO[Int] =
    transactions.transaction { connection =>
      executeUpdate(
        connection,
        """WITH due AS MATERIALIZED (
          |  SELECT lifecycle_id
          |  FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'active'
          |    AND COALESCE(last_actual_at, tracking_started_at)
          |        <= transaction_timestamp()
          |             - (?::double precision * interval '1 microsecond')
          |  ORDER BY COALESCE(last_actual_at, tracking_started_at), lifecycle_id
          |  LIMIT ? FOR UPDATE SKIP LOCKED
          |)
          |UPDATE toolycity.realtime_trip_lifecycle AS lifecycle
          |SET lifecycle_state = 'stale', updated_at = transaction_timestamp()
          |FROM due
          |WHERE lifecycle.lifecycle_id = due.lifecycle_id
          |  AND lifecycle.lifecycle_state = 'active'
          |  AND COALESCE(lifecycle.last_actual_at, lifecycle.tracking_started_at)
          |      <= transaction_timestamp()
          |           - (?::double precision * interval '1 microsecond')""".stripMargin
      ) { statement =>
        statement.setLong(1, durationMicros(policy.staleAfter))
        statement.setInt(2, maximumRows)
        statement.setLong(3, durationMicros(policy.staleAfter))
      }
    }

  private def expireInactiveTripLifecycles(
      maximumRows: Int,
      policy: TripLifecyclePolicy
  ): IO[Int] =
    transactions.transaction { connection =>
      executeUpdate(
        connection,
        """WITH decision AS MATERIALIZED (
          |  SELECT transaction_timestamp() AS accepted_at
          |), due AS MATERIALIZED (
          |  SELECT lifecycle.lifecycle_id
          |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
          |  CROSS JOIN decision
          |  WHERE lifecycle.lifecycle_state IN ('active', 'stale')
          |    AND COALESCE(lifecycle.last_actual_at, lifecycle.tracking_started_at)
          |        <= decision.accepted_at
          |             - (?::double precision * interval '1 microsecond')
          |    AND GREATEST(
          |          lifecycle.tracking_started_at
          |            + (?::double precision * interval '1 microsecond'),
          |          COALESCE(lifecycle.planned_end_at
          |              + (?::double precision * interval '1 microsecond'),
          |            lifecycle.tracking_started_at
          |              + (?::double precision * interval '1 microsecond'))
          |        ) <= decision.accepted_at
          |  ORDER BY GREATEST(
          |    lifecycle.tracking_started_at
          |      + (?::double precision * interval '1 microsecond'),
          |    COALESCE(lifecycle.planned_end_at
          |        + (?::double precision * interval '1 microsecond'),
          |      lifecycle.tracking_started_at
          |        + (?::double precision * interval '1 microsecond'))
          |  ), lifecycle.lifecycle_id
          |  LIMIT ? FOR UPDATE OF lifecycle SKIP LOCKED
          |)
          |UPDATE toolycity.realtime_trip_lifecycle AS lifecycle
          |SET lifecycle_state = 'terminal',
          |    terminal_outcome = 'expired',
          |    terminal_reason = 'inactive_expiry',
          |    terminal_at = decision.accepted_at,
          |    terminal_event_id = NULL,
          |    terminal_accepted_at = decision.accepted_at,
          |    terminal_cutoff_at = decision.accepted_at + interval '30 minutes',
          |    terminal_source_dataset_id = NULL,
          |    terminal_source_feed_id = NULL,
          |    terminal_source_scope_id = NULL,
          |    terminal_source_namespace_kind = NULL,
          |    terminal_source_namespace_value = NULL,
          |    updated_at = decision.accepted_at
          |FROM due CROSS JOIN decision
          |WHERE lifecycle.lifecycle_id = due.lifecycle_id
          |  AND lifecycle.lifecycle_state IN ('active', 'stale')
          |  AND COALESCE(lifecycle.last_actual_at, lifecycle.tracking_started_at)
          |      <= decision.accepted_at
          |           - (?::double precision * interval '1 microsecond')
          |  AND GREATEST(
          |        lifecycle.tracking_started_at
          |          + (?::double precision * interval '1 microsecond'),
          |        COALESCE(lifecycle.planned_end_at
          |            + (?::double precision * interval '1 microsecond'),
          |          lifecycle.tracking_started_at
          |            + (?::double precision * interval '1 microsecond'))
          |      ) <= decision.accepted_at""".stripMargin
      ) { statement =>
        statement.setLong(1, durationMicros(policy.staleAfter))
        statement.setLong(2, durationMicros(policy.maximumActiveAge))
        statement.setLong(3, durationMicros(policy.delayedServiceGrace))
        statement.setLong(4, durationMicros(policy.maximumActiveAge))
        statement.setLong(5, durationMicros(policy.maximumActiveAge))
        statement.setLong(6, durationMicros(policy.delayedServiceGrace))
        statement.setLong(7, durationMicros(policy.maximumActiveAge))
        statement.setInt(8, maximumRows)
        statement.setLong(9, durationMicros(policy.staleAfter))
        statement.setLong(10, durationMicros(policy.maximumActiveAge))
        statement.setLong(11, durationMicros(policy.delayedServiceGrace))
        statement.setLong(12, durationMicros(policy.maximumActiveAge))
      }
    }

  private def countLifecycleWorkRemains(
      policy: TripLifecyclePolicy
  ): IO[Boolean] =
    transactions.transaction { connection =>
      query(
        connection,
        """SELECT EXISTS (
          |  SELECT 1 FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'active'
          |    AND COALESCE(last_actual_at, tracking_started_at)
          |        <= transaction_timestamp()
          |             - (?::double precision * interval '1 microsecond')
          |) OR EXISTS (
          |  SELECT 1 FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state IN ('active', 'stale')
          |    AND COALESCE(last_actual_at, tracking_started_at)
          |        <= transaction_timestamp()
          |             - (?::double precision * interval '1 microsecond')
          |    AND GREATEST(
          |          tracking_started_at
          |            + (?::double precision * interval '1 microsecond'),
          |          COALESCE(planned_end_at
          |              + (?::double precision * interval '1 microsecond'),
          |            tracking_started_at
          |              + (?::double precision * interval '1 microsecond'))
          |        ) <= transaction_timestamp()
          |) OR EXISTS (
          |  SELECT 1 FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'terminal'
          |    AND terminal_cutoff_at <= transaction_timestamp()
          |)""".stripMargin
      ) { statement =>
        statement.setLong(1, durationMicros(policy.staleAfter))
        statement.setLong(2, durationMicros(policy.staleAfter))
        statement.setLong(3, durationMicros(policy.maximumActiveAge))
        statement.setLong(4, durationMicros(policy.delayedServiceGrace))
        statement.setLong(5, durationMicros(policy.maximumActiveAge))
      }(_.getBoolean(1)).headOption.getOrElse(false)
    }

  private def lifecycleOldestDueAgeSeconds(
      policy: TripLifecyclePolicy
  ): IO[Option[Long]] =
    transactions.transaction { connection =>
      query(
        connection,
        """WITH due AS (
          |  SELECT COALESCE(last_actual_at, tracking_started_at)
          |           + (?::double precision * interval '1 microsecond') AS due_at
          |  FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'active'
          |    AND COALESCE(last_actual_at, tracking_started_at)
          |        <= transaction_timestamp()
          |             - (?::double precision * interval '1 microsecond')
          |  UNION ALL
          |  SELECT GREATEST(
          |           tracking_started_at
          |             + (?::double precision * interval '1 microsecond'),
          |           COALESCE(planned_end_at
          |               + (?::double precision * interval '1 microsecond'),
          |             tracking_started_at
          |               + (?::double precision * interval '1 microsecond'))
          |         ) AS due_at
          |  FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state IN ('active', 'stale')
          |    AND COALESCE(last_actual_at, tracking_started_at)
          |        <= transaction_timestamp()
          |             - (?::double precision * interval '1 microsecond')
          |    AND GREATEST(
          |          tracking_started_at
          |            + (?::double precision * interval '1 microsecond'),
          |          COALESCE(planned_end_at
          |              + (?::double precision * interval '1 microsecond'),
          |            tracking_started_at
          |              + (?::double precision * interval '1 microsecond'))
          |        ) <= transaction_timestamp()
          |  UNION ALL
          |  SELECT terminal_cutoff_at AS due_at
          |  FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'terminal'
          |    AND terminal_cutoff_at <= transaction_timestamp()
          |)
          |SELECT CASE WHEN min(due_at) IS NULL THEN NULL
          |  ELSE floor(greatest(0, extract(epoch FROM
          |    (transaction_timestamp() - min(due_at)))))::bigint END
          |FROM due""".stripMargin
      ) { statement =>
        statement.setLong(1, durationMicros(policy.staleAfter))
        statement.setLong(2, durationMicros(policy.staleAfter))
        statement.setLong(3, durationMicros(policy.maximumActiveAge))
        statement.setLong(4, durationMicros(policy.delayedServiceGrace))
        statement.setLong(5, durationMicros(policy.maximumActiveAge))
        statement.setLong(6, durationMicros(policy.staleAfter))
        statement.setLong(7, durationMicros(policy.maximumActiveAge))
        statement.setLong(8, durationMicros(policy.delayedServiceGrace))
        statement.setLong(9, durationMicros(policy.maximumActiveAge))
      } { result =>
        Option(result.getObject(1)).map(_ => result.getLong(1))
      }.headOption.flatten
    }

  private def durationMicros(value: java.time.Duration): Long =
    Math.addExact(
      Math.multiplyExact(value.getSeconds, 1_000_000L),
      value.getNano / 1000L
    )

  private def writeAdmittedSnapshot(
      connection: Connection,
      snapshot: FeedSnapshot[VehicleObservation],
      updateMode: SnapshotUpdateMode,
      records: Vector[AdmittedFeedRecord[VehicleObservation]],
      ensuredPartitionDays: scala.collection.mutable.Set[LocalDate],
      authorizedScopeId: Option[Long] = None
  ): (RealtimeWriteResult, Vector[(String, String, String, Long)]) =
    val scopeId = authorizedScopeId.getOrElse {
      val requirements =
        requiredIdentityRoles(records).toVector.sortBy { requirement =>
          val (kind, value) = namespace(requirement.namespace)
          (
            kind,
            value,
            requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
          )
        }
      val admittedScopeId = lockAndAdmitSnapshotScope(
        connection,
        snapshot.scope,
        Some(updateMode)
      )
      requirements.foreach { requirement =>
        lockIdentityAuthorization(connection, snapshot.scope, requirement)
      }
      admittedScopeId
    }
    var positionsApplied = 0
    var statusesApplied = 0
    var staleWrites = 0
    var orderingUnavailable = 0
    var anonymous = 0
    var newVehicleIdentities = 0
    val newIdentityScopeCounts =
      scala.collection.mutable.LinkedHashMap.empty[
        (String, String, String),
        Long
      ]
    val changedVehicles =
      scala.collection.mutable.LinkedHashSet.empty[VehicleId]

    records.foreach { record =>
      val observation = record.value
      val metadata = observation.metadata
      requireTimestampPrecision(metadata.observedAt)
      requireTimestampPrecision(metadata.publishedAt)
      requireTimestampPrecision(Some(metadata.receivedAt))
      requireTimestampPrecision(snapshot.publishedAt)
      requireTimestampPrecision(Some(snapshot.receivedAt))
      requireLocalTimestampPrecision(metadata.unresolvedObservedAt)

      val receivedDay = metadata.receivedAt.atZone(ZoneOffset.UTC).toLocalDate
      if !ensuredPartitionDays.contains(receivedDay) then
        if !ensurePartition(connection, metadata.receivedAt) then
          throw new RealtimePersistenceRejected(PartitionOutOfRange)
        ensuredPartitionDays.add(receivedDay)

      observation.vehicleId match
        case Some(vehicleId) =>
          if putVehicleIdentity(connection, vehicleId, metadata.receivedAt) then
            newVehicleIdentities += 1
            val (kind, value) = namespace(vehicleId.namespace)
            val scope = (vehicleId.namespace.providerId.value, kind, value)
            newIdentityScopeCounts.update(
              scope,
              Math.addExact(newIdentityScopeCounts.getOrElse(scope, 0L), 1L)
            )
        case None => anonymous += 1

      val tripInstanceId = observation.tripReference.flatMap { reference =>
        reference.status match
          case TripReferenceStatus.Resolved(key) =>
            Some(putTripInstance(connection, key, reference))
          case _ => None
      }
      val observationId = insertObservation(
        connection,
        snapshot,
        scopeId,
        record,
        tripInstanceId
      )

      observation match
        case positioned: PositionedVehicleObservation =>
          positioned.vehicleId match
            case Some(vehicleId) =>
              positioned.metadata.observedAt match
                case Some(observedAt) =>
                  if putLatestPosition(
                      connection,
                      vehicleId,
                      positioned,
                      observationId,
                      tripInstanceId,
                      observedAt
                    )
                  then
                    positionsApplied += 1
                    changedVehicles += vehicleId
                  else staleWrites += 1
                  if hasStatus(positioned) && putLatestStatus(
                      connection,
                      vehicleId,
                      positioned,
                      observationId,
                      tripInstanceId,
                      observedAt
                    )
                  then
                    statusesApplied += 1
                    changedVehicles += vehicleId
                case None => orderingUnavailable += 1
            case None => ()
        case positionless: PositionlessVehicleUpdate =>
          positionless.vehicleId match
            case Some(vehicleId) if hasStatus(positionless) =>
              positionless.metadata.observedAt match
                case Some(observedAt) =>
                  if putLatestStatus(
                      connection,
                      vehicleId,
                      positionless,
                      observationId,
                      tripInstanceId,
                      observedAt
                    )
                  then
                    statusesApplied += 1
                    changedVehicles += vehicleId
                  else staleWrites += 1
                case None => orderingUnavailable += 1
            case _ => ()
    }

    changedVehicles.foreach(vehicle =>
      persistProjectionIntent(connection, vehicle)
    )

    (
      RealtimeWriteResult(
        records.size,
        positionsApplied,
        statusesApplied,
        staleWrites,
        orderingUnavailable,
        anonymous,
        changedVehicles.toVector,
        newVehicleIdentities
      ),
      newIdentityScopeCounts.toVector.map {
        case ((providerId, kind, value), count) =>
          (providerId, kind, value, count)
      }
    )

  def processVehicleEvent(
      snapshot: FeedSnapshot[VehicleObservation],
      identity: RealtimeEventIdentity
  ): IO[RealtimeProcessingOutcome] =
    processVehicleEventsBatch(Vector(snapshot -> identity)).map(_.head)

  private final case class PreparedVehicleEvent(
      snapshot: FeedSnapshot[VehicleObservation],
      identity: RealtimeEventIdentity,
      updateMode: SnapshotUpdateMode,
      records: Vector[AdmittedFeedRecord[VehicleObservation]],
      validated: ValidatedRealtimeEventIdentity
  )

  def processVehicleEventsBatch(
      events: Vector[(FeedSnapshot[VehicleObservation], RealtimeEventIdentity)]
  ): IO[Vector[RealtimeProcessingOutcome]] =
    if events == null || events.size > RealtimeRepository.VehicleEventBatchLimit
    then
      IO.raiseError(
        new IllegalArgumentException("vehicle event batch size is invalid")
      )
    else if events.isEmpty then IO.pure(Vector.empty)
    else
      events.traverse { case (snapshot, identity) =>
        prepareVehicleEvent(snapshot, identity)
      } match
        case Left(error)     => IO.raiseError(error)
        case Right(prepared) =>
          val laneGroups = prepared
            .groupBy(event => storageLane(event.identity))
            .toVector
            .sortBy(_._1)
          // Reserve each partition batch as one unit. Acquiring one lease per
          // event can hold a partial batch while waiting for the rest of that
          // batch, preventing its own lane pool from being replenished.
          laneGroups
            .traverse { case (lane, laneEvents) =>
              admission
                .reservePooled(
                  13L * laneEvents.size,
                  73728L * laneEvents.size,
                  lane
                )
                .map(lane -> _)
            }
            .use { laneReservations =>
              val reservationsByLane = laneReservations.toMap
              transactions
                .transaction { connection =>
                  // Authorization rows are held FOR SHARE through this transaction.
                  // Reuse is safe only for an identical scope, mode, and role set.
                  val scopeAuthorizationCache =
                    scala.collection.mutable.HashMap.empty[
                      VehicleScopeAuthorizationKey,
                      Long
                    ]
                  val ensuredPartitionDays =
                    scala.collection.mutable.HashSet.empty[LocalDate]
                  prepared
                    .groupBy(vehicleScopeAuthorizationKey)
                    .toVector
                    .sortBy { case (key, _) =>
                      vehicleScopeAuthorizationSortKey(key)
                    }
                    .foreach { case (key, eventsForAuthorization) =>
                      val representative = eventsForAuthorization.head
                      scopeAuthorizationCache.put(
                        key,
                        measuredDatabaseStage(
                          "realtime_vehicle_scope_authorization"
                        ) {
                          lockAndAuthorizeVehicleSnapshot(
                            connection,
                            representative.snapshot,
                            representative.records
                          )
                        }
                      )
                    }
                  val batchAdvisoryKeys = prepared.flatMap { event =>
                    val (transportKey, logicalKey) = receiptIdentityLockKeys(
                      event.snapshot,
                      event.validated
                    )
                    val lifecycleKey = event.records.head.value.tripReference
                      .flatMap { reference =>
                        reference.status match
                          case TripReferenceStatus.Resolved(key) =>
                            Some(tripLifecycleIdentity(key))
                          case _ => None
                      }
                    Vector(transportKey, logicalKey) ++ lifecycleKey
                  }
                  measuredDatabaseStage(
                    "realtime_batch_advisory_lock_acquisition"
                  ) {
                    lockRealtimeAdvisoryKeys(connection, batchAdvisoryKeys)
                  }
                  val identityCapacityIncrements =
                    scala.collection.mutable.ArrayBuffer.empty[
                      (String, String, String, Long)
                    ]
                  val receiptCapacityCharges =
                    scala.collection.mutable.HashMap.empty[
                      (Int, RealtimeReceiptCapacityLane),
                      (Int, Long)
                    ]
                  val storageReservationCharges =
                    scala.collection.mutable.HashMap.empty[
                      java.util.UUID,
                      (RealtimeStorageReservation, Long, Long)
                    ]
                  val outcomes = prepared.map { event =>
                    processVehicleEventInTransaction(
                      connection,
                      event,
                      reservationsByLane(storageLane(event.identity)),
                      scopeAuthorizationCache,
                      ensuredPartitionDays,
                      receiptCapacityCharges,
                      identityCapacityIncrements,
                      storageReservationCharges
                    )
                  }
                  applyStorageReservationCharges(
                    connection,
                    storageReservationCharges
                  )
                  reserveVehicleReceiptCapacity(
                    connection,
                    receiptCapacityCharges
                  )
                  if identityCapacityIncrements.nonEmpty then
                    measuredDatabaseStage(
                      "realtime_vehicle_identity_capacity"
                    ) {
                      reserveVehicleIdentityCapacity(
                        connection,
                        identityCapacityIncrements.toVector
                      )
                    }
                  outcomes
                }
                .flatTap(_ =>
                  laneReservations.traverse_ { case (_, reservation) =>
                    reservation.commit(0L, 0L)
                  }
                )
            }

  private def prepareVehicleEvent(
      snapshot: FeedSnapshot[VehicleObservation],
      identity: RealtimeEventIdentity
  ): Either[Throwable, PreparedVehicleEvent] =
    validateSnapshot(snapshot) match
      case Left(kind) => Left(new RealtimePersistenceRejected(kind))
      case Right(Some((updateMode, records))) if records.size == 1 =>
        RealtimeEventIdentityValidation.validate(snapshot, identity) match
          case Some(validated) =>
            Right(
              PreparedVehicleEvent(
                snapshot,
                identity,
                updateMode,
                records,
                validated
              )
            )
          case None =>
            Left(
              new IllegalArgumentException(
                "realtime event identity is invalid"
              )
            )
      case Right(_) =>
        Left(new RealtimePersistenceRejected(UnsupportedSnapshotMutation))

  private def processVehicleEventInTransaction(
      connection: Connection,
      event: PreparedVehicleEvent,
      reservation: RealtimeStorageReservation,
      scopeAuthorizationCache: scala.collection.mutable.Map[
        VehicleScopeAuthorizationKey,
        Long
      ],
      ensuredPartitionDays: scala.collection.mutable.Set[LocalDate],
      receiptCapacityCharges: ReceiptCapacityCharges,
      identityCapacityIncrements: scala.collection.mutable.ArrayBuffer[
        (String, String, String, Long)
      ],
      storageReservationCharges: StorageReservationCharges
  ): RealtimeProcessingOutcome =
    val snapshot = event.snapshot
    val records = event.records
    val validated = event.validated
    val authorizationKey = vehicleScopeAuthorizationKey(event)
    val scopeId = scopeAuthorizationCache.getOrElse(
      authorizationKey,
      throw new IllegalStateException(
        "vehicle batch authorization was not prepared"
      )
    )
    val eventDecision = measuredDatabaseStage(
      "realtime_vehicle_receipt_decision"
    ) {
      vehicleEventDecision(
        connection,
        snapshot,
        validated,
        records.head.value.metadata.observedAt
      )
    }
    eventDecision.transport match
      case ExistingRealtimeReceipt.Durable(outcome) =>
        StorageReservationGate.assertActive(
          connection,
          reservation.reservationId,
          "realtime_history",
          reservation.ownerId,
          reservation.fenceEpoch
        )
        outcome
      case ExistingRealtimeReceipt.RecordConflict =>
        consumeReceiptGrowth(
          connection,
          reservation,
          rows = 1L,
          bytes = RealtimeReceiptLimits.RowBytes,
          storageReservationCharges = Some(storageReservationCharges)
        )
        insertVehicleEventReceipt(
          connection,
          snapshot,
          validated,
          "conflict",
          expiresAt = terminalReceiptExpiry(connection),
          receiptCapacityCharges = receiptCapacityCharges
        )
        RealtimeProcessingOutcome.Conflict
      case ExistingRealtimeReceipt.New =>
        eventDecision.terminalOutcome match
          case Some(outcome) =>
            consumeReceiptGrowth(
              connection,
              reservation,
              rows = 1L,
              bytes = RealtimeReceiptLimits.RowBytes,
              storageReservationCharges = Some(storageReservationCharges)
            )
            insertVehicleEventReceipt(
              connection,
              snapshot,
              validated,
              outcome,
              expiresAt = terminalReceiptExpiry(connection),
              receiptCapacityCharges = receiptCapacityCharges
            )
            processingOutcome(outcome)
          case None =>
            eventDecision.logicalFingerprint match
              case Some(existingFingerprint)
                  if existingFingerprint == validated.canonicalFingerprint =>
                consumeReceiptGrowth(
                  connection,
                  reservation,
                  rows = 1L,
                  bytes = RealtimeReceiptLimits.RowBytes,
                  storageReservationCharges = Some(storageReservationCharges)
                )
                insertVehicleEventReceipt(
                  connection,
                  snapshot,
                  validated,
                  "duplicate",
                  expiresAt = validated.appendedAt.plusSeconds(
                    RealtimeReceiptLimits.vehicleRetentionSeconds
                  ),
                  receiptCapacityCharges = receiptCapacityCharges
                )
                RealtimeProcessingOutcome.Duplicate
              case Some(_) =>
                consumeReceiptGrowth(
                  connection,
                  reservation,
                  rows = 1L,
                  bytes = RealtimeReceiptLimits.RowBytes,
                  storageReservationCharges = Some(storageReservationCharges)
                )
                insertVehicleEventReceipt(
                  connection,
                  snapshot,
                  validated,
                  "conflict",
                  expiresAt = terminalReceiptExpiry(connection),
                  receiptCapacityCharges = receiptCapacityCharges
                )
                RealtimeProcessingOutcome.Conflict
              case None =>
                processNewVehicleEvent(
                  connection,
                  snapshot,
                  event.updateMode,
                  records,
                  scopeId,
                  validated,
                  reservation,
                  ensuredPartitionDays,
                  receiptCapacityCharges,
                  identityCapacityIncrements,
                  storageReservationCharges
                )

  private def processNewVehicleEvent(
      connection: Connection,
      snapshot: FeedSnapshot[VehicleObservation],
      updateMode: SnapshotUpdateMode,
      records: Vector[AdmittedFeedRecord[VehicleObservation]],
      scopeId: Long,
      identity: ValidatedRealtimeEventIdentity,
      reservation: RealtimeStorageReservation,
      ensuredPartitionDays: scala.collection.mutable.Set[LocalDate],
      receiptCapacityCharges: ReceiptCapacityCharges,
      capacityIncrements: scala.collection.mutable.ArrayBuffer[
        (String, String, String, Long)
      ],
      storageReservationCharges: StorageReservationCharges
  ): RealtimeProcessingOutcome =
    val observation = records.head.value
    val lifecycleKey = observation.tripReference.flatMap { reference =>
      reference.status match
        case TripReferenceStatus.Resolved(key) => Some(key)
        case _                                 => None
    }
    val lifecycleState = lifecycleKey.flatMap(key =>
      readTripLifecycleState(connection, key, lockRow = true)
    )
    val acceptedAt = lifecycleKey.map { _ =>
      query(connection, "SELECT transaction_timestamp()")(_ => ())(
        _.getTimestamp(1).toInstant
      ).head
    }
    val acceptedByLifecycle = lifecycleKey match
      case None      => true
      case Some(key) =>
        val acceptedAtValue = acceptedAt.getOrElse(
          throw new IllegalStateException(
            "resolved trip lifecycle is missing its persistence timestamp"
          )
        )
        lifecycleState match
          case Some(state) =>
            lifecycleAccepts(
              state,
              observation.metadata.observedAt,
              acceptedAtValue
            )
          case None =>
            TripLifecycleReplayEligibility.acceptsUnseenInstance(
              key,
              acceptedAtValue
            )

    if !acceptedByLifecycle then
      consumeReceiptGrowth(
        connection,
        reservation,
        rows = 1L,
        bytes = RealtimeReceiptLimits.RowBytes,
        storageReservationCharges = Some(storageReservationCharges)
      )
      insertVehicleEventReceipt(
        connection,
        snapshot,
        identity,
        "permanently_rejected",
        expiresAt = terminalReceiptExpiry(connection),
        receiptCapacityCharges = receiptCapacityCharges
      )
      RealtimeProcessingOutcome.PermanentlyRejected
    else
      consumeReceiptGrowth(
        connection,
        reservation,
        rows = 8L,
        bytes = 2L * RealtimeReceiptLimits.RowBytes + 24L * 1024L,
        storageReservationCharges = Some(storageReservationCharges)
      )
      measuredDatabaseStage("realtime_logical_identity_insert") {
        insertLogicalMeasurement(connection, snapshot, identity)
      }
      val (write, identityCapacityIncrements) =
        measuredDatabaseStage("realtime_vehicle_snapshot_write") {
          writeAdmittedSnapshot(
            connection,
            snapshot,
            updateMode,
            records,
            ensuredPartitionDays,
            Some(scopeId)
          )
        }
      capacityIncrements ++= identityCapacityIncrements
      if write.newVehicleIdentities > 0 then
        accumulateStorageReservationCharge(
          storageReservationCharges,
          reservation,
          rows = 4L * write.newVehicleIdentities,
          bytes = 32768L * write.newVehicleIdentities
        )
      persistTripLifecycleObservation(
        connection,
        scopeId,
        observation,
        identity,
        lifecycleKey,
        lifecycleState,
        acceptedAt,
        reservation,
        storageReservationCharges
      )
      val storedOutcome =
        if write.changedVehicles.isEmpty &&
          write.olderOrConflictingLatestWrites > 0
        then "stale"
        else "applied"
      insertVehicleEventReceipt(
        connection,
        snapshot,
        identity,
        storedOutcome,
        expiresAt = identity.appendedAt.plusSeconds(
          RealtimeReceiptLimits.vehicleRetentionSeconds
        ),
        receiptCapacityCharges = receiptCapacityCharges,
        capacityRows = 2,
        capacityBytes = 2L * RealtimeReceiptLimits.RowBytes
      )
      if storedOutcome == "stale" then RealtimeProcessingOutcome.Stale
      else RealtimeProcessingOutcome.Applied(write)

  private def lockTripLifecycleIdentities(
      connection: Connection,
      keys: Iterable[TripInstanceKey]
  ): Unit =
    lockRealtimeAdvisoryKeys(
      connection,
      keys.iterator.map(tripLifecycleIdentity).toVector
    )

  private def tripLifecycleIdentity(key: TripInstanceKey): String =
    val occurrence = key.occurrence match
      case TripOccurrence.Scheduled       => "scheduled|-"
      case TripOccurrence.Frequency(time) => s"frequency|${time.seconds}"
    Vector(
      key.trip.scheduleVersionId.datasetId.providerId.value,
      key.trip.scheduleVersionId.datasetId.value,
      key.trip.scheduleVersionId.value,
      key.trip.tripId.value,
      key.serviceDate.value.toString,
      occurrence
    ).map(value => s"${value.length}:$value").mkString("|")

  private def readTripLifecycleState(
      connection: Connection,
      key: TripInstanceKey,
      lockRow: Boolean
  ): Option[StoredTripLifecycleState] =
    val lock = if lockRow then " FOR UPDATE" else ""
    val (occurrenceKind, occurrenceStart) = key.occurrence match
      case TripOccurrence.Scheduled       => ("scheduled", None)
      case TripOccurrence.Frequency(time) => ("frequency", Some(time.seconds))
    query(
      connection,
      s"""SELECT lifecycle_state, tracking_started_at,
         |       terminal_outcome, terminal_at,
         |       terminal_cutoff_at, last_actual_at, last_stop_sequence,
         |       last_stop_id, last_stop_observed_at
         |FROM toolycity.realtime_trip_lifecycle
         |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
         |  AND trip_id = ? AND service_date = ? AND occurrence_kind = ?
         |  AND occurrence_start_seconds IS NOT DISTINCT FROM ?$lock""".stripMargin
    ) { statement =>
      bindTripLifecycleKey(statement, key, occurrenceKind, occurrenceStart)
    } { result =>
      StoredTripLifecycleState(
        result.getString(1),
        result.getTimestamp(2).toInstant,
        Option(result.getString(3)),
        Option(result.getTimestamp(4)).map(_.toInstant),
        Option(result.getTimestamp(5)).map(_.toInstant),
        Option(result.getTimestamp(6)).map(_.toInstant),
        Option(result.getObject(7)).map(_ => result.getLong(7)),
        Option(result.getString(8)),
        Option(result.getTimestamp(9)).map(_.toInstant)
      )
    }.headOption

  private def bindTripLifecycleKey(
      statement: PreparedStatement,
      key: TripInstanceKey,
      occurrenceKind: String,
      occurrenceStart: Option[Long],
      startIndex: Int = 1
  ): Unit =
    statement.setString(
      startIndex,
      key.trip.scheduleVersionId.datasetId.providerId.value
    )
    statement.setString(
      startIndex + 1,
      key.trip.scheduleVersionId.datasetId.value
    )
    statement.setString(startIndex + 2, key.trip.scheduleVersionId.value)
    statement.setString(startIndex + 3, key.trip.tripId.value)
    statement.setObject(startIndex + 4, key.serviceDate.value)
    statement.setString(startIndex + 5, occurrenceKind)
    setOptionalLong(statement, startIndex + 6, occurrenceStart)

  private def lifecycleAccepts(
      state: StoredTripLifecycleState,
      observedAt: Option[Instant],
      acceptedAt: Instant
  ): Boolean =
    state.state match
      case "active" | "stale" => true
      case "terminal"         =>
        state.terminalOutcome.contains("completed") &&
        state.terminalAt.exists(terminalAt =>
          observedAt.exists(value => !value.isAfter(terminalAt))
        ) && state.terminalCutoffAt.exists(cutoff =>
          acceptedAt.isBefore(cutoff)
        )
      case _ => false

  private def persistTripLifecycleObservation(
      connection: Connection,
      scopeId: Long,
      observation: VehicleObservation,
      identity: ValidatedRealtimeEventIdentity,
      lifecycleKey: Option[TripInstanceKey],
      lifecycleState: Option[StoredTripLifecycleState],
      acceptedAt: Option[Instant],
      reservation: RealtimeStorageReservation,
      storageReservationCharges: StorageReservationCharges
  ): Unit =
    (observation, lifecycleKey) match
      case (value, Some(key)) =>
        val persistedAt = acceptedAt.getOrElse(
          throw new IllegalStateException(
            "resolved trip lifecycle is missing its persistence timestamp"
          )
        )
        value match
          case positioned: PositionedVehicleObservation
              if positioned.positionEvidence == PositionEvidence.Observed =>
            val observedAt = positioned.metadata.observedAt
            val stopProgress = for
              sequence <- positioned.stopSequence
              stopId <- positioned.stopId
              timestamp <- observedAt
            yield (sequence.value, stopId.value, timestamp)
            val terminalStop = stopProgress.exists {
              case (sequence, stopId, _) =>
                isTerminalScheduleStop(connection, key, sequence, stopId)
            }
            consumeReceiptGrowth(
              connection,
              reservation,
              rows = 1L,
              bytes = 8192L,
              storageReservationCharges = Some(storageReservationCharges)
            )
            upsertTripLifecycleObservation(
              connection,
              scopeId,
              key,
              positioned,
              identity,
              stopProgress,
              terminalStop,
              lifecycleState,
              persistedAt
            )
          case _ if lifecycleState.isEmpty =>
            consumeReceiptGrowth(
              connection,
              reservation,
              rows = 1L,
              bytes = 4096L,
              storageReservationCharges = Some(storageReservationCharges)
            )
            insertInitialTripLifecycleCoverage(
              connection,
              scopeId,
              key,
              value.metadata.source,
              identity.eventId,
              persistedAt
            )
          case _ => ()
      case _ => ()

  private def insertInitialTripLifecycleCoverage(
      connection: Connection,
      scopeId: Long,
      key: TripInstanceKey,
      source: RealtimeSourceContext,
      eventId: String,
      acceptedAt: Instant
  ): Unit =
    val (occurrenceKind, occurrenceStart) = key.occurrence match
      case TripOccurrence.Scheduled       => ("scheduled", None)
      case TripOccurrence.Frequency(time) => ("frequency", Some(time.seconds))
    val plannedBounds = tripLifecyclePlannedBounds(connection, key)
    val (sourceNamespaceKind, sourceNamespaceValue) = namespace(
      source.namespace
    )
    execute(
      connection,
      """INSERT INTO toolycity.realtime_trip_lifecycle
        |  (provider_id, dataset_id, version_id, trip_id, service_date,
        |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
        |   planned_start_at, planned_end_at, tracking_started_at,
        |   accepted_observation_count, last_event_id,
        |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
        |   last_source_namespace_kind, last_source_namespace_value)
        |VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, ?, 0, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindTripLifecycleKey(statement, key, occurrenceKind, occurrenceStart)
      setOptionalTimestamp(statement, 8, plannedBounds.map(_._1))
      setOptionalTimestamp(statement, 9, plannedBounds.map(_._2))
      statement.setTimestamp(10, Timestamp.from(acceptedAt))
      statement.setString(11, eventId)
      statement.setString(12, source.datasetId.value)
      statement.setString(13, source.feedId.value)
      statement.setLong(14, scopeId)
      statement.setString(15, sourceNamespaceKind)
      statement.setString(16, sourceNamespaceValue)
    }

  private def tripLifecyclePlannedBounds(
      connection: Connection,
      key: TripInstanceKey
  ): Option[(Instant, Instant)] =
    schedules
      .findTrip(connection, key.trip.scheduleVersionId, key.trip.tripId)
      .toRight(
        new IllegalStateException("resolved lifecycle trip is unavailable")
      )
      .flatMap(trip =>
        TripInstanceScheduleBounds
          .from(trip, key)
          .left
          .map(error => new IllegalStateException(error.message))
      )
      .fold(throw _, identity)
      .flatMap(bounds => bounds.plannedStartAt.zip(bounds.plannedEndAt))

  private def isTerminalScheduleStop(
      connection: Connection,
      key: TripInstanceKey,
      sequence: Long,
      stopId: String
  ): Boolean =
    query(
      connection,
      """SELECT EXISTS (
        |  SELECT 1
        |  FROM toolycity.schedule_stop_time_readable AS stop_time
        |  WHERE stop_time.provider_id = ? AND stop_time.dataset_id = ?
        |    AND stop_time.version_id = ? AND stop_time.trip_id = ?
        |    AND stop_time.sequence = ? AND stop_time.stop_id = ?
        |    AND stop_time.sequence = (
        |      SELECT max(last_stop.sequence)
        |      FROM toolycity.schedule_stop_time_readable AS last_stop
        |      WHERE last_stop.provider_id = stop_time.provider_id
        |        AND last_stop.dataset_id = stop_time.dataset_id
        |        AND last_stop.version_id = stop_time.version_id
        |        AND last_stop.trip_id = stop_time.trip_id
        |    )
        |)""".stripMargin
    ) { statement =>
      statement.setString(
        1,
        key.trip.scheduleVersionId.datasetId.providerId.value
      )
      statement.setString(2, key.trip.scheduleVersionId.datasetId.value)
      statement.setString(3, key.trip.scheduleVersionId.value)
      statement.setString(4, key.trip.tripId.value)
      statement.setLong(5, sequence)
      statement.setString(6, stopId)
    }(_.getBoolean(1)).headOption.getOrElse(false)

  private def upsertTripLifecycleObservation(
      connection: Connection,
      scopeId: Long,
      key: TripInstanceKey,
      observation: PositionedVehicleObservation,
      identity: ValidatedRealtimeEventIdentity,
      stopProgress: Option[(Long, String, Instant)],
      terminalStop: Boolean,
      previous: Option[StoredTripLifecycleState],
      acceptedAt: Instant
  ): Unit =
    val observedAt = observation.metadata.observedAt
    val source = observation.metadata.source
    val (sourceNamespaceKind, sourceNamespaceValue) =
      namespace(source.namespace)
    previous match
      case None =>
        insertInitialTripLifecycleObservation(
          connection,
          key,
          scopeId,
          source.datasetId.value,
          source.feedId.value,
          sourceNamespaceKind,
          sourceNamespaceValue,
          identity.eventId,
          observedAt,
          stopProgress
        )
      case Some(state) =>
        if !lifecycleAccepts(state, observedAt, acceptedAt) then
          throw new IllegalStateException(
            "trip lifecycle changed after its admission lock"
          )
        val orderedTerminalProgress = for
          current <- stopProgress
          priorSequence <- state.lastStopSequence
          priorObservedAt <- state.lastStopObservedAt
          observed <- observedAt
          if terminalStop && observation.stopStatus.contains(
            VehicleStopStatus.At
          )
          if priorSequence < current._1 && priorObservedAt.isBefore(observed)
          if state.lastActualAt.forall(!_.isAfter(observed))
          if state.state == "active" || state.state == "stale"
        yield current
        val terminalTransition = orderedTerminalProgress.nonEmpty
        val advancesStopProgress = stopProgress.exists { current =>
          state.state != "terminal" &&
          state.lastStopSequence.forall(_ < current._1) &&
          state.lastStopObservedAt.forall(_.isBefore(current._3))
        }
        val reactivates =
          state.state == "stale" && observedAt.exists { current =>
            current.isAfter(
              state.lastActualAt.getOrElse(state.trackingStartedAt)
            )
          }
        updateTripLifecycleObservation(
          connection,
          key,
          scopeId,
          source.datasetId.value,
          source.feedId.value,
          sourceNamespaceKind,
          sourceNamespaceValue,
          identity.eventId,
          observedAt,
          if advancesStopProgress then stopProgress else None,
          terminalTransition,
          reactivates
        )

  private def insertInitialTripLifecycleObservation(
      connection: Connection,
      key: TripInstanceKey,
      scopeId: Long,
      sourceDatasetId: String,
      sourceFeedId: String,
      sourceNamespaceKind: String,
      sourceNamespaceValue: String,
      eventId: String,
      observedAt: Option[Instant],
      stopProgress: Option[(Long, String, Instant)]
  ): Unit =
    val (occurrenceKind, occurrenceStart) = key.occurrence match
      case TripOccurrence.Scheduled       => ("scheduled", None)
      case TripOccurrence.Frequency(time) => ("frequency", Some(time.seconds))
    val plannedBounds = tripLifecyclePlannedBounds(connection, key)
    execute(
      connection,
      """INSERT INTO toolycity.realtime_trip_lifecycle
        |  (provider_id, dataset_id, version_id, trip_id, service_date,
        |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
        |   planned_start_at, planned_end_at,
        |   tracking_started_at, first_actual_at, last_actual_at,
        |   accepted_observation_count, last_event_id,
        |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
        |   last_source_namespace_kind, last_source_namespace_value,
        |   last_stop_sequence, last_stop_id, last_stop_observed_at)
        |VALUES (?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, transaction_timestamp(),
        |        ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindTripLifecycleKey(statement, key, occurrenceKind, occurrenceStart)
      setOptionalTimestamp(statement, 8, plannedBounds.map(_._1))
      setOptionalTimestamp(statement, 9, plannedBounds.map(_._2))
      setOptionalTimestamp(statement, 10, observedAt)
      setOptionalTimestamp(statement, 11, observedAt)
      statement.setString(12, eventId)
      statement.setString(13, sourceDatasetId)
      statement.setString(14, sourceFeedId)
      statement.setLong(15, scopeId)
      statement.setString(16, sourceNamespaceKind)
      statement.setString(17, sourceNamespaceValue)
      setOptionalLong(statement, 18, stopProgress.map(_._1))
      setOptionalString(statement, 19, stopProgress.map(_._2))
      setOptionalTimestamp(statement, 20, stopProgress.map(_._3))
    }

  private def updateTripLifecycleObservation(
      connection: Connection,
      key: TripInstanceKey,
      scopeId: Long,
      sourceDatasetId: String,
      sourceFeedId: String,
      sourceNamespaceKind: String,
      sourceNamespaceValue: String,
      eventId: String,
      observedAt: Option[Instant],
      stopProgress: Option[(Long, String, Instant)],
      terminalTransition: Boolean,
      reactivates: Boolean
  ): Unit =
    val (occurrenceKind, occurrenceStart) = key.occurrence match
      case TripOccurrence.Scheduled       => ("scheduled", None)
      case TripOccurrence.Frequency(time) => ("frequency", Some(time.seconds))
    val updated = executeUpdate(
      connection,
      """WITH evidence AS (
        |  SELECT ?::timestamptz AS observed_at,
        |         ?::bigint AS stop_sequence,
        |         ?::text AS stop_id,
        |         ?::timestamptz AS stop_observed_at,
        |         ?::text AS event_id,
        |         ?::text AS source_dataset_id,
        |         ?::text AS source_feed_id,
        |         ?::bigint AS source_scope_id,
        |         ?::text AS source_namespace_kind,
        |         ?::text AS source_namespace_value,
        |         ?::boolean AS terminal_transition,
        |         ?::boolean AS reactivates
        |)
        |UPDATE toolycity.realtime_trip_lifecycle AS lifecycle
        |SET lifecycle_state = CASE
        |      WHEN evidence.terminal_transition THEN 'terminal'
        |      WHEN lifecycle.lifecycle_state = 'stale' AND evidence.reactivates
        |        THEN 'active'
        |      ELSE lifecycle.lifecycle_state
        |    END,
        |    first_actual_at = CASE
        |      WHEN evidence.observed_at IS NULL THEN lifecycle.first_actual_at
        |      WHEN lifecycle.first_actual_at IS NULL
        |        OR evidence.observed_at < lifecycle.first_actual_at
        |        THEN evidence.observed_at
        |      ELSE lifecycle.first_actual_at
        |    END,
        |    last_actual_at = CASE
        |      WHEN evidence.observed_at IS NULL THEN lifecycle.last_actual_at
        |      WHEN lifecycle.last_actual_at IS NULL
        |        OR evidence.observed_at > lifecycle.last_actual_at
        |        THEN evidence.observed_at
        |      ELSE lifecycle.last_actual_at
        |    END,
        |    accepted_observation_count = lifecycle.accepted_observation_count + 1,
        |    last_event_id = evidence.event_id,
        |    last_source_dataset_id = evidence.source_dataset_id,
        |    last_source_feed_id = evidence.source_feed_id,
        |    last_source_scope_id = evidence.source_scope_id,
        |    last_source_namespace_kind = evidence.source_namespace_kind,
        |    last_source_namespace_value = evidence.source_namespace_value,
        |    last_stop_sequence = COALESCE(evidence.stop_sequence, lifecycle.last_stop_sequence),
        |    last_stop_id = COALESCE(evidence.stop_id, lifecycle.last_stop_id),
        |    last_stop_observed_at = COALESCE(evidence.stop_observed_at, lifecycle.last_stop_observed_at),
        |    terminal_outcome = CASE WHEN evidence.terminal_transition
        |      THEN 'completed' ELSE lifecycle.terminal_outcome END,
        |    terminal_reason = CASE WHEN evidence.terminal_transition
        |      THEN 'ordered_terminal_stop_progression' ELSE lifecycle.terminal_reason END,
        |    terminal_at = CASE WHEN evidence.terminal_transition
        |      THEN evidence.observed_at ELSE lifecycle.terminal_at END,
        |    terminal_event_id = CASE WHEN evidence.terminal_transition
        |      THEN evidence.event_id ELSE lifecycle.terminal_event_id END,
        |    terminal_accepted_at = CASE WHEN evidence.terminal_transition
        |      THEN transaction_timestamp() ELSE lifecycle.terminal_accepted_at END,
        |    terminal_cutoff_at = CASE WHEN evidence.terminal_transition
        |      THEN transaction_timestamp() + interval '30 minutes'
        |      ELSE lifecycle.terminal_cutoff_at END,
        |    terminal_source_dataset_id = CASE WHEN evidence.terminal_transition
        |      THEN evidence.source_dataset_id ELSE lifecycle.terminal_source_dataset_id END,
        |    terminal_source_feed_id = CASE WHEN evidence.terminal_transition
        |      THEN evidence.source_feed_id ELSE lifecycle.terminal_source_feed_id END,
        |    terminal_source_scope_id = CASE WHEN evidence.terminal_transition
        |      THEN evidence.source_scope_id ELSE lifecycle.terminal_source_scope_id END,
        |    terminal_source_namespace_kind = CASE WHEN evidence.terminal_transition
        |      THEN evidence.source_namespace_kind ELSE lifecycle.terminal_source_namespace_kind END,
        |    terminal_source_namespace_value = CASE WHEN evidence.terminal_transition
        |      THEN evidence.source_namespace_value ELSE lifecycle.terminal_source_namespace_value END,
        |    updated_at = transaction_timestamp()
        |FROM evidence
        |WHERE lifecycle.provider_id = ? AND lifecycle.dataset_id = ?
        |  AND lifecycle.version_id = ? AND lifecycle.trip_id = ?
        |  AND lifecycle.service_date = ? AND lifecycle.occurrence_kind = ?
        |  AND lifecycle.occurrence_start_seconds IS NOT DISTINCT FROM ?
        |  AND (lifecycle.lifecycle_state IN ('active', 'stale')
        |    OR (lifecycle.lifecycle_state = 'terminal'
        |      AND lifecycle.terminal_outcome = 'completed'
        |      AND transaction_timestamp() < lifecycle.terminal_cutoff_at
        |      AND evidence.observed_at IS NOT NULL
        |      AND evidence.observed_at <= lifecycle.terminal_at))""".stripMargin
    ) { statement =>
      setOptionalTimestamp(statement, 1, observedAt)
      setOptionalLong(statement, 2, stopProgress.map(_._1))
      setOptionalString(statement, 3, stopProgress.map(_._2))
      setOptionalTimestamp(statement, 4, stopProgress.map(_._3))
      statement.setString(5, eventId)
      statement.setString(6, sourceDatasetId)
      statement.setString(7, sourceFeedId)
      statement.setLong(8, scopeId)
      statement.setString(9, sourceNamespaceKind)
      statement.setString(10, sourceNamespaceValue)
      statement.setBoolean(11, terminalTransition)
      statement.setBoolean(12, reactivates)
      bindTripLifecycleKey(statement, key, occurrenceKind, occurrenceStart, 13)
    }
    if updated != 1 then
      throw new IllegalStateException(
        "trip lifecycle evidence could not be committed after admission"
      )

  def processTripUpdateEvent(
      snapshot: FeedSnapshot[TripUpdate],
      identity: RealtimeEventIdentity
  ): IO[RealtimeProcessingOutcome] =
    validateTypedSnapshot(snapshot, TransitCapability.TripUpdates) match
      case Left(kind)  => IO.raiseError(new RealtimePersistenceRejected(kind))
      case Right(None) =>
        processTypedEvent(snapshot, identity, None)
      case Right(Some(records)) =>
        prepareTripUpdateEntities(snapshot, records) match
          case Left(kind) =>
            IO.raiseError(new RealtimePersistenceRejected(kind))
          case Right(entities) =>
            val write = TypedSnapshotWrite(
              records.mode,
              records.completeness,
              records.hasDiagnostics,
              entities,
              records.removals.map(stableEntityKey)
            )
            processTypedEvent(snapshot, identity, Some(write))

  def processServiceAlertEvent(
      snapshot: FeedSnapshot[ServiceAlert],
      identity: RealtimeEventIdentity
  ): IO[RealtimeProcessingOutcome] =
    validateTypedSnapshot(snapshot, TransitCapability.ServiceAlerts) match
      case Left(kind)  => IO.raiseError(new RealtimePersistenceRejected(kind))
      case Right(None) =>
        processTypedEvent(snapshot, identity, None)
      case Right(Some(records)) =>
        prepareServiceAlertEntities(snapshot, records) match
          case Left(kind) =>
            IO.raiseError(new RealtimePersistenceRejected(kind))
          case Right(entities) =>
            val write = TypedSnapshotWrite(
              records.mode,
              records.completeness,
              records.hasDiagnostics,
              entities,
              records.removals.map(stableEntityKey)
            )
            processTypedEvent(snapshot, identity, Some(write))

  def readTypedCurrentState(
      scope: FeedSnapshotScope,
      maximumRows: Int = 100
  ): IO[Vector[RealtimeTypedCurrentState]] =
    readTypedCurrentStatePage(scope, None, maximumRows)

  def readTypedFeedState(
      scope: FeedSnapshotScope
  ): IO[Option[RealtimeTypedFeedState]] =
    val supported = scope != null && (scope.capability match
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        true
      case _ => false)
    if !supported then
      IO.raiseError(
        new IllegalArgumentException("typed realtime feed read is invalid")
      )
    else
      transactions.transaction { connection =>
        val scopeId = lockAndAdmitSnapshotScope(connection, scope, None)
        query(
          connection,
          """SELECT last_snapshot_received_at, last_snapshot_published_at,
            |       last_generation_id, last_update_mode, last_completeness, retained_rows,
            |       scope_region_id, scope_network_id, scope_mode,
            |       scope_mode_source_code, scope_ambiguous
            |FROM toolycity.realtime_typed_feed_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ?""".stripMargin
        ) { statement =>
          statement.setString(1, scope.datasetId.providerId.value)
          statement.setString(2, scope.datasetId.value)
          statement.setString(3, scope.feedId.value)
          statement.setLong(4, scopeId)
          statement.setString(5, capabilityCode(scope.capability))
        } { result =>
          RealtimeTypedFeedState(
            result.getTimestamp(1).toInstant,
            Option(result.getTimestamp(2)).map(_.toInstant),
            result.getString(3),
            result.getString(4),
            result.getString(5),
            result.getInt(6),
            typedScopeIsAmbiguous(result, 7, scope)
          )
        }.headOption
      }

  def readTypedCurrentStatePage(
      scope: FeedSnapshotScope,
      afterEntityKey: Option[String],
      maximumRows: Int = 100
  ): IO[Vector[RealtimeTypedCurrentState]] =
    val supported = scope != null && (scope.capability match
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        true
      case _ => false)
    if !supported || afterEntityKey == null || afterEntityKey.exists(value =>
        value == null || value.length > 1024
      ) || maximumRows <= 0 || maximumRows > 1000
    then
      IO.raiseError(
        new IllegalArgumentException("typed realtime read is invalid")
      )
    else
      transactions.transaction { connection =>
        val scopeId = lockAndAdmitSnapshotScope(connection, scope, None)
        val afterKeyCondition = afterEntityKey.fold("")(_ =>
          "AND entity_key COLLATE \"C\" > ? COLLATE \"C\""
        )
        query(
          connection,
          s"""SELECT entity_key, capability, payload::text,
            |       source_observed_at, source_published_at, source_received_at,
            |       source_quality, current_revision, expires_at
            |FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ? AND is_active
            |  AND expires_at > clock_timestamp()
            |  $afterKeyCondition
            |ORDER BY entity_key COLLATE "C" LIMIT ?""".stripMargin
        ) { statement =>
          statement.setString(1, scope.datasetId.providerId.value)
          statement.setString(2, scope.datasetId.value)
          statement.setString(3, scope.feedId.value)
          statement.setLong(4, scopeId)
          statement.setString(5, capabilityCode(scope.capability))
          val limitIndex = afterEntityKey.fold(6) { afterKey =>
            statement.setString(6, afterKey)
            7
          }
          statement.setInt(limitIndex, maximumRows)
        } { result =>
          RealtimeTypedCurrentState(
            result.getString(1),
            scope.capability,
            result.getString(3),
            Option(result.getTimestamp(4)).map(_.toInstant),
            Option(result.getTimestamp(5)).map(_.toInstant),
            result.getTimestamp(6).toInstant,
            result.getString(7),
            result.getLong(8),
            result.getTimestamp(9).toInstant
          )
        }
      }

  def readTypedCurrentSnapshotPage(
      scope: FeedSnapshotScope,
      afterEntityKey: Option[String],
      maximumRows: Int = 100
  ): IO[RealtimeTypedCurrentSnapshotPage] =
    val supported = scope != null && (scope.capability match
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        true
      case _ => false)
    if !supported || afterEntityKey == null || afterEntityKey.exists(value =>
        value == null || value.length > 1024
      ) || maximumRows <= 0 || maximumRows > 1000
    then
      IO.raiseError(
        new IllegalArgumentException("typed realtime snapshot read is invalid")
      )
    else
      transactions.readTransaction(
        750.millis,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val scopeId = admittedScopeId(connection, scope, None)
        val feedState = query(
          connection,
          """SELECT last_snapshot_received_at, last_snapshot_published_at,
            |       last_generation_id, last_update_mode, last_completeness, retained_rows,
            |       scope_region_id, scope_network_id, scope_mode,
            |       scope_mode_source_code, scope_ambiguous
            |FROM toolycity.realtime_typed_feed_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ?""".stripMargin
        ) { statement =>
          statement.setString(1, scope.datasetId.providerId.value)
          statement.setString(2, scope.datasetId.value)
          statement.setString(3, scope.feedId.value)
          statement.setLong(4, scopeId)
          statement.setString(5, capabilityCode(scope.capability))
        } { result =>
          RealtimeTypedFeedState(
            result.getTimestamp(1).toInstant,
            Option(result.getTimestamp(2)).map(_.toInstant),
            result.getString(3),
            result.getString(4),
            result.getString(5),
            result.getInt(6),
            typedScopeIsAmbiguous(result, 7, scope)
          )
        }.headOption
        val afterKeyCondition = afterEntityKey.fold("")(_ =>
          "AND entity_key COLLATE \"C\" > ? COLLATE \"C\""
        )
        val values = query(
          connection,
          s"""SELECT entity_key, capability, payload::text,
            |       source_observed_at, source_published_at, source_received_at,
            |       source_quality, current_revision, expires_at
            |FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ? AND is_active
            |  AND expires_at > clock_timestamp()
            |  $afterKeyCondition
            |ORDER BY entity_key COLLATE "C" LIMIT ?""".stripMargin
        ) { statement =>
          statement.setString(1, scope.datasetId.providerId.value)
          statement.setString(2, scope.datasetId.value)
          statement.setString(3, scope.feedId.value)
          statement.setLong(4, scopeId)
          statement.setString(5, capabilityCode(scope.capability))
          val limitIndex = afterEntityKey.fold(6) { afterKey =>
            statement.setString(6, afterKey)
            7
          }
          statement.setInt(limitIndex, maximumRows)
        } { result =>
          RealtimeTypedCurrentState(
            result.getString(1),
            scope.capability,
            result.getString(3),
            Option(result.getTimestamp(4)).map(_.toInstant),
            Option(result.getTimestamp(5)).map(_.toInstant),
            result.getTimestamp(6).toInstant,
            result.getString(7),
            result.getLong(8),
            result.getTimestamp(9).toInstant
          )
        }
        RealtimeTypedCurrentSnapshotPage(feedState, values)
      }

  def readRealtimeProjectionBatch(
      maximumRows: Int = 64
  ): IO[Vector[RealtimeProjectionWork]] =
    if maximumRows <= 0 || maximumRows > 256 then
      IO.raiseError(
        new IllegalArgumentException("projection batch limit is invalid")
      )
    else
      transactions.transaction { connection =>
        val vehicles = query(
          connection,
          s"""SELECT intent.provider_id, intent.namespace_kind,
            |       intent.namespace_value, intent.vehicle_id,
            |       state.projection_revision, intent.projection_revision,
            |       ${VehicleProjectionPayloadSql},
            |       ${VehicleProjectionTtlSql},
            |       intent.requested_at
            |FROM toolycity.realtime_projection_intent AS intent
            |JOIN toolycity.realtime_latest_vehicle_state AS state
            |  USING (provider_id, namespace_kind, namespace_value, vehicle_id)
            |ORDER BY intent.requested_at, intent.provider_id COLLATE "C",
            |         intent.namespace_kind COLLATE "C",
            |         intent.namespace_value COLLATE "C",
            |         intent.vehicle_id COLLATE "C"
            |LIMIT ?""".stripMargin
        )(_.setInt(1, maximumRows)) { result =>
          RealtimeProjectionWork(
            RealtimeProjectionTarget.Vehicle(
              result.getString(1),
              result.getString(2),
              result.getString(3),
              result.getString(4)
            ),
            result.getLong(5),
            result.getLong(6),
            Option(result.getString(7)),
            result.getLong(8),
            result.getTimestamp(9).toInstant
          )
        }
        val tripUpdates = readTypedProjectionWork(
          connection,
          "trip_updates",
          maximumRows
        )
        val serviceAlerts = readTypedProjectionWork(
          connection,
          "service_alerts",
          maximumRows
        )
        mergeProjectionWork(
          Vector(vehicles, tripUpdates, serviceAlerts),
          maximumRows
        )
      }

  def readRealtimeProjectionServicePage(
      after: Option[RealtimeProjectionServiceCursor],
      cutoff: Option[Instant],
      maximumRows: Int = 64
  ): IO[RealtimeProjectionServicePage] =
    if maximumRows <= 0 || maximumRows > 256 || after == null || cutoff == null ||
      cutoff.exists(_ == null)
    then
      IO.raiseError(
        new IllegalArgumentException("projection service page is invalid")
      )
    else
      transactions.transaction { connection =>
        val fixedCutoff = cutoff.getOrElse {
          Using.resource(connection.createStatement()) { statement =>
            Using.resource(statement.executeQuery("SELECT clock_timestamp()")) {
              result =>
                if !result.next() then
                  throw new IllegalStateException(
                    "projection service cutoff is unavailable"
                  )
                result.getTimestamp(1).toInstant
            }
          }
        }
        val vehicles = readVehicleProjectionServicePage(
          connection,
          after,
          fixedCutoff,
          maximumRows
        )
        val trips = readTypedProjectionServicePage(
          connection,
          "trip_updates",
          1,
          after,
          fixedCutoff,
          maximumRows
        )
        val alerts = readTypedProjectionServicePage(
          connection,
          "service_alerts",
          2,
          after,
          fixedCutoff,
          maximumRows
        )
        RealtimeProjectionServicePage(
          fixedCutoff,
          mergeProjectionServiceWork(
            Vector(vehicles, trips, alerts),
            maximumRows
          )
        )
      }

  private final case class ProjectionServiceAfter(
      sql: String,
      bind: (PreparedStatement, Int) => Int
  )

  private def projectionFamilyRank(target: RealtimeProjectionTarget): Int =
    target match
      case RealtimeProjectionTarget.Vehicle(_, _, _, _) => 0
      case RealtimeProjectionTarget.Typed(
            _,
            _,
            _,
            _,
            "trip_updates",
            _
          ) =>
        1
      case RealtimeProjectionTarget.Typed(
            _,
            _,
            _,
            _,
            "service_alerts",
            _
          ) =>
        2
      case _ =>
        throw new IllegalArgumentException(
          "projection cursor family is invalid"
        )

  private def projectionServiceAfter(
      cursor: Option[RealtimeProjectionServiceCursor],
      familyRank: Int
  ): ProjectionServiceAfter =
    cursor match
      case None        => ProjectionServiceAfter("", (_, next) => next)
      case Some(value) =>
        val cursorRank = projectionFamilyRank(value.target)
        if familyRank < cursorRank then
          ProjectionServiceAfter(
            "AND intent.requested_at > ?",
            (statement, next) =>
              statement.setTimestamp(next, Timestamp.from(value.requestedAt))
              next + 1
          )
        else if familyRank > cursorRank then
          ProjectionServiceAfter(
            "AND intent.requested_at >= ?",
            (statement, next) =>
              statement.setTimestamp(next, Timestamp.from(value.requestedAt))
              next + 1
          )
        else
          value.target match
            case RealtimeProjectionTarget.Vehicle(
                  providerId,
                  namespaceKind,
                  namespaceValue,
                  vehicleId
                ) if familyRank == 0 =>
              ProjectionServiceAfter(
                "AND (intent.requested_at, intent.provider_id COLLATE \"C\", " +
                  "intent.namespace_kind COLLATE \"C\", " +
                  "intent.namespace_value COLLATE \"C\", " +
                  "intent.vehicle_id COLLATE \"C\") > (?, ?, ?, ?, ?)",
                (statement, next) =>
                  statement.setTimestamp(
                    next,
                    Timestamp.from(value.requestedAt)
                  )
                  statement.setString(next + 1, providerId)
                  statement.setString(next + 2, namespaceKind)
                  statement.setString(next + 3, namespaceValue)
                  statement.setString(next + 4, vehicleId)
                  next + 5
              )
            case RealtimeProjectionTarget.Typed(
                  providerId,
                  datasetId,
                  feedId,
                  feedScopeId,
                  capability,
                  entityKey
                ) if familyRank == 1 || familyRank == 2 =>
              ProjectionServiceAfter(
                "AND (intent.requested_at, intent.provider_id COLLATE \"C\", " +
                  "intent.dataset_id COLLATE \"C\", " +
                  "intent.feed_id COLLATE \"C\", intent.feed_scope_id, " +
                  "intent.entity_key COLLATE \"C\") > (?, ?, ?, ?, ?, ?)",
                (statement, next) =>
                  statement.setTimestamp(
                    next,
                    Timestamp.from(value.requestedAt)
                  )
                  statement.setString(next + 1, providerId)
                  statement.setString(next + 2, datasetId)
                  statement.setString(next + 3, feedId)
                  statement.setLong(next + 4, feedScopeId)
                  statement.setString(next + 5, entityKey)
                  next + 6
              )
            case _ =>
              throw new IllegalArgumentException(
                "projection cursor family does not match its service page"
              )

  private def readVehicleProjectionServicePage(
      connection: Connection,
      after: Option[RealtimeProjectionServiceCursor],
      cutoff: Instant,
      maximumRows: Int
  ): Vector[RealtimeProjectionWork] =
    val cursor = projectionServiceAfter(after, 0)
    query(
      connection,
      s"""SELECT intent.provider_id, intent.namespace_kind,
         |       intent.namespace_value, intent.vehicle_id,
         |       state.projection_revision, intent.projection_revision,
         |       ${VehicleProjectionPayloadSql},
         |       ${VehicleProjectionTtlSql},
         |       intent.requested_at
         |FROM toolycity.realtime_projection_intent AS intent
         |JOIN toolycity.realtime_latest_vehicle_state AS state
         |  USING (provider_id, namespace_kind, namespace_value, vehicle_id)
         |WHERE intent.requested_at <= ?
         |  ${cursor.sql}
         |ORDER BY intent.requested_at, intent.provider_id COLLATE "C",
         |         intent.namespace_kind COLLATE "C",
         |         intent.namespace_value COLLATE "C",
         |         intent.vehicle_id COLLATE "C"
         |LIMIT ?""".stripMargin
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(cutoff))
      statement.setInt(cursor.bind(statement, 2), maximumRows)
    } { result =>
      RealtimeProjectionWork(
        RealtimeProjectionTarget.Vehicle(
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getString(4)
        ),
        result.getLong(5),
        result.getLong(6),
        Option(result.getString(7)),
        result.getLong(8),
        result.getTimestamp(9).toInstant
      )
    }

  private def readTypedProjectionServicePage(
      connection: Connection,
      capability: String,
      familyRank: Int,
      after: Option[RealtimeProjectionServiceCursor],
      cutoff: Instant,
      maximumRows: Int
  ): Vector[RealtimeProjectionWork] =
    val cursor = projectionServiceAfter(after, familyRank)
    query(
      connection,
      s"""SELECT intent.provider_id, intent.dataset_id, intent.feed_id,
         |       intent.feed_scope_id, intent.capability, intent.entity_key,
         |       state.current_revision, intent.projection_revision,
         |       CASE WHEN state.is_active
         |          AND state.expires_at > clock_timestamp()
         |         THEN jsonb_build_object(
         |           'providerId', state.provider_id,
         |           'datasetId', state.dataset_id,
         |           'feedId', state.feed_id,
         |           'capability', state.capability,
         |           'entityKey', state.entity_key,
         |           'payload', state.payload,
         |           'sourceObservedAt', state.source_observed_at,
         |           'sourcePublishedAt', state.source_published_at,
         |           'sourceReceivedAt', state.source_received_at,
         |           'sourceQuality', state.source_quality,
         |           'expiresAt', state.expires_at,
         |           'revision', state.current_revision
         |         )::text
         |         ELSE NULL END,
         |       CASE WHEN state.is_active
         |          AND state.expires_at > clock_timestamp()
         |         THEN GREATEST(0, LEAST(86400000,
         |           FLOOR(EXTRACT(EPOCH FROM state.expires_at - clock_timestamp()) * 1000)::bigint
         |         )) ELSE 0 END,
         |       intent.requested_at
         |FROM toolycity.realtime_typed_projection_intent AS intent
         |JOIN toolycity.realtime_typed_entity_state AS state
         |  USING (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
         |WHERE intent.capability = ? AND intent.requested_at <= ?
         |  ${cursor.sql}
         |ORDER BY intent.requested_at, intent.provider_id COLLATE "C",
         |         intent.dataset_id COLLATE "C", intent.feed_id COLLATE "C",
         |         intent.feed_scope_id, intent.entity_key COLLATE "C"
         |LIMIT ?""".stripMargin
    ) { statement =>
      statement.setString(1, capability)
      statement.setTimestamp(2, Timestamp.from(cutoff))
      statement.setInt(cursor.bind(statement, 3), maximumRows)
    } { result =>
      RealtimeProjectionWork(
        RealtimeProjectionTarget.Typed(
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getLong(4),
          result.getString(5),
          result.getString(6)
        ),
        result.getLong(7),
        result.getLong(8),
        Option(result.getString(9)),
        result.getLong(10),
        result.getTimestamp(11).toInstant
      )
    }

  private def mergeProjectionServiceWork(
      families: Vector[Vector[RealtimeProjectionWork]],
      maximumRows: Int
  ): Vector[RealtimeProjectionWork] =
    families.flatten
      .sortWith { (left, right) =>
        val requestedAt = left.requestedAt.compareTo(right.requestedAt)
        if requestedAt != 0 then requestedAt < 0
        else
          projectionFamilyRank(left.target) < projectionFamilyRank(right.target)
      }
      .take(maximumRows)

  private def readTypedProjectionWork(
      connection: Connection,
      capability: String,
      maximumRows: Int
  ): Vector[RealtimeProjectionWork] =
    query(
      connection,
      """SELECT intent.provider_id, intent.dataset_id, intent.feed_id,
        |       intent.feed_scope_id, intent.capability, intent.entity_key,
        |       state.current_revision, intent.projection_revision,
        |       CASE WHEN state.is_active
        |          AND state.expires_at > clock_timestamp()
        |         THEN jsonb_build_object(
        |           'providerId', state.provider_id,
        |           'datasetId', state.dataset_id,
        |           'feedId', state.feed_id,
        |           'capability', state.capability,
        |           'entityKey', state.entity_key,
        |           'payload', state.payload,
        |           'sourceObservedAt', state.source_observed_at,
        |           'sourcePublishedAt', state.source_published_at,
        |           'sourceReceivedAt', state.source_received_at,
        |           'sourceQuality', state.source_quality,
        |           'expiresAt', state.expires_at,
        |           'revision', state.current_revision
        |         )::text
        |         ELSE NULL END,
        |       CASE WHEN state.is_active
        |          AND state.expires_at > clock_timestamp()
        |         THEN GREATEST(0, LEAST(86400000,
        |           FLOOR(EXTRACT(EPOCH FROM state.expires_at - clock_timestamp()) * 1000)::bigint
        |         )) ELSE 0 END,
        |       intent.requested_at
        |FROM toolycity.realtime_typed_projection_intent AS intent
        |JOIN toolycity.realtime_typed_entity_state AS state
        |  USING (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
        |WHERE intent.capability = ?
        |ORDER BY intent.requested_at, intent.provider_id COLLATE "C",
        |         intent.dataset_id COLLATE "C", intent.feed_id COLLATE "C",
        |         intent.feed_scope_id, intent.entity_key COLLATE "C"
        |LIMIT ?""".stripMargin
    ) { statement =>
      statement.setString(1, capability)
      statement.setInt(2, maximumRows)
    } { result =>
      RealtimeProjectionWork(
        RealtimeProjectionTarget.Typed(
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getLong(4),
          result.getString(5),
          result.getString(6)
        ),
        result.getLong(7),
        result.getLong(8),
        Option(result.getString(9)),
        result.getLong(10),
        result.getTimestamp(11).toInstant
      )
    }

  private def mergeProjectionWork(
      families: Vector[Vector[RealtimeProjectionWork]],
      maximumRows: Int
  ): Vector[RealtimeProjectionWork] =
    val offsets = Array.fill(families.size)(0)
    val merged = Vector.newBuilder[RealtimeProjectionWork]
    var mergedCount = 0
    var tieTimestamp: Option[Instant] = None
    var nextFamily = 0

    while mergedCount < maximumRows && offsets.indices.exists(index =>
        offsets(index) < families(index).size
      )
    do
      val available =
        offsets.indices.filter(index => offsets(index) < families(index).size)
      val oldestAt = available
        .map(index => families(index)(offsets(index)).requestedAt)
        .min
      val tiedFamilies = available.filter(index =>
        families(index)(offsets(index)).requestedAt == oldestAt
      )
      if !tieTimestamp.contains(oldestAt) then
        tieTimestamp = Some(oldestAt)
        nextFamily = Math.floorMod(oldestAt.getNano, families.size)
      val selectedFamily = tiedFamilies.minBy(index =>
        Math.floorMod(index - nextFamily, families.size)
      )
      merged += families(selectedFamily)(offsets(selectedFamily))
      offsets(selectedFamily) += 1
      mergedCount += 1
      nextFamily = (selectedFamily + 1) % families.size

    merged.result()

  def readRealtimeVehicleProjectionRepairPage(
      after: Option[RealtimeVehicleProjectionCursor],
      maximumRows: Int = 256
  ): IO[Vector[RealtimeProjectionWork]] =
    if maximumRows <= 0 || maximumRows > 256 then
      IO.raiseError(
        new IllegalArgumentException(
          "vehicle projection repair limit is invalid"
        )
      )
    else
      transactions.transaction { connection =>
        val afterCondition = after.fold("")(_ =>
          "AND (state.provider_id, state.namespace_kind, " +
            "state.namespace_value, state.vehicle_id) > (?, ?, ?, ?)"
        )
        query(
          connection,
          s"""SELECT state.provider_id, state.namespace_kind,
             |       state.namespace_value, state.vehicle_id,
             |       state.projection_revision,
             |       ${VehicleProjectionPayloadSql},
             |       ${VehicleProjectionTtlSql},
             |       GREATEST(state.position_received_at,
             |         COALESCE(state.status_received_at, state.position_received_at))
             |FROM toolycity.realtime_latest_vehicle_state AS state
             |WHERE ((state.position_observation_id IS NOT NULL
             |        AND state.position_received_at + interval '300 seconds' > clock_timestamp())
             |   OR (state.status_observation_id IS NOT NULL
             |       AND state.status_received_at + interval '300 seconds' > clock_timestamp()))
             |  $afterCondition
             |ORDER BY state.provider_id, state.namespace_kind,
             |         state.namespace_value, state.vehicle_id
             |LIMIT ?""".stripMargin
        ) { statement =>
          val limitIndex = after.fold(1) { cursor =>
            statement.setString(1, cursor.providerId)
            statement.setString(2, cursor.namespaceKind)
            statement.setString(3, cursor.namespaceValue)
            statement.setString(4, cursor.vehicleId)
            5
          }
          statement.setInt(limitIndex, maximumRows)
        } { result =>
          val revision = result.getLong(5)
          RealtimeProjectionWork(
            RealtimeProjectionTarget.Vehicle(
              result.getString(1),
              result.getString(2),
              result.getString(3),
              result.getString(4)
            ),
            revision,
            revision,
            Option(result.getString(6)),
            result.getLong(7),
            result.getTimestamp(8).toInstant
          )
        }
      }

  def readRealtimeTypedProjectionRepairPage(
      after: Option[RealtimeTypedProjectionCursor],
      maximumRows: Int = 256
  ): IO[Vector[RealtimeProjectionWork]] =
    if maximumRows <= 0 || maximumRows > 256 then
      IO.raiseError(
        new IllegalArgumentException("typed projection repair limit is invalid")
      )
    else
      transactions.transaction { connection =>
        val afterCondition = after.fold("")(_ =>
          "AND (state.provider_id, state.dataset_id, state.feed_id, " +
            "state.feed_scope_id, state.capability, state.entity_key) " +
            "> (?, ?, ?, ?, ?, ?)"
        )
        query(
          connection,
          s"""SELECT state.provider_id, state.dataset_id, state.feed_id,
             |       state.feed_scope_id, state.capability, state.entity_key,
             |       state.current_revision,
             |       CASE WHEN state.is_active
             |          AND state.expires_at > clock_timestamp()
             |         THEN jsonb_build_object(
             |           'providerId', state.provider_id,
             |           'datasetId', state.dataset_id,
             |           'feedId', state.feed_id,
             |           'capability', state.capability,
             |           'entityKey', state.entity_key,
             |           'payload', state.payload,
             |           'sourceObservedAt', state.source_observed_at,
             |           'sourcePublishedAt', state.source_published_at,
             |           'sourceReceivedAt', state.source_received_at,
             |           'sourceQuality', state.source_quality,
             |           'expiresAt', state.expires_at,
             |           'revision', state.current_revision
             |         )::text ELSE NULL END,
             |       CASE WHEN state.is_active
             |          AND state.expires_at > clock_timestamp()
             |         THEN GREATEST(0, LEAST(86400000,
             |           FLOOR(EXTRACT(EPOCH FROM state.expires_at - clock_timestamp()) * 1000)::bigint
             |         )) ELSE 0 END,
             |       state.source_received_at
             |FROM toolycity.realtime_typed_entity_state AS state
             |WHERE state.expires_at > clock_timestamp()
             |  $afterCondition
             |ORDER BY state.provider_id, state.dataset_id, state.feed_id,
             |         state.feed_scope_id, state.capability, state.entity_key COLLATE "C"
             |LIMIT ?""".stripMargin
        ) { statement =>
          val limitIndex = after.fold(1) { cursor =>
            statement.setString(1, cursor.providerId)
            statement.setString(2, cursor.datasetId)
            statement.setString(3, cursor.feedId)
            statement.setLong(4, cursor.feedScopeId)
            statement.setString(5, cursor.capability)
            statement.setString(6, cursor.entityKey)
            7
          }
          statement.setInt(limitIndex, maximumRows)
        } { result =>
          val revision = result.getLong(7)
          RealtimeProjectionWork(
            RealtimeProjectionTarget.Typed(
              result.getString(1),
              result.getString(2),
              result.getString(3),
              result.getLong(4),
              result.getString(5),
              result.getString(6)
            ),
            revision,
            revision,
            Option(result.getString(8)),
            result.getLong(9),
            result.getTimestamp(10).toInstant
          )
        }
      }

  def acknowledgeRealtimeProjection(
      work: RealtimeProjectionWork,
      ownerGeneration: Long
  ): IO[Boolean] =
    acknowledgeRealtimeProjections(Vector(work), ownerGeneration).map(_.head)

  def acknowledgeRealtimeProjections(
      works: Vector[RealtimeProjectionWork],
      ownerGeneration: Long
  ): IO[Vector[Boolean]] =
    if ownerGeneration <= 0L || works == null ||
      works.size > MaxProjectionAcknowledgements ||
      works.exists(work =>
        work == null || work.target == null || work.revision <= 0L ||
          work.intentRevision <= 0L
      ) || works.map(_.target).distinct.size != works.size
    then
      IO.raiseError(
        new IllegalArgumentException("projection work batch is invalid")
      )
    else if works.isEmpty then IO.pure(Vector.empty)
    else
      transactions.transaction(connection =>
        acknowledgeRealtimeProjections(connection, works, ownerGeneration)
      )

  private val MaxProjectionAcknowledgements = 64

  private def acknowledgeRealtimeProjections(
      connection: Connection,
      works: Vector[RealtimeProjectionWork],
      ownerGeneration: Long
  ): Vector[Boolean] =
    val arguments = works.map { work =>
      val targetFields = work.target match
        case RealtimeProjectionTarget.Vehicle(
              providerId,
              namespaceKind,
              namespaceValue,
              vehicleId
            ) =>
          Vector[AnyRef](
            "vehicle",
            providerId,
            namespaceKind,
            namespaceValue,
            vehicleId,
            null,
            null,
            null,
            null,
            null
          )
        case RealtimeProjectionTarget.Typed(
              providerId,
              datasetId,
              feedId,
              scopeId,
              capability,
              entityKey
            ) =>
          Vector[AnyRef](
            "typed",
            providerId,
            null,
            null,
            null,
            datasetId,
            feedId,
            java.lang.Long.valueOf(scopeId),
            capability,
            entityKey
          )
      targetFields ++ Vector[AnyRef](
        java.lang.Long.valueOf(work.revision),
        java.lang.Long.valueOf(work.intentRevision)
      )
    }
    val sqlTypes = Vector(
      "text",
      "text",
      "text",
      "text",
      "text",
      "text",
      "text",
      "bigint",
      "text",
      "text",
      "bigint",
      "bigint"
    )
    val arrays = scala.collection.mutable.ArrayBuffer.empty[java.sql.Array]
    val placeholders = List.fill(13)("?").mkString(", ")
    val sql =
      "SELECT ordinal, acknowledged FROM " +
        "toolycity.acknowledge_realtime_projection_batch_owned(" +
        placeholders + ") ORDER BY ordinal"
    try
      sqlTypes.indices.foreach { column =>
        val values = arguments.map(_(column)).toArray[AnyRef]
        arrays += connection.createArrayOf(sqlTypes(column), values)
      }
      val results = query(connection, sql) { statement =>
        arrays.zipWithIndex.foreach { case (array, index) =>
          statement.setArray(index + 1, array)
        }
        statement.setLong(13, ownerGeneration)
      }(result => result.getInt(1) -> result.getBoolean(2))
      val expectedOrdinals = Vector.tabulate(works.size)(_ + 1)
      if results.map(_._1) != expectedOrdinals then
        throw new IllegalStateException(
          "projection acknowledgement batch returned incomplete results"
        )
      results.map(_._2)
    finally
      arrays.foreach { array =>
        try array.free()
        catch case _: SQLException => ()
      }

  def realtimeProjectionBacklog: IO[RealtimeProjectionBacklog] =
    transactions.transaction { connection =>
      query(
        connection,
        """SELECT count(*)::bigint, min(requested_at)
          |FROM (
          |  SELECT requested_at FROM toolycity.realtime_projection_intent
          |  UNION ALL
          |  SELECT requested_at FROM toolycity.realtime_typed_projection_intent
          |) AS pending""".stripMargin
      )(_ => ()) { result =>
        RealtimeProjectionBacklog(
          result.getLong(1),
          Option(result.getTimestamp(2)).map(_.toInstant)
        )
      }.headOption.getOrElse(RealtimeProjectionBacklog(0L, None))
    }

  def cleanupExpiredTypedCurrentState(
      maximumRows: Int = 100,
      afterScope: Option[RealtimeTypedCleanupCursor] = None
  ): IO[RealtimeTypedCleanupResult] =
    if maximumRows <= 0 || maximumRows > RealtimeReceiptLimits.CleanupBatchRows
    then
      IO.raiseError(
        new IllegalArgumentException("typed realtime cleanup limit is invalid")
      )
    else
      countExpiredTypedEntities(maximumRows).flatMap { expiredCount =>
        if expiredCount == 0 then
          transactions.transaction { connection =>
            cleanupTypedState(
              connection,
              maximumRows,
              expireLimit = 0,
              reservation = None,
              afterScope = afterScope
            )
          }
        else
          val reservedBytes = Math.multiplyExact(expiredCount.toLong, 256L)
          admission
            .reserve(
              java.util.UUID.randomUUID(),
              expiredCount.toLong,
              reservedBytes
            )
            .use { reservation =>
              reservation.beforeWrite *> transactions
                .transaction { connection =>
                  StorageReservationGate.assertActive(
                    connection,
                    reservation.reservationId,
                    "realtime_history",
                    reservation.ownerId,
                    reservation.fenceEpoch
                  )
                  cleanupTypedState(
                    connection,
                    maximumRows,
                    expiredCount,
                    Some(reservation),
                    afterScope
                  )
                }
                .flatTap(_ => reservation.commit(0L, 0L))
            }
      }

  private def countExpiredTypedEntities(maximumRows: Int): IO[Int] =
    transactions.transaction { connection =>
      query(
        connection,
        """SELECT count(*)::integer
          |FROM (
          |  SELECT 1
          |  FROM toolycity.realtime_typed_entity_state
          |  WHERE is_active AND expires_at <= clock_timestamp()
          |  ORDER BY expires_at, provider_id, dataset_id, feed_id,
          |           feed_scope_id, capability, entity_key COLLATE "C"
          |  LIMIT ?
          |) AS expired""".stripMargin
      )(_.setInt(1, maximumRows))(_.getInt(1)).headOption.getOrElse(0)
    }

  private def cleanupTypedState(
      connection: Connection,
      maximumRows: Int,
      expireLimit: Int,
      reservation: Option[RealtimeStorageReservation],
      afterScope: Option[RealtimeTypedCleanupCursor]
  ): RealtimeTypedCleanupResult =
    val cutoff = cleanupCutoff(connection)
    val scopes = typedCleanupScopes(
      connection,
      math.min(maximumRows, 16),
      expireLimit > 0,
      afterScope,
      cutoff
    )
    val scopeShare =
      if scopes.isEmpty then 0
      else math.max(1, (maximumRows + scopes.size - 1) / scopes.size)
    var remaining = maximumRows
    var remainingExpirations = expireLimit
    var expiredEntities = 0
    var deletedTombstones = 0
    var deletedBytes = 0L
    scopes.foreach { scope =>
      val expired =
        if remaining > 0 && remainingExpirations > 0 then
          expiredTypedEntities(
            connection,
            scope,
            Math.min(
              Math.min(remaining, remainingExpirations),
              scopeShare
            ),
            cutoff
          )
        else Vector.empty
      var retainedByteDelta = 0L
      var lastProjectionRevision = scope.lastProjectionRevision
      expired.foreach { entity =>
        val activeReservation = reservation.getOrElse(
          throw new IllegalStateException(
            "typed realtime expiry is missing its storage reservation"
          )
        )
        consumeTypedStateGrowth(connection, activeReservation, 256L)
        lastProjectionRevision = Math.addExact(lastProjectionRevision, 1L)
        val revision = lastProjectionRevision
        val changed = executeUpdate(
          connection,
          """UPDATE toolycity.realtime_typed_entity_state
            |SET trip_instance_id = NULL, source_quality = 'deleted',
            |    content_fingerprint = ?, payload = NULL, is_active = false,
            |    current_revision = ?,
            |    expires_at = clock_timestamp() + interval '26 hours'
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ? AND entity_key = ?
            |  AND is_active AND expires_at <= ?""".stripMargin
        ) { statement =>
          statement.setString(1, fingerprint(s"deleted:$revision"))
          statement.setLong(2, revision)
          statement.setString(3, scope.providerId)
          statement.setString(4, scope.datasetId)
          statement.setString(5, scope.feedId)
          statement.setLong(6, scope.scopeId)
          statement.setString(7, scope.capability)
          statement.setString(8, entity.entityKey)
          statement.setTimestamp(9, Timestamp.from(cutoff))
        }
        if changed != 1 then
          throw new IllegalStateException(
            "typed realtime expiry row changed while locked"
          )
        upsertTypedProjectionIntent(
          connection,
          scope.providerId,
          scope.datasetId,
          scope.feedId,
          scope.scopeId,
          scope.capability,
          entity.entityKey,
          revision
        )
        retainedByteDelta = Math.addExact(
          retainedByteDelta,
          256L - entity.retainedBytes
        )
      }
      if expired.nonEmpty then
        executeUpdate(
          connection,
          """UPDATE toolycity.realtime_typed_feed_state
            |SET retained_bytes = retained_bytes + ?,
            |    last_projection_revision = ?
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ?""".stripMargin
        ) { statement =>
          statement.setLong(1, retainedByteDelta)
          statement.setLong(2, lastProjectionRevision)
          statement.setString(3, scope.providerId)
          statement.setString(4, scope.datasetId)
          statement.setString(5, scope.feedId)
          statement.setLong(6, scope.scopeId)
          statement.setString(7, scope.capability)
        }
      expiredEntities += expired.size
      remainingExpirations -= expired.size
      remaining -= expired.size

      if remaining > 0 then
        val scopeRemaining = Math.min(remaining, scopeShare - expired.size)
        val removed = cleanupTypedTombstones(
          connection,
          scope.providerId,
          scope.datasetId,
          scope.feedId,
          scope.scopeId,
          scope.capability,
          scopeRemaining,
          Some(cutoff)
        )
        deletedTombstones += removed._1
        deletedBytes = Math.addExact(deletedBytes, removed._2)
        remaining -= removed._1
    }
    val remainingWork = typedCleanupRemainder(connection, cutoff)
    RealtimeTypedCleanupResult(
      expiredEntities,
      deletedTombstones,
      deletedBytes,
      remainingWork._1,
      remainingWork._2,
      scopes.lastOption.map(scope =>
        RealtimeTypedCleanupCursor(
          scope.providerId,
          scope.datasetId,
          scope.feedId,
          scope.scopeId,
          scope.capability
        )
      )
    )

  private def typedCleanupScopes(
      connection: Connection,
      maximumScopes: Int,
      includeExpiredActive: Boolean,
      afterScope: Option[RealtimeTypedCleanupCursor],
      cutoff: Instant
  ): Vector[TypedCleanupScope] =
    val afterPredicate = afterScope.fold("")(_ =>
      """AND (feed.provider_id, feed.dataset_id, feed.feed_id,
        |         feed.feed_scope_id, feed.capability) > (?, ?, ?, ?, ?)""".stripMargin
    )
    query(
      connection,
      s"""SELECT feed.provider_id, feed.dataset_id, feed.feed_id,
        |       feed.feed_scope_id, feed.capability,
        |       feed.last_projection_revision
        |FROM toolycity.realtime_typed_feed_state AS feed
        |WHERE (
        |  (? AND EXISTS (
        |    SELECT 1 FROM toolycity.realtime_typed_entity_state AS entity
        |    WHERE entity.provider_id = feed.provider_id
        |      AND entity.dataset_id = feed.dataset_id
        |      AND entity.feed_id = feed.feed_id
        |      AND entity.feed_scope_id = feed.feed_scope_id
        |      AND entity.capability = feed.capability
        |      AND entity.is_active AND entity.expires_at <= ?
        |  )) OR EXISTS (
        |    SELECT 1 FROM toolycity.realtime_typed_entity_state AS entity
        |    WHERE entity.provider_id = feed.provider_id
        |      AND entity.dataset_id = feed.dataset_id
        |      AND entity.feed_id = feed.feed_id
        |      AND entity.feed_scope_id = feed.feed_scope_id
        |      AND entity.capability = feed.capability
        |      AND NOT entity.is_active
        |      AND entity.expires_at <= ?
        |      AND NOT EXISTS (
        |        SELECT 1 FROM toolycity.realtime_typed_projection_intent AS intent
        |        WHERE intent.provider_id = entity.provider_id
        |          AND intent.dataset_id = entity.dataset_id
        |          AND intent.feed_id = entity.feed_id
        |          AND intent.feed_scope_id = entity.feed_scope_id
        |          AND intent.capability = entity.capability
        |          AND intent.entity_key = entity.entity_key
        |      )
        |  )
        |) $afterPredicate
        |ORDER BY feed.provider_id, feed.dataset_id, feed.feed_id,
        |         feed.feed_scope_id, feed.capability
        |LIMIT ? FOR UPDATE OF feed SKIP LOCKED""".stripMargin
    ) { statement =>
      statement.setBoolean(1, includeExpiredActive)
      statement.setTimestamp(2, Timestamp.from(cutoff))
      statement.setTimestamp(3, Timestamp.from(cutoff))
      val limitIndex = afterScope match
        case None         => 4
        case Some(cursor) =>
          statement.setString(4, cursor.providerId)
          statement.setString(5, cursor.datasetId)
          statement.setString(6, cursor.feedId)
          statement.setLong(7, cursor.feedScopeId)
          statement.setString(8, cursor.capability)
          9
      statement.setInt(limitIndex, maximumScopes)
    } { result =>
      TypedCleanupScope(
        result.getString(1),
        result.getString(2),
        result.getString(3),
        result.getLong(4),
        result.getString(5),
        result.getLong(6)
      )
    }

  private def typedCleanupRemainder(
      connection: Connection,
      cutoff: Instant
  ): (Boolean, Option[Instant]) =
    query(
      connection,
      """WITH expired_active AS MATERIALIZED (
        |  SELECT entity.expires_at
        |  FROM toolycity.realtime_typed_entity_state AS entity
        |  WHERE entity.is_active AND entity.expires_at <= ?
        |  ORDER BY entity.expires_at
        |  LIMIT 1
        |), expired_tombstone AS MATERIALIZED (
        |  SELECT entity.expires_at
        |  FROM toolycity.realtime_typed_entity_state AS entity
        |  WHERE NOT entity.is_active
        |    AND entity.expires_at <= ?
        |    AND NOT EXISTS (
        |      SELECT 1 FROM toolycity.realtime_typed_projection_intent AS intent
        |      WHERE intent.provider_id = entity.provider_id
        |        AND intent.dataset_id = entity.dataset_id
        |        AND intent.feed_id = entity.feed_id
        |        AND intent.feed_scope_id = entity.feed_scope_id
        |        AND intent.capability = entity.capability
        |        AND intent.entity_key = entity.entity_key
        |    )
        |  ORDER BY entity.expires_at, entity.entity_key COLLATE "C"
        |  LIMIT 1
        |), expired AS (
        |  SELECT expires_at FROM expired_active
        |  UNION ALL
        |  SELECT expires_at FROM expired_tombstone
        |)
        |SELECT EXISTS (SELECT 1 FROM expired), min(expires_at) FROM expired""".stripMargin
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(cutoff))
      statement.setTimestamp(2, Timestamp.from(cutoff))
    } { result =>
      result.getBoolean(1) -> Option(result.getTimestamp(2)).map(_.toInstant)
    }.headOption.getOrElse(false -> None)

  private def cleanupCutoff(connection: Connection): Instant =
    query(connection, "SELECT clock_timestamp()")(_ => ())(
      _.getTimestamp(1)
    ).headOption
      .map(_.toInstant)
      .getOrElse(
        throw new IllegalStateException(
          "realtime cleanup cutoff is unavailable"
        )
      )

  private def expiredTypedEntities(
      connection: Connection,
      scope: TypedCleanupScope,
      maximumRows: Int,
      cutoff: Instant
  ): Vector[ExpiredTypedEntity] =
    query(
      connection,
      """SELECT entity_key, octet_length(payload::text)::bigint + 1024
        |FROM toolycity.realtime_typed_entity_state
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND feed_scope_id = ? AND capability = ? AND is_active
        |  AND expires_at <= ?
        |ORDER BY expires_at, entity_key COLLATE "C"
        |LIMIT ? FOR UPDATE SKIP LOCKED""".stripMargin
    ) { statement =>
      statement.setString(1, scope.providerId)
      statement.setString(2, scope.datasetId)
      statement.setString(3, scope.feedId)
      statement.setLong(4, scope.scopeId)
      statement.setString(5, scope.capability)
      statement.setTimestamp(6, Timestamp.from(cutoff))
      statement.setInt(7, maximumRows)
    } { result =>
      ExpiredTypedEntity(
        result.getString(1),
        result.getLong(2)
      )
    }

  private def processTypedEvent[A <: RealtimeCandidate](
      snapshot: FeedSnapshot[A],
      identity: RealtimeEventIdentity,
      typedWrite: Option[TypedSnapshotWrite]
  ): IO[RealtimeProcessingOutcome] =
    RealtimeEventIdentityValidation.validate(snapshot, identity) match
      case None =>
        IO.raiseError(
          new IllegalArgumentException("realtime event identity is invalid")
        )
      case Some(validated) =>
        val lifecycleCancellations = typedLifecycleCancellations(typedWrite)
        val lifecycleReferences = typedLifecycleReferences(typedWrite)
        val cancellationKeys = lifecycleCancellations.map(_._1).toSet
        val newLifecycleCapacity = lifecycleReferences.count { case (key, _) =>
          !cancellationKeys.contains(key)
        }
        val payloadBytes =
          typedWrite.toVector.flatMap(_.entities).foldLeft(0L) {
            case (total, entity) =>
              Math.addExact(
                total,
                entity.payload
                  .getBytes(java.nio.charset.StandardCharsets.UTF_8)
                  .length
                  .toLong +
                  TypedStateStorageOverheadBytes
              )
          }
        if payloadBytes > 16L * 1024L * 1024L then
          IO.raiseError(new RealtimePersistenceRejected(SnapshotTooLarge))
        else
          val initial = transactions.transaction { connection =>
            lockAndAuthorizeTypedSnapshot(connection, snapshot, typedWrite)
            val transport =
              existingTransportDecision(connection, snapshot, validated)
            val activeRows =
              if transport == ExistingRealtimeReceipt.New &&
                typedWrite.exists(write =>
                  write.mode == SnapshotUpdateMode.Full &&
                    write.mayReplaceFeedMembership
                )
              then activeTypedEntityCount(connection, snapshot.scope)
              else 0
            transport -> activeRows
          }
          initial.flatMap {
            case (ExistingRealtimeReceipt.Durable(outcome), _) =>
              IO.pure(outcome)
            case (initialDecision, activeRows) =>
              val createsCapacity = typedWrite
                .map(write => write.entities.size + write.removals.size)
                .getOrElse(0)
              val needsReplacementCapacity =
                typedWrite.exists(write =>
                  write.mode == SnapshotUpdateMode.Full &&
                    write.mayReplaceFeedMembership
                )
              val reserveRows =
                if initialDecision == ExistingRealtimeReceipt.RecordConflict
                then 1L
                else
                  2L + createsCapacity.toLong +
                    lifecycleCancellations.size.toLong +
                    newLifecycleCapacity.toLong +
                    (if needsReplacementCapacity then activeRows.toLong else 0L)
              val reserveBytes =
                if initialDecision == ExistingRealtimeReceipt.RecordConflict
                then RealtimeReceiptLimits.RowBytes
                else
                  2L * RealtimeReceiptLimits.RowBytes +
                    2L * payloadBytes +
                    lifecycleCancellations.size.toLong * 2048L +
                    newLifecycleCapacity.toLong * 4096L +
                    (if needsReplacementCapacity then activeRows.toLong * 256L
                     else 0L)
              admission
                .reservePooled(
                  reserveRows,
                  reserveBytes,
                  storageLane(identity)
                )
                .use { reservation =>
                  reservation.beforeWrite *> transactions
                    .transaction { connection =>
                      StorageReservationGate.assertActive(
                        connection,
                        reservation.reservationId,
                        "realtime_history",
                        reservation.ownerId,
                        reservation.fenceEpoch
                      )
                      lockAndAuthorizeTypedSnapshot(
                        connection,
                        snapshot,
                        typedWrite
                      )
                      lockReceiptIdentities(connection, snapshot, validated)
                      existingTransportDecision(
                        connection,
                        snapshot,
                        validated
                      ) match
                        case ExistingRealtimeReceipt.Durable(outcome) => outcome
                        case ExistingRealtimeReceipt.RecordConflict   =>
                          consumeReceiptGrowth(
                            connection,
                            reservation,
                            rows = 1L,
                            bytes = RealtimeReceiptLimits.RowBytes
                          )
                          insertEventReceipt(
                            connection,
                            snapshot,
                            validated,
                            "conflict",
                            terminalReceiptExpiry(connection)
                          )
                          RealtimeProcessingOutcome.Conflict
                        case ExistingRealtimeReceipt.New =>
                          brokerEvidenceOutcome(
                            connection,
                            validated.appendedAt,
                            RealtimeReceiptLimits.snapshotRetentionSeconds
                          ) match
                            case Some(outcome) =>
                              consumeReceiptGrowth(
                                connection,
                                reservation,
                                rows = 1L,
                                bytes = RealtimeReceiptLimits.RowBytes
                              )
                              insertEventReceipt(
                                connection,
                                snapshot,
                                validated,
                                outcome,
                                terminalReceiptExpiry(connection)
                              )
                              processingOutcome(outcome)
                            case None =>
                              existingLogicalMeasurement(
                                connection,
                                snapshot,
                                validated
                              ) match
                                case Some(existingFingerprint)
                                    if existingFingerprint ==
                                      validated.canonicalFingerprint =>
                                  consumeReceiptGrowth(
                                    connection,
                                    reservation,
                                    rows = 1L,
                                    bytes = RealtimeReceiptLimits.RowBytes
                                  )
                                  insertEventReceipt(
                                    connection,
                                    snapshot,
                                    validated,
                                    "duplicate",
                                    validated.appendedAt.plusSeconds(
                                      RealtimeReceiptLimits.snapshotRetentionSeconds
                                    )
                                  )
                                  RealtimeProcessingOutcome.Duplicate
                                case Some(_) =>
                                  consumeReceiptGrowth(
                                    connection,
                                    reservation,
                                    rows = 1L,
                                    bytes = RealtimeReceiptLimits.RowBytes
                                  )
                                  insertEventReceipt(
                                    connection,
                                    snapshot,
                                    validated,
                                    "conflict",
                                    terminalReceiptExpiry(connection)
                                  )
                                  RealtimeProcessingOutcome.Conflict
                                case None =>
                                  processNewTypedEvent(
                                    connection,
                                    snapshot,
                                    validated,
                                    typedWrite,
                                    lifecycleReferences,
                                    lifecycleCancellations,
                                    reservation
                                  )
                    }
                    .flatTap(_ => reservation.commit(0L, 0L))
                }
          }

  private def typedLifecycleCancellations(
      typedWrite: Option[TypedSnapshotWrite]
  ): Vector[(TripInstanceKey, TypedEntityWrite)] =
    typedWrite.toVector
      .flatMap(_.entities)
      .flatMap { entity =>
        if !entity.relationship.contains(SourceTripRelationship.Canceled) then
          None
        else
          entity.tripReference.flatMap { reference =>
            reference.status match
              case TripReferenceStatus.Resolved(key) => Some(key -> entity)
              case _                                 => None
          }
      }
      .groupMap(_._1)(_._2)
      .toVector
      .map { case (key, entities) =>
        val cancellation = entities.maxBy(entity =>
          (
            entity.observedAt
              .map(value => (value.getEpochSecond, value.getNano))
              .getOrElse((Long.MinValue, 0)),
            entity.entityKey
          )
        )
        key -> cancellation
      }
      .sortBy(pair => tripLifecycleIdentity(pair._1))

  private def typedLifecycleReferences(
      typedWrite: Option[TypedSnapshotWrite]
  ): Vector[(TripInstanceKey, TypedEntityWrite)] =
    typedWrite.toVector
      .flatMap(_.entities)
      .flatMap { entity =>
        entity.tripReference.flatMap { reference =>
          reference.status match
            case TripReferenceStatus.Resolved(key) => Some(key -> entity)
            case TripReferenceStatus.Unresolved(_) |
                TripReferenceStatus.Ambiguous(_, _) =>
              None
        }
      }
      .groupMap(_._1)(_._2)
      .toVector
      .map { case (key, entities) => key -> entities.minBy(_.entityKey) }
      .sortBy(pair => tripLifecycleIdentity(pair._1))

  private def processNewTypedEvent[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      identity: ValidatedRealtimeEventIdentity,
      typedWrite: Option[TypedSnapshotWrite],
      lifecycleReferences: Vector[(TripInstanceKey, TypedEntityWrite)],
      lifecycleCancellations: Vector[(TripInstanceKey, TypedEntityWrite)],
      reservation: RealtimeStorageReservation
  ): RealtimeProcessingOutcome =
    val cancellationKeys = lifecycleCancellations.map(_._1).toSet
    lockTripLifecycleReferences(
      connection,
      lifecycleReferences,
      lifecycleCancellations,
      typedWrite.toVector
        .flatMap(_.entities)
        .filter(_.tripReference.exists {
          _.status match
            case TripReferenceStatus.Resolved(_) => true
            case TripReferenceStatus.Unresolved(_) |
                TripReferenceStatus.Ambiguous(_, _) =>
              false
        })
    ) match
      case None =>
        consumeReceiptGrowth(
          connection,
          reservation,
          rows = 1L,
          bytes = RealtimeReceiptLimits.RowBytes
        )
        insertEventReceipt(
          connection,
          snapshot,
          identity,
          "permanently_rejected",
          terminalReceiptExpiry(connection)
        )
        RealtimeProcessingOutcome.PermanentlyRejected
      case Some(admission) =>
        val rejectedEntityKeys = typedWrite.toVector
          .flatMap(_.entities)
          .filter(entity =>
            entity.tripReference.exists(_.status match
              case TripReferenceStatus.Resolved(key) =>
                admission.rejectedTripKeys.contains(key)
              case TripReferenceStatus.Unresolved(_) |
                  TripReferenceStatus.Ambiguous(_, _) =>
                false)
          )
          .map(_.entityKey)
          .toSet
        val admittedWrite = typedWrite.map(write =>
          write.copy(
            completeness =
              if rejectedEntityKeys.nonEmpty then SnapshotCompleteness.Partial
              else write.completeness,
            hasDiagnostics =
              write.hasDiagnostics || rejectedEntityKeys.nonEmpty,
            entities = write.entities.filterNot(entity =>
              rejectedEntityKeys.contains(entity.entityKey)
            )
          )
        )
        consumeReceiptGrowth(
          connection,
          reservation,
          rows = 1L,
          bytes = RealtimeReceiptLimits.RowBytes
        )
        insertLogicalMeasurement(connection, snapshot, identity)
        val write = admittedWrite.fold(
          RealtimeSnapshotWriteResult(0, 0, 0, 0L)
        )(value =>
          writeTypedSnapshot(
            connection,
            snapshot,
            identity,
            value,
            reservation,
            rejectedEntityKeys
          )
        )
        val outcome = if write.revision < 0L then "stale" else "applied"
        val lockedCancellations = admission.acceptedReferences.filter(
          reference => cancellationKeys.contains(reference.key)
        )
        if outcome == "applied" && lockedCancellations.nonEmpty then
          persistTripUpdateCancellations(
            connection,
            snapshot,
            identity,
            lockedCancellations,
            reservation
          )
        if outcome == "applied" then
          val lifecycleCoverage =
            admission.acceptedReferences.filter(reference =>
              reference.previous.isEmpty &&
                !cancellationKeys.contains(reference.key)
            )
          persistTypedLifecycleCoverage(
            connection,
            snapshot,
            identity,
            lifecycleCoverage,
            reservation
          )
        consumeReceiptGrowth(
          connection,
          reservation,
          rows = 1L,
          bytes = RealtimeReceiptLimits.RowBytes
        )
        insertEventReceipt(
          connection,
          snapshot,
          identity,
          outcome,
          identity.appendedAt.plusSeconds(
            RealtimeReceiptLimits.snapshotRetentionSeconds
          ),
          capacityRows = 2,
          capacityBytes = 2L * RealtimeReceiptLimits.RowBytes
        )
        if outcome == "stale" then RealtimeProcessingOutcome.Stale
        else
          RealtimeProcessingOutcome.AppliedSnapshot(
            write.copy(rejectedEntities = rejectedEntityKeys.size)
          )

  private def lockTripLifecycleReferences(
      connection: Connection,
      references: Vector[(TripInstanceKey, TypedEntityWrite)],
      cancellations: Vector[(TripInstanceKey, TypedEntityWrite)],
      tripEntities: Vector[TypedEntityWrite]
  ): Option[TripLifecycleAdmission] =
    val cancellationByKey = cancellations.toVector
      .groupMap(_._1)(_._2)
      .view
      .mapValues(
        _.maxBy(entity =>
          (
            entity.observedAt
              .map(value => (value.getEpochSecond, value.getNano))
              .getOrElse((Long.MinValue, 0)),
            entity.entityKey
          )
        )
      )
      .toMap
    val ordered = references
      .map { case (key, entity) =>
        key -> cancellationByKey.getOrElse(key, entity)
      }
      .sortBy(pair => tripLifecycleIdentity(pair._1))
    lockTripLifecycleIdentities(connection, ordered.map(_._1))
    val acceptedAt =
      query(connection, "SELECT transaction_timestamp()")(_ => ())(
        _.getTimestamp(1).toInstant
      ).head
    val locked = ordered.map { case (key, entity) =>
      val previous = readTripLifecycleState(connection, key, lockRow = true)
      LockedTripReference(key, entity, previous, acceptedAt)
    }
    val futureEvidenceIsBounded = tripEntities.forall(_.observedAt.forall {
      _.compareTo(acceptedAt.plusSeconds(5L * 60L)) <= 0
    })
    val (accepted, rejected) = locked.partition { reference =>
      val isCancellation = cancellationByKey.contains(reference.key)
      val cancellationAt = reference.entity.observedAt.getOrElse(acceptedAt)
      val cancellationIsOrdered = !isCancellation ||
        reference.previous
          .flatMap(_.lastActualAt)
          .forall(lastActualAt => !cancellationAt.isBefore(lastActualAt))
      val lifecycleAllowsWrite = reference.previous match
        case Some(state) =>
          state.state == "active" || state.state == "stale" ||
          (isCancellation && state.state == "terminal" &&
            state.terminalOutcome.contains("cancelled"))
        case None =>
          TripLifecycleReplayEligibility.acceptsUnseenInstance(
            reference.key,
            reference.acceptedAt
          )
      lifecycleAllowsWrite && cancellationIsOrdered
    }
    Option.when(futureEvidenceIsBounded) {
      TripLifecycleAdmission(accepted, rejected.map(_.key).toSet)
    }

  private def persistTypedLifecycleCoverage[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      identity: ValidatedRealtimeEventIdentity,
      references: Vector[LockedTripReference],
      reservation: RealtimeStorageReservation
  ): Unit =
    if references.nonEmpty then
      val scopeId = snapshotScopeId(connection, snapshot.scope)
      references.foreach { reference =>
        val source = RealtimeSourceContext
          .from(
            snapshot.scope.datasetId,
            reference.entity.sourceNamespace,
            snapshot.scope.feedId
          )
          .fold(
            error => throw new RealtimePersistenceRejected(InvalidStoredData),
            source => source
          )
        consumeReceiptGrowth(
          connection,
          reservation,
          rows = 1L,
          bytes = 4096L
        )
        insertInitialTripLifecycleCoverage(
          connection,
          scopeId,
          reference.key,
          source,
          identity.eventId,
          reference.acceptedAt
        )
      }

  private def persistTripUpdateCancellations[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      identity: ValidatedRealtimeEventIdentity,
      cancellations: Vector[LockedTripReference],
      reservation: RealtimeStorageReservation
  ): Unit =
    val updates = cancellations.filterNot(
      _.previous.exists(state =>
        state.state == "terminal" &&
          state.terminalOutcome.contains("cancelled")
      )
    )
    if updates.nonEmpty then
      consumeReceiptGrowth(
        connection,
        reservation,
        rows = updates.size.toLong,
        bytes = updates.size.toLong * 2048L
      )
      updates.foreach { cancellation =>
        persistTripUpdateCancellation(
          connection,
          snapshot,
          identity.eventId,
          cancellation
        )
      }

  private def persistTripUpdateCancellation[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      eventId: String,
      cancellation: LockedTripReference
  ): Unit =
    val sourceDatasetId = snapshot.scope.datasetId.value
    val sourceFeedId = snapshot.scope.feedId.value
    val (sourceNamespaceKind, sourceNamespaceValue) =
      namespace(snapshot.scope.identityNamespace)
    val sourceScopeId = snapshotScopeId(connection, snapshot.scope)
    val terminalAt = cancellation.entity.observedAt.getOrElse(
      cancellation.acceptedAt
    )
    cancellation.previous match
      case None =>
        val (occurrenceKind, occurrenceStart) =
          cancellation.key.occurrence match
            case TripOccurrence.Scheduled       => ("scheduled", None)
            case TripOccurrence.Frequency(time) =>
              ("frequency", Some(time.seconds))
        execute(
          connection,
          """INSERT INTO toolycity.realtime_trip_lifecycle
            |  (provider_id, dataset_id, version_id, trip_id, service_date,
            |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
            |   tracking_started_at, accepted_observation_count, last_event_id,
            |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
            |   last_source_namespace_kind, last_source_namespace_value,
            |   terminal_outcome, terminal_reason, terminal_at, terminal_event_id,
            |   terminal_accepted_at, terminal_cutoff_at,
            |   terminal_source_dataset_id, terminal_source_feed_id,
            |   terminal_source_scope_id, terminal_source_namespace_kind,
            |   terminal_source_namespace_value)
            |VALUES (?, ?, ?, ?, ?, ?, ?, 'terminal', ?, 0, ?, ?, ?, ?, ?, ?,
            |        'cancelled', 'authoritative_cancellation', ?, ?, ?,
            |        ?, ?, ?, ?, ?, ?)""".stripMargin
        ) { statement =>
          bindTripLifecycleKey(
            statement,
            cancellation.key,
            occurrenceKind,
            occurrenceStart
          )
          statement.setTimestamp(8, Timestamp.from(cancellation.acceptedAt))
          statement.setString(9, eventId)
          statement.setString(10, sourceDatasetId)
          statement.setString(11, sourceFeedId)
          statement.setLong(12, sourceScopeId)
          statement.setString(13, sourceNamespaceKind)
          statement.setString(14, sourceNamespaceValue)
          statement.setTimestamp(15, Timestamp.from(terminalAt))
          statement.setString(16, eventId)
          statement.setTimestamp(17, Timestamp.from(cancellation.acceptedAt))
          statement.setTimestamp(
            18,
            Timestamp.from(cancellation.acceptedAt.plusSeconds(30 * 60L))
          )
          statement.setString(19, sourceDatasetId)
          statement.setString(20, sourceFeedId)
          statement.setLong(21, sourceScopeId)
          statement.setString(22, sourceNamespaceKind)
          statement.setString(23, sourceNamespaceValue)
        }
      case Some(state) if state.state == "active" || state.state == "stale" =>
        val (occurrenceKind, occurrenceStart) =
          cancellation.key.occurrence match
            case TripOccurrence.Scheduled       => ("scheduled", None)
            case TripOccurrence.Frequency(time) =>
              ("frequency", Some(time.seconds))
        val updated = executeUpdate(
          connection,
          """UPDATE toolycity.realtime_trip_lifecycle
            |SET lifecycle_state = 'terminal',
            |    last_event_id = ?,
            |    last_source_dataset_id = ?,
            |    last_source_feed_id = ?,
            |    last_source_scope_id = ?,
            |    last_source_namespace_kind = ?,
            |    last_source_namespace_value = ?,
            |    terminal_outcome = 'cancelled',
            |    terminal_reason = 'authoritative_cancellation',
            |    terminal_at = ?,
            |    terminal_event_id = ?,
            |    terminal_accepted_at = ?,
            |    terminal_cutoff_at = ?,
            |    terminal_source_dataset_id = ?,
            |    terminal_source_feed_id = ?,
            |    terminal_source_scope_id = ?,
            |    terminal_source_namespace_kind = ?,
            |    terminal_source_namespace_value = ?,
            |    updated_at = transaction_timestamp()
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ? AND service_date = ? AND occurrence_kind = ?
            |  AND occurrence_start_seconds IS NOT DISTINCT FROM ?
            |  AND lifecycle_state IN ('active', 'stale')""".stripMargin
        ) { statement =>
          statement.setString(1, eventId)
          statement.setString(2, sourceDatasetId)
          statement.setString(3, sourceFeedId)
          statement.setLong(4, sourceScopeId)
          statement.setString(5, sourceNamespaceKind)
          statement.setString(6, sourceNamespaceValue)
          statement.setTimestamp(7, Timestamp.from(terminalAt))
          statement.setString(8, eventId)
          statement.setTimestamp(9, Timestamp.from(cancellation.acceptedAt))
          statement.setTimestamp(
            10,
            Timestamp.from(cancellation.acceptedAt.plusSeconds(30 * 60L))
          )
          statement.setString(11, sourceDatasetId)
          statement.setString(12, sourceFeedId)
          statement.setLong(13, sourceScopeId)
          statement.setString(14, sourceNamespaceKind)
          statement.setString(15, sourceNamespaceValue)
          bindTripLifecycleKey(
            statement,
            cancellation.key,
            occurrenceKind,
            occurrenceStart,
            16
          )
        }
        if updated != 1 then
          throw new IllegalStateException(
            "trip lifecycle cancellation lost its admission lock"
          )
      case Some(_) => ()

  def finalizeDueTripLifecycles(
      maximumRows: Int = 64
  ): IO[TripLifecycleFinalizationBatch] =
    if maximumRows <= 0 || maximumRows > 100 then
      IO.raiseError(
        new IllegalArgumentException(
          "trip lifecycle finalization limit is invalid"
        )
      )
    else
      countDueTripLifecycles(maximumRows).flatMap { due =>
        if due.count == 0 then
          transactions
            .transaction(connection => tripLifecycleOldestDueAge(connection))
            .map(age => TripLifecycleFinalizationBatch(0, age.nonEmpty, age))
        else
          val dueCount = due.count
          val rowsPerFinalization = 2L
          val bytesPerFinalization = 16_384L
          val reservedRows = Math.multiplyExact(
            dueCount.toLong,
            rowsPerFinalization
          )
          val reservedBytes = Math.multiplyExact(
            dueCount.toLong,
            bytesPerFinalization
          )
          withRetentionAdmission(reservedRows, reservedBytes) {
            (reservation, operationKind) =>
              transactions
                .transaction { connection =>
                  StorageReservationGate.assertActive(
                    connection,
                    reservation.reservationId,
                    operationKind,
                    reservation.ownerId,
                    reservation.fenceEpoch
                  )
                  val lifecycleIds = query(
                    connection,
                    """SELECT lifecycle_id
                      |FROM toolycity.realtime_trip_lifecycle AS lifecycle
                      |WHERE lifecycle.lifecycle_state = 'terminal'
                      |  AND lifecycle.terminal_cutoff_at <= ?
                      |ORDER BY lifecycle.terminal_cutoff_at, lifecycle.lifecycle_id
                      |LIMIT ? FOR UPDATE SKIP LOCKED""".stripMargin
                  ) { statement =>
                    statement.setTimestamp(1, Timestamp.from(due.cutoff))
                    statement.setInt(2, dueCount)
                  }(_.getLong(1))
                  if lifecycleIds.nonEmpty then
                    val actualRows = Math.multiplyExact(
                      lifecycleIds.size.toLong,
                      rowsPerFinalization
                    )
                    val actualBytes = Math.multiplyExact(
                      lifecycleIds.size.toLong,
                      bytesPerFinalization
                    )
                    StorageReservationGate.consume(
                      connection,
                      reservation.reservationId,
                      operationKind,
                      reservation.ownerId,
                      reservation.fenceEpoch,
                      actualRows,
                      actualBytes,
                      "realtime"
                    )
                    lifecycleIds.foreach(lifecycleId =>
                      finalizeTripLifecycleSummary(
                        connection,
                        lifecycleId,
                        due.cutoff
                      )
                    )
                  val oldestDueAge = tripLifecycleOldestDueAge(connection)
                  TripLifecycleFinalizationBatch(
                    lifecycleIds.size,
                    oldestDueAge.nonEmpty,
                    oldestDueAge
                  )
                }
                .flatTap(batch =>
                  reservation.commit(
                    Math.multiplyExact(
                      batch.finalized.toLong,
                      rowsPerFinalization
                    ),
                    Math.multiplyExact(
                      batch.finalized.toLong,
                      bytesPerFinalization
                    )
                  )
                )
          }.flatMap {
            case Right(batch) => IO.pure(batch)
            case Left(denied) => IO.raiseError(denied)
          }
      }

  private def countDueTripLifecycles(
      maximumRows: Int
  ): IO[DueTripLifecycleFinalization] =
    transactions.transaction { connection =>
      val cutoff = query(
        connection,
        "SELECT clock_timestamp()"
      )(_ => ())(_.getTimestamp(1).toInstant).head
      val count = query(
        connection,
        """SELECT count(*)::integer
          |FROM (
          |  SELECT lifecycle_id
          |  FROM toolycity.realtime_trip_lifecycle
          |  WHERE lifecycle_state = 'terminal'
          |    AND terminal_cutoff_at <= ?
          |  ORDER BY terminal_cutoff_at, lifecycle_id
          |  LIMIT ?
          |) AS due""".stripMargin
      ) { statement =>
        statement.setTimestamp(1, Timestamp.from(cutoff))
        statement.setInt(2, maximumRows)
      }(_.getInt(1)).headOption.getOrElse(0)
      DueTripLifecycleFinalization(cutoff, count)
    }

  private def tripLifecycleOldestDueAge(
      connection: Connection
  ): Option[Long] =
    query(
      connection,
      """SELECT CASE WHEN min(terminal_cutoff_at) IS NULL THEN NULL
        |  ELSE floor(greatest(0, extract(epoch FROM
        |    (clock_timestamp() - min(terminal_cutoff_at)))))::bigint END
        |FROM toolycity.realtime_trip_lifecycle
        |WHERE lifecycle_state = 'terminal'
        |  AND terminal_cutoff_at <= clock_timestamp()""".stripMargin
    )(_ => ()) { result =>
      Option(result.getObject(1)).map(_ => result.getLong(1))
    }.headOption.flatten

  private def finalizeTripLifecycleSummary(
      connection: Connection,
      lifecycleId: Long,
      finalizedAt: Instant
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.realtime_trip_summary
        |  (provider_id, dataset_id, version_id, trip_id, service_date,
        |   occurrence_kind, occurrence_start_seconds, terminal_outcome,
        |   terminal_reason, planned_start_at, planned_end_at,
        |   first_actual_at, last_actual_at,
        |   accepted_observation_count, actual_span_microseconds, terminal_at,
        |   terminal_event_id, terminal_accepted_at,
        |   terminal_source_dataset_id, terminal_source_feed_id,
        |   terminal_source_scope_id, terminal_source_namespace_kind,
        |   terminal_source_namespace_value, finalized_at, expires_at)
        |SELECT provider_id, dataset_id, version_id, trip_id, service_date,
        |       occurrence_kind, occurrence_start_seconds, terminal_outcome,
        |       terminal_reason, planned_start_at, planned_end_at,
        |       first_actual_at, last_actual_at,
        |       accepted_observation_count,
        |       CASE WHEN first_actual_at IS NULL THEN NULL
        |         ELSE (extract(epoch FROM (last_actual_at - first_actual_at))
        |           * 1000000)::bigint END,
        |       terminal_at, terminal_event_id, terminal_accepted_at,
        |       terminal_source_dataset_id, terminal_source_feed_id,
        |       terminal_source_scope_id, terminal_source_namespace_kind,
         |       terminal_source_namespace_value, ?,
         |       ?::timestamptz + (?::double precision * interval '1 second')
        |FROM toolycity.realtime_trip_lifecycle
        |WHERE lifecycle_id = ? AND lifecycle_state = 'terminal'
        |  AND terminal_cutoff_at <= ?
        |ON CONFLICT ON CONSTRAINT realtime_trip_summary_instance_unique
        |DO NOTHING""".stripMargin
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(finalizedAt))
      statement.setTimestamp(2, Timestamp.from(finalizedAt))
      statement.setLong(
        3,
        TripLifecyclePolicy.DefaultSummaryRetention.getSeconds
      )
      statement.setLong(4, lifecycleId)
      statement.setTimestamp(5, Timestamp.from(finalizedAt))
    }
    val exactSummaryExists = query(
      connection,
      """SELECT EXISTS (
        |  SELECT 1
        |  FROM toolycity.realtime_trip_summary AS summary
        |  JOIN toolycity.realtime_trip_lifecycle AS lifecycle
        |    ON summary.provider_id = lifecycle.provider_id
        |   AND summary.dataset_id = lifecycle.dataset_id
        |   AND summary.version_id = lifecycle.version_id
        |   AND summary.trip_id = lifecycle.trip_id
        |   AND summary.service_date = lifecycle.service_date
        |   AND summary.occurrence_kind = lifecycle.occurrence_kind
        |   AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
        |       lifecycle.occurrence_start_seconds
        |  WHERE lifecycle.lifecycle_id = ?
        |    AND summary.terminal_outcome = lifecycle.terminal_outcome
        |    AND summary.terminal_reason = lifecycle.terminal_reason
        |    AND summary.planned_start_at IS NOT DISTINCT FROM lifecycle.planned_start_at
        |    AND summary.planned_end_at IS NOT DISTINCT FROM lifecycle.planned_end_at
        |    AND summary.first_actual_at IS NOT DISTINCT FROM lifecycle.first_actual_at
        |    AND summary.last_actual_at IS NOT DISTINCT FROM lifecycle.last_actual_at
        |    AND summary.accepted_observation_count = lifecycle.accepted_observation_count
        |    AND summary.actual_span_microseconds IS NOT DISTINCT FROM
        |      CASE WHEN lifecycle.first_actual_at IS NULL THEN NULL
        |        ELSE (extract(epoch FROM
        |          (lifecycle.last_actual_at - lifecycle.first_actual_at))
        |          * 1000000)::bigint END
        |    AND summary.terminal_at = lifecycle.terminal_at
        |    AND summary.terminal_event_id IS NOT DISTINCT FROM lifecycle.terminal_event_id
        |    AND summary.terminal_accepted_at = lifecycle.terminal_accepted_at
        |    AND summary.terminal_source_dataset_id IS NOT DISTINCT FROM lifecycle.terminal_source_dataset_id
        |    AND summary.terminal_source_feed_id IS NOT DISTINCT FROM lifecycle.terminal_source_feed_id
        |    AND summary.terminal_source_scope_id IS NOT DISTINCT FROM lifecycle.terminal_source_scope_id
        |    AND summary.terminal_source_namespace_kind IS NOT DISTINCT FROM lifecycle.terminal_source_namespace_kind
        |    AND summary.terminal_source_namespace_value IS NOT DISTINCT FROM lifecycle.terminal_source_namespace_value
        |)""".stripMargin
    )(_.setLong(1, lifecycleId))(_.getBoolean(1)).headOption.getOrElse(false)
    if !exactSummaryExists then
      throw new IllegalStateException(
        "trip lifecycle summary conflicts with terminal evidence"
      )
    val updated = executeUpdate(
      connection,
      """UPDATE toolycity.realtime_trip_lifecycle
        |SET lifecycle_state = 'finalized',
        |    finalized_at = ?,
         |    details_eligible_at = ?::timestamptz
         |      + (?::double precision * interval '1 second'),
         |    replay_protection_until = ?::timestamptz
         |      + (?::double precision * interval '1 second'),
        |    updated_at = ?
        |WHERE lifecycle_id = ? AND lifecycle_state = 'terminal'
        |  AND terminal_cutoff_at <= ?""".stripMargin
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(finalizedAt))
      statement.setTimestamp(2, Timestamp.from(finalizedAt))
      statement.setLong(
        3,
        TripLifecyclePolicy.TerminalDataGrace.getSeconds
      )
      statement.setTimestamp(4, Timestamp.from(finalizedAt))
      statement.setLong(
        5,
        TripLifecyclePolicy.DefaultReplayProtectionHorizon.getSeconds
      )
      statement.setTimestamp(6, Timestamp.from(finalizedAt))
      statement.setLong(7, lifecycleId)
      statement.setTimestamp(8, Timestamp.from(finalizedAt))
    }
    if updated != 1 then
      throw new IllegalStateException(
        "trip lifecycle finalization lost its locked terminal row"
      )

  private def snapshotScopeId(
      connection: Connection,
      scope: FeedSnapshotScope
  ): Long = admittedScopeId(connection, scope, None)

  private def lockAndAuthorizeTypedSnapshot[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      typedWrite: Option[TypedSnapshotWrite]
  ): Unit =
    val updateMode = typedWrite.map(_.mode)
    lockAndAdmitSnapshotScope(connection, snapshot.scope, updateMode)
    typedWrite.toVector
      .flatMap(_.entities)
      .flatMap(_.identityRequirements)
      .toVector
      .distinct
      .sortBy { requirement =>
        val (kind, value) = namespace(requirement.namespace)
        (
          kind,
          value,
          requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
        )
      }
      .foreach(requirement =>
        lockIdentityAuthorization(connection, snapshot.scope, requirement)
      )

  private def activeTypedEntityCount(
      connection: Connection,
      scope: FeedSnapshotScope
  ): Int =
    val scopeId = admittedScopeId(connection, scope, None)
    query(
      connection,
      """SELECT count(*) FROM toolycity.realtime_typed_entity_state
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND feed_scope_id = ? AND capability = ? AND is_active""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.datasetId.value)
      statement.setString(3, scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, capabilityCode(scope.capability))
    }(_.getInt(1)).headOption.getOrElse(0)

  private def writeTypedSnapshot[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      identity: ValidatedRealtimeEventIdentity,
      write: TypedSnapshotWrite,
      reservation: RealtimeStorageReservation,
      protectedEntityKeys: Set[String]
  ): RealtimeSnapshotWriteResult =
    val scopeId = lockAndAdmitSnapshotScope(
      connection,
      snapshot.scope,
      Some(write.mode)
    )
    val feedState = lockTypedFeedState(connection, snapshot, scopeId)
    if !typedGenerationIsNewer(snapshot, feedState) then
      RealtimeSnapshotWriteResult(write.entities.size, 0, 0, -1L)
    else
      val cleaned = cleanupTypedTombstones(
        connection,
        snapshot.scope.datasetId.providerId.value,
        snapshot.scope.datasetId.value,
        snapshot.scope.feedId.value,
        scopeId,
        capabilityCode(snapshot.scope.capability),
        256
      )
      var retainedRows = feedState.retainedRows - cleaned._1
      var retainedBytes = feedState.retainedBytes - cleaned._2
      var changedEntities = 0
      var removedEntities = 0
      var latestRevision = 0L
      var lastProjectionRevision = feedState.lastProjectionRevision
      val upsertKeys = write.entities.iterator.map(_.entityKey).toSet
      write.entities.foreach { entity =>
        val tripInstanceId = entity.tripReference.flatMap { reference =>
          reference.status match
            case TripReferenceStatus.Resolved(key) =>
              Some(putTripInstance(connection, key, reference))
            case TripReferenceStatus.Unresolved(_) |
                TripReferenceStatus.Ambiguous(_, _) =>
              None
        }
        val previous = typedEntityState(
          connection,
          snapshot.scope,
          scopeId,
          entity.entityKey
        )
        val same = previous.exists { existing =>
          existing.isActive && existing.fingerprint == entity.fingerprint &&
          existing.observedAt == entity.observedAt &&
          existing.quality == entity.quality &&
          existing.tripInstanceId == tripInstanceId
        }
        if !same then
          val storedBytes =
            canonicalJsonBytes(connection, entity.payload) +
              TypedStateStorageOverheadBytes
          val previousBytes = previous.fold(0L)(_.retainedBytes)
          val rowDelta = if previous.isEmpty then 1 else 0
          val nextRows = Math.addExact(retainedRows, rowDelta)
          val nextBytes =
            Math.addExact(retainedBytes - previousBytes, storedBytes)
          if nextRows > 8192 || nextBytes > 16L * 1024L * 1024L then
            throw new RealtimePersistenceRejected(TypedStateCapacityExceeded)
          lastProjectionRevision = Math.addExact(lastProjectionRevision, 1L)
          val revision = lastProjectionRevision
          consumeTypedStateGrowth(
            connection,
            reservation,
            storedBytes
          )
          upsertTypedEntity(
            connection,
            snapshot,
            scopeId,
            entity,
            tripInstanceId,
            revision
          )
          upsertTypedProjectionIntent(
            connection,
            snapshot.scope,
            scopeId,
            entity.entityKey,
            revision
          )
          retainedRows = nextRows
          retainedBytes = nextBytes
          changedEntities += 1
          latestRevision = Math.max(latestRevision, revision)
      }

      val removals =
        if write.mode == SnapshotUpdateMode.Delta && write.mayReplaceFeedMembership
        then write.removals
        else Vector.empty
      val omitted =
        if write.mode == SnapshotUpdateMode.Full && write.mayReplaceFeedMembership
        then
          activeTypedEntityKeys(connection, snapshot.scope, scopeId)
            .filterNot(entityKey =>
              upsertKeys.contains(entityKey) ||
                protectedEntityKeys.contains(entityKey)
            )
        else Vector.empty
      (removals ++ omitted).distinct.foreach { entityKey =>
        val revision = Math.addExact(lastProjectionRevision, 1L)
        markTypedEntityDeleted(
          connection,
          snapshot,
          scopeId,
          entityKey,
          reservation,
          revision
        ) match
          case Some((revision, bytesDelta)) =>
            lastProjectionRevision = revision
            retainedBytes = Math.addExact(retainedBytes, bytesDelta)
            changedEntities += 1
            removedEntities += 1
            latestRevision = Math.max(latestRevision, revision)
          case None => ()
      }

      val (incomingMode, incomingModeSourceCode) = snapshot.scope.mode
        .map(modeCode)
        .fold((None, None)) { case (mode, sourceCode) =>
          (Some(mode), sourceCode)
        }
      val scopeMatches =
        feedState.scopeRegionId == snapshot.scope.region.map(_.value) &&
          feedState.scopeNetworkId == snapshot.scope.network.map(_.value) &&
          feedState.scopeMode == incomingMode &&
          feedState.scopeModeSourceCode == incomingModeSourceCode
      val canReconcileScope =
        write.mode == SnapshotUpdateMode.Full &&
          write.mayReplaceFeedMembership &&
          snapshot.scope.region.nonEmpty &&
          snapshot.scope.network.nonEmpty &&
          protectedEntityKeys.isEmpty
      val scopeAmbiguous =
        if canReconcileScope then false
        else feedState.scopeAmbiguous || !scopeMatches

      execute(
        connection,
        """UPDATE toolycity.realtime_typed_feed_state
          |SET last_snapshot_received_at = ?, last_snapshot_published_at = ?,
          |    last_generation_id = ?, last_update_mode = ?,
          |    last_completeness = ?, retained_rows = ?, retained_bytes = ?,
          |    last_projection_revision = ?, scope_region_id = ?,
          |    scope_network_id = ?, scope_mode = ?,
          |    scope_mode_source_code = ?, scope_ambiguous = ?
          |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
          |  AND feed_scope_id = ? AND capability = ?""".stripMargin
      ) { statement =>
        statement.setTimestamp(1, Timestamp.from(snapshot.receivedAt))
        setOptionalTimestamp(statement, 2, snapshot.publishedAt)
        statement.setString(3, identity.logicalMeasurementId)
        statement.setString(4, snapshotModeCode(write.mode))
        statement.setString(5, completenessCode(write.completeness))
        statement.setInt(6, retainedRows)
        statement.setLong(7, retainedBytes)
        statement.setLong(8, lastProjectionRevision)
        setOptionalString(statement, 9, snapshot.scope.region.map(_.value))
        setOptionalString(statement, 10, snapshot.scope.network.map(_.value))
        setOptionalString(statement, 11, incomingMode)
        setOptionalString(statement, 12, incomingModeSourceCode)
        statement.setBoolean(13, scopeAmbiguous)
        statement.setString(14, snapshot.scope.datasetId.providerId.value)
        statement.setString(15, snapshot.scope.datasetId.value)
        statement.setString(16, snapshot.scope.feedId.value)
        statement.setLong(17, scopeId)
        statement.setString(18, capabilityCode(snapshot.scope.capability))
      }
      RealtimeSnapshotWriteResult(
        write.entities.size,
        changedEntities,
        removedEntities,
        latestRevision
      )

  private def lockTypedFeedState[A <: RealtimeCandidate](
      connection: Connection,
      snapshot: FeedSnapshot[A],
      scopeId: Long
  ): TypedFeedState =
    val (kind, namespaceValue) = namespace(snapshot.scope.identityNamespace)
    execute(
      connection,
      """INSERT INTO toolycity.realtime_typed_feed_state
        |  (provider_id, dataset_id, feed_id, feed_scope_id,
        |   scope_namespace_kind, scope_namespace_value, capability,
        |   scope_region_id, scope_network_id, scope_mode,
        |   scope_mode_source_code, scope_ambiguous,
        |   last_snapshot_received_at, last_generation_id, last_update_mode,
        |   last_completeness)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, TRUE,
        |        TIMESTAMPTZ 'epoch', ?, 'delta', 'partial')
        |ON CONFLICT DO NOTHING""".stripMargin
    ) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, kind)
      statement.setString(6, namespaceValue)
      statement.setString(7, capabilityCode(snapshot.scope.capability))
      setOptionalString(statement, 8, snapshot.scope.region.map(_.value))
      setOptionalString(statement, 9, snapshot.scope.network.map(_.value))
      setOptionalString(
        statement,
        10,
        snapshot.scope.mode.map(modeCode(_)._1)
      )
      setOptionalString(
        statement,
        11,
        snapshot.scope.mode.flatMap(modeCode(_)._2)
      )
      statement.setString(12, "0" * 64)
    }
    query(
      connection,
      """SELECT last_snapshot_received_at, last_snapshot_published_at,
        |       retained_rows, retained_bytes, last_projection_revision,
        |       scope_region_id, scope_network_id, scope_mode,
        |       scope_mode_source_code, scope_ambiguous
        |FROM toolycity.realtime_typed_feed_state
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND feed_scope_id = ? AND capability = ? FOR UPDATE""".stripMargin
    ) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, capabilityCode(snapshot.scope.capability))
    } { result =>
      TypedFeedState(
        result.getTimestamp(1).toInstant,
        Option(result.getTimestamp(2)).map(_.toInstant),
        result.getInt(3),
        result.getLong(4),
        result.getLong(5),
        Option(result.getString(6)),
        Option(result.getString(7)),
        Option(result.getString(8)),
        Option(result.getString(9)),
        result.getBoolean(10)
      )
    }.headOption.getOrElse(
      throw new IllegalStateException(
        "typed realtime feed state is unavailable"
      )
    )

  private def typedGenerationIsNewer[A <: RealtimeCandidate](
      snapshot: FeedSnapshot[A],
      state: TypedFeedState
  ): Boolean =
    if state.lastReceivedAt == Instant.EPOCH then true
    else
      (snapshot.publishedAt, state.lastPublishedAt) match
        case (Some(incoming), Some(previous)) =>
          incoming.isAfter(previous) && snapshot.receivedAt.isAfter(
            state.lastReceivedAt
          )
        case (None, None) => snapshot.receivedAt.isAfter(state.lastReceivedAt)
        case _            => false

  private def typedEntityState(
      connection: Connection,
      scope: FeedSnapshotScope,
      scopeId: Long,
      entityKey: String
  ): Option[TypedEntityState] =
    query(
      connection,
      """SELECT current_revision, is_active, content_fingerprint,
        |       source_observed_at, source_quality, trip_instance_id,
        |       CASE WHEN payload IS NULL THEN 256 ELSE octet_length(payload::text) + 1024 END
        |FROM toolycity.realtime_typed_entity_state
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND feed_scope_id = ? AND capability = ? AND entity_key = ? FOR UPDATE""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.datasetId.value)
      statement.setString(3, scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, capabilityCode(scope.capability))
      statement.setString(6, entityKey)
    } { result =>
      val tripInstance = result.getLong(6)
      val tripInstanceOption = Option.when(!result.wasNull())(tripInstance)
      TypedEntityState(
        result.getLong(1),
        result.getBoolean(2),
        result.getString(3),
        Option(result.getTimestamp(4)).map(_.toInstant),
        result.getString(5),
        tripInstanceOption,
        result.getLong(7)
      )
    }.headOption

  private def canonicalJsonBytes(connection: Connection, value: String): Long =
    query(connection, "SELECT octet_length(?::jsonb::text)::bigint")(
      _.setString(1, value)
    )(_.getLong(1)).headOption.getOrElse(
      throw new IllegalStateException("typed realtime payload is unavailable")
    )

  private def consumeTypedStateGrowth(
      connection: Connection,
      reservation: RealtimeStorageReservation,
      bytes: Long
  ): Unit =
    StorageReservationGate.consume(
      connection,
      reservation.reservationId,
      "realtime_history",
      reservation.ownerId,
      reservation.fenceEpoch,
      rows = 1L,
      bytes = bytes,
      phase = "realtime"
    )

  private def upsertTypedEntity(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      scopeId: Long,
      entity: TypedEntityWrite,
      tripInstanceId: Option[Long],
      revision: Long
  ): Unit =
    val (entityKind, entityNamespaceValue) = namespace(entity.sourceNamespace)
    val sourceTrip = entity.tripReference.map(_.source)
    val tripNamespace = sourceTrip.map(value => namespace(value.namespace))
    val relationship = entity.relationship.map(relationshipCode)
    execute(
      connection,
      """INSERT INTO toolycity.realtime_typed_entity_state
        |  (provider_id, dataset_id, feed_id, feed_scope_id, capability,
        |   entity_key, source_namespace_kind, source_namespace_value,
        |   source_entity_id, trip_instance_id, trip_namespace_kind,
        |   trip_namespace_value, source_trip_id, source_service_date,
        |   source_start_seconds, source_relationship, source_relationship_code,
        |   source_observed_at, source_published_at, source_received_at,
        |   source_quality, content_fingerprint, payload, is_active,
        |   current_revision, expires_at)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?::jsonb, true, ?, ?)
        |ON CONFLICT (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
        |DO UPDATE SET source_namespace_kind = EXCLUDED.source_namespace_kind,
        |  source_namespace_value = EXCLUDED.source_namespace_value,
        |  source_entity_id = EXCLUDED.source_entity_id,
        |  trip_instance_id = EXCLUDED.trip_instance_id,
        |  trip_namespace_kind = EXCLUDED.trip_namespace_kind,
        |  trip_namespace_value = EXCLUDED.trip_namespace_value,
        |  source_trip_id = EXCLUDED.source_trip_id,
        |  source_service_date = EXCLUDED.source_service_date,
        |  source_start_seconds = EXCLUDED.source_start_seconds,
        |  source_relationship = EXCLUDED.source_relationship,
        |  source_relationship_code = EXCLUDED.source_relationship_code,
        |  source_observed_at = EXCLUDED.source_observed_at,
        |  source_published_at = EXCLUDED.source_published_at,
        |  source_received_at = EXCLUDED.source_received_at,
        |  source_quality = EXCLUDED.source_quality,
        |  content_fingerprint = EXCLUDED.content_fingerprint,
        |  payload = EXCLUDED.payload, is_active = true,
        |  current_revision = EXCLUDED.current_revision,
        |  expires_at = EXCLUDED.expires_at""".stripMargin
    ) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, capabilityCode(snapshot.scope.capability))
      statement.setString(6, entity.entityKey)
      statement.setString(7, entityKind)
      statement.setString(8, entityNamespaceValue)
      statement.setString(9, entity.sourceEntityId)
      setOptionalLong(statement, 10, tripInstanceId)
      statement.setString(11, tripNamespace.map(_._1).orNull)
      statement.setString(12, tripNamespace.map(_._2).orNull)
      statement.setString(13, sourceTrip.flatMap(_.tripId.map(_.value)).orNull)
      statement.setObject(
        14,
        sourceTrip.flatMap(_.serviceDate.map(_.value)).orNull
      )
      setOptionalLong(
        statement,
        15,
        sourceTrip.flatMap(_.startTime.map(_.seconds))
      )
      statement.setString(16, relationship.map(_._1).orNull)
      statement.setString(17, relationship.flatMap(_._2).orNull)
      setOptionalTimestamp(statement, 18, entity.observedAt)
      setOptionalTimestamp(statement, 19, snapshot.publishedAt)
      statement.setTimestamp(20, Timestamp.from(snapshot.receivedAt))
      statement.setString(21, entity.quality)
      statement.setString(22, entity.fingerprint)
      statement.setString(23, entity.payload)
      statement.setLong(24, revision)
      statement.setTimestamp(25, Timestamp.from(entity.expiresAt))
    }

  private def upsertTypedProjectionIntent(
      connection: Connection,
      scope: FeedSnapshotScope,
      scopeId: Long,
      entityKey: String,
      revision: Long
  ): Unit =
    upsertTypedProjectionIntent(
      connection,
      scope.datasetId.providerId.value,
      scope.datasetId.value,
      scope.feedId.value,
      scopeId,
      capabilityCode(scope.capability),
      entityKey,
      revision
    )

  private def upsertTypedProjectionIntent(
      connection: Connection,
      providerId: String,
      datasetId: String,
      feedId: String,
      scopeId: Long,
      capability: String,
      entityKey: String,
      revision: Long
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.realtime_typed_projection_intent
        |  (provider_id, dataset_id, feed_id, feed_scope_id, capability,
        |   entity_key, projection_revision)
        |VALUES (?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (provider_id, dataset_id, feed_id, feed_scope_id, capability, entity_key)
        |DO UPDATE SET projection_revision = EXCLUDED.projection_revision
        |WHERE toolycity.realtime_typed_projection_intent.projection_revision <
        |      EXCLUDED.projection_revision""".stripMargin
    ) { statement =>
      statement.setString(1, providerId)
      statement.setString(2, datasetId)
      statement.setString(3, feedId)
      statement.setLong(4, scopeId)
      statement.setString(5, capability)
      statement.setString(6, entityKey)
      statement.setLong(7, revision)
    }

  private def activeTypedEntityKeys(
      connection: Connection,
      scope: FeedSnapshotScope,
      scopeId: Long
  ): Vector[String] =
    query(
      connection,
      """SELECT entity_key FROM toolycity.realtime_typed_entity_state
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND feed_scope_id = ? AND capability = ? AND is_active
        |ORDER BY entity_key COLLATE "C" LIMIT 8193""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.datasetId.value)
      statement.setString(3, scope.feedId.value)
      statement.setLong(4, scopeId)
      statement.setString(5, capabilityCode(scope.capability))
    }(_.getString(1))

  private def markTypedEntityDeleted(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      scopeId: Long,
      entityKey: String,
      reservation: RealtimeStorageReservation,
      revision: Long
  ): Option[(Long, Long)] =
    typedEntityState(connection, snapshot.scope, scopeId, entityKey) match
      case Some(existing) if existing.isActive =>
        val tombstoneBytes = 256L
        val previousBytes = existing.retainedBytes
        consumeTypedStateGrowth(connection, reservation, tombstoneBytes)
        execute(
          connection,
          """UPDATE toolycity.realtime_typed_entity_state
            |SET trip_instance_id = NULL, source_quality = 'deleted',
            |    content_fingerprint = ?, payload = NULL, is_active = false,
            |    current_revision = ?, source_published_at = ?,
            |    source_received_at = ?, expires_at = ?
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND feed_scope_id = ? AND capability = ? AND entity_key = ?""".stripMargin
        ) { statement =>
          statement.setString(1, fingerprint(s"deleted:$revision"))
          statement.setLong(2, revision)
          setOptionalTimestamp(statement, 3, snapshot.publishedAt)
          statement.setTimestamp(4, Timestamp.from(snapshot.receivedAt))
          statement.setTimestamp(
            5,
            Timestamp.from(
              snapshot.receivedAt.plusSeconds(
                RealtimeReceiptLimits.snapshotRetentionSeconds
              )
            )
          )
          statement.setString(6, snapshot.scope.datasetId.providerId.value)
          statement.setString(7, snapshot.scope.datasetId.value)
          statement.setString(8, snapshot.scope.feedId.value)
          statement.setLong(9, scopeId)
          statement.setString(10, capabilityCode(snapshot.scope.capability))
          statement.setString(11, entityKey)
        }
        upsertTypedProjectionIntent(
          connection,
          snapshot.scope,
          scopeId,
          entityKey,
          revision
        )
        Some((revision, tombstoneBytes - previousBytes))
      case _ => None

  private def cleanupTypedTombstones(
      connection: Connection,
      providerId: String,
      datasetId: String,
      feedId: String,
      scopeId: Long,
      capability: String,
      maximumRows: Int,
      cutoff: Option[Instant] = None
  ): (Int, Long) =
    val removed = query(
      connection,
      """WITH expired AS (
        |  SELECT state.entity_key,
        |         CASE WHEN state.payload IS NULL THEN 256
        |              ELSE octet_length(state.payload::text) + 1024 END AS bytes
        |  FROM toolycity.realtime_typed_entity_state AS state
        |  WHERE state.provider_id = ? AND state.dataset_id = ?
        |    AND state.feed_id = ? AND state.feed_scope_id = ?
        |    AND state.capability = ? AND NOT state.is_active
        |    AND state.expires_at <= COALESCE(?::timestamptz, clock_timestamp())
        |    AND NOT EXISTS (
        |      SELECT 1 FROM toolycity.realtime_typed_projection_intent AS intent
        |      WHERE intent.provider_id = state.provider_id
        |        AND intent.dataset_id = state.dataset_id
        |        AND intent.feed_id = state.feed_id
        |        AND intent.feed_scope_id = state.feed_scope_id
        |        AND intent.capability = state.capability
        |        AND intent.entity_key = state.entity_key
        |    )
        |  ORDER BY state.expires_at, state.entity_key COLLATE "C"
        |  FOR UPDATE SKIP LOCKED LIMIT ?
        |), deleted AS (
        |  DELETE FROM toolycity.realtime_typed_entity_state AS state
        |  USING expired
        |  WHERE state.provider_id = ? AND state.dataset_id = ?
        |    AND state.feed_id = ? AND state.feed_scope_id = ?
        |    AND state.capability = ? AND state.entity_key = expired.entity_key
        |  RETURNING expired.bytes
        |)
        |SELECT count(*)::integer, COALESCE(sum(bytes), 0)::bigint FROM deleted""".stripMargin
    ) { statement =>
      statement.setString(1, providerId)
      statement.setString(2, datasetId)
      statement.setString(3, feedId)
      statement.setLong(4, scopeId)
      statement.setString(5, capability)
      cutoff match
        case Some(value) => statement.setTimestamp(6, Timestamp.from(value))
        case None        => statement.setNull(6, Types.TIMESTAMP_WITH_TIMEZONE)
      statement.setInt(7, maximumRows)
      statement.setString(8, providerId)
      statement.setString(9, datasetId)
      statement.setString(10, feedId)
      statement.setLong(11, scopeId)
      statement.setString(12, capability)
    } { result => (result.getInt(1), result.getLong(2)) }.headOption
      .getOrElse((0, 0L))
    if removed._1 > 0 then
      execute(
        connection,
        """UPDATE toolycity.realtime_typed_feed_state
          |SET retained_rows = retained_rows - ?,
          |    retained_bytes = retained_bytes - ?
          |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
          |  AND feed_scope_id = ? AND capability = ?""".stripMargin
      ) { statement =>
        statement.setInt(1, removed._1)
        statement.setLong(2, removed._2)
        statement.setString(3, providerId)
        statement.setString(4, datasetId)
        statement.setString(5, feedId)
        statement.setLong(6, scopeId)
        statement.setString(7, capability)
      }
    removed

  private def snapshotModeCode(value: SnapshotUpdateMode): String = value match
    case SnapshotUpdateMode.Full  => "full"
    case SnapshotUpdateMode.Delta => "delta"

  private def completenessCode(value: SnapshotCompleteness): String =
    value match
      case SnapshotCompleteness.Complete => "complete"
      case SnapshotCompleteness.Partial  => "partial"

  private def validateTypedSnapshot[A <: RealtimeCandidate](
      snapshot: FeedSnapshot[A],
      expectedCapability: TransitCapability
  ): Either[
    RealtimePersistenceRejectionKind,
    Option[TypedSnapshotRecords[A]]
  ] =
    if snapshot == null || snapshot.scope == null then
      Left(UnsupportedCapability)
    else if snapshot.scope.purpose != AdmissionPurpose.Production then
      Left(ControlledValidation)
    else if snapshot.scope.capability != expectedCapability then
      Left(UnsupportedCapability)
    else
      snapshot.result match
        case AdmittedFeedSnapshotResult.Unchanged => Right(None)
        case records: AdmittedFeedSnapshotResult.Records[A] @unchecked =>
          if records.scope != snapshot.scope || records.upserts.exists(
              _.scope != snapshot.scope
            )
          then Left(MissingAdmittedScope)
          else if records.upserts.size > MaxSnapshotRecords ||
            records.removals.size > MaxSnapshotRecords
          then Left(SnapshotTooLarge)
          else if records.upserts.exists(record =>
              record.value.metadata == null ||
                record.value.metadata.source == null ||
                record.value.metadata.source.feedId != snapshot.scope.feedId ||
                record.value.metadata.source.datasetId != snapshot.scope.datasetId
            )
          then Left(MissingAdmittedScope)
          else
            Right(
              Some(
                TypedSnapshotRecords(
                  records.mode,
                  records.completeness,
                  records.diagnostics.nonEmpty,
                  records.upserts,
                  records.removals
                )
              )
            )

  private def prepareTripUpdateEntities(
      snapshot: FeedSnapshot[TripUpdate],
      records: TypedSnapshotRecords[TripUpdate]
  ): Either[RealtimePersistenceRejectionKind, Vector[TypedEntityWrite]] =
    records.upserts.traverse { record =>
      val update = record.value
      val key = record.entityKey match
        case Some(value) =>
          Some((snapshot.scope.identityNamespace, value.entityId.value))
        case None =>
          update.tripReference.flatMap { reference =>
            reference.source.tripId.flatMap { tripId =>
              reference.source.serviceDate.map { serviceDate =>
                val start =
                  reference.source.startTime.fold("")(_.seconds.toString)
                (
                  reference.source.namespace,
                  s"trip:${tripId.value}:${serviceDate.value}:$start"
                )
              }
            }
          }
      key.toRight(MissingStableEntityKey).flatMap {
        case (sourceNamespace, id) =>
          val payload = tripUpdatePayload(update)
          if payload
              .getBytes(java.nio.charset.StandardCharsets.UTF_8)
              .length > 65536
          then Left(SnapshotTooLarge)
          else
            Right(
              TypedEntityWrite(
                stableEntityKey(sourceNamespace, id),
                sourceNamespace,
                id,
                update.tripReference,
                Some(update.relationship),
                tripUpdateRequirements(update),
                update.metadata.observedAt,
                payload,
                fingerprint(payload),
                update.tripReference.fold("source_scoped")(_.status match
                  case TripReferenceStatus.Resolved(_)     => "resolved"
                  case TripReferenceStatus.Unresolved(_)   => "unresolved"
                  case TripReferenceStatus.Ambiguous(_, _) => "ambiguous"),
                snapshot.receivedAt.plusSeconds(30L * 60L)
              )
            )
      }
    }

  private def prepareServiceAlertEntities(
      snapshot: FeedSnapshot[ServiceAlert],
      records: TypedSnapshotRecords[ServiceAlert]
  ): Either[RealtimePersistenceRejectionKind, Vector[TypedEntityWrite]] =
    records.upserts.traverse { record =>
      val alert = record.value
      val key = record.entityKey match
        case Some(value) =>
          Some((snapshot.scope.identityNamespace, value.entityId.value))
        case None => alert.id.map(id => id.namespace -> id.value)
      key.toRight(MissingStableEntityKey).flatMap { case (namespace, id) =>
        val payload = serviceAlertPayload(alert)
        if payload
            .getBytes(java.nio.charset.StandardCharsets.UTF_8)
            .length > 65536
        then Left(SnapshotTooLarge)
        else
          Right(
            TypedEntityWrite(
              stableEntityKey(namespace, id),
              namespace,
              id,
              None,
              None,
              serviceAlertRequirements(alert),
              alert.metadata.observedAt,
              payload,
              fingerprint(payload),
              "source_scoped",
              alertExpiry(alert, snapshot.receivedAt)
            )
          )
      }
    }

  private def stableEntityKey(namespace: SourceNamespace, id: String): String =
    val (kind, value) = this.namespace(namespace)
    s"$kind:${value.length}:$value:${id.length}:$id"

  private def stableEntityKey(entity: FeedEntityKey): String =
    stableEntityKey(entity.identityNamespace, entity.entityId.value)

  private def tripUpdatePayload(update: TripUpdate): String =
    val reference = update.tripReference.fold("null")(tripReferenceJson)
    val vehicle =
      update.vehicleId.fold("null")(id => jsonSourceId(id.namespace, id.value))
    val (relationship, relationshipCodeValue) =
      relationshipCode(update.relationship)
    val relationshipJson = jsonObject(
      "kind" -> jsonString(relationship),
      "sourceCode" -> relationshipCodeValue.fold("null")(jsonString)
    )
    val stops = update.stopUpdates.map { stop =>
      jsonObject(
        "sequence" -> stop.stop.sequence.fold("null")(value =>
          value.value.toString
        ),
        "stopId" -> stop.stop.stopId.fold("null")(id =>
          jsonSourceId(id.namespace, id.value)
        ),
        "kind" -> jsonString(
          stop.kind.toString.toLowerCase(java.util.Locale.ROOT)
        ),
        "arrival" -> stop.arrival.fold("null")(stopTimeEventJson),
        "departure" -> stop.departure.fold("null")(stopTimeEventJson)
      )
    }
    jsonObject(
      "tripReference" -> reference,
      "vehicleId" -> vehicle,
      "relationship" -> relationshipJson,
      "calculatedAt" -> update.calculatedAt.fold("null")(instant =>
        jsonString(instant.toString)
      ),
      "tripDelaySeconds" -> update.tripDelay.fold("null")(_.seconds.toString),
      "stopUpdates" -> jsonArray(stops)
    )

  private def tripReferenceJson(reference: TripReference): String =
    val source = reference.source
    val (relationship, relationshipCodeValue) = relationshipCode(
      source.relationship
    )
    val status = reference.status match
      case TripReferenceStatus.Resolved(key) =>
        jsonObject(
          "kind" -> jsonString("resolved"),
          "versionId" -> jsonString(key.trip.scheduleVersionId.value),
          "tripId" -> jsonString(key.trip.tripId.value),
          "serviceDate" -> jsonString(key.serviceDate.value.toString),
          "occurrence" -> (key.occurrence match
            case TripOccurrence.Scheduled        => jsonString("scheduled")
            case TripOccurrence.Frequency(start) =>
              jsonObject(
                "kind" -> jsonString("frequency"),
                "startSeconds" -> start.seconds.toString
              ))
        )
      case TripReferenceStatus.Unresolved(reason) =>
        jsonObject(
          "kind" -> jsonString("unresolved"),
          "reason" -> jsonString(tripReasonCode(reason))
        )
      case TripReferenceStatus.Ambiguous(reason, candidates) =>
        jsonObject(
          "kind" -> jsonString("ambiguous"),
          "reason" -> jsonString(tripReasonCode(reason)),
          "candidatesAtLeast" -> candidates.toString
        )
    jsonObject(
      "namespace" -> jsonNamespace(source.namespace),
      "tripId" -> source.tripId.fold("null")(id =>
        jsonSourceId(id.namespace, id.value)
      ),
      "routeId" -> source.routeId.fold("null")(id =>
        jsonSourceId(id.namespace, id.value)
      ),
      "routeLabel" -> source.routeLabel.fold("null")(value =>
        jsonString(value.value)
      ),
      "serviceDate" -> source.serviceDate.fold("null")(value =>
        jsonString(value.value.toString)
      ),
      "startSeconds" -> source.startTime.fold("null")(_.seconds.toString),
      "directionId" -> source.directionId.fold("null")(id =>
        jsonSourceId(id.namespace, id.value)
      ),
      "blockOrBrigade" -> source.blockOrBrigade.fold("null")(value =>
        jsonString(value.value)
      ),
      "relationship" -> jsonObject(
        "kind" -> jsonString(relationship),
        "sourceCode" -> relationshipCodeValue.fold("null")(jsonString)
      ),
      "newOccurrenceTripId" -> source.newOccurrenceTripId.fold("null")(id =>
        jsonSourceId(id.namespace, id.value)
      ),
      "newOccurrenceServiceDate" -> source.newOccurrenceServiceDate.fold(
        "null"
      )(value => jsonString(value.value.toString)),
      "newOccurrenceStartSeconds" -> source.newOccurrenceStartTime.fold("null")(
        _.seconds.toString
      ),
      "resolution" -> status
    )

  private def stopTimeEventJson(event: StopTimeEvent): String =
    val prediction = event.prediction.fold("null") {
      case TimePrediction.Actual(value) =>
        jsonObject(
          "kind" -> jsonString("actual"),
          "at" -> jsonString(value.toString)
        )
      case TimePrediction.Estimated(value) =>
        jsonObject(
          "kind" -> jsonString("estimated"),
          "at" -> jsonString(value.toString)
        )
      case TimePrediction.DelayFromSchedule(delay, occurrence) =>
        jsonObject(
          "kind" -> jsonString("delay_from_schedule"),
          "delaySeconds" -> delay.seconds.toString,
          "scheduledAt" -> jsonString(occurrence.scheduledAt.toString),
          "tripInstance" -> tripInstanceKeyJson(occurrence.tripInstance),
          "stopSequence" -> occurrence.stopSequence.value.toString,
          "stopId" -> jsonSourceId(
            occurrence.stopId.namespace,
            occurrence.stopId.value
          ),
          "eventKind" -> jsonString(
            occurrence.eventKind.toString.toLowerCase(java.util.Locale.ROOT)
          ),
          "scheduleTimezone" -> jsonString(occurrence.scheduleTimezone.getId),
          "stopIdIsUnique" -> occurrence.stopIdIsUniqueEvidence.toString
        )
      case TimePrediction.UnresolvedDelay(delay) =>
        jsonObject(
          "kind" -> jsonString("unresolved_delay"),
          "delaySeconds" -> delay.seconds.toString
        )
    }
    jsonObject(
      "scheduledAt" -> event.scheduledTime.fold("null")(value =>
        jsonString(value.toString)
      ),
      "prediction" -> prediction,
      "uncertaintySeconds" -> event.uncertainty.fold("null")(_.seconds.toString)
    )

  private def tripInstanceKeyJson(key: TripInstanceKey): String =
    jsonObject(
      "versionId" -> jsonString(key.trip.scheduleVersionId.value),
      "tripId" -> jsonString(key.trip.tripId.value),
      "serviceDate" -> jsonString(key.serviceDate.value.toString),
      "occurrence" -> (key.occurrence match
        case TripOccurrence.Scheduled        => jsonString("scheduled")
        case TripOccurrence.Frequency(start) =>
          jsonObject(
            "kind" -> jsonString("frequency"),
            "startSeconds" -> start.seconds.toString
          ))
    )

  private def serviceAlertPayload(alert: ServiceAlert): String =
    val texts =
      if alert.headerText.nonEmpty || alert.descriptionText.nonEmpty then
        alert.headerText.map(text => localizedTextJson("header", text)) ++
          alert.descriptionText.map(text =>
            localizedTextJson("description", text)
          )
      else alert.text.map(text => localizedTextJson("text", text))
    jsonObject(
      "sourceAlertId" -> alert.id.fold("null")(id =>
        jsonSourceId(id.namespace, id.value)
      ),
      "activePeriods" -> jsonArray(
        alert.activePeriods.map(period =>
          jsonObject(
            "start" -> period.start.fold("null")(value =>
              jsonString(value.toString)
            ),
            "end" -> period.end.fold("null")(value =>
              jsonString(value.toString)
            )
          )
        )
      ),
      "text" -> jsonArray(texts),
      "cause" -> alert.cause.fold("null")(alertCauseJson),
      "effect" -> alert.effect.fold("null")(alertEffectJson),
      "selectors" -> alert.selectors.fold("null")(values =>
        jsonArray(
          values.map(selector =>
            jsonArray(selector.targets.map(alertTargetJson))
          )
        )
      )
    )

  private def localizedTextJson(role: String, text: LocalizedText): String =
    jsonObject(
      "role" -> jsonString(role),
      "language" -> text.language.fold("null")(jsonString),
      "value" -> jsonString(text.value)
    )

  private def alertCauseJson(cause: AlertCause): String = cause match
    case AlertCause.Other(code) =>
      jsonObject(
        "kind" -> jsonString("other"),
        "sourceCode" -> jsonString(code)
      )
    case other => jsonString(other.toString.toLowerCase(java.util.Locale.ROOT))

  private def alertEffectJson(effect: AlertEffect): String = effect match
    case AlertEffect.Other(code) =>
      jsonObject(
        "kind" -> jsonString("other"),
        "sourceCode" -> jsonString(code)
      )
    case other => jsonString(other.toString.toLowerCase(java.util.Locale.ROOT))

  private def alertTargetJson(target: AlertTarget): String = target match
    case AlertTarget.Network(value) =>
      jsonObject(
        "kind" -> jsonString("network"),
        "id" -> jsonString(value.value)
      )
    case AlertTarget.Agency(value) =>
      jsonObject(
        "kind" -> jsonString("agency"),
        "id" -> jsonSourceId(value.namespace, value.value)
      )
    case AlertTarget.Route(value) =>
      jsonObject(
        "kind" -> jsonString("route"),
        "id" -> jsonSourceId(value.namespace, value.value)
      )
    case AlertTarget.Trip(value) =>
      jsonObject(
        "kind" -> jsonString("trip"),
        "reference" -> tripReferenceJson(value)
      )
    case AlertTarget.Stop(value) =>
      jsonObject(
        "kind" -> jsonString("stop"),
        "id" -> jsonSourceId(value.namespace, value.value)
      )

  private def jsonSourceId(namespace: SourceNamespace, value: String): String =
    jsonObject(
      "namespace" -> jsonNamespace(namespace),
      "value" -> jsonString(value)
    )

  private def jsonNamespace(value: SourceNamespace): String =
    val (kind, namespaceValue) = namespace(value)
    jsonObject(
      "kind" -> jsonString(kind),
      "value" -> jsonString(namespaceValue)
    )

  private def jsonObject(fields: (String, String)*): String =
    fields
      .map { case (key, value) => s"${jsonString(key)}:$value" }
      .mkString("{", ",", "}")

  private def jsonArray(values: Vector[String]): String =
    values.mkString("[", ",", "]")

  private def jsonString(value: String): String =
    val result = new StringBuilder(value.length + 2)
    result.append('"')
    value.foreach {
      case '"'                          => result.append("\\\"")
      case '\\'                         => result.append("\\\\")
      case '\b'                         => result.append("\\b")
      case '\f'                         => result.append("\\f")
      case '\n'                         => result.append("\\n")
      case '\r'                         => result.append("\\r")
      case '\t'                         => result.append("\\t")
      case character if character < ' ' =>
        result.append(f"\\u${character.toInt}%04x")
      case character => result.append(character)
    }
    result.append('"').toString

  private def fingerprint(value: String): String =
    java.util.HexFormat
      .of()
      .formatHex(
        java.security.MessageDigest
          .getInstance("SHA-256")
          .digest(
            value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
          )
      )

  private def alertExpiry(alert: ServiceAlert, receivedAt: Instant): Instant =
    val ends = alert.activePeriods.flatMap(_.end)
    if alert.activePeriods.exists(_.end.isEmpty) || ends.isEmpty then
      receivedAt.plusSeconds(24L * 60L * 60L)
    else ends.maxBy(_.toEpochMilli)

  def recordTerminalRejection(
      position: RealtimeBrokerPosition,
      category: String,
      payloadDigest: String
  ): IO[RealtimeTerminalRejectionOutcome] =
    if position == null || position.topic == null || position.appendedAt == null ||
      position.partition < 0 || position.partition > 15 || position.offset < 0 ||
      !Set(
        "toolycity.vehicle.observed.v1",
        "toolycity.trip.updated.v1",
        "toolycity.service.alerts.v1"
      ).contains(position.topic) || category == null ||
      !category.matches("[a-z][a-z0-9_]{0,47}") || payloadDigest == null ||
      !payloadDigest.matches("[0-9a-f]{64}")
    then
      IO.raiseError(
        new IllegalArgumentException("terminal rejection is invalid")
      )
    else
      val capacityShard = Math.floorMod(
        position.partition * 31 + (position.offset % Int.MaxValue).toInt,
        RealtimeReceiptLimits.Shards
      )
      transactions
        .transaction(connection =>
          findTerminalRejection(connection, position, category, payloadDigest)
        )
        .flatMap {
          case Some(true) =>
            IO.pure(RealtimeTerminalRejectionOutcome.Duplicate)
          case Some(false) =>
            IO.raiseError(
              new IllegalStateException(
                "Kafka offset was replayed with different rejection evidence"
              )
            )
          case None =>
            admission
              .reserve(
                java.util.UUID.randomUUID(),
                1L,
                RealtimeReceiptLimits.RowBytes
              )
              .use { reservation =>
                reservation.beforeWrite *> transactions
                  .transaction { connection =>
                    StorageReservationGate.assertActive(
                      connection,
                      reservation.reservationId,
                      "realtime_history",
                      reservation.ownerId,
                      reservation.fenceEpoch
                    )
                    lockReceiptShard(connection, capacityShard)
                    findTerminalRejection(
                      connection,
                      position,
                      category,
                      payloadDigest
                    ) match
                      case Some(true) =>
                        RealtimeTerminalRejectionOutcome.Duplicate
                      case Some(false) =>
                        throw new IllegalStateException(
                          "Kafka offset was replayed with different rejection evidence"
                        )
                      case None =>
                        consumeReceiptGrowth(
                          connection,
                          reservation,
                          rows = 1L,
                          bytes = RealtimeReceiptLimits.RowBytes
                        )
                        addReceiptCapacity(
                          connection,
                          capacityShard,
                          1,
                          RealtimeReceiptLimits.RowBytes,
                          RealtimeReceiptCapacityLane.TerminalRejection
                        )
                        insertTerminalRejection(
                          connection,
                          position,
                          category,
                          payloadDigest,
                          capacityShard
                        )
                        RealtimeTerminalRejectionOutcome.Recorded
                  }
                  .flatTap(_ => reservation.commit(0L, 0L))
              }
        }

  def cleanupReceiptShard(
      shardId: Int,
      maximumRows: Int = RealtimeReceiptLimits.CleanupBatchRows
  ): IO[RealtimeReceiptCleanupResult] =
    if shardId < 0 || shardId >= RealtimeReceiptLimits.Shards ||
      maximumRows <= 0 || maximumRows > RealtimeReceiptLimits.CleanupBatchRows
    then
      IO.raiseError(
        new IllegalArgumentException(
          "realtime receipt cleanup limit is invalid"
        )
      )
    else
      transactions.transaction { connection =>
        lockReceiptShard(connection, shardId)
        val cutoff = cleanupCutoff(connection)
        var remaining = maximumRows
        var deletedRows = 0
        var deletedBytes = 0L
        val tables = Vector(
          "realtime_terminal_rejection",
          "realtime_event_receipt",
          "realtime_measurement_identity"
        )
        val rotation =
          Math.floorMod(receiptCleanupRotation.getAndIncrement(), tables.size)
        val orderedTables = Vector.tabulate(tables.size)(index =>
          tables((index + rotation) % tables.size)
        )
        val baseShare = maximumRows / tables.size
        val remainder = maximumRows % tables.size
        val deletedByLane = scala.collection.mutable.Map.empty[
          RealtimeReceiptCapacityLane,
          (Int, Long)
        ]

        def deleteFrom(table: String, limit: Int): Unit =
          if limit > 0 then
            val deleted = deleteExpiredReceiptRows(
              connection,
              table,
              shardId,
              limit,
              cutoff
            )
            remaining -= deleted.size
            deletedRows += deleted.size
            deleted.foreach { case (lane, bytes) =>
              val previous = deletedByLane.getOrElse(lane, (0, 0L))
              deletedByLane.update(
                lane,
                (previous._1 + 1, Math.addExact(previous._2, bytes))
              )
              deletedBytes = Math.addExact(deletedBytes, bytes)
            }

        orderedTables.zipWithIndex.foreach { case (table, index) =>
          val share = baseShare + (if index < remainder then 1 else 0)
          deleteFrom(table, share)
        }
        orderedTables.foreach { table =>
          if remaining > 0 then deleteFrom(table, remaining)
        }

        val capacityDeltas = deletedByLane.toVector.map {
          case (lane, (rows, bytes)) =>
            (shardId, lane, -rows, -bytes)
        }
        if capacityDeltas.nonEmpty then
          measuredDatabaseStage("realtime_receipt_capacity_batch") {
            applyReceiptCapacityDeltas(
              connection,
              capacityDeltas,
              new IllegalStateException(
                "realtime receipt cleanup capacity accounting is inconsistent"
              )
            )
          }
        val remainingWork = receiptCleanupRemainder(connection, shardId, cutoff)
        val capacity = query(
          connection,
          """SELECT retained_rows, retained_bytes
            |FROM toolycity.realtime_receipt_budget WHERE shard_id = ?""".stripMargin
        )(_.setInt(1, shardId))(result =>
          result.getInt(1) -> result.getLong(2)
        ).headOption
          .getOrElse(
            throw new IllegalStateException(
              "realtime receipt budget is unavailable"
            )
          )
        RealtimeReceiptCleanupResult(
          deletedRows,
          deletedBytes,
          remainingWork._1,
          capacity._1,
          capacity._2,
          remainingWork._2
        )
      }

  private def lockAndAuthorizeVehicleSnapshot(
      connection: Connection,
      snapshot: FeedSnapshot[VehicleObservation],
      records: Vector[AdmittedFeedRecord[VehicleObservation]]
  ): Long =
    val updateMode = snapshot.result match
      case rows: AdmittedFeedSnapshotResult.Records[
            VehicleObservation
          ] @unchecked =>
        rows.mode
      case _ =>
        throw new RealtimePersistenceRejected(UnsupportedSnapshotMutation)
    val orderedRequirements = requiredIdentityRoles(records).toVector
      .sortBy { requirement =>
        val (kind, value) = namespace(requirement.namespace)
        (
          kind,
          value,
          requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
        )
      }
    val requirementRows =
      if orderedRequirements.isEmpty then
        "SELECT NULL::text AS namespace_kind, NULL::text AS namespace_value, " +
          "NULL::text AS reference_role, 0 AS lock_order WHERE false"
      else
        orderedRequirements.zipWithIndex
          .map { case (_, index) => "(?, ?, ?, " + index + ")" }
          .mkString("VALUES ", ", ", "")
    val sql =
      """WITH scope AS MATERIALIZED (
        |  SELECT toolycity.lock_realtime_snapshot_scope(
        |    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        |  ) AS scope_id,
        |  ?::text AS provider_id,
        |  ?::text AS dataset_id,
        |  ?::text AS feed_id
        |), requirements(namespace_kind, namespace_value, reference_role, lock_order)
        |  AS MATERIALIZED (
        |    """.stripMargin + requirementRows +
        """
        |  ), identity_authorizations AS MATERIALIZED (
        |    SELECT requirement.lock_order,
        |      toolycity.lock_realtime_identity_authorization(
        |        scope.provider_id,
        |        scope.dataset_id,
        |        scope.feed_id,
        |        requirement.namespace_kind,
        |        requirement.namespace_value,
        |        requirement.reference_role
        |      ) AS authorized
        |    FROM scope
        |    CROSS JOIN requirements AS requirement
        |    WHERE scope.scope_id IS NOT NULL
        |    ORDER BY requirement.lock_order
        |  )
        |SELECT scope.scope_id,
        |  COALESCE((
        |    SELECT bool_and(identity_authorizations.authorized)
        |    FROM identity_authorizations
        |  ), true)
        |FROM scope""".stripMargin
    val (namespaceKind, namespaceValue) =
      namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    val authorization = query(connection, sql) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setString(4, namespaceKind)
      statement.setString(5, namespaceValue)
      setOptionalString(statement, 6, snapshot.scope.region.map(_.value))
      setOptionalString(statement, 7, snapshot.scope.network.map(_.value))
      setOptionalString(statement, 8, mode.map(_._1))
      setOptionalString(statement, 9, mode.flatMap(_._2))
      statement.setString(
        10,
        updateMode match
          case SnapshotUpdateMode.Full  => "full"
          case SnapshotUpdateMode.Delta => "delta"
      )
      statement.setString(11, snapshot.scope.datasetId.providerId.value)
      statement.setString(12, snapshot.scope.datasetId.value)
      statement.setString(13, snapshot.scope.feedId.value)
      orderedRequirements.zipWithIndex.foreach { case (requirement, index) =>
        val (kind, value) = namespace(requirement.namespace)
        val start = 14 + index * 3
        statement.setString(start, kind)
        statement.setString(start + 1, value)
        statement.setString(
          start + 2,
          requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
        )
      }
    } { result =>
      val scopeId = Option(result.getObject(1)).map(_ => result.getLong(1))
      scopeId -> result.getBoolean(2)
    }.headOption.getOrElse(None -> false)
    authorization match
      case (Some(scopeId), true) => scopeId
      case _ => throw new RealtimePersistenceRejected(MissingAdmittedScope)

  private def existingTransportDecision(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity
  ): ExistingRealtimeReceipt =
    val provider = snapshot.scope.datasetId.providerId.value
    val dataset = snapshot.scope.datasetId.value
    val feed = snapshot.scope.feedId.value
    val (namespaceKind, namespaceValue) =
      namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    val scopePredicate =
      """provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND namespace_kind = ? AND namespace_value = ?
        |  AND scope_region_id IS NOT DISTINCT FROM ?
        |  AND scope_network_id IS NOT DISTINCT FROM ?
        |  AND scope_mode IS NOT DISTINCT FROM ?
        |  AND scope_mode_source_code IS NOT DISTINCT FROM ?
        |  AND admission_purpose = 'production'
        |  AND capability = ? AND event_id = ?""".stripMargin
    val (accepted, conflictRecorded) = query(
      connection,
      s"""WITH accepted AS MATERIALIZED (
         |  SELECT logical_measurement_id, canonical_fingerprint, outcome
         |  FROM toolycity.realtime_event_receipt
         |  WHERE $scopePredicate AND outcome <> 'conflict'
         |  LIMIT 1
         |), conflict AS MATERIALIZED (
         |  SELECT true AS recorded
         |  FROM toolycity.realtime_event_receipt
         |  WHERE $scopePredicate AND canonical_fingerprint = ?
         |    AND outcome = 'conflict'
         |  LIMIT 1
         |)
         |SELECT accepted.logical_measurement_id,
         |       accepted.canonical_fingerprint,
         |       accepted.outcome,
         |       EXISTS (SELECT 1 FROM conflict)
         |FROM (VALUES (1)) AS singleton(value)
         |LEFT JOIN accepted ON true""".stripMargin
    ) { statement =>
      def bindScope(start: Int): Unit =
        statement.setString(start, provider)
        statement.setString(start + 1, dataset)
        statement.setString(start + 2, feed)
        statement.setString(start + 3, namespaceKind)
        statement.setString(start + 4, namespaceValue)
        statement.setString(
          start + 5,
          snapshot.scope.region.map(_.value).orNull
        )
        statement.setString(
          start + 6,
          snapshot.scope.network.map(_.value).orNull
        )
        statement.setString(start + 7, mode.map(_._1).orNull)
        statement.setString(start + 8, mode.flatMap(_._2).orNull)
        statement.setString(
          start + 9,
          capabilityCode(snapshot.scope.capability)
        )
        statement.setString(start + 10, identity.eventId)
      bindScope(1)
      bindScope(12)
      statement.setString(23, identity.canonicalFingerprint)
    } { result =>
      val accepted = for
        logicalId <- Option(result.getString(1))
        fingerprint <- Option(result.getString(2))
        outcome <- Option(result.getString(3))
      yield (logicalId, fingerprint, outcome)
      accepted -> result.getBoolean(4)
    }.headOption.getOrElse(None -> false)
    accepted match
      case Some((logicalId, fingerprint, outcome))
          if logicalId == identity.logicalMeasurementId &&
            fingerprint == identity.canonicalFingerprint =>
        ExistingRealtimeReceipt.Durable(processingOutcome(outcome))
      case Some(_) =>
        if conflictRecorded then
          ExistingRealtimeReceipt.Durable(
            RealtimeProcessingOutcome.Conflict
          )
        else ExistingRealtimeReceipt.RecordConflict
      case None =>
        if conflictRecorded then
          ExistingRealtimeReceipt.Durable(
            RealtimeProcessingOutcome.Conflict
          )
        else ExistingRealtimeReceipt.New

  private def vehicleEventDecision(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity,
      observedAt: Option[Instant]
  ): VehicleEventDecision =
    val provider = snapshot.scope.datasetId.providerId.value
    val dataset = snapshot.scope.datasetId.value
    val feed = snapshot.scope.feedId.value
    val (namespaceKind, namespaceValue) =
      namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    val scopePredicate =
      """provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND namespace_kind = ? AND namespace_value = ?
        |  AND scope_region_id IS NOT DISTINCT FROM ?
        |  AND scope_network_id IS NOT DISTINCT FROM ?
        |  AND scope_mode IS NOT DISTINCT FROM ?
        |  AND scope_mode_source_code IS NOT DISTINCT FROM ?
        |  AND admission_purpose = 'production'
        |  AND capability = ? AND event_id = ?""".stripMargin
    val (accepted, conflictRecorded, logicalFingerprint, terminalOutcome) =
      query(
        connection,
        s"""WITH accepted AS MATERIALIZED (
           |  SELECT receipt.logical_measurement_id,
           |         receipt.canonical_fingerprint, receipt.outcome
           |  FROM toolycity.realtime_event_receipt AS receipt
           |  WHERE $scopePredicate
           |    AND receipt.outcome <> 'conflict'
           |  LIMIT 1
           |), conflict AS MATERIALIZED (
           |  SELECT true AS recorded
           |  FROM toolycity.realtime_event_receipt AS receipt
           |  WHERE $scopePredicate
           |    AND receipt.canonical_fingerprint = ?
           |    AND receipt.outcome = 'conflict'
           |  LIMIT 1
           |), logical AS MATERIALIZED (
           |  SELECT measurement.canonical_fingerprint
           |  FROM toolycity.realtime_measurement_identity AS measurement
           |  WHERE measurement.provider_id = ? AND measurement.dataset_id = ?
           |    AND measurement.feed_id = ?
           |    AND measurement.namespace_kind = ?
           |    AND measurement.namespace_value = ?
           |    AND measurement.scope_region_id IS NOT DISTINCT FROM ?
           |    AND measurement.scope_network_id IS NOT DISTINCT FROM ?
           |    AND measurement.scope_mode IS NOT DISTINCT FROM ?
           |    AND measurement.scope_mode_source_code IS NOT DISTINCT FROM ?
           |    AND measurement.admission_purpose = 'production'
           |    AND measurement.capability = ?
           |    AND measurement.logical_measurement_id = ?
           |  LIMIT 1
           |), evidence AS MATERIALIZED (
           |  SELECT CASE
           |    WHEN timestamps.appended_at < timestamps.checked_at - interval '2 hours'
           |      THEN 'expired_replay'
           |    WHEN timestamps.appended_at > timestamps.checked_at + interval '5 minutes'
           |      THEN 'permanently_rejected'
           |    WHEN timestamps.observed_at < timestamps.checked_at - interval '2 hours'
           |      THEN 'expired_replay'
           |    WHEN timestamps.observed_at > timestamps.checked_at + interval '5 minutes'
           |      THEN 'permanently_rejected'
           |    ELSE NULL
           |  END AS terminal_outcome
           |  FROM (
           |    SELECT clock_timestamp() AS checked_at,
           |           ?::timestamptz AS appended_at,
           |           ?::timestamptz AS observed_at
           |  ) AS timestamps
           |)
           |SELECT accepted.logical_measurement_id,
           |       accepted.canonical_fingerprint,
           |       accepted.outcome,
           |       EXISTS (SELECT 1 FROM conflict),
           |       logical.canonical_fingerprint,
           |       evidence.terminal_outcome
           |FROM (VALUES (1)) AS singleton(value)
           |LEFT JOIN accepted ON true
           |LEFT JOIN logical ON true
           |CROSS JOIN evidence""".stripMargin
      ) { statement =>
        def bindReceiptScope(start: Int): Unit =
          statement.setString(start, provider)
          statement.setString(start + 1, dataset)
          statement.setString(start + 2, feed)
          statement.setString(start + 3, namespaceKind)
          statement.setString(start + 4, namespaceValue)
          statement.setString(
            start + 5,
            snapshot.scope.region.map(_.value).orNull
          )
          statement.setString(
            start + 6,
            snapshot.scope.network.map(_.value).orNull
          )
          statement.setString(start + 7, mode.map(_._1).orNull)
          statement.setString(start + 8, mode.flatMap(_._2).orNull)
          statement.setString(
            start + 9,
            capabilityCode(snapshot.scope.capability)
          )
          statement.setString(start + 10, identity.eventId)
        bindReceiptScope(1)
        bindReceiptScope(12)
        statement.setString(23, identity.canonicalFingerprint)
        statement.setString(24, provider)
        statement.setString(25, dataset)
        statement.setString(26, feed)
        statement.setString(27, namespaceKind)
        statement.setString(28, namespaceValue)
        statement.setString(29, snapshot.scope.region.map(_.value).orNull)
        statement.setString(30, snapshot.scope.network.map(_.value).orNull)
        statement.setString(31, mode.map(_._1).orNull)
        statement.setString(32, mode.flatMap(_._2).orNull)
        statement.setString(33, capabilityCode(snapshot.scope.capability))
        statement.setString(34, identity.logicalMeasurementId)
        statement.setTimestamp(35, Timestamp.from(identity.appendedAt))
        observedAt match
          case Some(timestamp) =>
            statement.setTimestamp(36, Timestamp.from(timestamp))
          case None =>
            statement.setNull(36, Types.TIMESTAMP_WITH_TIMEZONE)
      } { result =>
        val accepted = for
          logicalId <- Option(result.getString(1))
          fingerprint <- Option(result.getString(2))
          outcome <- Option(result.getString(3))
        yield (logicalId, fingerprint, outcome)
        (
          accepted,
          result.getBoolean(4),
          Option(result.getString(5)),
          Option(result.getString(6))
        )
      }.headOption.getOrElse((None, false, None, None))
    val transport = accepted match
      case Some((logicalId, fingerprint, outcome))
          if logicalId == identity.logicalMeasurementId &&
            fingerprint == identity.canonicalFingerprint =>
        ExistingRealtimeReceipt.Durable(processingOutcome(outcome))
      case Some(_) =>
        if conflictRecorded then
          ExistingRealtimeReceipt.Durable(RealtimeProcessingOutcome.Conflict)
        else ExistingRealtimeReceipt.RecordConflict
      case None =>
        if conflictRecorded then
          ExistingRealtimeReceipt.Durable(RealtimeProcessingOutcome.Conflict)
        else ExistingRealtimeReceipt.New
    VehicleEventDecision(transport, logicalFingerprint, terminalOutcome)

  private def brokerEvidenceOutcome(
      connection: Connection,
      appendedAt: Instant,
      retentionSeconds: Long = RealtimeReceiptLimits.vehicleRetentionSeconds
  ): Option[String] =
    query(
      connection,
      """SELECT CASE
        |WHEN ? < clock_timestamp() - (? * interval '1 second') THEN 'expired_replay'
        |WHEN ? > clock_timestamp() + interval '5 minutes'
        |  THEN 'permanently_rejected'
        |ELSE NULL END""".stripMargin
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(appendedAt))
      statement.setLong(2, retentionSeconds)
      statement.setTimestamp(3, Timestamp.from(appendedAt))
    }(result => Option(result.getString(1))).headOption.flatten

  private def terminalReceiptExpiry(connection: Connection): Instant =
    query(
      connection,
      "SELECT clock_timestamp() + interval '26 hours'"
    )(_ => ())(_.getTimestamp(1).toInstant).headOption.getOrElse(
      throw new IllegalStateException("database clock is unavailable")
    )

  private def existingLogicalMeasurement(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity
  ): Option[String] =
    val (kind, value) = namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    query(
      connection,
      """SELECT canonical_fingerprint
        |FROM toolycity.realtime_measurement_identity
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND namespace_kind = ? AND namespace_value = ?
        |  AND scope_region_id IS NOT DISTINCT FROM ?
        |  AND scope_network_id IS NOT DISTINCT FROM ?
        |  AND scope_mode IS NOT DISTINCT FROM ?
        |  AND scope_mode_source_code IS NOT DISTINCT FROM ?
        |  AND admission_purpose = 'production'
        |  AND capability = ? AND logical_measurement_id = ?""".stripMargin
    ) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setString(4, kind)
      statement.setString(5, value)
      statement.setString(6, snapshot.scope.region.map(_.value).orNull)
      statement.setString(7, snapshot.scope.network.map(_.value).orNull)
      statement.setString(8, mode.map(_._1).orNull)
      statement.setString(9, mode.flatMap(_._2).orNull)
      statement.setString(10, capabilityCode(snapshot.scope.capability))
      statement.setString(11, identity.logicalMeasurementId)
    }(_.getString(1)).headOption

  private def insertLogicalMeasurement(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity
  ): Unit =
    val (kind, value) = namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    execute(
      connection,
      """INSERT INTO toolycity.realtime_measurement_identity
        |  (provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
        |   scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
        |   admission_purpose, capability, family, logical_measurement_id,
        |   canonical_fingerprint, first_event_id, expires_at, capacity_shard)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'production', ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      statement.setString(1, snapshot.scope.datasetId.providerId.value)
      statement.setString(2, snapshot.scope.datasetId.value)
      statement.setString(3, snapshot.scope.feedId.value)
      statement.setString(4, kind)
      statement.setString(5, value)
      statement.setString(6, snapshot.scope.region.map(_.value).orNull)
      statement.setString(7, snapshot.scope.network.map(_.value).orNull)
      statement.setString(8, mode.map(_._1).orNull)
      statement.setString(9, mode.flatMap(_._2).orNull)
      statement.setString(10, capabilityCode(snapshot.scope.capability))
      statement.setString(11, eventFamilyCode(snapshot.scope.capability))
      statement.setString(12, identity.logicalMeasurementId)
      statement.setString(13, identity.canonicalFingerprint)
      statement.setString(14, identity.eventId)
      statement.setTimestamp(
        15,
        Timestamp.from(
          identity.appendedAt.plusSeconds(
            eventRetentionSeconds(snapshot.scope.capability)
          )
        )
      )
      statement.setInt(16, identity.capacityShard)
    }

  private def insertEventReceipt(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity,
      outcome: String,
      expiresAt: Instant,
      capacityRows: Int = 1,
      capacityBytes: Long = RealtimeReceiptLimits.RowBytes
  ): Unit =
    val capacityLane = RealtimeReceiptLimits.lane(snapshot.scope.capability)
    val laneColumn = RealtimeReceiptLimits.laneColumn(capacityLane)
    val laneLimit = RealtimeReceiptLimits.laneLimit(capacityLane)
    val changed = executeUpdate(
      connection,
      s"""WITH capacity AS (
        |  UPDATE toolycity.realtime_receipt_budget
        |  SET retained_rows = retained_rows + ?,
        |      retained_bytes = retained_bytes + ?,
        |      $laneColumn = $laneColumn + ?
        |  WHERE shard_id = ? AND retained_rows <= ? - ?
        |    AND retained_bytes <= ? - ? AND $laneColumn <= ? - ?
        |  RETURNING shard_id
        |)
        |INSERT INTO toolycity.realtime_event_receipt
        |  (provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
        |   scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
        |   admission_purpose, capability, family, event_id,
        |   logical_measurement_id, canonical_fingerprint, topic, partition_id,
        |   offset_value, broker_timestamp, outcome, expires_at, capacity_shard)
        |SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, 'production', ?, ?, ?, ?, ?, ?, ?, ?,
        |       ?, ?, ?, capacity.shard_id
        |FROM capacity""".stripMargin
    ) { statement =>
      statement.setInt(1, capacityRows)
      statement.setLong(2, capacityBytes)
      statement.setInt(3, capacityRows)
      statement.setInt(4, identity.capacityShard)
      statement.setInt(5, RealtimeReceiptLimits.RowsPerShard)
      statement.setInt(6, capacityRows)
      statement.setLong(7, RealtimeReceiptLimits.BytesPerShard)
      statement.setLong(8, capacityBytes)
      statement.setInt(9, laneLimit)
      statement.setInt(10, capacityRows)
      bindEventReceipt(
        statement,
        11,
        snapshot,
        identity,
        outcome,
        expiresAt
      )
    }
    if changed != 1 then throw new RealtimeReceiptCapacityExceeded

  private def insertVehicleEventReceipt(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity,
      outcome: String,
      expiresAt: Instant,
      receiptCapacityCharges: ReceiptCapacityCharges,
      capacityRows: Int = 1,
      capacityBytes: Long = RealtimeReceiptLimits.RowBytes
  ): Unit =
    measuredDatabaseStage("realtime_receipt_insert") {
      insertEventReceiptRow(
        connection,
        snapshot,
        identity,
        outcome,
        expiresAt
      )
    }
    val key = identity.capacityShard ->
      RealtimeReceiptLimits.lane(snapshot.scope.capability)
    val (previousRows, previousBytes) = receiptCapacityCharges.getOrElse(
      key,
      0 -> 0L
    )
    receiptCapacityCharges.update(
      key,
      Math.addExact(previousRows, capacityRows) ->
        Math.addExact(previousBytes, capacityBytes)
    )

  private def insertEventReceiptRow(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity,
      outcome: String,
      expiresAt: Instant
  ): Unit =
    val changed = executeUpdate(
      connection,
      """INSERT INTO toolycity.realtime_event_receipt
        |  (provider_id, dataset_id, feed_id, namespace_kind, namespace_value,
        |   scope_region_id, scope_network_id, scope_mode, scope_mode_source_code,
        |   admission_purpose, capability, family, event_id,
        |   logical_measurement_id, canonical_fingerprint, topic, partition_id,
        |   offset_value, broker_timestamp, outcome, expires_at, capacity_shard)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'production', ?, ?, ?, ?, ?, ?, ?,
        |        ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindEventReceipt(statement, 1, snapshot, identity, outcome, expiresAt)
      statement.setInt(21, identity.capacityShard)
    }
    if changed != 1 then
      throw new IllegalStateException("realtime event receipt was not inserted")

  private def bindEventReceipt(
      statement: PreparedStatement,
      start: Int,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity,
      outcome: String,
      expiresAt: Instant
  ): Unit =
    val (kind, value) = namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    statement.setString(start, snapshot.scope.datasetId.providerId.value)
    statement.setString(start + 1, snapshot.scope.datasetId.value)
    statement.setString(start + 2, snapshot.scope.feedId.value)
    statement.setString(start + 3, kind)
    statement.setString(start + 4, value)
    statement.setString(
      start + 5,
      snapshot.scope.region.map(_.value).orNull
    )
    statement.setString(
      start + 6,
      snapshot.scope.network.map(_.value).orNull
    )
    statement.setString(start + 7, mode.map(_._1).orNull)
    statement.setString(start + 8, mode.flatMap(_._2).orNull)
    statement.setString(start + 9, capabilityCode(snapshot.scope.capability))
    statement.setString(
      start + 10,
      eventFamilyCode(snapshot.scope.capability)
    )
    statement.setString(start + 11, identity.eventId)
    statement.setString(start + 12, identity.logicalMeasurementId)
    statement.setString(start + 13, identity.canonicalFingerprint)
    statement.setString(start + 14, identity.topic)
    statement.setInt(start + 15, identity.partition)
    statement.setLong(start + 16, identity.offset)
    statement.setTimestamp(start + 17, Timestamp.from(identity.appendedAt))
    statement.setString(start + 18, outcome)
    statement.setTimestamp(start + 19, Timestamp.from(expiresAt))

  private def reserveVehicleReceiptCapacity(
      connection: Connection,
      charges: ReceiptCapacityCharges
  ): Unit =
    val deltas = charges.toVector.map { case ((shardId, lane), (rows, bytes)) =>
      (shardId, lane, rows, bytes)
    }
    if deltas.nonEmpty then
      measuredDatabaseStage("realtime_receipt_capacity_batch") {
        applyReceiptCapacityDeltas(
          connection,
          deltas,
          new RealtimeReceiptCapacityExceeded
        )
      }

  private def processingOutcome(value: String): RealtimeProcessingOutcome =
    value match
      case "applied" | "duplicate" | "stale" =>
        RealtimeProcessingOutcome.Duplicate
      case "conflict"             => RealtimeProcessingOutcome.Conflict
      case "expired_replay"       => RealtimeProcessingOutcome.ExpiredReplay
      case "permanently_rejected" =>
        RealtimeProcessingOutcome.PermanentlyRejected
      case _ =>
        throw new IllegalStateException("stored realtime outcome is invalid")

  private def lockReceiptShard(connection: Connection, shardId: Int): Unit =
    // Cleanup only changes counters. V45 moved child foreign keys off this row,
    // so the weaker lock protects accounting without blocking FK key-share locks.
    val found = query(
      connection,
      """SELECT shard_id FROM toolycity.realtime_receipt_budget
        |WHERE shard_id = ? FOR NO KEY UPDATE""".stripMargin
    )(_.setInt(1, shardId))(_.getInt(1)).nonEmpty
    if !found then
      throw new IllegalStateException("realtime receipt budget is unavailable")

  private def receiptIdentityLockKeys(
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity
  ): (String, String) =
    val (namespaceKind, namespaceValue) =
      namespace(snapshot.scope.identityNamespace)
    val mode = snapshot.scope.mode.map(modeCode)
    val scopeKey = Vector(
      Some(snapshot.scope.datasetId.providerId.value),
      Some(snapshot.scope.datasetId.value),
      Some(snapshot.scope.feedId.value),
      Some(namespaceKind),
      Some(namespaceValue),
      snapshot.scope.region.map(_.value),
      snapshot.scope.network.map(_.value),
      mode.map(_._1),
      mode.flatMap(_._2),
      Some(capabilityCode(snapshot.scope.capability))
    ).map(_.fold("-")(value => s"${value.length}:$value")).mkString("|")
    s"transport|$scopeKey|${identity.eventId.length}:${identity.eventId}" ->
      s"logical|$scopeKey|${identity.logicalMeasurementId.length}:${identity.logicalMeasurementId}"

  private def vehicleScopeAuthorizationKey(
      event: PreparedVehicleEvent
  ): VehicleScopeAuthorizationKey =
    VehicleScopeAuthorizationKey(
      event.snapshot.scope,
      event.updateMode,
      requiredIdentityRoles(event.records)
    )

  private def vehicleScopeAuthorizationSortKey(
      key: VehicleScopeAuthorizationKey
  ): String =
    val scope = key.scope
    val (namespaceKind, namespaceValue) = namespace(scope.identityNamespace)
    val mode = scope.mode.map(modeCode)
    val scopeParts = Vector(
      Some(scope.datasetId.providerId.value),
      Some(scope.datasetId.value),
      Some(scope.feedId.value),
      Some(namespaceKind),
      Some(namespaceValue),
      scope.region.map(_.value),
      scope.network.map(_.value),
      mode.map(_._1),
      mode.flatMap(_._2),
      Some(capabilityCode(scope.capability)),
      Some(
        key.updateMode match
          case SnapshotUpdateMode.Full  => "full"
          case SnapshotUpdateMode.Delta => "delta"
      )
    ).map(_.fold("-")(value => s"${value.length}:$value")).mkString("|")
    val roleParts = key.requirements.toVector
      .map { requirement =>
        val (kind, value) = namespace(requirement.namespace)
        val role = requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
        s"${kind.length}:$kind|${value.length}:$value|${role.length}:$role"
      }
      .sorted
      .mkString(";")
    s"$scopeParts|$roleParts"

  private def lockRealtimeAdvisoryKeys(
      connection: Connection,
      keys: Iterable[String]
  ): Unit =
    val distinctKeys = keys.iterator.toVector.distinct
    if distinctKeys.nonEmpty then
      if distinctKeys.size > 256 then
        throw new IllegalArgumentException(
          "realtime advisory lock batch exceeds its bound"
        )
      val values = distinctKeys.map(_ => "?::text").mkString(", ")
      query(
        connection,
        s"SELECT toolycity.lock_realtime_advisory_keys(ARRAY[$values])"
      ) { statement =>
        distinctKeys.zipWithIndex.foreach { case (key, index) =>
          statement.setString(index + 1, key)
        }
      }(_ => ())

  private def lockReceiptIdentities(
      connection: Connection,
      snapshot: FeedSnapshot[?],
      identity: ValidatedRealtimeEventIdentity
  ): Unit =
    val (transportKey, logicalKey) = receiptIdentityLockKeys(snapshot, identity)
    lockRealtimeAdvisoryKeys(connection, Vector(transportKey, logicalKey))

  private def addReceiptCapacity(
      connection: Connection,
      shardId: Int,
      rows: Int,
      bytes: Long,
      lane: RealtimeReceiptCapacityLane
  ): Unit =
    if rows <= 0 then
      throw new IllegalArgumentException(
        "realtime receipt capacity charge is invalid"
      )
    measuredDatabaseStage("realtime_receipt_capacity_batch") {
      applyReceiptCapacityDeltas(
        connection,
        Vector((shardId, lane, rows, bytes)),
        new RealtimeReceiptCapacityExceeded
      )
    }

  private def applyReceiptCapacityDeltas(
      connection: Connection,
      deltas: Vector[(Int, RealtimeReceiptCapacityLane, Int, Long)],
      capacityError: => Throwable
  ): Unit =
    if deltas.nonEmpty then
      deltas.foreach { case (shardId, _, rows, bytes) =>
        if shardId < 0 || shardId >= RealtimeReceiptLimits.Shards ||
          rows == 0 ||
          bytes != Math.multiplyExact(
            rows.toLong,
            RealtimeReceiptLimits.RowBytes
          )
        then
          throw new IllegalArgumentException(
            "realtime receipt capacity delta is invalid"
          )
      }
      // Prelock each affected shard in ascending order, then update all counters
      // in one statement. A failed shard count throws inside the outer writer
      // transaction, rolling back any capacity rows the statement updated.
      val valueRows = Vector.fill(deltas.size)("(?, ?, ?, ?)").mkString(", ")
      val sql =
        s"""WITH input (shard_id, lane_code, rows_delta, bytes_delta) AS (
           |  VALUES $valueRows
           |), by_shard AS MATERIALIZED (
           |  SELECT shard_id,
           |         sum(rows_delta)::integer AS rows_delta,
           |         sum(bytes_delta)::bigint AS bytes_delta,
           |         COALESCE(sum(rows_delta) FILTER (
           |           WHERE lane_code = 'vehicle_positions'
           |         ), 0)::integer AS vehicle_rows_delta,
           |         COALESCE(sum(rows_delta) FILTER (
           |           WHERE lane_code = 'trip_updates'
           |         ), 0)::integer AS trip_update_rows_delta,
           |         COALESCE(sum(rows_delta) FILTER (
           |           WHERE lane_code = 'service_alerts'
           |         ), 0)::integer AS service_alert_rows_delta,
           |         COALESCE(sum(rows_delta) FILTER (
           |           WHERE lane_code = 'terminal_rejection'
           |         ), 0)::integer AS terminal_rejection_rows_delta
           |  FROM input
           |  GROUP BY shard_id
           |), locked_shards AS MATERIALIZED (
           |  SELECT budget.shard_id
           |  FROM toolycity.realtime_receipt_budget AS budget
           |  JOIN by_shard AS charge USING (shard_id)
           |  ORDER BY budget.shard_id
           |  FOR NO KEY UPDATE OF budget
           |), updated AS (
           |  UPDATE toolycity.realtime_receipt_budget AS budget
           |  SET retained_rows = (
           |        budget.retained_rows::bigint + charge.rows_delta
           |      )::integer,
           |      retained_bytes = budget.retained_bytes + charge.bytes_delta,
           |      retained_vehicle_rows =
           |        budget.retained_vehicle_rows + charge.vehicle_rows_delta,
           |      retained_trip_update_rows =
           |        budget.retained_trip_update_rows + charge.trip_update_rows_delta,
           |      retained_service_alert_rows =
           |        budget.retained_service_alert_rows + charge.service_alert_rows_delta,
           |      retained_terminal_rejection_rows =
           |        budget.retained_terminal_rejection_rows +
           |          charge.terminal_rejection_rows_delta
           |  FROM by_shard AS charge
           |  WHERE budget.shard_id = charge.shard_id
           |    AND EXISTS (
           |      SELECT 1 FROM locked_shards
           |      WHERE locked_shards.shard_id = budget.shard_id
           |    )
           |    AND budget.retained_rows::bigint + charge.rows_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.RowsPerShard}
           |    AND budget.retained_bytes + charge.bytes_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.BytesPerShard}::bigint
           |    AND budget.retained_vehicle_rows::bigint + charge.vehicle_rows_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.VehicleRowsPerShard}
           |    AND budget.retained_trip_update_rows::bigint +
           |          charge.trip_update_rows_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.TripUpdateRowsPerShard}
           |    AND budget.retained_service_alert_rows::bigint +
           |          charge.service_alert_rows_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.ServiceAlertRowsPerShard}
           |    AND budget.retained_terminal_rejection_rows::bigint +
           |          charge.terminal_rejection_rows_delta
           |      BETWEEN 0 AND ${RealtimeReceiptLimits.TerminalRejectionRowsPerShard}
           |  RETURNING budget.shard_id
           |)
           |SELECT (SELECT count(*) FROM by_shard)::integer,
           |       (SELECT count(*) FROM updated)::integer""".stripMargin
      val (expectedShards, updatedShards) =
        Using.resource(connection.prepareStatement(sql)) { statement =>
          deltas.zipWithIndex.foreach {
            case ((shardId, lane, rows, bytes), index) =>
              val start = index * 4 + 1
              statement.setInt(start, shardId)
              statement.setString(
                start + 1,
                RealtimeReceiptLimits.laneCode(lane)
              )
              statement.setInt(start + 2, rows)
              statement.setLong(start + 3, bytes)
          }
          Using.resource(statement.executeQuery()) { result =>
            if !result.next() then
              throw new IllegalStateException(
                "realtime receipt capacity update returned no result"
              )
            result.getInt(1) -> result.getInt(2)
          }
        }
      if expectedShards != updatedShards then throw capacityError

  private def consumeReceiptGrowth(
      connection: Connection,
      reservation: RealtimeStorageReservation,
      rows: Long,
      bytes: Long,
      storageReservationCharges: Option[StorageReservationCharges] = None
  ): Unit =
    storageReservationCharges match
      case Some(charges) =>
        accumulateStorageReservationCharge(charges, reservation, rows, bytes)
      case None =>
        StorageReservationGate.consume(
          connection,
          reservation.reservationId,
          "realtime_history",
          reservation.ownerId,
          reservation.fenceEpoch,
          rows,
          bytes,
          "realtime"
        )

  private def accumulateStorageReservationCharge(
      charges: StorageReservationCharges,
      reservation: RealtimeStorageReservation,
      rows: Long,
      bytes: Long
  ): Unit =
    if charges == null || reservation == null || rows <= 0L || bytes <= 0L then
      throw new IllegalArgumentException(
        "realtime storage reservation charge is invalid"
      )
    val previous = charges.get(reservation.reservationId)
    val (previousReservation, previousRows, previousBytes) = previous.getOrElse(
      (reservation, 0L, 0L)
    )
    if previousReservation.ownerId != reservation.ownerId ||
      previousReservation.fenceEpoch != reservation.fenceEpoch
    then
      throw new IllegalStateException(
        "realtime storage reservation identity changed within a batch"
      )
    charges.update(
      reservation.reservationId,
      (
        reservation,
        Math.addExact(previousRows, rows),
        Math.addExact(previousBytes, bytes)
      )
    )

  private def applyStorageReservationCharges(
      connection: Connection,
      charges: StorageReservationCharges
  ): Unit =
    charges.toVector
      .sortBy(_._1.toString)
      .foreach { case (_, (reservation, rows, bytes)) =>
        measuredDatabaseStage("realtime_storage_reservation_charge") {
          StorageReservationGate.consume(
            connection,
            reservation.reservationId,
            "realtime_history",
            reservation.ownerId,
            reservation.fenceEpoch,
            rows,
            bytes,
            "realtime"
          )
        }
      }

  private def findTerminalRejection(
      connection: Connection,
      position: RealtimeBrokerPosition,
      category: String,
      payloadDigest: String
  ): Option[Boolean] =
    query(
      connection,
      """SELECT category, payload_digest
        |FROM toolycity.realtime_terminal_rejection
        |WHERE topic = ? AND partition_id = ? AND offset_value = ?""".stripMargin
    ) { statement =>
      statement.setString(1, position.topic)
      statement.setInt(2, position.partition)
      statement.setLong(3, position.offset)
    } { result =>
      result.getString(1) == category && result.getString(2) == payloadDigest
    }.headOption

  private def insertTerminalRejection(
      connection: Connection,
      position: RealtimeBrokerPosition,
      category: String,
      payloadDigest: String,
      capacityShard: Int
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.realtime_terminal_rejection
        |  (topic, partition_id, offset_value, category, payload_digest,
        |   broker_timestamp, expires_at, capacity_shard)
        |VALUES (?, ?, ?, ?, ?, ?, clock_timestamp() + interval '26 hours', ?)""".stripMargin
    ) { statement =>
      statement.setString(1, position.topic)
      statement.setInt(2, position.partition)
      statement.setLong(3, position.offset)
      statement.setString(4, category)
      statement.setString(5, payloadDigest)
      position.appendedAt match
        case Some(timestamp) =>
          statement.setTimestamp(6, Timestamp.from(timestamp))
        case None => statement.setNull(6, Types.TIMESTAMP_WITH_TIMEZONE)
      statement.setInt(7, capacityShard)
    }

  private def deleteExpiredReceiptRows(
      connection: Connection,
      table: String,
      shardId: Int,
      maximumRows: Int,
      cutoff: Instant
  ): Vector[(RealtimeReceiptCapacityLane, Long)] =
    val allowedTables = Set(
      "realtime_terminal_rejection",
      "realtime_event_receipt",
      "realtime_measurement_identity"
    )
    if !allowedTables.contains(table) then
      throw new IllegalArgumentException("realtime receipt table is invalid")
    val laneExpression =
      if table == "realtime_terminal_rejection" then
        "'terminal_rejection'::text"
      else "receipt.capability"
    val deleted = query(
      connection,
      s"""WITH expired AS (
         |  SELECT ctid, $laneExpression AS capacity_lane
         |  FROM toolycity.$table AS receipt
         |  WHERE capacity_shard = ? AND expires_at <= ?
         |  ORDER BY expires_at LIMIT ? FOR UPDATE SKIP LOCKED
         |)
         |DELETE FROM toolycity.$table AS receipt
         |USING expired WHERE receipt.ctid = expired.ctid
         |RETURNING expired.capacity_lane, receipt.estimated_bytes""".stripMargin
    ) { statement =>
      statement.setInt(1, shardId)
      statement.setTimestamp(2, Timestamp.from(cutoff))
      statement.setInt(3, maximumRows)
    }(result =>
      RealtimeReceiptLimits.laneFromCode(result.getString(1)) ->
        result.getLong(2)
    )
    deleted

  private def receiptCleanupRemainder(
      connection: Connection,
      shardId: Int,
      cutoff: Instant
  ): (Boolean, Option[Instant]) =
    query(
      connection,
      """WITH terminal_candidate AS MATERIALIZED (
        |  SELECT receipt.expires_at
        |  FROM toolycity.realtime_terminal_rejection AS receipt
        |  WHERE receipt.capacity_shard = ?
        |    AND receipt.expires_at <= ?
        |  ORDER BY receipt.expires_at
        |  LIMIT 1
        |), event_candidate AS MATERIALIZED (
        |  SELECT receipt.expires_at
        |  FROM toolycity.realtime_event_receipt AS receipt
        |  WHERE receipt.capacity_shard = ?
        |    AND receipt.expires_at <= ?
        |  ORDER BY receipt.expires_at
        |  LIMIT 1
        |), measurement_candidate AS MATERIALIZED (
        |  SELECT receipt.expires_at
        |  FROM toolycity.realtime_measurement_identity AS receipt
        |  WHERE receipt.capacity_shard = ?
        |    AND receipt.expires_at <= ?
        |  ORDER BY receipt.expires_at
        |  LIMIT 1
        |), expired AS (
        |  SELECT expires_at FROM terminal_candidate
        |  UNION ALL
        |  SELECT expires_at FROM event_candidate
        |  UNION ALL
        |  SELECT expires_at FROM measurement_candidate
        |)
        |SELECT EXISTS (SELECT 1 FROM expired), min(expires_at) FROM expired""".stripMargin
    ) { statement =>
      statement.setInt(1, shardId)
      statement.setTimestamp(2, Timestamp.from(cutoff))
      statement.setInt(3, shardId)
      statement.setTimestamp(4, Timestamp.from(cutoff))
      statement.setInt(5, shardId)
      statement.setTimestamp(6, Timestamp.from(cutoff))
    } { result =>
      result.getBoolean(1) -> Option(result.getTimestamp(2)).map(_.toInstant)
    }.headOption.getOrElse(false -> None)

  def latestPositionsInViewport(
      scope: FeedSnapshotScope,
      bounds: BoundingBox,
      limit: Int
  ): IO[Vector[LatestVehiclePosition]] =
    latestPositionsInViewportPage(scope, bounds, limit).map(_.positions)

  def latestPositionsInViewportPage(
      scope: FeedSnapshotScope,
      bounds: BoundingBox,
      limit: Int
  ): IO[LatestVehiclePositionPage] =
    latestPositionsInViewportForScopes(Vector(scope), bounds, limit)

  /** Reads the complete bounded current population for authorized vehicle
    * scopes from one PostgreSQL snapshot. The extra row makes overflow
    * explicit; callers must reject `hasMore` rather than publish a prefix.
    */
  def latestPositionsForScopesSnapshot(
      scopes: Vector[FeedSnapshotScope],
      maximumRows: Int
  ): IO[LatestVehiclePositionSnapshot] =
    if scopes == null || scopes.isEmpty || scopes.size > MaxPublicReadScopes ||
      maximumRows <= 0 || maximumRows > MaxLatestPositions ||
      scopes.exists(_ == null) || scopes.distinct.size != scopes.size
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scopes.exists(_.purpose != AdmissionPurpose.Production) then
      IO.raiseError(new RealtimePersistenceRejected(ControlledValidation))
    else if scopes.exists(_.capability != TransitCapability.VehiclePositions)
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else
      transactions.readTransaction(
        750.millis,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val capturedAt = query(
          connection,
          "SELECT transaction_timestamp()"
        )(_ => ())(_.getTimestamp(1).toInstant).head
        val resolved = scopes.map { scope =>
          val scopeId = admittedScopeId(connection, scope, None)
          requireIdentityAuthorization(
            connection,
            scope,
            IdentityRequirement(
              scope.identityNamespace,
              SourceReferenceRole.Vehicle
            )
          )
          (scope, scopeId)
        }
        val scopePredicate = resolved
          .map(_ =>
            "(evidence.provider_id = ? AND evidence.dataset_id = ? AND evidence.feed_id = ? AND evidence.feed_scope_id = ? AND evidence.scope_region_id IS NOT DISTINCT FROM ? AND evidence.scope_network_id IS NOT DISTINCT FROM ? AND evidence.scope_mode IS NOT DISTINCT FROM ? AND COALESCE(evidence.scope_mode_source_code, '') = COALESCE(?, ''))"
          )
          .mkString("(", " OR ", ")")
        val rows = query(
          connection,
          s"""SELECT state.namespace_kind, state.namespace_value, state.vehicle_id,
             |  ST_Y(state.position), ST_X(state.position), state.position_observed_at,
             |  state.position_received_at, state.position_evidence, evidence.published_at,
             |  evidence.provider_id, evidence.dataset_id, evidence.feed_id,
             |  evidence.scope_region_id, evidence.scope_network_id
             |FROM toolycity.realtime_latest_vehicle_state AS state
             |JOIN toolycity.realtime_vehicle_observations AS evidence
             |  ON evidence.received_at = state.position_received_at
             | AND evidence.observation_id = state.position_observation_id
             | AND evidence.provider_id = state.provider_id
             | AND evidence.dataset_id = state.position_dataset_id
             |WHERE evidence.admission_purpose = 'production'
             |  AND $scopePredicate
             |  AND state.position_observation_id IS NOT NULL
             |  AND state.position_received_at + interval '300 seconds' > ?
             |ORDER BY state.namespace_kind COLLATE "C", state.namespace_value COLLATE "C",
             |  state.vehicle_id COLLATE "C"
             |LIMIT ?""".stripMargin
        ) { statement =>
          var index = 1
          resolved.foreach { (scope, scopeId) =>
            statement.setString(index, scope.datasetId.providerId.value)
            statement.setString(index + 1, scope.datasetId.value)
            statement.setString(index + 2, scope.feedId.value)
            statement.setLong(index + 3, scopeId)
            setOptionalString(statement, index + 4, scope.region.map(_.value))
            setOptionalString(statement, index + 5, scope.network.map(_.value))
            val mode = scope.mode.map(modeCode)
            setOptionalString(statement, index + 6, mode.map(_._1))
            setOptionalString(statement, index + 7, mode.flatMap(_._2))
            index += 8
          }
          statement.setTimestamp(index, Timestamp.from(capturedAt))
          statement.setInt(index + 1, maximumRows + 1)
        }(decodeLatestPosition)
        LatestVehiclePositionSnapshot(
          capturedAt,
          rows.take(maximumRows),
          rows.size > maximumRows
        )
      }

  /** Reads a complete bounded viewport across authorized feed scopes in one
    * PostgreSQL statement snapshot. `hasMore` is explicit so callers cannot
    * mistake a capped result for a complete viewport.
    */
  def latestPositionsInViewportForScopes(
      scopes: Vector[FeedSnapshotScope],
      bounds: BoundingBox,
      limit: Int
  ): IO[LatestVehiclePositionPage] =
    if scopes == null || scopes.isEmpty || scopes.size > MaxPublicReadScopes ||
      bounds == null || limit <= 0 || limit > MaxLatestPositions ||
      scopes.exists(_ == null) || scopes.distinct.size != scopes.size
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scopes.exists(_.purpose != AdmissionPurpose.Production) then
      IO.raiseError(new RealtimePersistenceRejected(ControlledValidation))
    else if scopes.exists(_.capability != TransitCapability.VehiclePositions)
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else
      transactions.transaction { connection =>
        val resolved = scopes.map { scope =>
          val scopeId = admittedScopeId(connection, scope, None)
          requireIdentityAuthorization(
            connection,
            scope,
            IdentityRequirement(
              scope.identityNamespace,
              SourceReferenceRole.Vehicle
            )
          )
          (scope, scopeId)
        }
        val scopePredicate = resolved
          .map(_ =>
            "(evidence.provider_id = ? AND evidence.dataset_id = ? AND evidence.feed_id = ? AND evidence.feed_scope_id = ?)"
          )
          .mkString("(", " OR ", ")")
        val sql =
          s"""SELECT state.namespace_kind, state.namespace_value, state.vehicle_id,
             |  ST_Y(state.position), ST_X(state.position), state.position_observed_at,
             |  state.position_received_at, state.position_evidence, evidence.published_at,
             |  evidence.provider_id, evidence.dataset_id, evidence.feed_id,
             |  evidence.scope_region_id, evidence.scope_network_id
             |FROM toolycity.realtime_latest_vehicle_state AS state
             |JOIN toolycity.realtime_vehicle_observations AS evidence
             |  ON evidence.received_at = state.position_received_at
             | AND evidence.observation_id = state.position_observation_id
             | AND evidence.provider_id = state.provider_id
             | AND evidence.dataset_id = state.position_dataset_id
             |WHERE evidence.admission_purpose = 'production'
             |  AND $scopePredicate
             |  AND state.position_observation_id IS NOT NULL
             |  AND state.position_received_at + interval '300 seconds' > clock_timestamp()
             |  AND state.position && ST_MakeEnvelope(?, ?, ?, ?, 4326)
             |  AND ST_Intersects(state.position, ST_MakeEnvelope(?, ?, ?, ?, 4326))
             |ORDER BY state.namespace_kind COLLATE "C", state.namespace_value COLLATE "C",
             |  state.vehicle_id COLLATE "C"
             |LIMIT ?""".stripMargin
        val rows = query(connection, sql) { statement =>
          var index = 1
          resolved.foreach { (scope, scopeId) =>
            statement.setString(index, scope.datasetId.providerId.value)
            statement.setString(index + 1, scope.datasetId.value)
            statement.setString(index + 2, scope.feedId.value)
            statement.setLong(index + 3, scopeId)
            index += 4
          }
          setBounds(statement, index, bounds)
          setBounds(statement, index + 4, bounds)
          statement.setInt(index + 8, limit + 1)
        }(decodeLatestPosition)
        LatestVehiclePositionPage(rows.take(limit), rows.size > limit)
      }

  def latestPositionForScopes(
      scopes: Vector[FeedSnapshotScope],
      vehicleId: VehicleId
  ): IO[Option[LatestVehiclePosition]] =
    if scopes == null || scopes.isEmpty || scopes.size > MaxPublicReadScopes ||
      scopes.exists(_ == null) || scopes.distinct.size != scopes.size ||
      vehicleId.asInstanceOf[AnyRef] == null
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scopes.exists(_.purpose != AdmissionPurpose.Production) then
      IO.raiseError(new RealtimePersistenceRejected(ControlledValidation))
    else if scopes.exists(_.capability != TransitCapability.VehiclePositions)
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scopes.exists(_.identityNamespace != vehicleId.namespace) then
      IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scopes.exists(scope =>
        scope.datasetId.providerId != vehicleId.namespace.providerId
      )
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else
      transactions.transaction { connection =>
        val resolved = scopes.map { scope =>
          val scopeId = admittedScopeId(connection, scope, None)
          requireIdentityAuthorization(
            connection,
            scope,
            IdentityRequirement(
              scope.identityNamespace,
              SourceReferenceRole.Vehicle
            )
          )
          (scope, scopeId)
        }
        val scopePredicate = resolved
          .map(_ =>
            "(evidence.provider_id = ? AND evidence.dataset_id = ? AND evidence.feed_id = ? AND evidence.feed_scope_id = ?)"
          )
          .mkString("(", " OR ", ")")
        val (namespaceKind, namespaceValue) = namespace(vehicleId.namespace)
        query(
          connection,
          s"""SELECT state.namespace_kind, state.namespace_value, state.vehicle_id,
             |  ST_Y(state.position), ST_X(state.position), state.position_observed_at,
             |  state.position_received_at, state.position_evidence, evidence.published_at,
             |  evidence.provider_id, evidence.dataset_id, evidence.feed_id,
             |  evidence.scope_region_id, evidence.scope_network_id
             |FROM toolycity.realtime_latest_vehicle_state AS state
             |JOIN toolycity.realtime_vehicle_observations AS evidence
             |  ON evidence.received_at = state.position_received_at
             | AND evidence.observation_id = state.position_observation_id
             | AND evidence.provider_id = state.provider_id
             | AND evidence.dataset_id = state.position_dataset_id
             |WHERE evidence.admission_purpose = 'production'
             |  AND state.provider_id = ? AND state.namespace_kind = ?
             |  AND state.namespace_value = ? AND state.vehicle_id = ?
             |  AND $scopePredicate
             |  AND state.position_received_at + interval '300 seconds' > clock_timestamp()
             |LIMIT 1""".stripMargin
        ) { statement =>
          statement.setString(1, vehicleId.namespace.providerId.value)
          statement.setString(2, namespaceKind)
          statement.setString(3, namespaceValue)
          statement.setString(4, vehicleId.value)
          var index = 5
          resolved.foreach { (scope, scopeId) =>
            statement.setString(index, scope.datasetId.providerId.value)
            statement.setString(index + 1, scope.datasetId.value)
            statement.setString(index + 2, scope.feedId.value)
            statement.setLong(index + 3, scopeId)
            index += 4
          }
        }(decodeLatestPosition).headOption
      }

  private def validateSnapshot(
      snapshot: FeedSnapshot[VehicleObservation]
  ): Either[RealtimePersistenceRejectionKind, Option[
    (
        SnapshotUpdateMode,
        Vector[AdmittedFeedRecord[VehicleObservation]]
    )
  ]] =
    if snapshot == null || snapshot.scope == null then
      Left(UnsupportedCapability)
    else if snapshot.scope.purpose != AdmissionPurpose.Production then
      Left(ControlledValidation)
    else if snapshot.scope.capability != TransitCapability.VehiclePositions then
      Left(UnsupportedCapability)
    else
      snapshot.result match
        case AdmittedFeedSnapshotResult.Unchanged => Right(None)
        case records: AdmittedFeedSnapshotResult.Records[
              VehicleObservation
            ] @unchecked =>
          if records.scope != snapshot.scope || records.upserts.exists(
              _.scope != snapshot.scope
            )
          then Left(MissingAdmittedScope)
          else if records.removals.nonEmpty then
            Left(UnsupportedSnapshotMutation)
          else if records.upserts.size > MaxSnapshotRecords then
            Left(SnapshotTooLarge)
          else if records.upserts.isEmpty then
            if records.diagnostics.nonEmpty then Left(IncompleteSnapshot)
            else Right(None)
          else Right(Some((records.mode, records.upserts)))

  private def admittedScopeId(
      connection: Connection,
      scope: FeedSnapshotScope,
      updateMode: Option[SnapshotUpdateMode]
  ): Long =
    val capability = capabilityCode(scope.capability)
    val feedKind = scope.capability match
      case TransitCapability.VehiclePositions => "vehicle_positions"
      case TransitCapability.TripUpdates      => "trip_updates"
      case TransitCapability.ServiceAlerts    => "service_alerts"
      case _ => throw new RealtimePersistenceRejected(UnsupportedCapability)
    val updateSemanticsCondition = updateMode match
      case Some(SnapshotUpdateMode.Full) =>
        "AND feed.update_semantics IN ('full_only', 'full_and_delta')"
      case Some(SnapshotUpdateMode.Delta) =>
        "AND feed.update_semantics IN ('delta_only', 'full_and_delta')"
      case None =>
        "AND feed.update_semantics IN ('full_only', 'delta_only', 'full_and_delta')"
    query(
      connection,
      s"""SELECT identity_scope.scope_id
        |FROM toolycity.catalog_feed_identity_scope AS identity_scope
        |JOIN toolycity.catalog_provider AS provider
        |  ON provider.provider_id = identity_scope.provider_id
        |JOIN toolycity.catalog_dataset AS dataset
        |  ON dataset.provider_id = identity_scope.provider_id
        | AND dataset.dataset_id = ?
        |JOIN toolycity.catalog_feed AS feed
        |  ON feed.provider_id = identity_scope.provider_id
        | AND feed.feed_id = identity_scope.feed_id
        |JOIN toolycity.catalog_feed_identity_scope_dataset AS scope_dataset
        |  ON scope_dataset.provider_id = identity_scope.provider_id
        | AND scope_dataset.feed_id = identity_scope.feed_id
        | AND scope_dataset.scope_id = identity_scope.scope_id
        | AND scope_dataset.namespace_kind = identity_scope.namespace_kind
        | AND scope_dataset.namespace_value = identity_scope.namespace_value
        |JOIN toolycity.catalog_feed_capability AS capability
        |  ON capability.provider_id = identity_scope.provider_id
        | AND capability.feed_id = identity_scope.feed_id
        | AND capability.capability = '$capability'
        |WHERE identity_scope.provider_id = ? AND identity_scope.feed_id = ?
        |  AND identity_scope.namespace_kind = ? AND identity_scope.namespace_value = ?
        |  AND scope_dataset.dataset_id = ?
        |  AND provider.certification = 'verified'
        |  AND provider.operational_state NOT IN ('unavailable', 'disabled')
        |  AND feed.feed_kind IN ('$feedKind', 'combined_realtime')
        |  AND feed.source_format IN ('gtfs_realtime', 'json')
        |  $updateSemanticsCondition
        |  AND capability.support = 'supported'
        |  AND (provider.region_coverage_kind = 'provider_wide'
        |    OR (provider.region_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_provider_region_coverage AS provider_region
        |        WHERE provider_region.provider_id = provider.provider_id
        |          AND provider_region.region_id = ?)))
        |  AND (provider.network_coverage_kind = 'provider_wide'
        |    OR (provider.network_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_provider_network_coverage AS provider_network
        |        WHERE provider_network.provider_id = provider.provider_id
        |          AND provider_network.network_id = ?)))
        |  AND (capability.region_coverage_kind = 'provider_wide'
        |    OR (capability.region_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_feed_capability_region AS region
        |      WHERE region.provider_id = capability.provider_id AND region.feed_id = capability.feed_id
        |        AND region.capability = capability.capability AND region.region_id = ?)))
        |  AND (capability.mode_coverage_kind = 'provider_wide'
        |    OR (capability.mode_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_feed_capability_mode AS mode
        |      WHERE mode.provider_id = capability.provider_id AND mode.feed_id = capability.feed_id
        |        AND mode.capability = capability.capability AND mode.mode = ?
        |        AND COALESCE(mode.mode_source_code, '') = COALESCE(?, ''))))
        |""".stripMargin
    ) { statement =>
      val (kind, namespaceValue) = namespace(scope.identityNamespace)
      statement.setString(1, scope.datasetId.value)
      statement.setString(2, scope.datasetId.providerId.value)
      statement.setString(3, scope.feedId.value)
      statement.setString(4, kind)
      statement.setString(5, namespaceValue)
      statement.setString(6, scope.datasetId.value)
      setOptionalString(statement, 7, scope.region.map(_.value))
      setOptionalString(statement, 8, scope.region.map(_.value))
      setOptionalString(statement, 9, scope.network.map(_.value))
      setOptionalString(statement, 10, scope.network.map(_.value))
      setOptionalString(statement, 11, scope.region.map(_.value))
      setOptionalString(statement, 12, scope.region.map(_.value))
      setOptionalString(statement, 13, scope.mode.map(modeCode(_)._1))
      setOptionalString(statement, 14, scope.mode.map(modeCode(_)._1))
      setOptionalString(statement, 15, scope.mode.flatMap(modeCode(_)._2))
    }(_.getLong(1)).headOption.getOrElse(
      throw new RealtimePersistenceRejected(MissingAdmittedScope)
    )

  private def requireIdentityAuthorization(
      connection: Connection,
      scope: FeedSnapshotScope,
      requirement: IdentityRequirement
  ): Unit =
    val (kind, namespaceValue) = namespace(requirement.namespace)
    val admitted = query(
      connection,
      """SELECT identity_scope.scope_id
        |FROM toolycity.catalog_feed_identity_scope AS identity_scope
        |JOIN toolycity.catalog_provider AS provider
        |  ON provider.provider_id = identity_scope.provider_id
        |JOIN toolycity.catalog_feed AS feed
        |  ON feed.provider_id = identity_scope.provider_id
        | AND feed.feed_id = identity_scope.feed_id
        |JOIN toolycity.catalog_feed_identity_scope_dataset AS scope_dataset
        |  ON scope_dataset.provider_id = identity_scope.provider_id
        | AND scope_dataset.feed_id = identity_scope.feed_id
        | AND scope_dataset.scope_id = identity_scope.scope_id
        | AND scope_dataset.namespace_kind = identity_scope.namespace_kind
        | AND scope_dataset.namespace_value = identity_scope.namespace_value
        |JOIN toolycity.catalog_feed_identity_scope_role AS identity_role
        |  ON identity_role.provider_id = identity_scope.provider_id
        | AND identity_role.feed_id = identity_scope.feed_id
        | AND identity_role.scope_id = identity_scope.scope_id
        |WHERE identity_scope.provider_id = ?
        |  AND identity_scope.feed_id = ?
        |  AND identity_scope.namespace_kind = ?
        |  AND identity_scope.namespace_value = ?
        |  AND scope_dataset.dataset_id = ?
        |  AND identity_role.reference_role = ?""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.feedId.value)
      statement.setString(3, kind)
      statement.setString(4, namespaceValue)
      statement.setString(5, scope.datasetId.value)
      statement.setString(6, requirement.role.toString.toLowerCase)
    }(_.getLong(1)).headOption
    if admitted.isEmpty then
      throw new RealtimePersistenceRejected(MissingAdmittedScope)

  private def lockAndAdmitSnapshotScope(
      connection: Connection,
      scope: FeedSnapshotScope,
      updateMode: Option[SnapshotUpdateMode]
  ): Long =
    val (kind, namespaceValue) = namespace(scope.identityNamespace)
    val typedCapability = scope.capability match
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        Some(capabilityCode(scope.capability))
      case _ => None
    val encodedUpdateMode = updateMode.map {
      case SnapshotUpdateMode.Full  => "full"
      case SnapshotUpdateMode.Delta => "delta"
    }
    val scopeId = query(
      connection,
      if typedCapability.nonEmpty then
        """SELECT toolycity.lock_realtime_typed_snapshot_scope(
          |  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
          |)""".stripMargin
      else """SELECT toolycity.lock_realtime_snapshot_scope(
          |  ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
          |)""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.datasetId.value)
      statement.setString(3, scope.feedId.value)
      statement.setString(4, kind)
      statement.setString(5, namespaceValue)
      setOptionalString(statement, 6, scope.region.map(_.value))
      setOptionalString(statement, 7, scope.network.map(_.value))
      setOptionalString(statement, 8, scope.mode.map(modeCode(_)._1))
      setOptionalString(statement, 9, scope.mode.flatMap(modeCode(_)._2))
      setOptionalString(statement, 10, encodedUpdateMode)
      typedCapability.foreach(statement.setString(11, _))
    } { result =>
      Option.when(result.getObject(1) != null)(result.getLong(1))
    }.headOption.flatten
    scopeId.getOrElse(
      throw new RealtimePersistenceRejected(MissingAdmittedScope)
    )

  private def lockIdentityAuthorization(
      connection: Connection,
      scope: FeedSnapshotScope,
      requirement: IdentityRequirement
  ): Unit =
    val (kind, namespaceValue) = namespace(requirement.namespace)
    val authorized = query(
      connection,
      """SELECT toolycity.lock_realtime_identity_authorization(
        |  ?, ?, ?, ?, ?, ?
        |)""".stripMargin
    ) { statement =>
      statement.setString(1, scope.datasetId.providerId.value)
      statement.setString(2, scope.datasetId.value)
      statement.setString(3, scope.feedId.value)
      statement.setString(4, kind)
      statement.setString(5, namespaceValue)
      statement.setString(
        6,
        requirement.role.toString.toLowerCase(java.util.Locale.ROOT)
      )
    }(_.getBoolean(1)).headOption.getOrElse(false)
    if !authorized then
      throw new RealtimePersistenceRejected(MissingAdmittedScope)

  private def requiredIdentityRoles(
      records: Vector[AdmittedFeedRecord[VehicleObservation]]
  ): Set[IdentityRequirement] =
    records.foldLeft(Set.empty[IdentityRequirement]) { (required, record) =>
      val observation = record.value
      var roles = required
      observation.vehicleId.foreach(id =>
        roles += IdentityRequirement(id.namespace, SourceReferenceRole.Vehicle)
      )
      observation.stopId.foreach(id =>
        roles += IdentityRequirement(id.namespace, SourceReferenceRole.Stop)
      )
      observation.tripReference.foreach { reference =>
        val source = reference.source
        roles += IdentityRequirement(source.namespace, SourceReferenceRole.Trip)
        source.tripId.foreach(id =>
          roles += IdentityRequirement(id.namespace, SourceReferenceRole.Trip)
        )
        source.routeId.foreach(id =>
          roles += IdentityRequirement(id.namespace, SourceReferenceRole.Route)
        )
        source.directionId.foreach(id =>
          roles += IdentityRequirement(
            id.namespace,
            SourceReferenceRole.Direction
          )
        )
        source.newOccurrenceTripId.foreach(id =>
          roles += IdentityRequirement(id.namespace, SourceReferenceRole.Trip)
        )
        reference.status match
          case TripReferenceStatus.Resolved(key) =>
            roles += IdentityRequirement(
              SourceNamespace.forDataset(key.trip.datasetId),
              SourceReferenceRole.Trip
            )
          case TripReferenceStatus.Unresolved(_) |
              TripReferenceStatus.Ambiguous(_, _) =>
            ()
      }
      roles
    }

  private def tripUpdateRequirements(
      update: TripUpdate
  ): Set[IdentityRequirement] =
    val vehicle = update.vehicleId.toVector.map(id =>
      IdentityRequirement(id.namespace, SourceReferenceRole.Vehicle)
    )
    val stops = update.stopUpdates
      .flatMap(_.stop.stopId)
      .map(id => IdentityRequirement(id.namespace, SourceReferenceRole.Stop))
    val scheduledEvidence = update.stopUpdates.flatMap { stop =>
      Vector(stop.arrival, stop.departure).flatten
        .flatMap(_.prediction)
        .collect { case TimePrediction.DelayFromSchedule(_, occurrence) =>
          Set(
            IdentityRequirement(
              SourceNamespace.forDataset(
                occurrence.tripInstance.trip.datasetId
              ),
              SourceReferenceRole.Trip
            ),
            IdentityRequirement(
              occurrence.stopId.namespace,
              SourceReferenceRole.Stop
            )
          )
        }
    }.flatten
    vehicle.toSet ++ stops ++ scheduledEvidence ++
      update.tripReference.toSet.flatMap(tripReferenceRequirements)

  private def serviceAlertRequirements(
      alert: ServiceAlert
  ): Set[IdentityRequirement] =
    val id = alert.id.toVector.map(value =>
      IdentityRequirement(value.namespace, SourceReferenceRole.Alert)
    )
    val targets = alert.selectors.toVector.flatten.flatMap(_.targets).flatMap {
      case AlertTarget.Network(_)    => Set.empty[IdentityRequirement]
      case AlertTarget.Agency(value) =>
        Set(IdentityRequirement(value.namespace, SourceReferenceRole.Agency))
      case AlertTarget.Route(value) =>
        Set(IdentityRequirement(value.namespace, SourceReferenceRole.Route))
      case AlertTarget.Trip(reference) => tripReferenceRequirements(reference)
      case AlertTarget.Stop(value)     =>
        Set(IdentityRequirement(value.namespace, SourceReferenceRole.Stop))
    }
    id.toSet ++ targets

  private def tripReferenceRequirements(
      reference: TripReference
  ): Set[IdentityRequirement] =
    val source = reference.source
    val hints = source.tripId.toVector.map(id =>
      IdentityRequirement(id.namespace, SourceReferenceRole.Trip)
    ) ++ source.routeId.toVector.map(id =>
      IdentityRequirement(id.namespace, SourceReferenceRole.Route)
    ) ++ source.directionId.toVector.map(id =>
      IdentityRequirement(id.namespace, SourceReferenceRole.Direction)
    ) ++ source.newOccurrenceTripId.toVector.map(id =>
      IdentityRequirement(id.namespace, SourceReferenceRole.Trip)
    )
    val resolution = reference.status match
      case TripReferenceStatus.Resolved(key) =>
        Set(
          IdentityRequirement(
            SourceNamespace.forDataset(key.trip.datasetId),
            SourceReferenceRole.Trip
          )
        )
      case TripReferenceStatus.Unresolved(_) |
          TripReferenceStatus.Ambiguous(_, _) =>
        Set.empty[IdentityRequirement]
    hints.toSet + IdentityRequirement(
      source.namespace,
      SourceReferenceRole.Trip
    ) ++
      resolution

  private def ensurePartition(
      connection: Connection,
      receivedAt: Instant
  ): Boolean =
    query(
      connection,
      "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
    )(_.setObject(1, receivedAt.atOffset(ZoneOffset.UTC)))(
      _.getBoolean(1)
    ).headOption
      .contains(true)

  private def putVehicleIdentity(
      connection: Connection,
      id: VehicleId,
      receivedAt: Instant
  ): Boolean =
    val (kind, value) = namespace(id.namespace)
    val inserted = query(
      connection,
      """INSERT INTO toolycity.realtime_vehicle_identity
        |  (provider_id, namespace_kind, namespace_value, dataset_namespace_id,
        |   authority_namespace_id, vehicle_id, first_received_at, last_received_at)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
        |DO NOTHING
        |RETURNING 1""".stripMargin
    ) { statement =>
      statement.setString(1, id.namespace.providerId.value)
      statement.setString(2, kind)
      statement.setString(3, value)
      setOptionalString(statement, 4, Option.when(kind == "dataset")(value))
      setOptionalString(
        statement,
        5,
        Option.when(kind == "identity_authority")(value)
      )
      statement.setString(6, id.value)
      statement.setObject(7, receivedAt.atOffset(ZoneOffset.UTC))
      statement.setObject(8, receivedAt.atOffset(ZoneOffset.UTC))
    }(_.getInt(1)).nonEmpty

    if !inserted then
      execute(
        connection,
        """UPDATE toolycity.realtime_vehicle_identity
          |SET first_received_at = LEAST(first_received_at, ?),
          |    last_received_at = GREATEST(last_received_at, ?)
          |WHERE provider_id = ? AND namespace_kind = ?
          |  AND namespace_value = ? AND vehicle_id = ?
          |  AND (first_received_at > ? OR last_received_at < ?)""".stripMargin
      ) { statement =>
        statement.setObject(1, receivedAt.atOffset(ZoneOffset.UTC))
        statement.setObject(2, receivedAt.atOffset(ZoneOffset.UTC))
        statement.setString(3, id.namespace.providerId.value)
        statement.setString(4, kind)
        statement.setString(5, value)
        statement.setString(6, id.value)
        statement.setObject(7, receivedAt.atOffset(ZoneOffset.UTC))
        statement.setObject(8, receivedAt.atOffset(ZoneOffset.UTC))
      }
    inserted

  private def reserveVehicleIdentityCapacity(
      connection: Connection,
      increments: Vector[(String, String, String, Long)]
  ): Unit =
    if increments.isEmpty then return
    val namespaceIncrements = increments
      .groupMapReduce(entry => (entry._1, entry._2, entry._3))(_._4) {
        (left, right) => Math.addExact(left, right)
      }
      .toVector
      .sortBy { case ((providerId, namespaceKind, namespaceValue), _) =>
        (providerId, namespaceKind, namespaceValue)
      }
      .map { case ((providerId, namespaceKind, namespaceValue), count) =>
        (providerId, namespaceKind, namespaceValue, count)
      }
    val providerIncrements = namespaceIncrements.groupMapReduce(_._1)(_._4) {
      (left, right) => Math.addExact(left, right)
    }
    val globalIncrement =
      providerIncrements.values.foldLeft(0L)(Math.addExact)
    val capacityScopes: Vector[
      (String, Option[String], Option[String], Option[String], Long)
    ] =
      Vector(
        (
          "global",
          None,
          None,
          None,
          globalIncrement
        )
      ) ++ providerIncrements.toVector.sortBy(_._1).map {
        case (providerId, count) =>
          ("provider", Some(providerId), None, None, count)
      } ++ namespaceIncrements.map {
        case (providerId, namespaceKind, namespaceValue, count) =>
          (
            "namespace",
            Some(providerId),
            Some(namespaceKind),
            Some(namespaceValue),
            count
          )
      }
    val requestedValues = capacityScopes
      .map(_ => "(?::text, ?::text, ?::text, ?::text, ?::bigint)")
      .mkString(", ")
    val lockAndUpdateSql =
      s"""WITH requested(capacity_scope, provider_id, namespace_kind,
         |                 namespace_value, increment) AS MATERIALIZED (
         |  VALUES $requestedValues
         |), locked AS MATERIALIZED (
         |  SELECT capacity.capacity_scope, capacity.provider_id,
         |         capacity.namespace_kind, capacity.namespace_value
         |  FROM toolycity.realtime_vehicle_identity_capacity AS capacity
         |  JOIN requested
         |    ON capacity.capacity_scope = requested.capacity_scope
         |   AND capacity.provider_id IS NOT DISTINCT FROM requested.provider_id
         |   AND capacity.namespace_kind IS NOT DISTINCT FROM requested.namespace_kind
         |   AND capacity.namespace_value IS NOT DISTINCT FROM requested.namespace_value
         |  ORDER BY CASE capacity.capacity_scope
         |      WHEN 'global' THEN 0 WHEN 'provider' THEN 1 ELSE 2 END,
         |    capacity.provider_id, capacity.namespace_kind, capacity.namespace_value
         |  FOR UPDATE OF capacity
         |), updated AS (
         |  UPDATE toolycity.realtime_vehicle_identity_capacity AS capacity
         |  SET retained_identities = capacity.retained_identities + requested.increment
         |  FROM requested
         |  JOIN locked
         |    ON locked.capacity_scope = requested.capacity_scope
         |   AND locked.provider_id IS NOT DISTINCT FROM requested.provider_id
         |   AND locked.namespace_kind IS NOT DISTINCT FROM requested.namespace_kind
         |   AND locked.namespace_value IS NOT DISTINCT FROM requested.namespace_value
         |  WHERE capacity.capacity_scope = requested.capacity_scope
         |    AND capacity.provider_id IS NOT DISTINCT FROM requested.provider_id
         |    AND capacity.namespace_kind IS NOT DISTINCT FROM requested.namespace_kind
         |    AND capacity.namespace_value IS NOT DISTINCT FROM requested.namespace_value
         |    AND capacity.retained_identities <= capacity.capacity_limit - requested.increment
         |  RETURNING capacity.capacity_scope
         |)
         |SELECT (SELECT count(*) FROM requested)::integer,
         |       (SELECT count(*) FROM locked)::integer,
         |       (SELECT count(*) FROM updated)::integer""".stripMargin
    val (requestedCount, lockedCount, updatedCount) = query(
      connection,
      lockAndUpdateSql
    ) { statement =>
      capacityScopes.zipWithIndex.foreach {
        case ((scope, providerId, kind, value, count), index) =>
          val first = index * 5 + 1
          statement.setString(first, scope)
          setOptionalString(statement, first + 1, providerId)
          setOptionalString(statement, first + 2, kind)
          setOptionalString(statement, first + 3, value)
          statement.setLong(first + 4, count)
      }
    } { result =>
      (result.getInt(1), result.getInt(2), result.getInt(3))
    }.headOption.getOrElse(
      throw new IllegalStateException(
        "realtime vehicle identity capacity result is unavailable"
      )
    )
    if lockedCount != requestedCount then
      throw new IllegalStateException(
        "realtime vehicle identity capacity row is unavailable"
      )
    if updatedCount != requestedCount then
      throw new RealtimePersistenceRejected(VehicleIdentityCapacityExceeded)

  private def putTripInstance(
      connection: Connection,
      key: TripInstanceKey,
      reference: TripReference
  ): Long =
    val versionId = key.trip.scheduleVersionId
    val provider = versionId.datasetId.providerId.value
    val dataset = versionId.datasetId.value
    val version = versionId.value
    val tripId = key.trip.tripId.value
    val serviceDate = key.serviceDate.value
    val occurrence = key.occurrence match
      case TripOccurrence.Scheduled       => ("scheduled", None)
      case TripOccurrence.Frequency(time) => ("frequency", Some(time.seconds))
    val startCondition = occurrence._2 match
      case None =>
        "NOT EXISTS (SELECT 1 FROM toolycity.schedule_frequency_window_readable AS frequency WHERE frequency.provider_id = trip.provider_id AND frequency.dataset_id = trip.dataset_id AND frequency.version_id = trip.version_id AND frequency.trip_id = trip.trip_id)"
      case Some(_) =>
        val semanticCondition = reference.source.relationship match
          case SourceTripRelationship.Scheduled =>
            "AND frequency.semantics = 'exact_headway_schedule'"
          case SourceTripRelationship.Unscheduled =>
            "AND frequency.semantics = 'headway_based'"
          case SourceTripRelationship.Canceled |
              SourceTripRelationship.Deleted =>
            "AND frequency.semantics IN ('exact_headway_schedule', 'headway_based')"
          case _ => "AND false"
        s"""EXISTS (
           |SELECT 1 FROM toolycity.schedule_frequency_window_readable AS frequency
           |WHERE frequency.provider_id = trip.provider_id
           |  AND frequency.dataset_id = trip.dataset_id
           |  AND frequency.version_id = trip.version_id
           |  AND frequency.trip_id = trip.trip_id
           |  AND frequency.start_seconds <= ? AND ? < frequency.end_seconds
           |  AND frequency.headway_seconds > 0
           |  $semanticCondition
           |  AND (frequency.semantics <> 'exact_headway_schedule'
           |    OR mod(? - frequency.start_seconds, frequency.headway_seconds) = 0)
           |)""".stripMargin
    val sql =
      s"""INSERT INTO toolycity.realtime_trip_instances
         |  (provider_id, dataset_id, version_id, trip_id, service_id, service_date,
         |   occurrence_kind, occurrence_start_seconds)
         |SELECT trip.provider_id, trip.dataset_id, trip.version_id, trip.trip_id,
         |  trip.service_id, ?, ?, ?
         |FROM toolycity.schedule_trip_readable AS trip
         |JOIN toolycity.schedule_version_readable AS version
         |  ON version.provider_id = trip.provider_id AND version.dataset_id = trip.dataset_id
         | AND version.version_id = trip.version_id
         |WHERE trip.provider_id = ? AND trip.dataset_id = ? AND trip.version_id = ? AND trip.trip_id = ?
         |  AND (version.effective_start IS NULL OR version.effective_start <= ?)
         |  AND (version.effective_end IS NULL OR version.effective_end >= ?)
         |  AND EXISTS (
         |    SELECT 1 FROM toolycity.schedule_service_calendar_readable AS calendar
         |    WHERE calendar.provider_id = trip.provider_id AND calendar.dataset_id = trip.dataset_id
         |      AND calendar.version_id = trip.version_id AND calendar.service_id = trip.service_id
         |      AND (EXISTS (
         |        SELECT 1 FROM toolycity.schedule_calendar_weekly_readable AS weekly
         |        WHERE weekly.provider_id = calendar.provider_id AND weekly.dataset_id = calendar.dataset_id
         |          AND weekly.version_id = calendar.version_id AND weekly.service_id = calendar.service_id
         |          AND ? BETWEEN weekly.start_date AND weekly.end_date
         |          AND CASE EXTRACT(ISODOW FROM ?::date)::integer
         |            WHEN 1 THEN weekly.monday WHEN 2 THEN weekly.tuesday
         |            WHEN 3 THEN weekly.wednesday WHEN 4 THEN weekly.thursday
         |            WHEN 5 THEN weekly.friday WHEN 6 THEN weekly.saturday
         |            ELSE weekly.sunday END
         |      ) OR EXISTS (
         |        SELECT 1 FROM toolycity.schedule_calendar_exception_readable AS added
         |        WHERE added.provider_id = calendar.provider_id AND added.dataset_id = calendar.dataset_id
         |          AND added.version_id = calendar.version_id AND added.service_id = calendar.service_id
         |          AND added.service_date = ? AND added.exception_kind = 'added'
         |      ))
         |      AND NOT EXISTS (
         |        SELECT 1 FROM toolycity.schedule_calendar_exception_readable AS removed
         |        WHERE removed.provider_id = calendar.provider_id AND removed.dataset_id = calendar.dataset_id
         |          AND removed.version_id = calendar.version_id AND removed.service_id = calendar.service_id
         |          AND removed.service_date = ? AND removed.exception_kind = 'removed'
         |      )
         |  )
         |  AND ($startCondition)
         |ON CONFLICT ON CONSTRAINT realtime_trip_instances_occurrence_unique
         |DO UPDATE SET service_id = EXCLUDED.service_id
         |RETURNING trip_instance_id""".stripMargin
    val existing = query(connection, sql) { statement =>
      var index = 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setString(index, occurrence._1)
      index += 1
      setOptionalLong(statement, index, occurrence._2)
      index += 1
      statement.setString(index, provider)
      index += 1
      statement.setString(index, dataset)
      index += 1
      statement.setString(index, version)
      index += 1
      statement.setString(index, tripId)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      statement.setObject(index, serviceDate)
      index += 1
      occurrence._2.foreach { seconds =>
        statement.setLong(index, seconds)
        index += 1
        statement.setLong(index, seconds)
        index += 1
        statement.setLong(index, seconds)
      }
    }(_.getLong(1)).headOption
    existing.getOrElse(
      throw new RealtimePersistenceRejected(TripEvidenceUnavailable)
    )

  private def insertObservation(
      connection: Connection,
      snapshot: FeedSnapshot[VehicleObservation],
      scopeId: Long,
      record: AdmittedFeedRecord[VehicleObservation],
      tripInstanceId: Option[Long]
  ): java.util.UUID =
    val scope = snapshot.scope
    val value = record.value
    val metadata = value.metadata
    val source = metadata.source
    val identityNamespace = namespace(scope.identityNamespace)
    val snapshotRecords = snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[
            VehicleObservation
          ] @unchecked =>
        records
      case _ =>
        throw new RealtimePersistenceRejected(UnsupportedSnapshotMutation)
    val diagnostic = snapshotRecords.diagnostics
    val diagnosticCategories =
      diagnostic.map(_.categories.toVector.map(diagnosticCode).sorted)
    val entityId = record.entityKey.map(_.entityId.value)
    val identityEvidence = metadata.identity match
      case ObservationIdentityEvidence.AuthoritativeSourceId(id) =>
        ("authoritative_source_id", Some(id.value))
      case ObservationIdentityEvidence.NoStableId => ("no_stable_id", None)
      case ObservationIdentityEvidence.Unknown    => ("unknown", None)
    val freshness = freshnessRelation(metadata.observedAt, metadata.receivedAt)
    val payload = payloadFields(value)
    val trip = value.tripReference.map(tripFields)
    val stop = stopFields(value)
    val columns =
      """received_at, provider_id, dataset_id, feed_id, feed_scope_id,
        |scope_namespace_kind, scope_namespace_value, capability, scope_region_id,
        |scope_network_id, scope_mode, scope_mode_source_code, admission_purpose,
        |snapshot_mode, snapshot_completeness, rejected_record_count, omitted_record_count,
        |diagnostic_categories, snapshot_published_at, snapshot_received_at,
        |source_schedule_version_hint, feed_entity_id, source_observation_id,
        |source_identity_evidence, observed_at, unresolved_observed_local,
        |unresolved_observed_zone, published_at, freshness_relation,
        |freshness_delta_microseconds, payload_kind, position, position_evidence,
        |vehicle_namespace_kind, vehicle_namespace_value, vehicle_id, vehicle_label,
        |vehicle_fleet_number, speed_metres_per_second, bearing_degrees,
        |trip_namespace_kind, trip_namespace_value, source_trip_id, source_route_id,
        |source_route_label, source_service_date, source_start_seconds,
        |source_direction_id, source_block_or_brigade, source_trip_relationship,
        |source_trip_relationship_code, source_new_occurrence_trip_id,
        |source_new_occurrence_service_date, source_new_occurrence_start_seconds,
        |trip_resolution, trip_resolution_reason, trip_candidates_at_least,
        |trip_instance_id, stop_namespace_kind, stop_namespace_value, stop_id,
        |stop_sequence, occupancy_status, occupancy_source_code, stop_status,
        |stop_status_source_code""".stripMargin.replace("\n", " ")
    val valueExpressions = Vector
      .fill(66)("?")
      .updated(31, "ST_SetSRID(ST_MakePoint(?, ?), 4326)")
      .mkString(", ")
    val sql =
      s"INSERT INTO toolycity.realtime_vehicle_observations ($columns) VALUES ($valueExpressions) RETURNING observation_id"
    try
      query(connection, sql) { statement =>
        val bind = new SqlBinder(statement)
        bind.instant(metadata.receivedAt)
        bind.string(source.providerId.value)
        bind.string(source.datasetId.value)
        bind.string(source.feedId.value)
        bind.long(scopeId)
        bind.string(identityNamespace._1)
        bind.string(identityNamespace._2)
        bind.string(capabilityCode(scope.capability))
        bind.optionalString(scope.region.map(_.value))
        bind.optionalString(scope.network.map(_.value))
        val mode = scope.mode.map(modeCode)
        bind.optionalString(mode.map(_._1))
        bind.optionalString(mode.flatMap(_._2))
        bind.string("production")
        bind.string(snapshotRecords.mode match
          case SnapshotUpdateMode.Full  => "full"
          case SnapshotUpdateMode.Delta => "delta")
        bind.string(snapshotRecords.completeness match
          case SnapshotCompleteness.Complete => "complete"
          case SnapshotCompleteness.Partial  => "partial")
        bind.optionalLong(diagnostic.flatMap(_.rejectedRecordCount))
        bind.optionalLong(diagnostic.flatMap(_.omittedRecordCount))
        bind.textArray(diagnosticCategories)
        bind.optionalInstant(snapshot.publishedAt)
        bind.instant(snapshot.receivedAt)
        bind.optionalString(snapshot.sourceScheduleVersionHint.map(_.value))
        bind.optionalString(entityId)
        bind.optionalString(identityEvidence._2)
        bind.string(identityEvidence._1)
        bind.optionalInstant(metadata.observedAt)
        bind.optionalLocalDateTime(
          metadata.unresolvedObservedAt.map(_.localDateTime)
        )
        bind.optionalString(metadata.unresolvedObservedAt.map(_.zone.getId))
        bind.optionalInstant(metadata.publishedAt)
        bind.string(freshness._1)
        bind.optionalLong(freshness._2)
        bind.string(payload.kind)
        bind.optionalDouble(payload.position.map(_.longitude.value))
        bind.optionalDouble(payload.position.map(_.latitude.value))
        bind.optionalString(payload.positionEvidence)
        bind.optionalString(payload.vehicleNamespace.map(_._1))
        bind.optionalString(payload.vehicleNamespace.map(_._2))
        bind.optionalString(payload.vehicleId)
        bind.optionalString(payload.label)
        bind.optionalString(payload.fleetNumber)
        bind.optionalDouble(payload.speed)
        bind.optionalDouble(payload.bearing)
        bind.optionalString(trip.flatMap(_.namespace.map(_._1)))
        bind.optionalString(trip.flatMap(_.namespace.map(_._2)))
        bind.optionalString(trip.flatMap(_.tripId))
        bind.optionalString(trip.flatMap(_.routeId))
        bind.optionalString(trip.flatMap(_.routeLabel))
        bind.optionalDate(trip.flatMap(_.serviceDate))
        bind.optionalLong(trip.flatMap(_.startTime))
        bind.optionalString(trip.flatMap(_.directionId))
        bind.optionalString(trip.flatMap(_.blockOrBrigade))
        bind.optionalString(trip.flatMap(_.relationship.map(_._1)))
        bind.optionalString(trip.flatMap(_.relationship.flatMap(_._2)))
        bind.optionalString(trip.flatMap(_.newTripId))
        bind.optionalDate(trip.flatMap(_.newServiceDate))
        bind.optionalLong(trip.flatMap(_.newStartTime))
        bind.optionalString(trip.flatMap(_.resolution))
        bind.optionalString(trip.flatMap(_.reason))
        bind.optionalInt(trip.flatMap(_.candidates))
        bind.optionalLong(tripInstanceId)
        bind.optionalString(stop.flatMap(_.namespace.map(_._1)))
        bind.optionalString(stop.flatMap(_.namespace.map(_._2)))
        bind.optionalString(stop.flatMap(_.id))
        bind.optionalLong(stop.flatMap(_.sequence))
        bind.optionalString(stop.flatMap(_.occupancy.map(_._1)))
        bind.optionalString(stop.flatMap(_.occupancy.flatMap(_._2)))
        bind.optionalString(stop.flatMap(_.status.map(_._1)))
        bind.optionalString(stop.flatMap(_.status.flatMap(_._2)))
      }(result => result.getObject(1, classOf[java.util.UUID])).head
    catch
      case error: SQLException
          if error.getSQLState == "23514" &&
            Option(error.getMessage).exists(
              _.startsWith("no partition of relation")
            ) =>
        throw new SQLException(
          "realtime observation partition changed during write",
          "40001",
          error
        )

  private def putLatestPosition(
      connection: Connection,
      vehicle: VehicleId,
      observation: PositionedVehicleObservation,
      observationId: java.util.UUID,
      tripInstanceId: Option[Long],
      observedAt: Instant
  ): Boolean =
    val (kind, value) = namespace(vehicle.namespace)
    val sql =
      """INSERT INTO toolycity.realtime_latest_vehicle_state
        |  (provider_id, namespace_kind, namespace_value, vehicle_id, position,
        |   position_observed_at, position_evidence, position_received_at,
        |   position_observation_id, position_dataset_id, projection_revision)
        |VALUES (?, ?, ?, ?, ST_SetSRID(ST_MakePoint(?, ?), 4326), ?, ?, ?, ?, ?, 1)
        |ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
        |DO UPDATE SET position = EXCLUDED.position,
        |  position_observed_at = EXCLUDED.position_observed_at,
        |  position_evidence = EXCLUDED.position_evidence,
        |  position_received_at = EXCLUDED.position_received_at,
        |  position_observation_id = EXCLUDED.position_observation_id,
        |  position_dataset_id = EXCLUDED.position_dataset_id,
        |  projection_revision = toolycity.realtime_latest_vehicle_state.projection_revision + 1
        |WHERE EXCLUDED.position_observed_at > toolycity.realtime_latest_vehicle_state.position_observed_at
        |RETURNING true""".stripMargin
    query(connection, sql) { statement =>
      statement.setString(1, vehicle.namespace.providerId.value)
      statement.setString(2, kind)
      statement.setString(3, value)
      statement.setString(4, vehicle.value)
      statement.setDouble(5, observation.position.longitude.value)
      statement.setDouble(6, observation.position.latitude.value)
      statement.setObject(7, observedAt.atOffset(ZoneOffset.UTC))
      statement.setString(8, positionEvidenceCode(observation.positionEvidence))
      statement.setObject(
        9,
        observation.metadata.receivedAt.atOffset(ZoneOffset.UTC)
      )
      statement.setObject(10, observationId)
      statement.setString(11, observation.metadata.source.datasetId.value)
    }(_.getBoolean(1)).nonEmpty

  private def putLatestStatus(
      connection: Connection,
      vehicle: VehicleId,
      observation: VehicleObservation,
      observationId: java.util.UUID,
      tripInstanceId: Option[Long],
      observedAt: Instant
  ): Boolean =
    val (kind, value) = namespace(vehicle.namespace)
    val status = stopFields(observation).get
    val sql =
      """UPDATE toolycity.realtime_latest_vehicle_state
        |SET status_observed_at = ?, status_received_at = ?, status_observation_id = ?,
        |  status_trip_instance_id = CASE WHEN ? THEN ? ELSE status_trip_instance_id END,
        |  status_stop_namespace_kind = COALESCE(?, status_stop_namespace_kind),
        |  status_stop_namespace_value = COALESCE(?, status_stop_namespace_value),
        |  status_stop_id = COALESCE(?, status_stop_id),
        |  status_stop_sequence = COALESCE(?, status_stop_sequence),
        |  status_occupancy = CASE WHEN ? THEN ? ELSE status_occupancy END,
        |  status_occupancy_source_code = CASE WHEN ? THEN ? ELSE status_occupancy_source_code END,
        |  status_vehicle_stop_status = CASE WHEN ? THEN ? ELSE status_vehicle_stop_status END,
        |  status_vehicle_stop_status_source_code = CASE WHEN ? THEN ? ELSE status_vehicle_stop_status_source_code END,
        |  projection_revision = projection_revision + 1
        |WHERE provider_id = ? AND namespace_kind = ? AND namespace_value = ? AND vehicle_id = ?
        |  AND (status_observed_at IS NULL OR status_observed_at < ?)
        |RETURNING true""".stripMargin
    query(connection, sql) { statement =>
      val bind = new SqlBinder(statement)
      bind.instant(observedAt)
      bind.instant(observation.metadata.receivedAt)
      statement.setObject(bind.next(), observationId)
      statement.setBoolean(bind.next(), observation.tripReference.nonEmpty)
      bind.optionalLong(tripInstanceId)
      bind.optionalString(status.namespace.map(_._1))
      bind.optionalString(status.namespace.map(_._2))
      bind.optionalString(status.id)
      bind.optionalLong(status.sequence)
      statement.setBoolean(bind.next(), status.occupancy.nonEmpty)
      bind.optionalString(status.occupancy.map(_._1))
      statement.setBoolean(bind.next(), status.occupancy.nonEmpty)
      bind.optionalString(status.occupancy.flatMap(_._2))
      statement.setBoolean(bind.next(), status.status.nonEmpty)
      bind.optionalString(status.status.map(_._1))
      statement.setBoolean(bind.next(), status.status.nonEmpty)
      bind.optionalString(status.status.flatMap(_._2))
      bind.string(vehicle.namespace.providerId.value)
      bind.string(kind)
      bind.string(value)
      bind.string(vehicle.value)
      bind.instant(observedAt)
    }(_.getBoolean(1)).nonEmpty

  private def persistProjectionIntent(
      connection: Connection,
      vehicle: VehicleId
  ): Unit =
    val (kind, value) = namespace(vehicle.namespace)
    val written = query(
      connection,
      """INSERT INTO toolycity.realtime_projection_intent
        |  (provider_id, namespace_kind, namespace_value, vehicle_id,
        |   projection_revision)
        |SELECT state.provider_id, state.namespace_kind, state.namespace_value,
        |       state.vehicle_id, state.projection_revision
        |FROM toolycity.realtime_latest_vehicle_state AS state
        |WHERE state.provider_id = ? AND state.namespace_kind = ?
        |  AND state.namespace_value = ? AND state.vehicle_id = ?
        |ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
        |DO UPDATE SET projection_revision = EXCLUDED.projection_revision
        |WHERE toolycity.realtime_projection_intent.projection_revision <
        |      EXCLUDED.projection_revision
        |RETURNING true""".stripMargin
    ) { statement =>
      statement.setString(1, vehicle.namespace.providerId.value)
      statement.setString(2, kind)
      statement.setString(3, value)
      statement.setString(4, vehicle.value)
    }(_.getBoolean(1)).nonEmpty
    if !written then
      throw new IllegalStateException(
        "realtime projection intent was not stored"
      )

  private def payloadFields(value: VehicleObservation): PayloadFields =
    value match
      case positioned: PositionedVehicleObservation =>
        val vehicleNamespace =
          positioned.vehicleId.map(id => namespace(id.namespace))
        PayloadFields(
          "positioned",
          Some(positioned.position),
          Some(positionEvidenceCode(positioned.positionEvidence)),
          vehicleNamespace,
          positioned.vehicleId.map(_.value),
          positioned.label.map(_.value),
          positioned.fleetNumber.map(_.value),
          positioned.speed.map(_.metresPerSecond),
          positioned.bearing.map(_.degrees)
        )
      case positionless: PositionlessVehicleUpdate =>
        val vehicleNamespace =
          positionless.vehicleId.map(id => namespace(id.namespace))
        PayloadFields(
          "positionless",
          None,
          None,
          vehicleNamespace,
          positionless.vehicleId.map(_.value),
          None,
          None,
          None,
          None
        )

  private def tripFields(reference: TripReference): TripFields =
    val source = reference.source
    val (status, reason, candidates) = reference.status match
      case TripReferenceStatus.Resolved(_)     => (Some("resolved"), None, None)
      case TripReferenceStatus.Unresolved(why) =>
        (Some("unresolved"), Some(tripReasonCode(why)), None)
      case TripReferenceStatus.Ambiguous(why, count) =>
        (Some("ambiguous"), Some(tripReasonCode(why)), Some(count))
    TripFields(
      Some(namespace(source.namespace)),
      source.tripId.map(_.value),
      source.routeId.map(_.value),
      source.routeLabel.map(_.value),
      source.serviceDate.map(_.value),
      source.startTime.map(_.seconds),
      source.directionId.map(_.value),
      source.blockOrBrigade.map(_.value),
      Some(relationshipCode(source.relationship)),
      source.newOccurrenceTripId.map(_.value),
      source.newOccurrenceServiceDate.map(_.value),
      source.newOccurrenceStartTime.map(_.seconds),
      status,
      reason,
      candidates
    )

  private def stopFields(value: VehicleObservation): Option[StopFields] =
    val (stopId, sequence, occupancy, status) = value match
      case positioned: PositionedVehicleObservation =>
        (
          positioned.stopId,
          positioned.stopSequence,
          positioned.occupancy,
          positioned.stopStatus
        )
      case positionless: PositionlessVehicleUpdate =>
        (
          positionless.stopId,
          positionless.stopSequence,
          positionless.occupancy,
          positionless.stopStatus
        )
    val hasStatus =
      stopId.nonEmpty || sequence.nonEmpty || occupancy.nonEmpty || status.nonEmpty || value.tripReference.nonEmpty
    Option.when(hasStatus) {
      StopFields(
        stopId.map(id => namespace(id.namespace)),
        stopId.map(_.value),
        sequence.map(_.value),
        occupancy.map(occupancyCode),
        status.map(stopStatusCode)
      )
    }

  private def hasStatus(value: VehicleObservation): Boolean = stopFields(
    value
  ).nonEmpty

  private def freshnessRelation(
      observedAt: Option[Instant],
      receivedAt: Instant
  ): (String, Option[Long]) =
    observedAt match
      case None        => ("unknown_time", None)
      case Some(value) =>
        val duration = java.time.Duration.between(value, receivedAt)
        val micros =
          BigInt(duration.getSeconds) * 1000000 + duration.getNano / 1000
        if micros < BigInt(Long.MinValue) || micros > BigInt(Long.MaxValue) then
          throw new RealtimePersistenceRejected(TimestampPrecision)
        else if micros >= 0 then ("at_or_before_receipt", Some(micros.toLong))
        else ("after_receipt", Some((-micros).toLong))

  private def requireTimestampPrecision(value: Option[Instant]): Unit =
    if value.exists(_.getNano % 1000 != 0) then
      throw new RealtimePersistenceRejected(TimestampPrecision)

  private def requireLocalTimestampPrecision(
      value: Option[UnresolvedLocalTimestamp]
  ): Unit =
    if value.exists(_.localDateTime.getNano % 1000 != 0) then
      throw new RealtimePersistenceRejected(TimestampPrecision)

  private def decodeLatestPosition(result: ResultSet): LatestVehiclePosition =
    val provider = valid(ProviderId.from(result.getString(10)))
    val namespaceValue = result.getString(2)
    val sourceNamespace: SourceNamespace = result.getString(1) match
      case "dataset" => valid(DatasetId.from(provider, namespaceValue))
      case "identity_authority" =>
        valid(IdentityAuthorityId.from(provider, namespaceValue))
      case _ => throw new RealtimePersistenceRejected(InvalidStoredData)
    val vehicleId = valid(VehicleId.from(sourceNamespace, result.getString(3)))
    val position = valid(
      GeoPosition
        .from(result.getDouble(4), result.getDouble(5))
        .toEither
        .left
        .map(_.head)
    )
    val evidence = result.getString(8) match
      case "observed"  => PositionEvidence.Observed
      case "scheduled" => PositionEvidence.Scheduled
      case "estimated" => PositionEvidence.Estimated
      case _ => throw new RealtimePersistenceRejected(InvalidStoredData)
    val datasetId = valid(DatasetId.from(provider, result.getString(11)))
    val feedId = valid(FeedId.from(provider, result.getString(12)))
    val regionId =
      Option(result.getString(13)).map(value => valid(RegionId.from(value)))
    val networkId =
      Option(result.getString(14)).map(value => valid(NetworkId.from(value)))
    LatestVehiclePosition(
      vehicleId,
      position,
      result.getObject(6, classOf[java.time.OffsetDateTime]).toInstant,
      result.getObject(7, classOf[java.time.OffsetDateTime]).toInstant,
      Option(result.getObject(9, classOf[java.time.OffsetDateTime]))
        .map(_.toInstant),
      evidence,
      datasetId,
      feedId,
      regionId,
      networkId
    )

  private def namespace(value: SourceNamespace): (String, String) = value match
    case dataset: DatasetId             => ("dataset", dataset.value)
    case authority: IdentityAuthorityId =>
      ("identity_authority", authority.value)

  private def capabilityCode(value: TransitCapability): String = value match
    case TransitCapability.StaticSchedule   => "static_schedule"
    case TransitCapability.VehiclePositions => "vehicle_positions"
    case TransitCapability.TripUpdates      => "trip_updates"
    case TransitCapability.ServiceAlerts    => "service_alerts"
    case TransitCapability.RouteGeometry    => "route_geometry"
    case TransitCapability.StopDepartures   => "stop_departures"
    case TransitCapability.VehicleOccupancy => "vehicle_occupancy"

  private def eventFamilyCode(value: TransitCapability): String = value match
    case TransitCapability.VehiclePositions => "VehicleObserved"
    case TransitCapability.TripUpdates      => "TripUpdated"
    case TransitCapability.ServiceAlerts    => "ServiceAlertUpdated"
    case _ => throw new RealtimePersistenceRejected(UnsupportedCapability)

  private def eventRetentionSeconds(value: TransitCapability): Long =
    value match
      case TransitCapability.VehiclePositions =>
        RealtimeReceiptLimits.vehicleRetentionSeconds
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        RealtimeReceiptLimits.snapshotRetentionSeconds
      case _ => throw new RealtimePersistenceRejected(UnsupportedCapability)

  private def typedScopeIsAmbiguous(
      result: ResultSet,
      firstColumn: Int,
      scope: FeedSnapshotScope
  ): Boolean =
    val storedMode = Option(result.getString(firstColumn + 2))
    val storedModeSourceCode = Option(result.getString(firstColumn + 3))
    val requestedMode = scope.mode.map(modeCode(_)._1)
    val requestedModeSourceCode = scope.mode.flatMap(modeCode(_)._2)
    result.getBoolean(firstColumn + 4) ||
    Option(result.getString(firstColumn)) != scope.region.map(_.value) ||
    Option(result.getString(firstColumn + 1)) != scope.network.map(_.value) ||
    storedMode != requestedMode ||
    storedModeSourceCode != requestedModeSourceCode

  private def modeCode(value: TransportMode): (String, Option[String]) =
    value match
      case TransportMode.Tram        => ("tram", None)
      case TransportMode.Metro       => ("metro", None)
      case TransportMode.Rail        => ("rail", None)
      case TransportMode.Bus         => ("bus", None)
      case TransportMode.Ferry       => ("ferry", None)
      case TransportMode.CableCar    => ("cable_car", None)
      case TransportMode.Gondola     => ("gondola", None)
      case TransportMode.Funicular   => ("funicular", None)
      case TransportMode.Trolleybus  => ("trolleybus", None)
      case TransportMode.Other(code) => ("other", Some(code))
      case TransportMode.Unknown     => ("unknown", None)

  private def relationshipCode(
      value: SourceTripRelationship
  ): (String, Option[String]) = value match
    case SourceTripRelationship.Scheduled     => ("scheduled", None)
    case SourceTripRelationship.Unscheduled   => ("unscheduled", None)
    case SourceTripRelationship.New           => ("new", None)
    case SourceTripRelationship.Added         => ("added", None)
    case SourceTripRelationship.Replacement   => ("replacement", None)
    case SourceTripRelationship.Duplicated    => ("duplicated", None)
    case SourceTripRelationship.Canceled      => ("canceled", None)
    case SourceTripRelationship.Deleted       => ("deleted", None)
    case SourceTripRelationship.Unknown(code) => ("unknown", code)

  private def positionEvidenceCode(value: PositionEvidence): String =
    value match
      case PositionEvidence.Observed  => "observed"
      case PositionEvidence.Scheduled => "scheduled"
      case PositionEvidence.Estimated => "estimated"

  private def occupancyCode(value: OccupancyStatus): (String, Option[String]) =
    value match
      case OccupancyStatus.Empty              => ("empty", None)
      case OccupancyStatus.ManySeatsAvailable => ("many_seats_available", None)
      case OccupancyStatus.FewSeatsAvailable  => ("few_seats_available", None)
      case OccupancyStatus.StandingRoomOnly   => ("standing_room_only", None)
      case OccupancyStatus.CrushedStandingRoomOnly =>
        ("crushed_standing_room_only", None)
      case OccupancyStatus.Full                   => ("full", None)
      case OccupancyStatus.NotAcceptingPassengers =>
        ("not_accepting_passengers", None)
      case OccupancyStatus.Unknown(code) => ("unknown", code)

  private def stopStatusCode(
      value: VehicleStopStatus
  ): (String, Option[String]) = value match
    case VehicleStopStatus.Incoming      => ("incoming", None)
    case VehicleStopStatus.At            => ("at", None)
    case VehicleStopStatus.InTransitTo   => ("in_transit_to", None)
    case VehicleStopStatus.Unknown(code) => ("unknown", Some(code))

  private def tripReasonCode(value: TripResolutionReason): String = value match
    case TripResolutionReason.MissingServiceDate      => "missing_service_date"
    case TripResolutionReason.MissingScheduleEvidence =>
      "missing_schedule_evidence"
    case TripResolutionReason.InsufficientIdentity  => "insufficient_identity"
    case TripResolutionReason.MultipleMatchingTrips => "multiple_matching_trips"
    case TripResolutionReason.MultipleMatchingVersions =>
      "multiple_matching_versions"
    case TripResolutionReason.ConflictingHints => "conflicting_hints"
    case TripResolutionReason.RelationshipRequiresResolution =>
      "relationship_requires_resolution"

  private def diagnosticCode(value: SnapshotDiagnosticCategory): String =
    value match
      case SnapshotDiagnosticCategory.IncompleteCoverage =>
        "incomplete_coverage"
      case SnapshotDiagnosticCategory.MalformedRecords => "malformed_records"
      case SnapshotDiagnosticCategory.UnauthorizedReferences =>
        "unauthorized_references"
      case SnapshotDiagnosticCategory.UnsupportedSourceValues =>
        "unsupported_source_values"

  private def setBounds(
      statement: PreparedStatement,
      start: Int,
      bounds: BoundingBox
  ): Unit =
    statement.setDouble(start, bounds.west.value)
    statement.setDouble(start + 1, bounds.south.value)
    statement.setDouble(start + 2, bounds.east.value)
    statement.setDouble(start + 3, bounds.north.value)

  private def execute(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Unit =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
      ()
    }

  private def measuredDatabaseStage[A](stage: String)(operation: => A): A =
    val started = System.nanoTime()
    try operation
    finally transactions.recordStage(stage, System.nanoTime() - started)

  private def storageLane(identity: RealtimeEventIdentity): String =
    s"${identity.position.topic}:${identity.position.partition}"

  private def executeUpdate(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
    }

  private def query[A](connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  )(read: ResultSet => A): Vector[A] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      val values = Vector.newBuilder[A]
      while result.next() do values += read(result)
      values.result()
    }.get

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit =
    value match
      case Some(text) => statement.setString(index, text)
      case None       => statement.setNull(index, Types.VARCHAR)

  private def setOptionalLong(
      statement: PreparedStatement,
      index: Int,
      value: Option[Long]
  ): Unit =
    value match
      case Some(number) => statement.setLong(index, number)
      case None         => statement.setNull(index, Types.BIGINT)

  private def setOptionalTimestamp(
      statement: PreparedStatement,
      index: Int,
      value: Option[Instant]
  ): Unit =
    value match
      case Some(instant) =>
        statement.setTimestamp(index, Timestamp.from(instant))
      case None => statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE)

  private def valid[A](value: Either[DomainError, A]): A =
    value.fold(
      _ => throw new RealtimePersistenceRejected(InvalidStoredData),
      identity
    )

  private final class SqlBinder(statement: PreparedStatement):
    private var index = 1
    def next(): Int =
      val current = index
      index += 1
      current
    def string(value: String): Unit = statement.setString(next(), value)
    def optionalString(value: Option[String]): Unit = value match
      case Some(text) => string(text)
      case None       => statement.setNull(next(), Types.VARCHAR)
    def instant(value: Instant): Unit =
      statement.setObject(next(), value.atOffset(ZoneOffset.UTC))
    def optionalInstant(value: Option[Instant]): Unit = value match
      case Some(instantValue) => instant(instantValue)
      case None => statement.setNull(next(), Types.TIMESTAMP_WITH_TIMEZONE)
    def optionalLocalDateTime(value: Option[LocalDateTime]): Unit = value match
      case Some(local) => statement.setObject(next(), local)
      case None        => statement.setNull(next(), Types.TIMESTAMP)
    def date(value: LocalDate): Unit = statement.setObject(next(), value)
    def optionalDate(value: Option[LocalDate]): Unit = value match
      case Some(dateValue) => date(dateValue)
      case None            => statement.setNull(next(), Types.DATE)
    def long(value: Long): Unit = statement.setLong(next(), value)
    def optionalLong(value: Option[Long]): Unit = value match
      case Some(number) => long(number)
      case None         => statement.setNull(next(), Types.BIGINT)
    def optionalInt(value: Option[Int]): Unit = value match
      case Some(number) => statement.setInt(next(), number)
      case None         => statement.setNull(next(), Types.INTEGER)
    def optionalDouble(value: Option[Double]): Unit = value match
      case Some(number) => statement.setDouble(next(), number)
      case None         => statement.setNull(next(), Types.DOUBLE)
    def textArray(value: Option[Vector[String]]): Unit = value match
      case Some(items) =>
        statement.setArray(
          next(),
          statement.getConnection.createArrayOf("text", items.toArray)
        )
      case None => statement.setNull(next(), Types.ARRAY)

  private final case class PayloadFields(
      kind: String,
      position: Option[GeoPosition],
      positionEvidence: Option[String],
      vehicleNamespace: Option[(String, String)],
      vehicleId: Option[String],
      label: Option[String],
      fleetNumber: Option[String],
      speed: Option[Double],
      bearing: Option[Double]
  )

  private final case class TripFields(
      namespace: Option[(String, String)],
      tripId: Option[String],
      routeId: Option[String],
      routeLabel: Option[String],
      serviceDate: Option[LocalDate],
      startTime: Option[Long],
      directionId: Option[String],
      blockOrBrigade: Option[String],
      relationship: Option[(String, Option[String])],
      newTripId: Option[String],
      newServiceDate: Option[LocalDate],
      newStartTime: Option[Long],
      resolution: Option[String],
      reason: Option[String],
      candidates: Option[Int]
  )

  private final case class StopFields(
      namespace: Option[(String, String)],
      id: Option[String],
      sequence: Option[Long],
      occupancy: Option[(String, Option[String])],
      status: Option[(String, Option[String])]
  )

object RealtimeRepository:
  val PublicReadMaxLatestPositions: Int = 5000
  val VehicleEventBatchLimit: Int = 16

  def apply(
      transactions: JdbcTransactionRunner,
      admission: RealtimeStorageAdmission,
      schedules: ScheduleRepository
  ): RealtimeRepository =
    new RealtimeRepository(transactions, admission, schedules)
