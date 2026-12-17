package toolycity.persistence

import cats.effect.IO
import cats.syntax.all.*
import java.sql.{Connection, PreparedStatement, ResultSet, Types}
import java.time.{Instant, LocalDate, LocalDateTime, ZoneOffset}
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
    anonymousObservations: Int
)

final case class LatestVehiclePosition(
    vehicleId: VehicleId,
    position: GeoPosition,
    observedAt: Instant,
    evidence: PositionEvidence
)

private final case class IdentityRequirement(
    namespace: SourceNamespace,
    role: SourceReferenceRole
)

final class RealtimeRepository private (
    transactions: JdbcTransactionRunner,
    admission: RealtimeStorageAdmission
):
  import RealtimePersistenceRejectionKind.*

  private val MaxSnapshotRecords = 1000
  private val MaxLatestPositions = 500

  def writeSnapshot(
      snapshot: FeedSnapshot[VehicleObservation]
  ): IO[RealtimeWriteResult] =
    validateSnapshot(snapshot) match
      case Left(kind)  => IO.raiseError(new RealtimePersistenceRejected(kind))
      case Right(None) => IO.pure(RealtimeWriteResult(0, 0, 0, 0, 0, 0))
      case Right(Some((updateMode, records))) =>
        val reservationId = java.util.UUID.randomUUID()
        val estimatedBytes =
          Math.addExact(8192L, Math.multiplyExact(records.size.toLong, 4096L))
        admission
          .reserve(
            reservationId,
            records.size.toLong,
            estimatedBytes
          )
          .use { reservation =>
            reservation.beforeWrite *> transactions
              .transaction { connection =>
                StorageReservationGate.consume(
                  connection,
                  reservation.reservationId,
                  "realtime_history",
                  reservation.ownerId,
                  reservation.fenceEpoch,
                  records.size.toLong,
                  estimatedBytes,
                  "realtime"
                )
                val requirements =
                  requiredIdentityRoles(records).toVector.sortBy {
                    requirement =>
                      val (kind, value) = namespace(requirement.namespace)
                      (
                        kind,
                        value,
                        requirement.role.toString.toLowerCase(
                          java.util.Locale.ROOT
                        )
                      )
                  }
                val scopeId = lockAndAdmitSnapshotScope(
                  connection,
                  snapshot.scope,
                  Some(updateMode)
                )
                requirements.foreach { requirement =>
                  lockIdentityAuthorization(
                    connection,
                    snapshot.scope,
                    requirement
                  )
                }
                var positionsApplied = 0
                var statusesApplied = 0
                var staleWrites = 0
                var orderingUnavailable = 0
                var anonymous = 0

                records.foreach { record =>
                  val observation = record.value
                  val metadata = observation.metadata
                  requireTimestampPrecision(metadata.observedAt)
                  requireTimestampPrecision(metadata.publishedAt)
                  requireTimestampPrecision(Some(metadata.receivedAt))
                  requireTimestampPrecision(snapshot.publishedAt)
                  requireTimestampPrecision(Some(snapshot.receivedAt))
                  requireLocalTimestampPrecision(metadata.unresolvedObservedAt)

                  if !ensurePartition(connection, metadata.receivedAt) then
                    throw new RealtimePersistenceRejected(PartitionOutOfRange)

                  observation.vehicleId match
                    case Some(vehicleId) =>
                      putVehicleIdentity(
                        connection,
                        vehicleId,
                        metadata.receivedAt
                      )
                    case None => anonymous += 1

                  val tripInstanceId = observation.tripReference.flatMap {
                    reference =>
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
                              then positionsApplied += 1
                              else staleWrites += 1
                              if hasStatus(positioned) && putLatestStatus(
                                  connection,
                                  vehicleId,
                                  positioned,
                                  observationId,
                                  tripInstanceId,
                                  observedAt
                                )
                              then statusesApplied += 1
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
                              then statusesApplied += 1
                              else staleWrites += 1
                            case None => orderingUnavailable += 1
                        case _ => ()
                }

                RealtimeWriteResult(
                  records.size,
                  positionsApplied,
                  statusesApplied,
                  staleWrites,
                  orderingUnavailable,
                  anonymous
                )
              }
              .flatTap(_ => reservation.commit(0L, 0L))
          }

  def latestPositionsInViewport(
      scope: FeedSnapshotScope,
      bounds: BoundingBox,
      limit: Int
  ): IO[Vector[LatestVehiclePosition]] =
    if scope == null || bounds == null || limit <= 0 || limit > MaxLatestPositions
    then IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else if scope.purpose != AdmissionPurpose.Production then
      IO.raiseError(new RealtimePersistenceRejected(ControlledValidation))
    else if scope.capability != TransitCapability.VehiclePositions then
      IO.raiseError(new RealtimePersistenceRejected(UnsupportedCapability))
    else
      transactions.transaction { connection =>
        val scopeId = admittedScopeId(
          connection,
          scope,
          None
        )
        requireIdentityAuthorization(
          connection,
          scope,
          IdentityRequirement(
            scope.identityNamespace,
            SourceReferenceRole.Vehicle
          )
        )
        query(
          connection,
          """SELECT state.namespace_kind, state.namespace_value, state.vehicle_id,
            |  ST_Y(state.position), ST_X(state.position), state.position_observed_at,
            |  state.position_evidence
            |FROM toolycity.realtime_latest_vehicle_state AS state
            |JOIN toolycity.realtime_vehicle_observations AS evidence
            |  ON evidence.received_at = state.position_received_at
            | AND evidence.observation_id = state.position_observation_id
            |WHERE evidence.admission_purpose = 'production'
            |  AND evidence.provider_id = ? AND evidence.dataset_id = ?
            |  AND evidence.feed_id = ? AND evidence.feed_scope_id = ?
            |  AND state.position && ST_MakeEnvelope(?, ?, ?, ?, 4326)
            |  AND ST_Intersects(state.position, ST_MakeEnvelope(?, ?, ?, ?, 4326))
            |ORDER BY state.namespace_kind COLLATE "C", state.namespace_value COLLATE "C",
            |  state.vehicle_id COLLATE "C"
            |LIMIT ?""".stripMargin
        ) { statement =>
          statement.setString(1, scope.datasetId.providerId.value)
          statement.setString(2, scope.datasetId.value)
          statement.setString(3, scope.feedId.value)
          statement.setLong(4, scopeId)
          setBounds(statement, 5, bounds)
          setBounds(statement, 9, bounds)
          statement.setInt(13, limit)
        } { result => decodeLatestPosition(scope.datasetId.providerId, result) }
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
        | AND capability.capability = 'vehicle_positions'
        |WHERE identity_scope.provider_id = ? AND identity_scope.feed_id = ?
        |  AND identity_scope.namespace_kind = ? AND identity_scope.namespace_value = ?
        |  AND scope_dataset.dataset_id = ?
        |  AND provider.certification = 'verified'
        |  AND provider.operational_state NOT IN ('unavailable', 'disabled')
        |  AND feed.feed_kind IN ('vehicle_positions', 'combined_realtime')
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
    val encodedUpdateMode = updateMode.map {
      case SnapshotUpdateMode.Full  => "full"
      case SnapshotUpdateMode.Delta => "delta"
    }
    val scopeId = query(
      connection,
      """SELECT toolycity.lock_realtime_snapshot_scope(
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
  ): Unit =
    val (kind, value) = namespace(id.namespace)
    execute(
      connection,
      """INSERT INTO toolycity.realtime_vehicle_identity
        |  (provider_id, namespace_kind, namespace_value, dataset_namespace_id,
        |   authority_namespace_id, vehicle_id, first_received_at, last_received_at)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
        |DO UPDATE SET first_received_at = LEAST(toolycity.realtime_vehicle_identity.first_received_at, EXCLUDED.first_received_at),
        |  last_received_at = GREATEST(toolycity.realtime_vehicle_identity.last_received_at, EXCLUDED.last_received_at)""".stripMargin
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
    }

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
        |   position_observation_id, position_dataset_id)
        |VALUES (?, ?, ?, ?, ST_SetSRID(ST_MakePoint(?, ?), 4326), ?, ?, ?, ?, ?)
        |ON CONFLICT (provider_id, namespace_kind, namespace_value, vehicle_id)
        |DO UPDATE SET position = EXCLUDED.position,
        |  position_observed_at = EXCLUDED.position_observed_at,
        |  position_evidence = EXCLUDED.position_evidence,
        |  position_received_at = EXCLUDED.position_received_at,
        |  position_observation_id = EXCLUDED.position_observation_id,
        |  position_dataset_id = EXCLUDED.position_dataset_id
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
        |  status_vehicle_stop_status_source_code = CASE WHEN ? THEN ? ELSE status_vehicle_stop_status_source_code END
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

  private def decodeLatestPosition(
      provider: ProviderId,
      result: ResultSet
  ): LatestVehiclePosition =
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
    val evidence = result.getString(7) match
      case "observed"  => PositionEvidence.Observed
      case "scheduled" => PositionEvidence.Scheduled
      case "estimated" => PositionEvidence.Estimated
      case _ => throw new RealtimePersistenceRejected(InvalidStoredData)
    LatestVehiclePosition(
      vehicleId,
      position,
      result.getObject(6, classOf[java.time.OffsetDateTime]).toInstant,
      evidence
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
  def apply(
      transactions: JdbcTransactionRunner,
      admission: RealtimeStorageAdmission
  ): RealtimeRepository =
    new RealtimeRepository(transactions, admission)
