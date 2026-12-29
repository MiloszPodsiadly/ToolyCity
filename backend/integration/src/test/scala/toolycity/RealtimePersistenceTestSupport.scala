package toolycity

import cats.effect.IO
import cats.syntax.all.*
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.*
import toolycity.realtime.RealtimeEventV1

private[toolycity] object RealtimePersistenceTestSupport:
  private val snapshotEventOffset = new AtomicLong(100000L)
  private val tripUpdateEventOffset = new AtomicLong(200000L)

  def lifecycleReceivedAt(now: Instant, index: Int): Instant =
    now.minusSeconds(if index < 2 then 10L * 60L else 5L)

  def processVehicleSnapshot(
      db: Database,
      snapshot: FeedSnapshot[VehicleObservation],
      brokerAppendedAt: Option[Instant] = None
  ): IO[RealtimeWriteResult] =
    snapshot.result match
      case AdmittedFeedSnapshotResult.Unchanged =>
        IO.pure(RealtimeWriteResult(0, 0, 0, 0, 0, 0))
      case records: AdmittedFeedSnapshotResult.Records[
            VehicleObservation
          ] @unchecked
          if records.upserts.isEmpty && records.removals.isEmpty &&
            records.diagnostics.isEmpty =>
        IO.pure(RealtimeWriteResult(0, 0, 0, 0, 0, 0))
      case records: AdmittedFeedSnapshotResult.Records[
            VehicleObservation
          ] @unchecked
          if records.upserts.nonEmpty && records.removals.isEmpty =>
        records.upserts
          .traverse { record =>
            val admittedRecord =
              checked(FeedRecord.from(record.entityKey, record.value))
            val singleResult = checked(
              FeedSnapshotResult.records(
                records.mode,
                records.completeness,
                Vector(admittedRecord),
                diagnostics = records.diagnostics
              )
            )
            val singleSnapshot = checked(
              FeedSnapshot.vehiclePositions(
                snapshot.scope,
                singleResult,
                snapshot.publishedAt,
                snapshot.receivedAt,
                snapshot.sourceScheduleVersionHint
              )
            )
            val event = RealtimeEventV1
              .fromSnapshot(singleSnapshot)
              .fold(
                rejection =>
                  throw new IllegalStateException(
                    s"could not build vehicle event fixture: $rejection"
                  ),
                _.head
              )
            val identity = RealtimeEventIdentity(
              event.eventId,
              event.logicalMeasurementId,
              event.logicalEvidenceFingerprint,
              RealtimeBrokerPosition(
                "toolycity.vehicle.observed.v1",
                0,
                snapshotEventOffset.getAndIncrement(),
                Some(brokerAppendedAt.getOrElse(Instant.now()))
              )
            )
            db.realtime.processVehicleEvent(singleSnapshot, identity).map {
              case RealtimeProcessingOutcome.Applied(result) => result
              case RealtimeProcessingOutcome.Stale           =>
                RealtimeWriteResult(1, 0, 0, 1, 0, 0)
              case RealtimeProcessingOutcome.Duplicate =>
                RealtimeWriteResult(0, 0, 0, 0, 0, 0)
              case RealtimeProcessingOutcome.Conflict =>
                throw new RealtimePersistenceRejected(
                  RealtimePersistenceRejectionKind.InvalidStoredData
                )
              case RealtimeProcessingOutcome.ExpiredReplay =>
                throw new IllegalStateException(
                  s"test fixture reached expired replay: event=${event.eventId}, " +
                    s"snapshotReceivedAt=${snapshot.receivedAt}, " +
                    s"brokerAppendedAt=${identity.position.appendedAt}"
                )
              case RealtimeProcessingOutcome.PermanentlyRejected =>
                throw new IllegalStateException(
                  s"test fixture was permanently rejected: event=${event.eventId}, " +
                    s"snapshotReceivedAt=${snapshot.receivedAt}, " +
                    s"brokerAppendedAt=${identity.position.appendedAt}, " +
                    s"tripReference=${record.value.tripReference}"
                )
              case RealtimeProcessingOutcome.AppliedSnapshot(_) =>
                throw new IllegalStateException(
                  "vehicle event returned a typed snapshot outcome"
                )
            }
          }
          .map { results =>
            RealtimeWriteResult(
              results.map(_.storedObservations).sum,
              results.map(_.latestPositionsApplied).sum,
              results.map(_.latestStatusesApplied).sum,
              results.map(_.olderOrConflictingLatestWrites).sum,
              results.map(_.orderingUnavailable).sum,
              results.map(_.anonymousObservations).sum,
              results.flatMap(_.changedVehicles).distinct
            )
          }
      case _ =>
        val identity = RealtimeEventIdentity(
          "0" * 64,
          "0" * 64,
          "0" * 64,
          RealtimeBrokerPosition(
            "toolycity.vehicle.observed.v1",
            0,
            snapshotEventOffset.getAndIncrement(),
            Some(brokerAppendedAt.getOrElse(Instant.now()))
          )
        )
        db.realtime.processVehicleEvent(snapshot, identity).map {
          case RealtimeProcessingOutcome.Applied(result) => result
          case RealtimeProcessingOutcome.Stale           =>
            RealtimeWriteResult(1, 0, 0, 1, 0, 0)
          case RealtimeProcessingOutcome.Duplicate =>
            RealtimeWriteResult(0, 0, 0, 0, 0, 0)
          case outcome: RealtimeProcessingOutcome.Conflict.type =>
            throw new IllegalStateException(
              s"unexpected test fixture outcome: $outcome"
            )
          case outcome: RealtimeProcessingOutcome.ExpiredReplay.type =>
            throw new IllegalStateException(
              s"unexpected test fixture outcome: $outcome, " +
                s"snapshotReceivedAt=${snapshot.receivedAt}, " +
                s"brokerAppendedAt=${identity.position.appendedAt}"
            )
          case outcome: RealtimeProcessingOutcome.PermanentlyRejected.type =>
            throw new IllegalStateException(
              s"unexpected test fixture outcome: $outcome, " +
                s"snapshotReceivedAt=${snapshot.receivedAt}, " +
                s"brokerAppendedAt=${identity.position.appendedAt}"
            )
          case RealtimeProcessingOutcome.AppliedSnapshot(_) =>
            throw new IllegalStateException(
              "vehicle event returned a typed snapshot outcome"
            )
        }

  def processTripUpdateSnapshot(
      db: Database,
      snapshot: FeedSnapshot[TripUpdate]
  ): IO[RealtimeProcessingOutcome] =
    val event = RealtimeEventV1
      .fromSnapshot(snapshot)
      .fold(
        rejection =>
          throw new IllegalStateException(
            s"could not build trip update test event: $rejection"
          ),
        _.head
      )
    db.realtime.processTripUpdateEvent(
      snapshot,
      RealtimeEventIdentity(
        event.eventId,
        event.logicalMeasurementId,
        event.logicalEvidenceFingerprint,
        RealtimeBrokerPosition(
          "toolycity.trip.updated.v1",
          0,
          tripUpdateEventOffset.getAndIncrement(),
          Some(Instant.now())
        )
      )
    )

  def verifyLateHistoricalEvidence(
      db: Database,
      scope: FeedSnapshotScope,
      provider: ProviderId,
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      vehicle: VehicleId,
      reference: TripReference,
      firstObservedAt: Instant,
      terminalReceivedAt: Instant,
      position: GeoPosition,
      expectedLatestObservedAt: Instant
  ): IO[Unit] =
    val observedAt = firstObservedAt.plusSeconds(5L)
    val receivedAt = terminalReceivedAt.plusSeconds(1L)
    val source = checked(RealtimeSourceContext.from(dataset, namespace, feed))
    val metadata = checked(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        None,
        receivedAt
      )
    )
    val observation = checked(
      PositionedVehicleObservation.from(
        metadata,
        position,
        PositionEvidence.Observed,
        Some(vehicle),
        Some(reference),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val entity = checked(FeedEntityId.from(feed, "lifecycle-late-event"))
    val key = checked(FeedEntityKey.from(scope, entity))
    val record = checked(FeedRecord.from(Some(key), observation))
    val result = checked(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    val snapshot = checked(
      FeedSnapshot.vehiclePositions(scope, result, None, receivedAt)
    )
    for
      write <- processVehicleSnapshot(db, snapshot)
      latestObservedAt <- db.transaction { connection =>
        Using.resource(
          connection.prepareStatement(
            """SELECT position_observed_at
              |FROM toolycity.realtime_latest_vehicle_state
              |WHERE provider_id = ? AND namespace_kind = ?
              |  AND namespace_value = ? AND vehicle_id = ?""".stripMargin
          )
        ) { statement =>
          val (kind, value) = namespace match
            case id: DatasetId           => ("dataset", id.value)
            case id: IdentityAuthorityId => ("identity_authority", id.value)
          statement.setString(1, provider.value)
          statement.setString(2, kind)
          statement.setString(3, value)
          statement.setString(4, vehicle.value)
          Using.resource(statement.executeQuery()) { rows =>
            if !rows.next() then
              throw new IllegalStateException("latest state was not retained")
            rows
              .getObject(1, classOf[java.time.OffsetDateTime])
              .toInstant
          }
        }
      }
    yield
      assert(write.olderOrConflictingLatestWrites == 1)
      assert(latestObservedAt == expectedLatestObservedAt)

  private def checked[A](result: Either[DomainError, A]): A =
    result.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )
