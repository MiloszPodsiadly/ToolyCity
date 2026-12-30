package toolycity

import cats.effect.IO
import java.time.{DayOfWeek, Duration, Instant, LocalDate, ZoneOffset}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.*
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

final class TripLifecycleTypedSnapshotRegressionSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private final case class Scenario(
      providerId: ProviderId,
      datasetId: DatasetId,
      namespace: SourceNamespace,
      vehicleFeedId: FeedId,
      tripFeedId: FeedId,
      metadata: ProviderMetadata,
      scheduleRequest: ScheduleRequest,
      version: ScheduleVersion,
      scheduleRecords: Vector[ScheduleRecord],
      trip: Trip,
      calendar: ServiceCalendar,
      serviceDate: LocalDate,
      versionId: ScheduleVersionId,
      vehicleScope: FeedSnapshotScope,
      tripScope: FeedSnapshotScope,
      activeReference: TripReference,
      expiredReference: TripReference,
      activeObservedAt: Instant,
      expiredObservedAt: Instant,
      position: GeoPosition
  )

  private final case class StoredEntity(
      fingerprint: String,
      payload: String,
      active: Boolean,
      tripInstanceId: Option[Long]
  )

  test(
    "typed snapshots isolate rejected trips and use the actual cancellation entity"
  ) {
    val scenario = buildScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => runRegression(db, fixture, scenario))
    }
  }

  private def runRegression(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: Scenario
  ): IO[Unit] =
    for
      _ <- prepareSchedule(db, fixture, scenario)
      _ <- seedLifecyclesAndTypedState(db, scenario)
      _ <- ageExpiredLifecycle(db, scenario)
      _ <- expireOldLifecycle(db, scenario)
      _ <- verifyMixedSnapshotAdmission(db, scenario)
      _ <- verifyDeltaIsRejected(db, scenario)
      _ <- verifyCancellationOrdering(db, scenario)
    yield ()

  private def prepareSchedule(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: Scenario
  ): IO[Unit] =
    for
      _ <- db.catalog.registerProviderMetadata(scenario.metadata)
      _ <- IntegrationServices.importSchedule(
        db,
        scenario.scheduleRequest,
        scenario.version,
        scenario.scheduleRecords
      )
      _ <- markScheduleReady(fixture, scenario)
    yield ()

  private def seedLifecyclesAndTypedState(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    for
      oldVehicle <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        vehicleSnapshot(
          scenario,
          "expired-vehicle",
          scenario.expiredReference,
          scenario.expiredObservedAt
        )
      )
      activeVehicle <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        vehicleSnapshot(
          scenario,
          "active-vehicle",
          scenario.activeReference,
          scenario.activeObservedAt
        )
      )
      initial <- RealtimePersistenceTestSupport.processTripUpdateSnapshot(
        db,
        tripSnapshot(
          scenario,
          Vector(
            "expired-state" -> tripUpdate(
              scenario,
              scenario.expiredReference,
              SourceTripRelationship.Scheduled,
              scenario.activeObservedAt
            ),
            "active-seed" -> tripUpdate(
              scenario,
              scenario.activeReference,
              SourceTripRelationship.Scheduled,
              scenario.activeObservedAt
            )
          ),
          Instant
            .now()
            .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            .plusSeconds(1)
        )
      )
    yield
      assertEquals(oldVehicle.storedObservations, 1)
      assertEquals(activeVehicle.storedObservations, 1)
      assertEquals(snapshotWrite(initial).storedEntities, 2)

  private def expireOldLifecycle(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    val policy = right(
      TripLifecyclePolicy.from(
        staleAfter = Duration.ofMinutes(5),
        unresolvedOrphanLifetime = Duration.ofHours(24),
        delayedServiceGrace = Duration.ofHours(12),
        maximumActiveAge = Duration.ofHours(72),
        detailRetentionGrace = TripLifecyclePolicy.TerminalDataGrace,
        replayProtectionHorizon =
          TripLifecyclePolicy.DefaultReplayProtectionHorizon,
        maximumFutureSkew = Duration.ofMinutes(2)
      )
    )
    for
      expired <- db.realtime.processDueTripLifecycles(10, policy)
      oldState <- lifecycleState(
        db,
        scenario,
        scenario.serviceDate.minusDays(1)
      )
      activeState <- lifecycleState(db, scenario, scenario.serviceDate)
    yield
      assertEquals(expired.expired, 1)
      assertEquals(oldState, Some(("terminal", Some("expired"))))
      assertEquals(activeState, Some(("active", None)))

  private def ageExpiredLifecycle(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """UPDATE toolycity.realtime_trip_lifecycle
            |SET tracking_started_at = transaction_timestamp() - interval '80 hours',
            |    first_actual_at = transaction_timestamp() - interval '80 hours',
            |    last_actual_at = transaction_timestamp() - interval '80 hours',
            |    planned_start_at = transaction_timestamp() - interval '80 hours',
            |    planned_end_at = transaction_timestamp() - interval '79 hours'
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ? AND service_date = ?
            |  AND occurrence_kind = 'scheduled'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.versionId.value)
        statement.setString(4, scenario.trip.id.value)
        statement.setObject(5, scenario.serviceDate.minusDays(1))
        assertEquals(statement.executeUpdate(), 1)
      }
    }

  private def verifyMixedSnapshotAdmission(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    val snapshotReceivedAt = Instant
      .now()
      .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
      .plusSeconds(2)
    for
      before <- typedEntity(db, scenario, "expired-state")
      previousReceivedAt <- feedSnapshotReceivedAt(db, scenario)
      outcome <- RealtimePersistenceTestSupport.processTripUpdateSnapshot(
        db,
        tripSnapshot(
          scenario,
          Vector(
            "expired-state" -> tripUpdate(
              scenario,
              scenario.expiredReference,
              SourceTripRelationship.Scheduled,
              Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            ),
            "active-good" -> tripUpdate(
              scenario,
              scenario.activeReference,
              SourceTripRelationship.Scheduled,
              Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            )
          ),
          snapshotReceivedAt
        )
      )
      after <- typedEntity(db, scenario, "expired-state")
      activeSeed <- typedEntity(db, scenario, "active-seed")
      activeGood <- typedEntity(db, scenario, "active-good")
      activeCount <- activeTypedEntityCount(db, scenario)
      completeness <- feedCompleteness(db, scenario)
      lastReceivedAt <- feedSnapshotReceivedAt(db, scenario)
      oldLifecycle <- lifecycleState(
        db,
        scenario,
        scenario.serviceDate.minusDays(1)
      )
    yield
      val result = outcome match
        case RealtimeProcessingOutcome.AppliedSnapshot(value) => value
        case other                                            =>
          fail(
            s"expected applied typed snapshot, received $other; " +
              s"previousReceivedAt=$previousReceivedAt, " +
              s"snapshotReceivedAt=$snapshotReceivedAt, " +
              s"lastReceivedAt=$lastReceivedAt"
          )
      assertEquals(result.storedEntities, 1)
      assertEquals(result.rejectedEntities, 1)
      assertEquals(result.removedEntities, 0)
      assertEquals(after, before)
      assert(activeSeed.exists(_.active))
      assert(activeGood.exists(_.active))
      assertEquals(activeCount, 3L)
      assertEquals(completeness, Some("partial"))
      assertEquals(oldLifecycle, Some(("terminal", Some("expired"))))

  private def verifyDeltaIsRejected(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    val delta = tripSnapshotEither(
      scenario,
      Vector(
        "delta-entity" -> tripUpdate(
          scenario,
          scenario.activeReference,
          SourceTripRelationship.Scheduled,
          Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        )
      ),
      Instant
        .now()
        .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        .plusSeconds(3),
      mode = SnapshotUpdateMode.Delta
    )
    delta match
      case Left(error) =>
        IO(
          assertEquals(
            error.message,
            "snapshot update mode is not supported for this feed"
          )
        )
      case Right(snapshot) =>
        RealtimePersistenceTestSupport
          .processTripUpdateSnapshot(db, snapshot)
          .attempt
          .map {
            case Left(error: RealtimePersistenceRejected) =>
              assertEquals(
                error.kind,
                RealtimePersistenceRejectionKind.UnsupportedSnapshotMutation
              )
            case other =>
              fail(s"FullOnly trip feed unexpectedly accepted a delta: $other")
          }

  private def verifyCancellationOrdering(
      db: Database,
      scenario: Scenario
  ): IO[Unit] =
    val laterReceivedAt = Instant
      .now()
      .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
      .plusSeconds(4)
    val staleCancellation = tripUpdate(
      scenario,
      reference(
        scenario,
        scenario.serviceDate,
        SourceTripRelationship.Canceled
      ),
      SourceTripRelationship.Canceled,
      scenario.activeObservedAt.minusSeconds(1)
    )
    val unresolved = unresolvedTripUpdate(scenario, laterReceivedAt)
    val cancellationAt = Instant
      .now()
      .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
      .minusSeconds(1)
    val informationalUpdate = tripUpdate(
      scenario,
      scenario.activeReference,
      SourceTripRelationship.Scheduled,
      cancellationAt.minusSeconds(30)
    )
    val cancellationUpdate = tripUpdate(
      scenario,
      reference(
        scenario,
        scenario.serviceDate,
        SourceTripRelationship.Canceled
      ),
      SourceTripRelationship.Canceled,
      cancellationAt
    )
    val authoritativeSnapshot = tripSnapshot(
      scenario,
      Vector(
        "a-informational" -> informationalUpdate,
        "z-cancellation" -> cancellationUpdate
      ),
      Instant
        .now()
        .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        .plusSeconds(5)
    )
    for
      stale <- RealtimePersistenceTestSupport.processTripUpdateSnapshot(
        db,
        tripSnapshot(
          scenario,
          Vector(
            "stale-cancellation" -> staleCancellation,
            "independent-unresolved" -> unresolved
          ),
          laterReceivedAt,
          completeness = SnapshotCompleteness.Partial,
          diagnostics = Some(partialDiagnostics())
        )
      )
      lifecycleAfterStale <- lifecycleState(db, scenario, scenario.serviceDate)
      independent <- typedEntity(db, scenario, "independent-unresolved")
      authoritative <- RealtimePersistenceTestSupport.processTripUpdateSnapshot(
        db,
        authoritativeSnapshot
      )
      cancellationState <- lifecycleTerminalAt(db, scenario)
      duplicate <- RealtimePersistenceTestSupport.processTripUpdateSnapshot(
        db,
        authoritativeSnapshot
      )
      lifecycleCount <- lifecycleRows(db, scenario)
    yield
      assertEquals(snapshotWrite(stale).rejectedEntities, 1)
      assertEquals(snapshotWrite(stale).storedEntities, 1)
      assertEquals(lifecycleAfterStale, Some(("active", None)))
      assert(independent.exists(_.active))
      assertEquals(snapshotWrite(authoritative).rejectedEntities, 0)
      assertEquals(cancellationState, Some(("cancelled", cancellationAt)))
      assertEquals(duplicate, RealtimeProcessingOutcome.Duplicate)
      assertEquals(lifecycleCount, 2L)

  private def buildScenario(): Scenario =
    val providerId = right(ProviderId.from("typed-lifecycle-regression"))
    val datasetId = right(DatasetId.from(providerId, "schedule"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val vehicleFeedId = right(FeedId.from(providerId, "positions"))
    val tripFeedId = right(FeedId.from(providerId, "trip-updates"))
    val scheduleFeedId = right(FeedId.from(providerId, "static"))
    val metadata = providerMetadata(
      providerId,
      datasetId,
      namespace,
      vehicleFeedId,
      tripFeedId,
      scheduleFeedId
    )
    val scheduleRequest = right(
      ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
    )
    val serviceDate = LocalDate.now(ZoneOffset.UTC)
    val versionId = right(ScheduleVersionId.from(datasetId, "typed-v1"))
    val effectivePeriod = right(
      EffectivePeriod.from(serviceDate.minusDays(3), serviceDate.plusDays(7))
    )
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some("source-v1"),
        None,
        Some(now),
        Some(effectivePeriod),
        Some(ZoneOffset.UTC)
      )
    )
    val routeId = right(RouteId.from(namespace, "route"))
    val route = right(
      Route.from(routeId, Some("R"), None, TransportMode.Bus, None)
    )
    val firstStopId = right(StopId.from(namespace, "first"))
    val lastStopId = right(StopId.from(namespace, "last"))
    val position = right(GeoPosition.from(52.1, 21.1).toEither.left.map(_.head))
    val firstStop = right(
      Stop.from(firstStopId, Some("First"), Some(position), None, None)
    )
    val lastStop = right(
      Stop.from(lastStopId, Some("Last"), Some(position), None, None)
    )
    val serviceId = right(ServiceId.from(namespace, "service"))
    val weeklyService = right(
      WeeklyService.from(
        right(ServiceDate.from(serviceDate.minusDays(3))),
        right(ServiceDate.from(serviceDate.plusDays(7))),
        DayOfWeek.values().toSet
      )
    )
    val calendar = right(
      ServiceCalendar.from(
        versionId,
        serviceId,
        Some(weeklyService),
        Vector.empty
      )
    )
    val firstTime = right(ServiceTime.parse("08:00:00"))
    val lastTime = right(ServiceTime.parse("08:10:00"))
    val stopTimes = Vector(
      right(
        StopTime.from(
          right(StopSequence.from(1)),
          firstStopId,
          Some(firstTime),
          Some(firstTime),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      ),
      right(
        StopTime.from(
          right(StopSequence.from(2)),
          lastStopId,
          Some(lastTime),
          Some(lastTime),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      )
    )
    val tripId = right(TripId.from(namespace, "trip"))
    val trip = right(
      Trip.from(
        tripId,
        versionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        stopTimes,
        Vector.empty,
        Some(ZoneOffset.UTC)
      )
    )
    val vehicleScope = right(
      FeedSnapshotScope.from(
        right(
          metadata.admitSourceScope(
            vehicleFeedId,
            datasetId,
            namespace,
            TransitCapability.VehiclePositions,
            mode = Some(TransportMode.Bus),
            purpose = AdmissionPurpose.Production
          )
        )
      )
    )
    val tripScope = right(
      FeedSnapshotScope.from(
        right(
          metadata.admitSourceScope(
            tripFeedId,
            datasetId,
            namespace,
            TransitCapability.TripUpdates,
            purpose = AdmissionPurpose.Production
          )
        )
      )
    )
    val activeObservedAt = now.minusSeconds(60)
    val expiredObservedAt = activeObservedAt
    Scenario(
      providerId,
      datasetId,
      namespace,
      vehicleFeedId,
      tripFeedId,
      metadata,
      scheduleRequest,
      version,
      Vector(
        ScheduleRecord.RouteValue(route),
        ScheduleRecord.StopValue(firstStop),
        ScheduleRecord.StopValue(lastStop),
        ScheduleRecord.CalendarValue(calendar),
        ScheduleRecord.TripValue(trip)
      ),
      trip,
      calendar,
      serviceDate,
      versionId,
      vehicleScope,
      tripScope,
      referenceFor(
        trip,
        version,
        calendar,
        serviceDate,
        namespace,
        SourceTripRelationship.Scheduled
      ),
      referenceFor(
        trip,
        version,
        calendar,
        serviceDate.minusDays(1),
        namespace,
        SourceTripRelationship.Scheduled
      ),
      activeObservedAt,
      expiredObservedAt,
      position
    )

  private def providerMetadata(
      providerId: ProviderId,
      datasetId: DatasetId,
      namespace: SourceNamespace,
      vehicleFeedId: FeedId,
      tripFeedId: FeedId,
      scheduleFeedId: FeedId
  ): ProviderMetadata =
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some("Typed lifecycle schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set.empty
      )
    )
    val identities = right(
      FeedIdentityScope.from(
        namespace,
        Set(datasetId),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Vehicle,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        )
      )
    )
    val vehicleCapability = capability(TransitCapability.VehiclePositions)
    val tripCapability = capability(TransitCapability.TripUpdates)
    val scheduleCapability = capability(TransitCapability.StaticSchedule)
    val vehicleFeed = right(
      FeedDescriptor.from(
        vehicleFeedId,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(identities),
        Vector(vehicleCapability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
      )
    )
    val tripFeed = right(
      FeedDescriptor.from(
        tripFeedId,
        FeedKind.TripUpdates,
        SourceFormat.GtfsRealtime,
        Vector(identities),
        Vector(tripCapability),
        FeedUpdateSemantics.FullOnly
      )
    )
    val scheduleFeed = right(
      FeedDescriptor.from(
        scheduleFeedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(identities),
        Vector(scheduleCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    right(
      ProviderMetadata.from(
        providerId,
        Some("Typed lifecycle regression provider"),
        right(
          ProviderCoverage.from(
            DeclaredCoverage.ProviderWide,
            DeclaredCoverage.ProviderWide
          )
        ),
        Vector(dataset),
        Vector(vehicleFeed, tripFeed, scheduleFeed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )

  private def capability(value: TransitCapability): CapabilityDeclaration =
    right(
      CapabilityDeclaration.from(
        value,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )

  private def reference(
      scenario: Scenario,
      date: LocalDate,
      relationship: SourceTripRelationship
  ): TripReference =
    referenceFor(
      scenario.trip,
      scenario.version,
      scenario.calendar,
      date,
      scenario.namespace,
      relationship
    )

  private def referenceFor(
      trip: Trip,
      version: ScheduleVersion,
      calendar: ServiceCalendar,
      date: LocalDate,
      namespace: SourceNamespace,
      relationship: SourceTripRelationship
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(right(ServiceDate.from(date))),
        None,
        None,
        None,
        relationship
      )
    )
    right(TripReference.resolved(source, trip, Some(version), Some(calendar)))

  private def vehicleSnapshot(
      scenario: Scenario,
      suffix: String,
      reference: TripReference,
      observedAt: Instant
  ): FeedSnapshot[VehicleObservation] =
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val source = right(
      RealtimeSourceContext.from(
        scenario.datasetId,
        scenario.namespace,
        scenario.vehicleFeedId
      )
    )
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        None,
        now
      )
    )
    val vehicle = right(VehicleId.from(scenario.namespace, suffix))
    val observation = right(
      PositionedVehicleObservation.from(
        metadata,
        scenario.position,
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
    val entity = right(FeedEntityId.from(scenario.vehicleFeedId, suffix))
    val record = right(
      FeedRecord.from(
        Some(right(FeedEntityKey.from(scenario.vehicleScope, entity))),
        observation
      )
    )
    val records = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.vehiclePositions(scenario.vehicleScope, records, None, now)
    )

  private def tripUpdate(
      scenario: Scenario,
      reference: TripReference,
      relationship: SourceTripRelationship,
      observedAt: Instant
  ): TripUpdate =
    val receivedAt =
      Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val source = right(
      RealtimeSourceContext.from(
        scenario.datasetId,
        scenario.namespace,
        scenario.tripFeedId
      )
    )
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        None,
        receivedAt
      )
    )
    right(
      TripUpdate.from(
        metadata,
        Some(reference),
        None,
        Vector.empty,
        relationship
      )
    )

  private def unresolvedTripUpdate(
      scenario: Scenario,
      observedAt: Instant
  ): TripUpdate =
    val sourceReference = right(
      SourceTripReference.from(
        scenario.namespace,
        Some(scenario.trip.id),
        Some(scenario.trip.routeId),
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(Some("fixture_unknown"))
      )
    )
    val unresolved = right(
      TripReference.unresolved(
        sourceReference,
        TripResolutionReason.MissingServiceDate
      )
    )
    tripUpdate(
      scenario,
      unresolved,
      SourceTripRelationship.Unknown(Some("fixture_unknown")),
      observedAt
    )

  private def tripSnapshot(
      scenario: Scenario,
      values: Vector[(String, TripUpdate)],
      receivedAt: Instant,
      mode: SnapshotUpdateMode = SnapshotUpdateMode.Full,
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete,
      diagnostics: Option[SnapshotDiagnostics] = None
  ): FeedSnapshot[TripUpdate] =
    right(
      tripSnapshotEither(
        scenario,
        values,
        receivedAt,
        mode,
        completeness,
        diagnostics
      )
    )

  private def tripSnapshotEither(
      scenario: Scenario,
      values: Vector[(String, TripUpdate)],
      receivedAt: Instant,
      mode: SnapshotUpdateMode = SnapshotUpdateMode.Full,
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete,
      diagnostics: Option[SnapshotDiagnostics] = None
  ): Either[DomainError, FeedSnapshot[TripUpdate]] =
    val records = values.map { case (id, update) =>
      val entityId = right(FeedEntityId.from(scenario.tripFeedId, id))
      val key = right(FeedEntityKey.from(scenario.tripScope, entityId))
      right(FeedRecord.from(Some(key), update))
    }
    val result = right(
      FeedSnapshotResult.records(
        mode,
        completeness,
        records,
        diagnostics = diagnostics
      )
    )
    FeedSnapshot.tripUpdates(scenario.tripScope, result, None, receivedAt)

  private def partialDiagnostics(): SnapshotDiagnostics =
    right(
      SnapshotDiagnostics.from(
        Some(0L),
        Some(1L),
        Set(SnapshotDiagnosticCategory.IncompleteCoverage)
      )
    )

  private def snapshotWrite(
      outcome: RealtimeProcessingOutcome
  ): RealtimeSnapshotWriteResult =
    outcome match
      case RealtimeProcessingOutcome.AppliedSnapshot(result) => result
      case other => fail(s"expected applied typed snapshot, received $other")

  private def markScheduleReady(
      fixture: IntegrationServices.Postgres,
      scenario: Scenario
  ): IO[Unit] =
    IO.blocking {
      val admin = fixture.database.target.dataSource(fixture.admin)
      Using.resource(admin.getConnection()) { connection =>
        Using.resource(
          connection.prepareStatement(
            """UPDATE toolycity.schedule_version
              |SET visibility_state = 'ready',
              |    content_identity = decode(repeat('00', 32), 'hex')
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
          )
        ) { statement =>
          statement.setString(1, scenario.providerId.value)
          statement.setString(2, scenario.datasetId.value)
          statement.setString(3, scenario.versionId.value)
          assertEquals(statement.executeUpdate(), 1)
        }
      }
    }

  private def typedEntity(
      db: Database,
      scenario: Scenario,
      entityId: String
  ): IO[Option[StoredEntity]] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT content_fingerprint, payload::text, is_active, trip_instance_id
            |FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND capability = 'trip_updates' AND source_entity_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.tripFeedId.value)
        statement.setString(4, entityId)
        Using.resource(statement.executeQuery()) { rows =>
          Option.when(rows.next()) {
            val instanceId = rows.getLong(4)
            val instanceIdWasNull = rows.wasNull()
            StoredEntity(
              rows.getString(1),
              rows.getString(2),
              rows.getBoolean(3),
              Option.when(!instanceIdWasNull)(instanceId)
            )
          }
        }
      }
    }

  private def activeTypedEntityCount(
      db: Database,
      scenario: Scenario
  ): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT count(*) FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND capability = 'trip_updates' AND is_active""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.tripFeedId.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          rows.getLong(1)
        }
      }
    }

  private def feedCompleteness(
      db: Database,
      scenario: Scenario
  ): IO[Option[String]] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT last_completeness FROM toolycity.realtime_typed_feed_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND capability = 'trip_updates'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.tripFeedId.value)
        Using.resource(statement.executeQuery()) { rows =>
          Option.when(rows.next())(rows.getString(1))
        }
      }
    }

  private def feedSnapshotReceivedAt(
      db: Database,
      scenario: Scenario
  ): IO[Instant] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT last_snapshot_received_at
            |FROM toolycity.realtime_typed_feed_state
            |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
            |  AND capability = 'trip_updates'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.tripFeedId.value)
        Using.resource(statement.executeQuery()) { rows =>
          if rows.next() then rows.getTimestamp(1).toInstant
          else throw new IllegalStateException("typed feed state is missing")
        }
      }
    }

  private def lifecycleState(
      db: Database,
      scenario: Scenario,
      date: LocalDate
  ): IO[Option[(String, Option[String])]] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT lifecycle_state, terminal_outcome
            |FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ? AND service_date = ?
            |  AND occurrence_kind = 'scheduled'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.versionId.value)
        statement.setString(4, scenario.trip.id.value)
        statement.setObject(5, date)
        Using.resource(statement.executeQuery()) { rows =>
          Option.when(rows.next())(
            rows.getString(1) -> Option(rows.getString(2))
          )
        }
      }
    }

  private def lifecycleTerminalAt(
      db: Database,
      scenario: Scenario
  ): IO[Option[(String, Instant)]] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT terminal_outcome, terminal_at
            |FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ? AND service_date = ?
            |  AND occurrence_kind = 'scheduled'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.versionId.value)
        statement.setString(4, scenario.trip.id.value)
        statement.setObject(5, scenario.serviceDate)
        Using.resource(statement.executeQuery()) { rows =>
          Option.when(rows.next())(
            rows.getString(1) -> rows.getTimestamp(2).toInstant
          )
        }
      }
    }

  private def lifecycleRows(db: Database, scenario: Scenario): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.versionId.value)
        statement.setString(4, scenario.trip.id.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          rows.getLong(1)
        }
      }
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )
