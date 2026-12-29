package toolycity

import cats.effect.IO
import cats.syntax.all.*
import java.time.{DayOfWeek, Duration, Instant, LocalDate, ZoneOffset}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.{
  RealtimeProjectionTarget,
  ScheduleImportFailure,
  StorageAdmissionFailureKind
}
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

final class TripLifecycleCoverageRegressionSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private final case class CoverageScenario(
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      tripId: TripId,
      namespace: SourceNamespace,
      vehicleFeedId: FeedId,
      estimatedReference: TripReference,
      position: GeoPosition,
      metadata: ProviderMetadata,
      scheduleRequest: ScheduleRequest,
      version: ScheduleVersion,
      records: Vector[ScheduleRecord],
      positionless: FeedSnapshot[VehicleObservation],
      estimated: FeedSnapshot[VehicleObservation]
  )

  test("resolved incomplete observations receive truthful lifecycle coverage") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyCoverage(db, fixture, scenario))
    }
  }

  test(
    "expired vehicle state cleanup preserves a concurrent newer different-trip update"
  ) {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleStateExpiryRace(db, fixture, scenario))
    }
  }

  test("vehicle state expiry consumes state and projection intent growth") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleStateExpiryAccounting(db, fixture, scenario))
    }
  }

  test("large vehicle state expiry requests stay within reservation caps") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleStateExpiryBatchLimits(db, fixture, scenario))
    }
  }

  test("vehicle state expiry uses protected headroom after normal denial") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleExpiryRecovery(db, fixture, scenario))
    }
  }

  test("vehicle state expiry recovers inside PostgreSQL allocation pressure") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleExpiryRecovery(db, fixture, scenario, true))
    }
  }

  test("vehicle expiry remains blocked at the managed ceiling") {
    val scenario = coverageScenario()
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use(db => verifyVehicleExpiryHardStop(db, fixture, scenario))
    }
  }

  private def verifyVehicleExpiryRecovery(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario,
      postgresAllocationPressure: Boolean = false
  ): IO[Unit] =
    val receivedAt = InstantNow.value.minusSeconds(400L)
    val vehicleId = right(VehicleId.from(scenario.namespace, "expiry-recovery"))
    val snapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-recovery",
      scenario.estimatedReference,
      receivedAt,
      Some(scenario.position),
      Some(vehicleId)
    )
    for
      _ <- prepareSchedule(db, fixture, scenario)
      seeded <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        snapshot,
        Some(receivedAt)
      )
      _ <-
        if postgresAllocationPressure then
          IntegrationServices.refreshStorageEvidence(
            fixture.storageMeasurementPath,
            15_990_000_000L,
            15_990_000_000L
          )
        else
          IntegrationServices.refreshStorageEvidence(
            fixture.storageMeasurementPath,
            42_000_000_000L,
            2_000_000L
          )
      ordinaryDenied <- db.storageAdmission
        .reserve(java.util.UUID.randomUUID(), 1L, 1024L)
        .use(_ => IO.unit)
        .attempt
      cleanup <- db.realtime.cleanupTripLifecycleRetention(10)
      state <- latestVehicleState(db, scenario, vehicleId)
      reservation <- latestRealtimeReservation(db, "realtime_retention")
      operationKind <- latestRealtimeOperationKind(db)
    yield
      assertEquals(seeded.storedObservations, 1)
      assertEquals(
        ordinaryDenied.left.toOption.collect {
          case failure: ScheduleImportFailure => failure.storageAdmissionFailure
        }.flatten,
        Some(StorageAdmissionFailureKind.CapacityLimited)
      )
      assertEquals(cleanup.vehicleStateReferencesExpired, 2)
      assert(!cleanup.workRemains)
      assertEquals(cleanup.storageBlocked, None)
      assertEquals(state._2, false)
      assertEquals(reservation, (2L, 16384L, 2L, 16384L, "committed"))
      assertEquals(operationKind, "realtime_retention")

  private def verifyVehicleExpiryHardStop(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    val receivedAt = InstantNow.value.minusSeconds(400L)
    val vehicleId = right(
      VehicleId.from(scenario.namespace, "expiry-hard-stop")
    )
    val snapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-hard-stop",
      scenario.estimatedReference,
      receivedAt,
      Some(scenario.position),
      Some(vehicleId)
    )
    for
      _ <- prepareSchedule(db, fixture, scenario)
      _ <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        snapshot,
        Some(receivedAt)
      )
      _ <- IntegrationServices.refreshStorageEvidence(
        fixture.storageMeasurementPath,
        49_999_999_000L,
        2_000_000L
      )
      cleanup <- db.realtime.cleanupTripLifecycleRetention(10)
      state <- latestVehicleState(db, scenario, vehicleId)
      reservationStateCounts <- db.transaction { connection =>
        Using.resource(
          connection.prepareStatement(
            """SELECT count(*) FILTER (WHERE operation_kind = 'realtime_retention'),
              |       count(*) FILTER (
              |         WHERE operation_kind = 'realtime_retention'
              |           AND state = 'active'
              |       )
              |FROM toolycity.storage_reservation""".stripMargin
          )
        ) { statement =>
          Using.resource(statement.executeQuery()) { rows =>
            assert(rows.next())
            (rows.getLong(1), rows.getLong(2))
          }
        }
      }
    yield
      assertEquals(cleanup.vehicleStateReferencesExpired, 0)
      assert(cleanup.workRemains)
      assertEquals(
        cleanup.storageBlocked,
        Some(StorageAdmissionFailureKind.CapacityLimited)
      )
      assert(state._2)
      assertEquals(reservationStateCounts, (0L, 0L))

  private def verifyVehicleStateExpiryBatchLimits(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    val receivedAt = InstantNow.value.minusSeconds(400L)
    val vehicleId = right(
      VehicleId.from(scenario.namespace, "expiry-batch-seed")
    )
    val snapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-batch-seed",
      scenario.estimatedReference,
      receivedAt,
      Some(scenario.position),
      Some(vehicleId)
    )
    for
      _ <- prepareSchedule(db, fixture, scenario)
      seeded <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        snapshot,
        Some(receivedAt)
      )
      _ <- seedVehicleExpiryBatchRows(db, scenario, vehicleId, 1000)
      dueCounts <- dueVehicleExpiryCounts(db, scenario)
      first <- db.realtime.cleanupTripLifecycleRetention(1001)
      firstReservation <- latestRealtimeReservation(db)
      second <- db.realtime.cleanupTripLifecycleRetention(10000)
      secondReservation <- latestRealtimeReservation(db)
      third <- db.realtime.cleanupTripLifecycleRetention(10000)
      fourth <- db.realtime.cleanupTripLifecycleRetention(10000)
    yield
      assertEquals(seeded.storedObservations, 1)
      assertEquals(first.vehicleStateReferencesExpired, 305)
      assert(first.workRemains)
      assertEquals(second.vehicleStateReferencesExpired, 305)
      assert(second.workRemains)
      assertEquals(
        firstReservation,
        (610L, 4_997_120L, 610L, 4_997_120L, "committed")
      )
      assertEquals(secondReservation, firstReservation)
      assertEquals(third.vehicleStateReferencesExpired, 305)
      assert(third.workRemains)
      assert(fourth.vehicleStateReferencesExpired > 0)
      assert(!fourth.workRemains)
      assert(dueCounts._2 >= 1001L)
      assertEquals(
        first.vehicleStateReferencesExpired.toLong +
          second.vehicleStateReferencesExpired.toLong +
          third.vehicleStateReferencesExpired.toLong +
          fourth.vehicleStateReferencesExpired.toLong,
        dueCounts._2
      )

  private def dueVehicleExpiryCounts(
      db: Database,
      scenario: CoverageScenario
  ): IO[(Long, Long)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT count(*)::bigint,
            |       COALESCE(sum(
            |         CASE WHEN position_observation_id IS NOT NULL
            |           AND position_received_at <= clock_timestamp() - interval '300 seconds'
            |           THEN 1 ELSE 0 END +
            |         CASE WHEN status_observation_id IS NOT NULL
            |           AND status_received_at <= clock_timestamp() - interval '300 seconds'
            |           THEN 1 ELSE 0 END
            |       ), 0)::bigint
            |FROM toolycity.realtime_latest_vehicle_state
            |WHERE provider_id = ? AND namespace_kind = 'dataset'
            |  AND namespace_value = ?
            |  AND ((position_observation_id IS NOT NULL
            |        AND position_received_at <= clock_timestamp() - interval '300 seconds')
            |    OR (status_observation_id IS NOT NULL
            |        AND status_received_at <= clock_timestamp() - interval '300 seconds'))""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.namespace.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          (rows.getLong(1), rows.getLong(2))
        }
      }
    }

  private def seedVehicleExpiryBatchRows(
      db: Database,
      scenario: CoverageScenario,
      seedVehicleId: VehicleId,
      additionalRows: Int
  ): IO[Unit] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """WITH seed AS (
            |  SELECT provider_id, namespace_kind, namespace_value,
            |         position, position_observed_at, position_evidence,
            |         position_received_at, position_observation_id,
            |         position_dataset_id
            |  FROM toolycity.realtime_latest_vehicle_state
            |  WHERE provider_id = ? AND namespace_kind = 'dataset'
            |    AND namespace_value = ? AND vehicle_id = ?
            |)
            |INSERT INTO toolycity.realtime_vehicle_identity
            |  (provider_id, namespace_kind, namespace_value,
            |   dataset_namespace_id, authority_namespace_id, vehicle_id,
            |   first_received_at, last_received_at)
            |SELECT seed.provider_id, seed.namespace_kind, seed.namespace_value,
            |       seed.namespace_value, NULL, 'expiry-batch-' || item.number,
            |       seed.position_received_at, seed.position_received_at
            |FROM seed CROSS JOIN generate_series(1, ?) AS item(number)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.namespace.value)
        statement.setString(3, seedVehicleId.value)
        statement.setInt(4, additionalRows)
        assertEquals(statement.executeUpdate(), additionalRows)
      }
      Using.resource(
        connection.prepareStatement(
          """WITH seed AS (
            |  SELECT provider_id, namespace_kind, namespace_value,
            |         position, position_observed_at, position_evidence,
            |         position_received_at, position_observation_id,
            |         position_dataset_id
            |  FROM toolycity.realtime_latest_vehicle_state
            |  WHERE provider_id = ? AND namespace_kind = 'dataset'
            |    AND namespace_value = ? AND vehicle_id = ?
            |)
            |INSERT INTO toolycity.realtime_latest_vehicle_state
            |  (provider_id, namespace_kind, namespace_value, vehicle_id,
            |   position, position_observed_at, position_evidence,
            |   position_received_at, position_observation_id,
            |   position_dataset_id, projection_revision)
            |SELECT seed.provider_id, seed.namespace_kind, seed.namespace_value,
            |       identity.vehicle_id, seed.position, seed.position_observed_at,
            |       seed.position_evidence, seed.position_received_at,
            |       seed.position_observation_id, seed.position_dataset_id, 1
            |FROM seed
            |JOIN toolycity.realtime_vehicle_identity AS identity
            |  ON identity.provider_id = seed.provider_id
            | AND identity.namespace_kind = seed.namespace_kind
            | AND identity.namespace_value = seed.namespace_value
            |WHERE identity.vehicle_id ~ '^expiry-batch-[0-9]+$'""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.namespace.value)
        statement.setString(3, seedVehicleId.value)
        assertEquals(statement.executeUpdate(), additionalRows)
      }
    }

  private def verifyVehicleStateExpiryAccounting(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    val receivedAt = InstantNow.value.minusSeconds(400L)
    val statusReceivedAt = receivedAt.plusSeconds(1L)
    val vehicleId = right(
      VehicleId.from(scenario.namespace, "expiry-accounting")
    )
    val positionSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-accounting-position",
      scenario.estimatedReference,
      receivedAt,
      Some(scenario.position),
      Some(vehicleId)
    )
    val statusSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-accounting-status",
      scenario.estimatedReference,
      statusReceivedAt,
      None,
      Some(vehicleId),
      Some(VehicleStopStatus.At)
    )
    for
      _ <- prepareSchedule(db, fixture, scenario)
      positionWrite <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        positionSnapshot,
        Some(receivedAt)
      )
      statusWrite <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        statusSnapshot,
        Some(statusReceivedAt)
      )
      _ <- IO.blocking {
        val admin = fixture.database.target.dataSource(fixture.admin)
        Using.resource(admin.getConnection()) { connection =>
          Using.resource(
            connection.prepareStatement(
              """DELETE FROM toolycity.realtime_projection_intent
                |WHERE provider_id = ? AND namespace_kind = 'dataset'
                |  AND namespace_value = ? AND vehicle_id = ?""".stripMargin
            )
          ) { statement =>
            statement.setString(1, scenario.providerId.value)
            statement.setString(2, scenario.namespace.value)
            statement.setString(3, vehicleId.value)
            assertEquals(statement.executeUpdate(), 1)
          }
        }
      }
      watermarkBefore <- storageGrowthWatermark(db)
      cleanup <- db.realtime.cleanupTripLifecycleRetention(10)
      state <- latestVehicleState(db, scenario, vehicleId)
      watermarkAfter <- storageGrowthWatermark(db)
      reservation <- latestRealtimeReservation(db)
    yield
      assertEquals(positionWrite.storedObservations, 1)
      assertEquals(statusWrite.storedObservations, 1)
      assertEquals(cleanup.vehicleStateReferencesExpired, 2)
      assert(!cleanup.workRemains)
      assertEquals(state._1, None)
      assert(!state._2)
      assert(!state._4)
      assertEquals(state._6, Some(statusReceivedAt))
      assertEquals(state._8, state._7)
      assertEquals(reservation, (2L, 16384L, 2L, 16384L, "committed"))
      assertEquals(watermarkAfter - watermarkBefore, 16384L)

  private def storageGrowthWatermark(db: Database): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT committed_growth_watermark FROM toolycity.storage_budget_state WHERE singleton"
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          rows.getLong(1)
        }
      }
    }

  private def latestRealtimeReservation(
      db: Database,
      operationKind: String = "realtime_history"
  ): IO[(Long, Long, Long, Long, String)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT reserved_rows, reserved_bytes, consumed_rows, consumed_bytes, state
            |FROM toolycity.storage_reservation
            |WHERE operation_kind = ?
            |ORDER BY created_at DESC, reservation_id DESC
            |LIMIT 1""".stripMargin
        )
      ) { statement =>
        statement.setString(1, operationKind)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          (
            rows.getLong(1),
            rows.getLong(2),
            rows.getLong(3),
            rows.getLong(4),
            rows.getString(5)
          )
        }
      }
    }

  private def latestRealtimeOperationKind(db: Database): IO[String] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT operation_kind FROM toolycity.storage_reservation
            |WHERE operation_kind IN ('realtime_history', 'realtime_retention')
            |ORDER BY created_at DESC, reservation_id DESC
            |LIMIT 1""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          rows.getString(1)
        }
      }
    }

  private def verifyVehicleStateExpiryRace(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    val oldReceivedAt = InstantNow.value.minusSeconds(400L)
    val newReceivedAt = InstantNow.value
    val expiringVehicleId = right(
      VehicleId.from(scenario.namespace, "vehicle-expiring")
    )
    val racingVehicleId = right(
      VehicleId.from(scenario.namespace, "vehicle-racing")
    )
    val statusReceivedAt = InstantNow.value.minusSeconds(1L)
    val expiringSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-old",
      scenario.estimatedReference,
      oldReceivedAt,
      Some(scenario.position),
      Some(expiringVehicleId)
    )
    val independentStatusSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-independent-status",
      scenario.estimatedReference,
      statusReceivedAt,
      None,
      Some(expiringVehicleId),
      Some(VehicleStopStatus.At)
    )
    val racingSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-race-old",
      scenario.estimatedReference,
      oldReceivedAt,
      Some(scenario.position),
      Some(racingVehicleId)
    )
    val newSnapshot = observationSnapshot(
      scenario.estimated.scope,
      scenario.datasetId,
      scenario.vehicleFeedId,
      scenario.namespace,
      "expiry-new-trip",
      unresolvedReference(scenario.namespace, "newer-trip"),
      newReceivedAt,
      Some(scenario.position),
      Some(racingVehicleId)
    )
    for
      _ <- prepareSchedule(db, fixture, scenario)
      expiringWrite <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        expiringSnapshot,
        Some(oldReceivedAt)
      )
      racingOldWrite <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        racingSnapshot,
        Some(oldReceivedAt)
      )
      statusWrite <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        independentStatusSnapshot,
        Some(statusReceivedAt)
      )
      (cleanup, newWrite) <- (
        db.realtime.cleanupTripLifecycleRetention(10),
        RealtimePersistenceTestSupport.processVehicleSnapshot(
          db,
          newSnapshot,
          Some(newReceivedAt)
        )
      ).parTupled
      expiringState <- latestVehicleState(db, scenario, expiringVehicleId)
      racingState <- latestVehicleState(db, scenario, racingVehicleId)
      projectionWorks <- db.realtime.readRealtimeProjectionBatch(64)
      duplicateReplay <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        expiringSnapshot,
        Some(oldReceivedAt)
      )
    yield
      assertEquals(expiringWrite.storedObservations, 1)
      assertEquals(racingOldWrite.storedObservations, 1)
      assertEquals(statusWrite.storedObservations, 1)
      assertEquals(newWrite.storedObservations, 1)
      assert(cleanup.vehicleStateReferencesExpired >= 1)
      assert(cleanup.vehicleStateReferencesExpired <= 2)
      assert(!cleanup.workRemains)
      assertEquals(duplicateReplay.storedObservations, 0)
      assertEquals(expiringState._1, None)
      assert(!expiringState._2)
      assert(expiringState._4)
      assertEquals(expiringState._5, Some("at"))
      assert(
        expiringState._6.exists(value => !value.isBefore(statusReceivedAt))
      )
      assert(expiringState._7 >= 3L)
      assertEquals(expiringState._8, expiringState._7)
      val expiringProjection = projectionWorks
        .find(
          _.target == RealtimeProjectionTarget.Vehicle(
            scenario.providerId.value,
            "dataset",
            scenario.namespace.value,
            expiringVehicleId.value
          )
        )
        .get
      assertEquals(expiringProjection.revision, expiringState._7)
      assertEquals(expiringProjection.intentRevision, expiringState._7)
      assert(expiringProjection.payload.exists(_.contains("\"status\"")))
      assert(!expiringProjection.payload.exists(_.contains("\"position\"")))
      assert(!expiringProjection.payload.exists(_.contains("\"datasetId\"")))
      assert(expiringProjection.payloadTtlMillis > 0L)
      assertEquals(racingState._1, Some("newer-trip"))
      assert(racingState._2)
      assert(!racingState._3.isBefore(newReceivedAt))
      assert(racingState._4)
      assertEquals(racingState._5, None)
      assert(racingState._6.exists(value => !value.isBefore(newReceivedAt)))
      assert(racingState._7 >= 2L)
      assertEquals(racingState._8, racingState._7)
      val racingProjection = projectionWorks
        .find(
          _.target == RealtimeProjectionTarget.Vehicle(
            scenario.providerId.value,
            "dataset",
            scenario.namespace.value,
            racingVehicleId.value
          )
        )
        .get
      assertEquals(racingProjection.revision, racingState._7)
      assertEquals(racingProjection.intentRevision, racingState._7)
      assert(racingProjection.payload.exists(_.contains("\"position\"")))
      assert(racingProjection.payloadTtlMillis > 0L)

  private def latestVehicleState(
      db: Database,
      scenario: CoverageScenario,
      vehicleId: VehicleId
  ): IO[
    (
        Option[String],
        Boolean,
        Instant,
        Boolean,
        Option[String],
        Option[Instant],
        Long,
        Long
    )
  ] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT observation.source_trip_id,
            |       state.position_observation_id IS NOT NULL,
            |       state.position_received_at,
            |       state.status_observation_id IS NOT NULL,
            |       state.status_vehicle_stop_status,
            |       state.status_received_at,
            |       state.projection_revision,
            |       intent.projection_revision
            |FROM toolycity.realtime_latest_vehicle_state AS state
            |LEFT JOIN toolycity.realtime_vehicle_observations AS observation
            |  ON (observation.received_at, observation.observation_id) =
            |     (state.position_received_at, state.position_observation_id)
            |JOIN toolycity.realtime_projection_intent AS intent
            |  ON (intent.provider_id, intent.namespace_kind,
            |      intent.namespace_value, intent.vehicle_id) =
            |     (state.provider_id, state.namespace_kind,
            |      state.namespace_value, state.vehicle_id)
            |WHERE state.provider_id = ? AND state.namespace_kind = 'dataset'
            |  AND state.namespace_value = ? AND state.vehicle_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.namespace.value)
        statement.setString(3, vehicleId.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          (
            Option(rows.getString(1)),
            rows.getBoolean(2),
            rows.getTimestamp(3).toInstant,
            rows.getBoolean(4),
            Option(rows.getString(5)),
            Option(rows.getTimestamp(6)).map(_.toInstant),
            rows.getLong(7),
            rows.getLong(8)
          )
        }
      }
    }

  private def verifyCoverage(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    for
      _ <- db.catalog.registerProviderMetadata(scenario.metadata)
      _ <- IntegrationServices.importSchedule(
        db,
        scenario.scheduleRequest,
        scenario.version,
        scenario.records
      )
      _ <- markScheduleReady(fixture, scenario)
      positionless <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        scenario.positionless
      )
      estimated <- RealtimePersistenceTestSupport.processVehicleSnapshot(
        db,
        scenario.estimated
      )
      coverage <- readCoverageCounts(db, scenario)
      expiry <- expireIncompleteCoverage(
        db,
        scenario.providerId,
        scenario.datasetId,
        scenario.versionId,
        scenario.tripId
      )
    yield
      assertEquals(positionless.storedObservations, 1)
      assertEquals(estimated.storedObservations, 1)
      assertEquals(coverage, (2L, 2L))
      assertEquals(expiry, (2, 2L, 2, 1, 1L, 1L))

  private def prepareSchedule(
      db: Database,
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
  ): IO[Unit] =
    db.catalog.registerProviderMetadata(scenario.metadata) *>
      IntegrationServices.importSchedule(
        db,
        scenario.scheduleRequest,
        scenario.version,
        scenario.records
      ) *>
      markScheduleReady(fixture, scenario)

  private def coverageScenario(): CoverageScenario =
    val providerId = right(ProviderId.from("coverage-regression-provider"))
    val datasetId = right(DatasetId.from(providerId, "schedule"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val vehicleFeedId = right(FeedId.from(providerId, "positions"))
    val scheduleFeedId = right(FeedId.from(providerId, "static"))
    val metadata = providerMetadata(
      providerId,
      datasetId,
      namespace,
      vehicleFeedId,
      scheduleFeedId
    )
    val scheduleRequest = right(
      ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
    )
    val serviceDate = LocalDate.now(ZoneOffset.UTC)
    val serviceDateValue = right(ServiceDate.from(serviceDate))
    val versionId = right(ScheduleVersionId.from(datasetId, "coverage-v1"))
    val effective = right(
      EffectivePeriod.from(serviceDate.minusDays(1), serviceDate.plusDays(2))
    )
    val now = InstantNow.value
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some("source-v1"),
        None,
        Some(now),
        Some(effective),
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
    val weekly = right(
      WeeklyService.from(
        right(ServiceDate.from(serviceDate.minusDays(1))),
        right(ServiceDate.from(serviceDate.plusDays(2))),
        DayOfWeek.values().toSet
      )
    )
    val calendar = right(
      ServiceCalendar.from(versionId, serviceId, Some(weekly), Vector.empty)
    )
    val firstTime = right(ServiceTime.parse("08:00:00"))
    val lastTime = right(ServiceTime.parse("08:10:00"))
    val firstStopTime = right(
      StopTime.from(
        right(StopSequence.from(1)),
        firstStopId,
        Some(firstTime),
        Some(firstTime),
        Some(TimepointPrecision.Exact),
        None,
        None
      )
    )
    val lastStopTime = right(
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
        Vector(firstStopTime, lastStopTime),
        Vector.empty,
        Some(ZoneOffset.UTC)
      )
    )
    val positionlessReference =
      resolvedReference(namespace, trip, version, calendar, serviceDateValue)
    val estimatedDate = right(ServiceDate.from(serviceDate.minusDays(1)))
    val estimatedReference =
      resolvedReference(namespace, trip, version, calendar, estimatedDate)
    val scope = right(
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
    val receivedAt = now.minusSeconds(1)
    val positionless = observationSnapshot(
      scope,
      datasetId,
      vehicleFeedId,
      namespace,
      "positionless",
      positionlessReference,
      receivedAt,
      None
    )
    val estimated = observationSnapshot(
      scope,
      datasetId,
      vehicleFeedId,
      namespace,
      "estimated",
      estimatedReference,
      receivedAt,
      Some(position)
    )
    CoverageScenario(
      providerId,
      datasetId,
      versionId,
      tripId,
      namespace,
      vehicleFeedId,
      estimatedReference,
      position,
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
      positionless,
      estimated
    )

  private def markScheduleReady(
      fixture: IntegrationServices.Postgres,
      scenario: CoverageScenario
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
          assert(statement.executeUpdate() == 1)
        }
      }
    }

  private def readCoverageCounts(
      db: Database,
      scenario: CoverageScenario
  ): IO[(Long, Long)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT
            |  (SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |   WHERE provider_id = ? AND dataset_id = ?
            |     AND version_id = ? AND trip_id = ?
            |     AND accepted_observation_count = 0
            |     AND first_actual_at IS NULL AND last_actual_at IS NULL),
            |  (SELECT count(*) FROM toolycity.realtime_vehicle_observations
            |   WHERE provider_id = ? AND dataset_id = ?
            |     AND trip_instance_id IS NOT NULL)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, scenario.providerId.value)
        statement.setString(2, scenario.datasetId.value)
        statement.setString(3, scenario.versionId.value)
        statement.setString(4, scenario.tripId.value)
        statement.setString(5, scenario.providerId.value)
        statement.setString(6, scenario.datasetId.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          (rows.getLong(1), rows.getLong(2))
        }
      }
    }

  private def expireIncompleteCoverage(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      tripId: TripId
  ): IO[(Int, Long, Int, Int, Long, Long)] =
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
      _ <- updateLifecycle(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """UPDATE toolycity.realtime_trip_lifecycle
          |SET tracking_started_at = transaction_timestamp() - interval '80 hours',
          |    planned_start_at = transaction_timestamp() - interval '80 hours',
          |    planned_end_at = transaction_timestamp() - interval '79 hours'
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND trip_id = ? AND lifecycle_state = 'active'""".stripMargin,
        2
      )
      expiry <- db.realtime.processDueTripLifecycles(10, policy)
      expiredCoverage <- lifecycleCount(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND trip_id = ? AND lifecycle_state = 'terminal'
          |  AND terminal_outcome = 'expired'
          |  AND accepted_observation_count = 0
          |  AND first_actual_at IS NULL AND last_actual_at IS NULL""".stripMargin
      )
      _ <- updateLifecycle(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """UPDATE toolycity.realtime_trip_lifecycle
          |SET terminal_accepted_at = transaction_timestamp() - interval '31 minutes',
          |    terminal_cutoff_at = transaction_timestamp() - interval '1 minute'
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND trip_id = ? AND lifecycle_state = 'terminal'
          |  AND terminal_outcome = 'expired'""".stripMargin,
        2
      )
      finalized <- db.realtime.finalizeDueTripLifecycles(10)
      _ <- updateLifecycle(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """UPDATE toolycity.realtime_trip_lifecycle
          |SET details_eligible_at = transaction_timestamp() - interval '1 minute'
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND trip_id = ? AND lifecycle_state = 'finalized'
          |  AND terminal_outcome = 'expired'""".stripMargin,
        2
      )
      cleanup <- db.realtime.cleanupTripLifecycleRetention(10)
      retainedState <- lifecycleCount(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND trip_id = ? AND lifecycle_state = 'purged'
          |  AND terminal_outcome = 'expired'
          |  AND accepted_observation_count = 0""".stripMargin
      )
      protectedLatest <- lifecycleCount(
        db,
        providerId,
        datasetId,
        versionId,
        tripId,
        """SELECT count(DISTINCT observation.observation_id)
          |FROM toolycity.realtime_trip_lifecycle AS lifecycle
          |JOIN toolycity.realtime_trip_instances AS instance
          |  ON instance.provider_id = lifecycle.provider_id
          | AND instance.dataset_id = lifecycle.dataset_id
          | AND instance.version_id = lifecycle.version_id
          | AND instance.trip_id = lifecycle.trip_id
          | AND instance.service_date = lifecycle.service_date
          | AND instance.occurrence_kind = lifecycle.occurrence_kind
          | AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
          |     lifecycle.occurrence_start_seconds
          |JOIN toolycity.realtime_vehicle_observations AS observation
          |  ON observation.trip_instance_id = instance.trip_instance_id
          |JOIN toolycity.realtime_latest_vehicle_state AS latest
          |  ON (latest.position_received_at, latest.position_observation_id) =
          |     (observation.received_at, observation.observation_id)
          |  OR (latest.status_received_at, latest.status_observation_id) =
          |     (observation.received_at, observation.observation_id)
          |WHERE lifecycle.provider_id = ? AND lifecycle.dataset_id = ?
          |  AND lifecycle.version_id = ? AND lifecycle.trip_id = ?
          |  AND lifecycle.lifecycle_state = 'finalized'""".stripMargin
      )
    yield (
      expiry.expired,
      expiredCoverage,
      finalized.finalized,
      cleanup.detailRowsDeleted,
      retainedState,
      protectedLatest
    )

  private def updateLifecycle(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      tripId: TripId,
      sql: String,
      expectedRows: Int
  ): IO[Unit] =
    db.transaction { connection =>
      Using.resource(connection.prepareStatement(sql)) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId.value)
        statement.setString(4, tripId.value)
        assertEquals(statement.executeUpdate(), expectedRows)
      }
    }

  private def lifecycleCount(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      tripId: TripId,
      sql: String
  ): IO[Long] =
    db.transaction { connection =>
      Using.resource(connection.prepareStatement(sql)) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId.value)
        statement.setString(4, tripId.value)
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          rows.getLong(1)
        }
      }
    }

  private def providerMetadata(
      provider: ProviderId,
      dataset: DatasetId,
      namespace: SourceNamespace,
      vehicleFeed: FeedId,
      scheduleFeed: FeedId
  ): ProviderMetadata =
    val datasetDescriptor = right(
      DatasetDescriptor.from(
        dataset,
        Some("Coverage schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set.empty
      )
    )
    val vehicleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Vehicle,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Route
        )
      )
    )
    val scheduleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        )
      )
    )
    val vehicleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val scheduleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val vehicleDescriptor = right(
      FeedDescriptor.from(
        vehicleFeed,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(vehicleScope),
        Vector(vehicleCapability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
      )
    )
    val scheduleDescriptor = right(
      FeedDescriptor.from(
        scheduleFeed,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scheduleScope),
        Vector(scheduleCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    right(
      ProviderMetadata.from(
        provider,
        Some("Coverage regression provider"),
        right(
          ProviderCoverage
            .from(DeclaredCoverage.ProviderWide, DeclaredCoverage.ProviderWide)
        ),
        Vector(datasetDescriptor),
        Vector(vehicleDescriptor, scheduleDescriptor),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )

  private def resolvedReference(
      namespace: SourceNamespace,
      trip: Trip,
      version: ScheduleVersion,
      calendar: ServiceCalendar,
      serviceDate: ServiceDate
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(TripReference.resolved(source, trip, Some(version), Some(calendar)))

  private def observationSnapshot(
      scope: FeedSnapshotScope,
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      suffix: String,
      reference: TripReference,
      receivedAt: java.time.Instant,
      position: Option[GeoPosition],
      vehicleOverride: Option[VehicleId] = None,
      stopStatus: Option[VehicleStopStatus] = None
  ): FeedSnapshot[VehicleObservation] =
    val source = right(RealtimeSourceContext.from(dataset, namespace, feed))
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(receivedAt),
        None,
        None,
        receivedAt
      )
    )
    val vehicle = vehicleOverride.getOrElse(
      right(VehicleId.from(namespace, s"vehicle-$suffix"))
    )
    val observation = position match
      case None =>
        right(
          PositionlessVehicleUpdate.from(
            metadata,
            Some(vehicle),
            Some(reference),
            None,
            None,
            None,
            stopStatus
          )
        )
      case Some(value) =>
        right(
          PositionedVehicleObservation.from(
            metadata,
            value,
            PositionEvidence.Estimated,
            Some(vehicle),
            Some(reference),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            stopStatus
          )
        )
    val entity = right(FeedEntityId.from(feed, s"coverage-$suffix"))
    val record = right(
      FeedRecord.from(
        Some(right(FeedEntityKey.from(scope, entity))),
        observation
      )
    )
    val batch = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(FeedSnapshot.vehiclePositions(scope, batch, None, receivedAt))

  private def unresolvedReference(
      namespace: SourceNamespace,
      tripValue: String
  ): TripReference =
    val tripId = right(TripId.from(namespace, tripValue))
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(tripId),
        None,
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    right(
      TripReference.unresolved(source, TripResolutionReason.MissingServiceDate)
    )

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )

  private object InstantNow:
    val value: java.time.Instant =
      java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
