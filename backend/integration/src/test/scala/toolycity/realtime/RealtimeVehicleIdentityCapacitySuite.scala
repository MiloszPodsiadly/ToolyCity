package toolycity.realtime

import cats.effect.IO
import cats.syntax.all.*
import java.sql.Connection
import java.time.Instant
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.{Database, IntegrationServices}
import toolycity.domain.*
import toolycity.persistence.*

final class RealtimeVehicleIdentityCapacitySuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private final case class SecondaryScope(
      metadata: ProviderMetadata,
      datasetId: DatasetId,
      namespace: SourceNamespace
  )

  private final case class IndependentProviderScope(
      metadata: ProviderMetadata,
      datasetId: DatasetId,
      namespace: SourceNamespace,
      vehicleFeed: FeedId
  )

  private def domain[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalArgumentException(error.toString),
      identity
    )

  private def secondaryScope(
      datasetValue: String = "publisher-dataset-secondary"
  ): SecondaryScope =
    val base = RealtimePublisherFixtures.metadata
    val datasetId = domain(
      DatasetId.from(base.providerId, datasetValue)
    )
    val namespace = SourceNamespace.forDataset(datasetId)
    val dataset = domain(
      DatasetDescriptor.from(
        datasetId,
        Some("Secondary vehicle identity scope"),
        SourceFormat.GtfsSchedule,
        None,
        Set.empty
      )
    )
    val existingVehicleFeed = base.feeds
      .find(
        _.id == RealtimePublisherFixtures.vehicleFeed
      )
      .getOrElse(throw new IllegalStateException("vehicle feed is missing"))
    val scope = domain(
      FeedIdentityScope.from(
        namespace,
        Set(datasetId),
        Set(SourceReferenceRole.Vehicle)
      )
    )
    val vehicleFeed = domain(
      FeedDescriptor.from(
        existingVehicleFeed.id,
        existingVehicleFeed.kind,
        existingVehicleFeed.format,
        existingVehicleFeed.scopes :+ scope,
        existingVehicleFeed.capabilities,
        existingVehicleFeed.updateSemantics
      )
    )
    val feeds = base.feeds.map { feed =>
      if feed.id == existingVehicleFeed.id then vehicleFeed else feed
    }
    val metadata = domain(
      ProviderMetadata.from(
        base.providerId,
        base.name,
        base.coverage,
        base.datasets :+ dataset,
        feeds,
        base.certification,
        base.operationalState
      )
    )
    SecondaryScope(metadata, datasetId, namespace)

  private def independentProviderScope: IndependentProviderScope =
    val base = RealtimePublisherFixtures.metadata
    val providerId = domain(ProviderId.from("publisher-fixture-secondary"))
    val datasetId = domain(DatasetId.from(providerId, "publisher-dataset"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val dataset = domain(
      DatasetDescriptor.from(
        datasetId,
        Some("Independent vehicle identity provider"),
        SourceFormat.GtfsSchedule,
        None,
        Set.empty
      )
    )
    val scope = domain(
      FeedIdentityScope.from(
        namespace,
        Set(datasetId),
        Set(SourceReferenceRole.Vehicle)
      )
    )
    val feeds = base.feeds.map { feed =>
      domain(
        FeedDescriptor.from(
          domain(FeedId.from(providerId, feed.id.value)),
          feed.kind,
          feed.format,
          Vector(scope),
          feed.capabilities,
          feed.updateSemantics
        )
      )
    }
    val metadata = domain(
      ProviderMetadata.from(
        providerId,
        Some("Independent vehicle identity provider"),
        base.coverage,
        Vector(dataset),
        feeds,
        base.certification,
        base.operationalState
      )
    )
    val vehicleFeed = feeds
      .find(_.kind == FeedKind.VehiclePositions)
      .map(_.id)
      .getOrElse(throw new IllegalStateException("vehicle feed is missing"))
    IndependentProviderScope(metadata, datasetId, namespace, vehicleFeed)

  private def snapshot(
      datasetId: DatasetId,
      namespace: SourceNamespace,
      vehicleValue: String,
      entityValue: String,
      observedAt: Instant,
      receivedAt: Instant,
      providerMetadata: ProviderMetadata = RealtimePublisherFixtures.metadata,
      vehicleFeed: FeedId = RealtimePublisherFixtures.vehicleFeed
  ): FeedSnapshot[VehicleObservation] =
    val authorized = providerMetadata.admitSourceScope(
      vehicleFeed,
      datasetId,
      namespace,
      TransitCapability.VehiclePositions,
      purpose = AdmissionPurpose.Production
    )
    val scope = domain(FeedSnapshotScope.from(domain(authorized)))
    val source = domain(
      RealtimeSourceContext.from(
        datasetId,
        namespace,
        vehicleFeed
      )
    )
    val observationMetadata = domain(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        Some(observedAt),
        receivedAt
      )
    )
    val position = GeoPosition
      .from(52.25, 21.01)
      .toEither
      .fold(
        errors => throw new IllegalArgumentException(errors.head.message),
        identity
      )
    val vehicleId = domain(VehicleId.from(namespace, vehicleValue))
    val observation = domain(
      PositionedVehicleObservation.from(
        observationMetadata,
        position,
        PositionEvidence.Observed,
        Some(vehicleId),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        Some(OccupancyStatus.Empty),
        Some(VehicleStopStatus.At)
      )
    )
    val entity = domain(
      FeedEntityKey.from(
        scope,
        domain(
          FeedEntityId.from(scope.feedId, entityValue)
        )
      )
    )
    val record = domain(FeedRecord.from(Some(entity), observation))
    val result = domain(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    domain(
      FeedSnapshot.vehiclePositions(
        scope,
        result,
        Some(observedAt),
        receivedAt
      )
    )

  private def process(
      database: Database,
      value: FeedSnapshot[VehicleObservation],
      offset: Long
  ): IO[RealtimeProcessingOutcome] =
    val event =
      RealtimeEventV1
        .fromSnapshot(value)
        .toOption
        .flatMap(_.headOption)
        .getOrElse(
          throw new IllegalArgumentException("event fixture is invalid")
        )
    val appendedAt =
      Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    database.realtime.processVehicleEvent(
      value,
      RealtimeEventIdentity(
        event.eventId,
        event.logicalMeasurementId,
        event.logicalEvidenceFingerprint,
        RealtimeBrokerPosition(
          RealtimeEventConsumer.VehicleTopic,
          0,
          offset,
          Some(appendedAt)
        )
      )
    )

  private def batchEvent(
      value: FeedSnapshot[VehicleObservation],
      offset: Long,
      appendedAt: Instant
  ): (FeedSnapshot[VehicleObservation], RealtimeEventIdentity) =
    val event =
      RealtimeEventV1
        .fromSnapshot(value)
        .toOption
        .flatMap(_.headOption)
        .getOrElse(
          throw new IllegalArgumentException("event fixture is invalid")
        )
    value -> RealtimeEventIdentity(
      event.eventId,
      event.logicalMeasurementId,
      event.logicalEvidenceFingerprint,
      RealtimeBrokerPosition(
        RealtimeEventConsumer.VehicleTopic,
        0,
        offset,
        Some(appendedAt)
      )
    )

  private def deniedByIdentityCapacity[A](
      result: Either[Throwable, A]
  ): Boolean =
    result.swap.toOption.exists {
      case rejected: RealtimePersistenceRejected =>
        rejected.kind == RealtimePersistenceRejectionKind.VehicleIdentityCapacityExceeded
      case _ => false
    }

  private def adminStatements(
      fixture: IntegrationServices.Postgres,
      statements: String*
  ): IO[Unit] =
    IO.blocking {
      val source = fixture.database.target.dataSource(fixture.admin)
      Using.resource(source.getConnection()) { connection =>
        statements.foreach { sql =>
          Using.resource(connection.prepareStatement(sql))(_.execute())
        }
      }
    }

  private def scalar(connection: Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if result.next() then result.getLong(1)
        else throw new IllegalStateException("identity count returned no row")
      }
    }

  private def identityCounts(database: Database): IO[(Long, Long, Long, Long)] =
    database.transaction { connection =>
      (
        scalar(
          connection,
          """SELECT retained_identities
            |FROM toolycity.realtime_vehicle_identity_capacity
            |WHERE capacity_scope = 'global'""".stripMargin
        ),
        scalar(
          connection,
          """SELECT retained_identities
            |FROM toolycity.realtime_vehicle_identity_capacity
            |WHERE capacity_scope = 'provider'
            |  AND provider_id = 'publisher-fixture'""".stripMargin
        ),
        scalar(
          connection,
          """SELECT retained_identities
            |FROM toolycity.realtime_vehicle_identity_capacity
            |WHERE capacity_scope = 'namespace'
            |  AND provider_id = 'publisher-fixture'
            |  AND namespace_kind = 'dataset'
            |  AND namespace_value = 'publisher-dataset'""".stripMargin
        ),
        scalar(
          connection,
          """SELECT COALESCE((
            |  SELECT retained_identities
            |  FROM toolycity.realtime_vehicle_identity_capacity
            |  WHERE capacity_scope = 'namespace'
            |    AND provider_id = 'publisher-fixture'
            |    AND namespace_kind = 'dataset'
            |    AND namespace_value = 'publisher-dataset-secondary'
            |), 0)""".stripMargin
        )
      )
    }

  private def hierarchyCounts(
      database: Database
  ): IO[(Long, Long, Long, Long, Long, Long)] =
    database.transaction { connection =>
      (
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'global'"
        ),
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'provider' " +
            "AND provider_id = 'publisher-fixture'"
        ),
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'namespace' " +
            "AND provider_id = 'publisher-fixture' " +
            "AND namespace_kind = 'dataset' " +
            "AND namespace_value = 'publisher-dataset'"
        ),
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'namespace' " +
            "AND provider_id = 'publisher-fixture' " +
            "AND namespace_kind = 'dataset' " +
            "AND namespace_value = 'publisher-dataset-secondary'"
        ),
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'provider' " +
            "AND provider_id = 'publisher-fixture-secondary'"
        ),
        scalar(
          connection,
          "SELECT retained_identities FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'namespace' " +
            "AND provider_id = 'publisher-fixture-secondary' " +
            "AND namespace_kind = 'dataset' " +
            "AND namespace_value = 'publisher-dataset'"
        )
      )
    }

  private def vehiclePointers(
      database: Database,
      vehicleValue: String
  ): IO[(Option[String], Option[String], Instant, Long)] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT position_observation_id::text, status_observation_id::text,
            |       position_observed_at, projection_revision
            |FROM toolycity.realtime_latest_vehicle_state
            |WHERE provider_id = 'publisher-fixture'
            |  AND namespace_kind = 'dataset'
            |  AND namespace_value = 'publisher-dataset'
            |  AND vehicle_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, vehicleValue)
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException("latest vehicle state is missing")
          (
            Option(result.getString(1)),
            Option(result.getString(2)),
            result.getTimestamp(3).toInstant,
            result.getLong(4)
          )
        }
      }
    }

  private def runIdentityCapacityFirstSession(
      fixture: IntegrationServices.Postgres,
      other: SecondaryScope,
      now: Instant,
      firstObservedAt: Instant,
      secondObservedAt: Instant,
      firstReceivedAt: Instant,
      secondReceivedAt: Instant
  ): IO[Long] =
    Database.resource(fixture.database).use { database =>
      for
        _ <- database.catalog.registerProviderMetadata(other.metadata)
        first <- process(
          database,
          snapshot(
            RealtimePublisherFixtures.datasetId,
            RealtimePublisherFixtures.namespace,
            "stable-vehicle-a",
            "stable-vehicle-a-first",
            firstObservedAt,
            firstReceivedAt
          ),
          0L
        )
        _ <- adminStatements(
          fixture,
          """UPDATE toolycity.realtime_vehicle_identity_capacity
            |SET capacity_limit = 10
            |WHERE capacity_scope = 'global'""".stripMargin,
          """UPDATE toolycity.realtime_vehicle_identity_capacity
            |SET capacity_limit = 3
            |WHERE capacity_scope = 'provider'
            |  AND provider_id = 'publisher-fixture'""".stripMargin,
          """UPDATE toolycity.realtime_vehicle_identity_capacity
            |SET capacity_limit = 1
            |WHERE capacity_scope = 'namespace'
            |  AND provider_id = 'publisher-fixture'
            |  AND namespace_kind = 'dataset'
            |  AND namespace_value = 'publisher-dataset'""".stripMargin
        )
        second <- process(
          database,
          snapshot(
            other.datasetId,
            other.namespace,
            "stable-vehicle-b",
            "stable-vehicle-b-first",
            now.minusSeconds(30L),
            now,
            other.metadata
          ),
          1L
        )
        _ <- adminStatements(
          fixture,
          """UPDATE toolycity.realtime_vehicle_identity_capacity
            |SET capacity_limit = 2
            |WHERE capacity_scope = 'namespace'
            |  AND provider_id = 'publisher-fixture'
            |  AND namespace_kind = 'dataset'
            |  AND namespace_value = 'publisher-dataset-secondary'""".stripMargin
        )
        firstExpiry <- database.realtime.cleanupTripLifecycleRetention(10)
        afterFirstExpiry <- vehiclePointers(database, "stable-vehicle-a")
        secondCycle <- process(
          database,
          snapshot(
            RealtimePublisherFixtures.datasetId,
            RealtimePublisherFixtures.namespace,
            "stable-vehicle-a",
            "stable-vehicle-a-second-cycle",
            secondObservedAt,
            secondReceivedAt
          ),
          2L
        )
        secondExpiry <- database.realtime.cleanupTripLifecycleRetention(10)
        afterSecondExpiry <- vehiclePointers(database, "stable-vehicle-a")
        newA <- process(
          database,
          snapshot(
            RealtimePublisherFixtures.datasetId,
            RealtimePublisherFixtures.namespace,
            "new-vehicle-a",
            "new-vehicle-a-at-cap",
            now.minusSeconds(10L),
            now
          ),
          3L
        ).attempt
        newB <- process(
          database,
          snapshot(
            other.datasetId,
            other.namespace,
            "stable-vehicle-b-two",
            "stable-vehicle-b-second",
            now.minusSeconds(9L),
            now,
            other.metadata
          ),
          4L
        )
        providerFull <- process(
          database,
          snapshot(
            other.datasetId,
            other.namespace,
            "stable-vehicle-b-three",
            "stable-vehicle-b-third",
            now.minusSeconds(8L),
            now,
            other.metadata
          ),
          5L
        ).attempt
        counts <- identityCounts(database)
      yield
        assert(first.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assert(second.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assert(secondCycle.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assertEquals(firstExpiry.vehicleStateReferencesExpired, 2)
        assertEquals(secondExpiry.vehicleStateReferencesExpired, 2)
        assertEquals(afterFirstExpiry._1, None)
        assertEquals(afterFirstExpiry._2, None)
        assertEquals(afterSecondExpiry._1, None)
        assertEquals(afterSecondExpiry._2, None)
        assert(afterSecondExpiry._4 > afterFirstExpiry._4)
        assert(deniedByIdentityCapacity(newA))
        assert(newB.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assert(deniedByIdentityCapacity(providerFull))
        assertEquals(counts, (3L, 3L, 1L, 2L))
        afterSecondExpiry._4
    }

  private def runIdentityCapacityAfterRestart(
      fixture: IntegrationServices.Postgres,
      other: SecondaryScope,
      now: Instant,
      secondObservedAt: Instant,
      expectedRevision: Long
  ): IO[Unit] =
    Database.resource(fixture.database).use { database =>
      for
        stale <- process(
          database,
          snapshot(
            RealtimePublisherFixtures.datasetId,
            RealtimePublisherFixtures.namespace,
            "stable-vehicle-a",
            "stable-vehicle-a-new-event-old-observation",
            secondObservedAt.minusSeconds(1L),
            now
          ),
          6L
        )
        afterStale <- vehiclePointers(database, "stable-vehicle-a")
        current <- process(
          database,
          snapshot(
            RealtimePublisherFixtures.datasetId,
            RealtimePublisherFixtures.namespace,
            "stable-vehicle-a",
            "stable-vehicle-a-current-again",
            now.minusSeconds(5L),
            now
          ),
          7L
        )
        afterCurrent <- vehiclePointers(database, "stable-vehicle-a")
        existingB <- process(
          database,
          snapshot(
            other.datasetId,
            other.namespace,
            "stable-vehicle-b",
            "stable-vehicle-b-current-again",
            now.minusSeconds(4L),
            now,
            other.metadata
          ),
          8L
        )
        counts <- identityCounts(database)
      yield
        assertEquals(stale, RealtimeProcessingOutcome.Stale)
        assertEquals(afterStale._1, None)
        assertEquals(afterStale._2, None)
        assertEquals(afterStale._4, expectedRevision)
        assert(current.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assert(afterCurrent._1.nonEmpty)
        assert(afterCurrent._2.nonEmpty)
        assert(afterCurrent._4 > afterStale._4)
        assert(existingB.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assertEquals(counts, (3L, 3L, 1L, 2L))
    }

  test("identity limits preserve state across repeated expiry and restart") {
    val other = secondaryScope()
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val firstObservedAt = now.minusSeconds(600L)
    val secondObservedAt = now.minusSeconds(500L)
    val firstReceivedAt = now.minusSeconds(301L)
    val secondReceivedAt = now.minusSeconds(302L)

    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        expectedRevision <- runIdentityCapacityFirstSession(
          fixture,
          other,
          now,
          firstObservedAt,
          secondObservedAt,
          firstReceivedAt,
          secondReceivedAt
        )
        _ <- runIdentityCapacityAfterRestart(
          fixture,
          other,
          now,
          secondObservedAt,
          expectedRevision
        )
      yield ()
    }
  }

  test(
    "vehicle event batch commits together and rolls back on capacity rejection"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val firstBatch = Vector.tabulate(3) { index =>
      val observedAt = now.minusSeconds(30L).plusMillis(index.toLong)
      batchEvent(
        snapshot(
          RealtimePublisherFixtures.datasetId,
          RealtimePublisherFixtures.namespace,
          s"batch-vehicle-$index",
          s"batch-entity-$index",
          observedAt,
          now
        ),
        index.toLong,
        now
      )
    }
    val rejectedBatch = Vector.tabulate(2) { index =>
      val observedAt = now.minusSeconds(20L).plusMillis(index.toLong)
      batchEvent(
        snapshot(
          RealtimePublisherFixtures.datasetId,
          RealtimePublisherFixtures.namespace,
          s"rejected-batch-vehicle-$index",
          s"rejected-batch-entity-$index",
          observedAt,
          now.plusSeconds(1L)
        ),
        (firstBatch.size + index).toLong,
        now.plusSeconds(1L)
      )
    }

    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          for
            _ <- database.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            )
            applied <- database.realtime.processVehicleEventsBatch(firstBatch)
            _ <- adminStatements(
              fixture,
              "UPDATE toolycity.realtime_vehicle_identity_capacity " +
                "SET capacity_limit = 4 WHERE capacity_scope = 'global'"
            )
            rejected <- database.realtime
              .processVehicleEventsBatch(rejectedBatch)
              .attempt
            counts <- identityCounts(database)
            durable <- database.transaction { connection =>
              (
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_identity"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_event_receipt"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
                )
              )
            }
          yield (applied, rejected, counts, durable)
        }
      yield
        val (applied, rejected, counts, durable) = result
        assertEquals(applied.size, firstBatch.size)
        assert(
          applied.forall(_.isInstanceOf[RealtimeProcessingOutcome.Applied])
        )
        assert(deniedByIdentityCapacity(rejected))
        assertEquals(counts, (3L, 3L, 3L, 0L))
        assertEquals(durable, (3L, 3L, 3L))
    }
  }

  test(
    "identity capacity hierarchy isolates namespaces and providers while known ids continue at hard limits"
  ) {
    val otherNamespace = secondaryScope()
    val otherProvider = independentProviderScope
    val unauthorizedScope = secondaryScope("publisher-unregistered")
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)

    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          for
            _ <- database.catalog.registerProviderMetadata(
              otherNamespace.metadata
            )
            _ <- database.catalog.registerProviderMetadata(
              otherProvider.metadata
            )
            _ <- adminStatements(
              fixture,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                |SET capacity_limit = 10""".stripMargin,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                |SET capacity_limit = 1
                |WHERE capacity_scope = 'namespace'
                |  AND provider_id = 'publisher-fixture'
                |  AND namespace_kind = 'dataset'
                |  AND namespace_value = 'publisher-dataset'""".stripMargin
            )
            mainFirst <- process(
              database,
              snapshot(
                RealtimePublisherFixtures.datasetId,
                RealtimePublisherFixtures.namespace,
                "shared-provider-side-id",
                "main-scope-first",
                now.minusSeconds(30L),
                now
              ),
              0L
            )
            mainNamespaceFull <- process(
              database,
              snapshot(
                RealtimePublisherFixtures.datasetId,
                RealtimePublisherFixtures.namespace,
                "main-scope-over-cap",
                "main-scope-over-cap-event",
                now.minusSeconds(29L),
                now
              ),
              1L
            ).attempt
            secondNamespaceSameId <- process(
              database,
              snapshot(
                otherNamespace.datasetId,
                otherNamespace.namespace,
                "shared-provider-side-id",
                "secondary-scope-same-id",
                now.minusSeconds(28L),
                now,
                otherNamespace.metadata
              ),
              2L
            )
            secondProviderSameId <- process(
              database,
              snapshot(
                otherProvider.datasetId,
                otherProvider.namespace,
                "shared-provider-side-id",
                "independent-provider-same-id",
                now.minusSeconds(27L),
                now,
                otherProvider.metadata,
                otherProvider.vehicleFeed
              ),
              3L
            )
            _ <- adminStatements(
              fixture,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                    |SET capacity_limit = 2
                    |WHERE capacity_scope = 'provider'
                    |  AND provider_id = 'publisher-fixture'""".stripMargin
            )
            providerFull <- process(
              database,
              snapshot(
                otherNamespace.datasetId,
                otherNamespace.namespace,
                "provider-over-cap",
                "provider-over-cap-event",
                now.minusSeconds(26L),
                now,
                otherNamespace.metadata
              ),
              4L
            ).attempt
            mainKnownAtProviderAndNamespaceCap <- process(
              database,
              snapshot(
                RealtimePublisherFixtures.datasetId,
                RealtimePublisherFixtures.namespace,
                "shared-provider-side-id",
                "main-scope-known-update",
                now.minusSeconds(25L),
                now,
                otherNamespace.metadata
              ),
              5L
            )
            _ <- adminStatements(
              fixture,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                    |SET capacity_limit = 3
                    |WHERE capacity_scope = 'global'""".stripMargin
            )
            globalFull <- process(
              database,
              snapshot(
                otherProvider.datasetId,
                otherProvider.namespace,
                "global-over-cap",
                "global-over-cap-event",
                now.minusSeconds(24L),
                now,
                otherProvider.metadata,
                otherProvider.vehicleFeed
              ),
              6L
            ).attempt
            otherProviderKnownAtGlobalCap <- process(
              database,
              snapshot(
                otherProvider.datasetId,
                otherProvider.namespace,
                "shared-provider-side-id",
                "independent-provider-known-update",
                now.minusSeconds(23L),
                now,
                otherProvider.metadata,
                otherProvider.vehicleFeed
              ),
              7L
            )
            unauthorizedKnownId <- process(
              database,
              snapshot(
                unauthorizedScope.datasetId,
                unauthorizedScope.namespace,
                "shared-provider-side-id",
                "unregistered-scope-known-id",
                now.minusSeconds(22L),
                now,
                unauthorizedScope.metadata
              ),
              8L
            ).attempt
            capacities <- hierarchyCounts(database)
            stored <- database.transaction { connection =>
              (
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_identity " +
                    "WHERE vehicle_id = 'shared-provider-side-id'"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_measurement_identity"
                )
              )
            }
          yield (
            mainFirst,
            mainNamespaceFull,
            secondNamespaceSameId,
            secondProviderSameId,
            providerFull,
            mainKnownAtProviderAndNamespaceCap,
            globalFull,
            otherProviderKnownAtGlobalCap,
            unauthorizedKnownId,
            capacities,
            stored
          )
        }
      yield
        val (
          mainFirst,
          mainNamespaceFull,
          secondNamespaceSameId,
          secondProviderSameId,
          providerFull,
          mainKnownAtProviderAndNamespaceCap,
          globalFull,
          otherProviderKnownAtGlobalCap,
          unauthorizedKnownId,
          capacities,
          stored
        ) = result
        assert(mainFirst.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assert(deniedByIdentityCapacity(mainNamespaceFull))
        assert(
          secondNamespaceSameId.isInstanceOf[RealtimeProcessingOutcome.Applied]
        )
        assert(
          secondProviderSameId.isInstanceOf[RealtimeProcessingOutcome.Applied]
        )
        assert(deniedByIdentityCapacity(providerFull))
        assert(
          mainKnownAtProviderAndNamespaceCap
            .isInstanceOf[RealtimeProcessingOutcome.Applied]
        )
        assert(deniedByIdentityCapacity(globalFull))
        assert(
          otherProviderKnownAtGlobalCap
            .isInstanceOf[RealtimeProcessingOutcome.Applied]
        )
        assert(
          unauthorizedKnownId.swap.toOption.exists {
            case rejected: RealtimePersistenceRejected =>
              rejected.kind == RealtimePersistenceRejectionKind.MissingAdmittedScope
            case _ => false
          }
        )
        assertEquals(capacities, (3L, 2L, 1L, 1L, 1L, 1L))
        assertEquals(stored, (5L, 3L, 5L))
    }
  }

  test("concurrent identities cannot exceed small injected capacity limits") {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          for
            _ <- database.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            )
            _ <- adminStatements(
              fixture,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                |SET capacity_limit = 4""".stripMargin
            )
            now = Instant
              .now()
              .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            attempts <- (0 until 16).toVector.parTraverse { index =>
              val observedAt = now.minusSeconds(30L).plusMillis(index.toLong)
              process(
                database,
                snapshot(
                  RealtimePublisherFixtures.datasetId,
                  RealtimePublisherFixtures.namespace,
                  s"concurrent-vehicle-$index",
                  s"concurrent-vehicle-event-$index",
                  observedAt,
                  now
                ),
                index.toLong
              ).attempt
            }
            counts <- identityCounts(database)
            stored <- database.transaction { connection =>
              scalar(
                connection,
                """SELECT count(*)
                  |FROM toolycity.realtime_vehicle_identity
                  |WHERE provider_id = 'publisher-fixture'""".stripMargin
              )
            }
          yield (attempts, counts, stored)
        }
      yield
        val (attempts, counts, stored) = result
        val accepted = attempts.count(_.isRight)
        val denied = attempts.collect {
          case Left(error: RealtimePersistenceRejected) =>
            error.kind
        }
        assertEquals(accepted, 4)
        assertEquals(denied.size, 12)
        assert(
          denied.forall(
            _ == RealtimePersistenceRejectionKind.VehicleIdentityCapacityExceeded
          )
        )
        assertEquals(counts, (4L, 4L, 4L, 0L))
        assertEquals(stored, 4L)
    }
  }

  test(
    "concurrent replay of one new identity consumes exactly one capacity slot"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          for
            _ <- database.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            )
            _ <- adminStatements(
              fixture,
              """INSERT INTO toolycity.realtime_vehicle_identity_capacity
                    |  (capacity_scope, provider_id, retained_identities)
                    |VALUES ('provider', 'publisher-fixture', 0)
                    |ON CONFLICT ON CONSTRAINT
                    |  realtime_vehicle_identity_capacity_scope_unique DO NOTHING""".stripMargin,
              """INSERT INTO toolycity.realtime_vehicle_identity_capacity
                    |  (capacity_scope, provider_id, namespace_kind, namespace_value,
                    |   retained_identities)
                    |VALUES ('namespace', 'publisher-fixture', 'dataset',
                    |        'publisher-dataset', 0)
                    |ON CONFLICT ON CONSTRAINT
                    |  realtime_vehicle_identity_capacity_scope_unique DO NOTHING""".stripMargin,
              """UPDATE toolycity.realtime_vehicle_identity_capacity
                    |SET capacity_limit = 1""".stripMargin
            )
            now = Instant
              .now()
              .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            duplicateSnapshot = snapshot(
              RealtimePublisherFixtures.datasetId,
              RealtimePublisherFixtures.namespace,
              "concurrent-duplicate-vehicle",
              "concurrent-duplicate-event",
              now.minusSeconds(30L),
              now
            )
            duplicates <- Vector
              .fill(8)(())
              .parTraverse(_ =>
                process(database, duplicateSnapshot, 0L).attempt
              )
            afterDuplicates <- identityCounts(database)
            duplicateRows <- database.transaction { connection =>
              (
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_event_receipt"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_measurement_identity"
                )
              )
            }
            knownUpdate <- process(
              database,
              snapshot(
                RealtimePublisherFixtures.datasetId,
                RealtimePublisherFixtures.namespace,
                "concurrent-duplicate-vehicle",
                "concurrent-duplicate-known-update",
                now.minusSeconds(29L),
                now.plusSeconds(1L)
              ),
              1L
            )
            finalCapacity <- identityCounts(database)
            finalRows <- database.transaction { connection =>
              (
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_event_receipt"
                ),
                scalar(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_measurement_identity"
                )
              )
            }
          yield (
            duplicates,
            afterDuplicates,
            duplicateRows,
            knownUpdate,
            finalCapacity,
            finalRows
          )
        }
      yield
        val (
          duplicates,
          afterDuplicates,
          duplicateRows,
          knownUpdate,
          finalCapacity,
          finalRows
        ) = result
        assertEquals(
          duplicates.count(
            _.exists(_.isInstanceOf[RealtimeProcessingOutcome.Applied])
          ),
          1
        )
        assertEquals(
          duplicates.count(_.exists(_ == RealtimeProcessingOutcome.Duplicate)),
          7
        )
        assertEquals(duplicates.count(_.isLeft), 0)
        assertEquals(afterDuplicates, (1L, 1L, 1L, 0L))
        assertEquals(duplicateRows, (1L, 1L, 1L))
        assert(knownUpdate.isInstanceOf[RealtimeProcessingOutcome.Applied])
        assertEquals(finalCapacity, (1L, 1L, 1L, 0L))
        assertEquals(finalRows, (2L, 2L, 2L))
    }
  }
