package toolycity

import cats.effect.{IO, Resource}
import java.sql.Connection
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource
import munit.CatsEffectSuite
import org.flywaydb.core.Flyway
import org.flywaydb.core.api.MigrationVersion
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.persistence.{
  JdbcTransactionRunner,
  PersistenceError,
  PersistenceFailureKind,
  PersistenceTelemetry,
  TelemetryOutcome
}
import toolycity.persistence.{RealtimeBrokerPosition, RealtimeEventIdentity}
import toolycity.realtime.{RealtimeEventV1, RealtimePublisherFixtures}

class PostgresSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test(
    "PostgreSQL 19 runs PostGIS and Flyway with distinct roles and real transactions"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val target = fixture.database.target
      val admin = target.dataSource(fixture.admin)
      Database
        .resource(fixture.database.copy(maxPoolSize = 1))
        .use { database =>
          for
            before <- database.ready
            _ = assertEquals(before, false)
            deniedMigration <- Database
              .migrate(target, fixture.database.credentials)
              .attempt
            _ = assert(
              deniedMigration.left.toOption
                .exists(_.getMessage.startsWith("Database migration rejected"))
            )
            _ <- assertNoMigrationArtifacts(admin)
            _ <- executeAsAdmin(admin, "DROP EXTENSION postgis CASCADE")
            missingPostgis <- Database.migrate(target, fixture.migrator).attempt
            _ = assertEquals(
              missingPostgis.left.toOption.map(_.getMessage),
              Some(
                "Database migration rejected: PostGIS version 3.7.x is required"
              )
            )
            _ <- assertNoMigrationArtifacts(admin)
            _ <- executeAsAdmin(admin, "CREATE EXTENSION postgis")
            first <- IntegrationServices.migrate(fixture)
            second <- IntegrationServices.migrate(fixture)
            _ = assertEquals((first, second), (47, 0))
            after <- database.ready
            _ = assertEquals(after, true)
            _ <- Database
              .resource(
                fixture.database,
                persistenceTelemetry = throwingPersistenceTelemetry
              )
              .use(db => db.transaction(_ => ()))
            _ <- database.transaction(checkPostgis)
            deniedDdl <- database
              .transaction(
                execute(_, "CREATE TABLE toolycity.forbidden (id integer)")
              )
              .attempt
            _ = assertSqlState(deniedDdl, "42501")
            _ <- database.transaction(checkApplicationRole)
            _ <- transactionFixture(admin)
              .use(_ => checkTransactions(database, admin))
            _ <- removeRequiredMigration(admin)
            missingRequiredVersion <- database.ready
            _ = assertEquals(missingRequiredVersion, false)
            _ <- IO.blocking(fixture.container.stop())
            disconnected <- database.ready
            _ = assertEquals(disconnected, false)
          yield database
        }
        .flatMap { closed =>
          closed
            .transaction(_ => ())
            .attempt
            .map(result => assert(result.isLeft))
        }
    }
  }

  test("Flyway applies additive fixes cleanly to an existing V13 database") {
    IntegrationServices.postgres.use { fixture =>
      for
        throughV13 <- IO.blocking(
          migrateToV13(fixture.database.target, fixture.migrator)
        )
        _ = assertEquals(throughV13, 13)
        afterV13 <- IntegrationServices.migrate(fixture)
        _ = assertEquals(afterV13, 34)
        ready <- Database.resource(fixture.database).use(_.ready)
        _ = assert(ready)
      yield ()
    }
  }

  test("readiness rejects missing realtime vehicle identity capacity scopes") {
    IntegrationServices.postgres.use { fixture =>
      val admin = fixture.database.target.dataSource(fixture.admin)
      val provider = RealtimePublisherFixtures.metadata.providerId.value
      val namespace = RealtimePublisherFixtures.namespace.value
      val identityScope =
        s"provider_id = '$provider' AND namespace_kind = 'dataset' " +
          s"AND namespace_value = '$namespace'"

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database
          .resource(fixture.database)
          .use(
            _.catalog.registerProviderMetadata(
              RealtimePublisherFixtures.metadata
            )
          )
        initiallyReady <- Database.resource(fixture.database).use(_.ready)
        _ = assert(initiallyReady)
        _ <- executeAsAdmin(
          admin,
          "DELETE FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'global'"
        )
        missingGlobal <- Database.resource(fixture.database).use(_.ready)
        _ = assertEquals(missingGlobal, false)
        _ <- executeAsAdmin(
          admin,
          "INSERT INTO toolycity.realtime_vehicle_identity_capacity " +
            "(capacity_scope, retained_identities, capacity_limit) " +
            "VALUES ('global', 0, 100000)"
        )
        _ <- executeAsAdmin(
          admin,
          "DELETE FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'provider' AND provider_id = '" +
            provider + "'"
        )
        missingProvider <- Database.resource(fixture.database).use(_.ready)
        _ = assertEquals(missingProvider, false)
        _ <- executeAsAdmin(
          admin,
          "INSERT INTO toolycity.realtime_vehicle_identity_capacity " +
            "(capacity_scope, provider_id, retained_identities) VALUES ('provider', '" +
            provider + "', 0)"
        )
        _ <- executeAsAdmin(
          admin,
          "DELETE FROM toolycity.realtime_vehicle_identity_capacity " +
            "WHERE capacity_scope = 'namespace' AND " + identityScope
        )
        missingNamespace <- Database.resource(fixture.database).use(_.ready)
        _ = assertEquals(missingNamespace, false)
      yield ()
    }
  }

  test("receipt capacity migration upgrades an existing V25 database") {
    IntegrationServices.postgres.use { fixture =>
      for
        throughV25 <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "25")
        )
        _ = assertEquals(throughV25, 25)
        afterV25 <- IntegrationServices.migrate(fixture)
        _ = assertEquals(afterV25, 22)
        ready <- Database.resource(fixture.database).use(_.ready)
        budget <- Database
          .resource(fixture.database)
          .use(_.transaction { connection =>
            Using.resource(
              connection.prepareStatement(
                """SELECT retained_vehicle_rows, retained_trip_update_rows,
                |       retained_service_alert_rows,
                |       retained_terminal_rejection_rows
                |FROM toolycity.realtime_receipt_budget
                |WHERE shard_id = 0""".stripMargin
              )
            ) { statement =>
              val result = statement.executeQuery()
              try
                if !result.next() then
                  throw new IllegalStateException(
                    "receipt budget row is missing"
                  )
                (
                  result.getInt(1),
                  result.getInt(2),
                  result.getInt(3),
                  result.getInt(4)
                )
              finally result.close()
            }
          })
        _ = assert(ready)
        _ = assertEquals(budget, (0, 0, 0, 0))
      yield ()
    }
  }

  test(
    "receipt shard foreign keys no longer lock mutable capacity rows"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val target = fixture.database.target
      val admin = target.dataSource(fixture.admin)
      val preservedOffset = 9000000000000000000L
      for
        throughV44 <- IO.blocking(
          migrateToVersion(target, fixture.migrator, "44")
        )
        _ = assert(throughV44 > 0)
        _ <- executeAsAdmin(
          admin,
          """UPDATE toolycity.realtime_receipt_budget
            |SET retained_rows = 1,
            |    retained_bytes = 1024,
            |    retained_terminal_rejection_rows = 1
            |WHERE shard_id = 0""".stripMargin
        )
        _ <- executeAsAdmin(
          admin,
          s"""INSERT INTO toolycity.realtime_terminal_rejection
             |  (topic, partition_id, offset_value, category, payload_digest,
             |   expires_at, capacity_shard)
             |VALUES ('toolycity.vehicle.observed.v1', 0, $preservedOffset,
             |        'migration_probe', repeat('a', 64),
             |        clock_timestamp() + interval '1 hour', 0)""".stripMargin
        )
        migrated <- IO.blocking(
          migrateToVersion(target, fixture.migrator, "45")
        )
        budget <- Database
          .resource(fixture.database)
          .use(_.transaction { connection =>
            Using.resource(
              connection.prepareStatement(
                """SELECT retained_rows, retained_bytes,
                |       retained_terminal_rejection_rows
                |FROM toolycity.realtime_receipt_budget WHERE shard_id = 0""".stripMargin
              )
            ) { statement =>
              Using.resource(statement.executeQuery()) { result =>
                if !result.next() then
                  throw new IllegalStateException(
                    "receipt budget row is missing"
                  )
                (result.getInt(1), result.getLong(2), result.getInt(3))
              }
            }
          })
        migrationState <- IO.blocking {
          Using.resource(admin.getConnection()) { connection =>
            (
              scalarLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_receipt_shard"
              ),
              scalarLong(
                connection,
                """SELECT count(*) FROM toolycity.realtime_terminal_rejection
                |WHERE offset_value = 9000000000000000000""".stripMargin
              ),
              scalarLong(
                connection,
                """SELECT count(*) FROM pg_constraint
                |WHERE contype = 'f'
                |  AND conrelid IN (
                |    'toolycity.realtime_measurement_identity'::regclass,
                |    'toolycity.realtime_event_receipt'::regclass,
                |    'toolycity.realtime_terminal_rejection'::regclass
                |  )
                |  AND confrelid = 'toolycity.realtime_receipt_shard'::regclass""".stripMargin
              ),
              scalarLong(
                connection,
                """SELECT count(*) FROM pg_constraint
                |WHERE contype = 'f'
                |  AND conrelid IN (
                |    'toolycity.realtime_measurement_identity'::regclass,
                |    'toolycity.realtime_event_receipt'::regclass,
                |    'toolycity.realtime_terminal_rejection'::regclass
                |  )
                |  AND confrelid = 'toolycity.realtime_receipt_budget'::regclass""".stripMargin
              ),
              scalarLong(
                connection,
                """SELECT CASE WHEN has_column_privilege(
                |  'toolycity_app',
                |  'toolycity.realtime_receipt_shard',
                |  'shard_id',
                |  'REFERENCES'
                |) THEN 1 ELSE 0 END""".stripMargin
              )
            )
          }
        }
        lockFreeInsert <- IO.blocking {
          Using.resource(admin.getConnection()) { budgetConnection =>
            Using.resource(admin.getConnection()) { receiptConnection =>
              budgetConnection.setAutoCommit(false)
              receiptConnection.setAutoCommit(false)
              try
                Using.resource(
                  budgetConnection.prepareStatement(
                    """SELECT shard_id
                      |FROM toolycity.realtime_receipt_budget
                      |WHERE shard_id = 0 FOR UPDATE""".stripMargin
                  )
                ) { statement =>
                  Using.resource(statement.executeQuery()) { result =>
                    if !result.next() then
                      throw new IllegalStateException(
                        "receipt budget row is missing"
                      )
                  }
                }
                Using.resource(
                  receiptConnection.prepareStatement(
                    "SET LOCAL lock_timeout = '1s'"
                  )
                )(_.execute())
                Using.resource(
                  receiptConnection.prepareStatement(
                    """INSERT INTO toolycity.realtime_terminal_rejection
                      |  (topic, partition_id, offset_value, category,
                      |   payload_digest, expires_at, capacity_shard)
                      |VALUES ('toolycity.vehicle.observed.v1', 0,
                      |        9000000000000000001, 'fk_lock_probe',
                      |        repeat('b', 64),
                      |        clock_timestamp() + interval '1 hour', 0)""".stripMargin
                  )
                )(_.executeUpdate())
                true
              finally
                receiptConnection.rollback()
                budgetConnection.rollback()
            }
          }
        }
      yield
        assertEquals(migrated, 1)
        assertEquals(budget, (1, 1024L, 1))
        assertEquals(migrationState, (16L, 1L, 3L, 0L, 1L))
        assert(lockFreeInsert)
    }
  }

  test(
    "TC-005 vehicle projection revisions migrate from zero without fake freshness"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val now = java.time.Instant
        .now()
        .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        .minusSeconds(10L)
      for
        throughV22 <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "22")
        )
        _ = assertEquals(throughV22, 22)
        _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
        _ <- Database
          .resource(fixture.database)
          .use(
            _.catalog
              .registerProviderMetadata(RealtimePublisherFixtures.metadata)
          )
        _ <- seedTc005VehicleState(
          fixture.database.target.dataSource(fixture.admin),
          now
        )
        throughV26 <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "26")
        )
        _ = assertEquals(throughV26, 4)
        preUpgradeRevisions <- Database
          .resource(fixture.database)
          .use(_.transaction { connection =>
            scalarLong(
              connection,
              """SELECT count(*) FROM toolycity.realtime_latest_vehicle_state
                |WHERE provider_id = 'publisher-fixture' AND projection_revision = 0""".stripMargin
            )
          })
        _ = assertEquals(preUpgradeRevisions, 3L)
        finalMigration <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "28")
        )
        _ = assertEquals(finalMigration, 2)
        ownershipMigration <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "29")
        )
        _ = assertEquals(ownershipMigration, 1)
        ownerLockMigration <- IO.blocking(
          migrateToVersion(fixture.database.target, fixture.migrator, "30")
        )
        _ = assertEquals(ownerLockMigration, 1)
        throughCurrent <- IntegrationServices.migrate(fixture)
        _ = assertEquals(throughCurrent, 17)
        _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            migrated <- database.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  """SELECT vehicle_id, state.projection_revision,
                    |       intent.projection_revision
                    |FROM toolycity.realtime_latest_vehicle_state AS state
                    |LEFT JOIN toolycity.realtime_projection_intent AS intent
                    |  USING (provider_id, namespace_kind, namespace_value, vehicle_id)
                    |WHERE state.provider_id = 'publisher-fixture'
                    |ORDER BY state.vehicle_id""".stripMargin
                )
              ) { statement =>
                Using.resource(statement.executeQuery()) { result =>
                  val rows = Vector.newBuilder[(String, Long, Option[Long])]
                  while result.next() do
                    rows += ((
                      result.getString(1),
                      result.getLong(2),
                      Option(result.getObject(3)).map(_ => result.getLong(3))
                    ))
                  rows.result()
                }
              }
            }
            ready <- database.ready
            _ <- IO {
              assert(ready)
              assertEquals(
                migrated,
                Vector(
                  ("legacy-fresh-position", 1L, Some(1L)),
                  ("legacy-fresh-status", 1L, Some(1L)),
                  ("legacy-stale", 0L, None)
                )
              )
            }
            updateAt = now.plusSeconds(2L)
            updateSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
              updateAt,
              updateAt.plusSeconds(1L),
              vehicleValue = "legacy-fresh-position"
            )
            updateEvent = RealtimeEventV1
              .fromSnapshot(updateSnapshot)
              .fold(
                rejection =>
                  throw new IllegalArgumentException(
                    s"invalid TC-005 update fixture: $rejection"
                  ),
                _.head
              )
            updateOutcome <- database.realtime.processVehicleEvent(
              updateSnapshot,
              RealtimeEventIdentity(
                updateEvent.eventId,
                updateEvent.logicalMeasurementId,
                updateEvent.logicalEvidenceFingerprint,
                RealtimeBrokerPosition(
                  "toolycity.vehicle.observed.v1",
                  0,
                  0L,
                  Some(updateAt.plusSeconds(1L))
                )
              )
            )
            nextRevision <- database.transaction { connection =>
              scalarLong(
                connection,
                """SELECT projection_revision
                  |FROM toolycity.realtime_latest_vehicle_state
                  |WHERE provider_id = 'publisher-fixture'
                  |  AND vehicle_id = 'legacy-fresh-position'""".stripMargin
              )
            }
            _ <- IO {
              assert(
                updateOutcome.isInstanceOf[
                  toolycity.persistence.RealtimeProcessingOutcome.Applied
                ]
              )
              assertEquals(nextRevision, 2L)
            }
          yield ()
        }
      yield ()
    }
  }

  private def migrateToV13(
      target: DatabaseTarget,
      credentials: DatabaseCredentials
  ): Int = migrateToVersion(target, credentials, "13")

  private def migrateToVersion(
      target: DatabaseTarget,
      credentials: DatabaseCredentials,
      version: String
  ): Int =
    val configuration = Flyway
      .configure()
      .dataSource(target.dataSource(credentials))
      .defaultSchema(DatabaseContract.schemaName)
      .createSchemas(false)
      .cleanDisabled(true)
      .validateOnMigrate(true)
    configuration.target(MigrationVersion.fromVersion(version))
    configuration.load().migrate().migrationsExecuted

  private def seedTc005VehicleState(
      admin: DataSource,
      now: java.time.Instant
  ): IO[Unit] =
    IO.blocking {
      Using.resource(admin.getConnection()) { connection =>
        val scopeId = scalarLong(
          connection,
          """SELECT scope_id
            |FROM toolycity.catalog_feed_identity_scope
            |WHERE provider_id = 'publisher-fixture'
            |  AND feed_id = 'publisher-vehicles'
            |  AND namespace_kind = 'dataset'
            |  AND namespace_value = 'publisher-dataset'""".stripMargin
        )
        val staleAt = now.minusSeconds(600L)
        val vehicles = Vector(
          ("legacy-fresh-position", now, Option.empty[java.time.Instant]),
          ("legacy-fresh-status", staleAt, Some(now)),
          ("legacy-stale", staleAt, Option.empty[java.time.Instant])
        )

        def ensurePartition(receivedAt: java.time.Instant): Unit =
          Using.resource(
            connection.prepareStatement(
              "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
            )
          ) { statement =>
            statement.setTimestamp(1, java.sql.Timestamp.from(receivedAt))
            Using.resource(statement.executeQuery()) { result =>
              assert(result.next() && result.getBoolean(1))
            }
          }

        def insertIdentity(
            vehicleId: String,
            receivedAt: java.time.Instant
        ): Unit =
          Using.resource(
            connection.prepareStatement(
              """INSERT INTO toolycity.realtime_vehicle_identity
                |  (provider_id, namespace_kind, namespace_value,
                |   dataset_namespace_id, vehicle_id, first_received_at,
                |   last_received_at)
                |VALUES ('publisher-fixture', 'dataset', 'publisher-dataset',
                |        'publisher-dataset', ?, ?, ?)""".stripMargin
            )
          ) { statement =>
            statement.setString(1, vehicleId)
            statement.setTimestamp(2, java.sql.Timestamp.from(receivedAt))
            statement.setTimestamp(3, java.sql.Timestamp.from(now))
            statement.executeUpdate()
          }

        def insertObservation(
            vehicleId: String,
            receivedAt: java.time.Instant,
            observationId: java.util.UUID
        ): Unit =
          ensurePartition(receivedAt)
          Using.resource(
            connection.prepareStatement(
              """INSERT INTO toolycity.realtime_vehicle_observations
                |  (received_at, observation_id, provider_id, dataset_id,
                |   feed_id, feed_scope_id, scope_namespace_kind,
                |   scope_namespace_value, capability, admission_purpose,
                |   snapshot_mode, snapshot_completeness, snapshot_received_at,
                |   source_identity_evidence, observed_at, freshness_relation,
                |   freshness_delta_microseconds, payload_kind, position,
                |   position_evidence, vehicle_namespace_kind,
                |   vehicle_namespace_value, vehicle_id)
                |VALUES (?, ?, 'publisher-fixture', 'publisher-dataset',
                |        'publisher-vehicles', ?, 'dataset', 'publisher-dataset',
                |        'vehicle_positions', 'production', 'full', 'complete',
                |        ?, 'no_stable_id', ?, 'at_or_before_receipt', 0,
                |        'positioned', ST_SetSRID(ST_MakePoint(21.01, 52.25), 4326),
                |        'observed', 'dataset', 'publisher-dataset', ?)""".stripMargin
            )
          ) { statement =>
            statement.setTimestamp(1, java.sql.Timestamp.from(receivedAt))
            statement.setObject(2, observationId)
            statement.setLong(3, scopeId)
            statement.setTimestamp(4, java.sql.Timestamp.from(receivedAt))
            statement.setTimestamp(5, java.sql.Timestamp.from(receivedAt))
            statement.setString(6, vehicleId)
            statement.executeUpdate()
          }

        vehicles.foreach { case (vehicleId, positionAt, statusAt) =>
          val positionObservationId = java.util.UUID.randomUUID()
          val statusObservationId =
            statusAt.map(_ => java.util.UUID.randomUUID())
          insertIdentity(vehicleId, positionAt)
          insertObservation(vehicleId, positionAt, positionObservationId)
          statusAt.zip(statusObservationId).foreach { case (receivedAt, id) =>
            insertObservation(vehicleId, receivedAt, id)
          }
          Using.resource(
            connection.prepareStatement(
              """INSERT INTO toolycity.realtime_latest_vehicle_state
                |  (provider_id, namespace_kind, namespace_value, vehicle_id,
                |   position, position_observed_at, position_evidence,
                |   position_received_at, position_observation_id,
                |   position_dataset_id, status_observed_at, status_received_at,
                |   status_observation_id)
                |VALUES ('publisher-fixture', 'dataset', 'publisher-dataset', ?,
                |        ST_SetSRID(ST_MakePoint(21.01, 52.25), 4326), ?,
                |        'observed', ?, ?, 'publisher-dataset', ?, ?, ?)""".stripMargin
            )
          ) { statement =>
            statement.setString(1, vehicleId)
            statement.setTimestamp(2, java.sql.Timestamp.from(positionAt))
            statement.setTimestamp(3, java.sql.Timestamp.from(positionAt))
            statement.setObject(4, positionObservationId)
            statusAt match
              case Some(receivedAt) =>
                statement.setTimestamp(5, java.sql.Timestamp.from(receivedAt))
                statement.setTimestamp(6, java.sql.Timestamp.from(receivedAt))
                statement.setObject(7, statusObservationId.get)
              case None =>
                statement.setNull(5, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
                statement.setNull(6, java.sql.Types.TIMESTAMP_WITH_TIMEZONE)
                statement.setNull(7, java.sql.Types.OTHER)
            statement.executeUpdate()
          }
        }
      }
    }

  private def scalarLong(connection: Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("scalar query returned no row")
        result.getLong(1)
      }
    }

  private def transactionFixture(admin: DataSource): Resource[IO, Unit] =
    def sql(command: String): IO[Unit] =
      IO.blocking(Using.resource(admin.getConnection())(execute(_, command)))

    Resource
      .make(sql("CREATE SCHEMA tc001_transaction_test")) { _ =>
        sql("DROP SCHEMA tc001_transaction_test CASCADE")
      }
      .evalTap { _ =>
        sql(
          """CREATE TABLE tc001_transaction_test.fixture (id integer PRIMARY KEY);
          |GRANT USAGE ON SCHEMA tc001_transaction_test TO toolycity_app;
          |GRANT SELECT, INSERT ON tc001_transaction_test.fixture TO toolycity_app""".stripMargin
        )
      }

  private def executeAsAdmin(admin: DataSource, sql: String): IO[Unit] =
    IO.blocking(Using.resource(admin.getConnection())(execute(_, sql)))

  private val throwingPersistenceTelemetry: PersistenceTelemetry =
    new PersistenceTelemetry:
      def transactionCompleted(
          outcome: TelemetryOutcome,
          elapsedNanos: Long
      ): Unit = throw new IllegalStateException("test telemetry failure")

      def poolSnapshot(
          active: Int,
          idle: Int,
          pending: Int,
          maximum: Int
      ): Unit = throw new IllegalStateException("test telemetry failure")

      def sessionLockSnapshot(active: Int, maximum: Int): Unit =
        throw new IllegalStateException("test telemetry failure")

      def retentionCompleted(
          outcome: TelemetryOutcome,
          deletedRows: Long,
          elapsedNanos: Long
      ): Unit = throw new IllegalStateException("test telemetry failure")

  private def assertNoMigrationArtifacts(admin: DataSource): IO[Unit] =
    IO.blocking {
      Using.resource(admin.getConnection()) { connection =>
        Using.Manager { use =>
          val statement = use(connection.createStatement())
          val result = use(
            statement.executeQuery(
              """SELECT to_regclass('toolycity.flyway_schema_history') IS NULL,
                |  (SELECT count(*)::int FROM pg_tables WHERE schemaname = 'toolycity')""".stripMargin
            )
          )
          assert(result.next())
          assert(result.getBoolean(1))
          assertEquals(result.getInt(2), 0)
        }.get
      }
    }

  private def removeRequiredMigration(admin: DataSource): IO[Unit] =
    IO.blocking {
      Using.resource(admin.getConnection()) { connection =>
        Using.resource(
          connection.prepareStatement(
            s"DELETE FROM ${DatabaseContract.schemaName}.flyway_schema_history WHERE version = ?"
          )
        ) { statement =>
          statement.setString(1, DatabaseContract.requiredSchemaVersion)
          assertEquals(statement.executeUpdate(), 1)
        }
      }
    }

  private def checkTransactions(
      database: Database,
      admin: DataSource
  ): IO[Unit] =
    for
      readState <- database.readTransaction(
        2.seconds,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        (
          connection.getAutoCommit,
          connection.isReadOnly,
          connection.getTransactionIsolation,
          scalarString(
            connection,
            "SELECT current_setting('transaction_read_only')"
          ),
          scalarString(
            connection,
            "SELECT current_setting('transaction_isolation')"
          )
        )
      }
      _ <- IO {
        assertEquals(
          readState,
          (
            false,
            true,
            Connection.TRANSACTION_REPEATABLE_READ,
            "on",
            "repeatable read"
          )
        )
      }
      _ <- database.transaction { connection =>
        assert(!connection.getAutoCommit)
        connection.setTransactionIsolation(Connection.TRANSACTION_SERIALIZABLE)
        connection.setReadOnly(true)
        execute(connection, "SELECT 1")
      }
      _ <- database.transaction { connection =>
        assert(!connection.getAutoCommit)
        assert(!connection.isReadOnly)
        assertEquals(
          connection.getTransactionIsolation,
          Connection.TRANSACTION_READ_COMMITTED
        )
      }
      _ <- database.transaction(
        execute(_, "INSERT INTO tc001_transaction_test.fixture VALUES (1)")
      )
      forcedRollback <- database.transaction { connection =>
        execute(
          connection,
          "INSERT INTO tc001_transaction_test.fixture VALUES (2)"
        )
        throw new IllegalStateException("trigger rollback")
      }.attempt
      _ = assert(forcedRollback.isLeft)
      ids <- database.transaction { connection =>
        Using.Manager { use =>
          val statement = use(connection.createStatement())
          val rows = use(
            statement.executeQuery(
              "SELECT id FROM tc001_transaction_test.fixture ORDER BY id"
            )
          )
          Iterator
            .continually(rows.next())
            .takeWhile(identity)
            .map(_ => rows.getInt(1))
            .toList
        }.get
      }
      _ = assertEquals(ids, List(1))
      timedOut <- database
        .readTransaction(200.millis, Connection.TRANSACTION_REPEATABLE_READ) {
          connection =>
            executeReadQuery(connection, "SELECT pg_sleep(5)")
        }
        .attempt
      _ <- IO(assert(timedOut.isLeft))
      started = new CountDownLatch(1)
      backendPid = new AtomicLong(-1L)
      queryFiber <- database
        .readTransaction(30.seconds, Connection.TRANSACTION_REPEATABLE_READ) {
          connection =>
            backendPid.set(
              scalarLong(connection, "SELECT pg_backend_pid()")
            )
            started.countDown()
            executeReadQuery(
              connection,
              "SELECT pg_sleep(30) /* tc008_static_read_cancel */"
            )
        }
        .start
      queryStarted <- IO.blocking(started.await(5L, TimeUnit.SECONDS))
      _ <- IO(assert(queryStarted))
      _ <- waitForReadQuery(admin, backendPid.get(), expectedActive = true)
      _ <- queryFiber.cancel.timeout(5.seconds)
      _ <- waitForReadQuery(admin, backendPid.get(), expectedActive = false)
      followUpRead <- database.readTransaction(
        2.seconds,
        Connection.TRANSACTION_REPEATABLE_READ
      )(connection => scalarLong(connection, "SELECT 1"))
      _ <- IO(assertEquals(followUpRead, 1L))
      _ <- database.transaction(
        execute(_, "INSERT INTO tc001_transaction_test.fixture VALUES (3)")
      )
      afterCanceledRead <- database.transaction { connection =>
        scalarLong(
          connection,
          "SELECT count(*) FROM tc001_transaction_test.fixture"
        )
      }
      _ <- IO(assertEquals(afterCanceledRead, 2L))
    yield ()

  private def waitForReadQuery(
      admin: DataSource,
      backendPid: Long,
      expectedActive: Boolean
  ): IO[Unit] =
    def isActive: IO[Boolean] = IO.blocking {
      Using.resource(admin.getConnection()) { connection =>
        Using.resource(
          connection.prepareStatement(
            """SELECT EXISTS (
              |  SELECT 1 FROM pg_stat_activity
              |  WHERE pid = ? AND state = 'active'
              |    AND query LIKE '%tc008_static_read_cancel%'
              |)""".stripMargin
          )
        ) { statement =>
          statement.setLong(1, backendPid)
          Using.resource(statement.executeQuery()) { result =>
            result.next() && result.getBoolean(1)
          }
        }
      }
    }

    def loop: IO[Unit] =
      isActive.flatMap { active =>
        if active == expectedActive then IO.unit
        else IO.sleep(10.millis) *> loop
      }

    loop.timeout(5.seconds)

  private def executeReadQuery(connection: Connection, sql: String): Unit =
    val statement = connection.createStatement()
    JdbcTransactionRunner.registerReadStatement(statement)
    try
      Using.resource(statement) { query =>
        Using.resource(query.executeQuery(sql))(_ => ())
      }
    finally JdbcTransactionRunner.clearReadStatement(statement)

  private def scalarString(connection: Connection, sql: String): String =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("scalar query returned no row")
        result.getString(1)
      }
    }

  private def checkPostgis(connection: Connection): Unit =
    Using.Manager { use =>
      val statement = use(connection.createStatement())
      val row = use(
        statement.executeQuery(
          """SELECT 1, current_setting('server_version'), current_setting('server_version_num')::int,
          |  extversion,
          |  ST_DWithin(ST_SetSRID(ST_Point(21.00, 52.22), 4326)::geography,
          |             ST_SetSRID(ST_Point(21.01, 52.22), 4326)::geography, 1000),
          |  ST_DWithin(ST_SetSRID(ST_Point(21.00, 52.22), 4326)::geography,
          |             ST_SetSRID(ST_Point(21.01, 52.22), 4326)::geography, 100)
          |FROM pg_extension WHERE extname = 'postgis'""".stripMargin
        )
      )
      assert(row.next())
      assertEquals(row.getInt(1), 1)
      println(s"PostgreSQL ${row.getString(2)}, PostGIS ${row.getString(4)}")
      assertEquals(row.getInt(3) / 10000, 19)
      assertEquals(row.getString(4), "3.7.0")
      assert(row.getBoolean(5))
      assert(!row.getBoolean(6))
    }.get

  private def checkApplicationRole(connection: Connection): Unit =
    Using.Manager { use =>
      val statement = use(connection.createStatement())
      val row = use(
        statement.executeQuery(
          """SELECT current_user, rolsuper, rolcreatedb, rolcreaterole
          |FROM pg_roles WHERE rolname = current_user""".stripMargin
        )
      )
      assert(row.next())
      assertEquals(row.getString(1), "toolycity_app")
      assert(!row.getBoolean(2) && !row.getBoolean(3) && !row.getBoolean(4))
    }.get

  private def execute(connection: Connection, sql: String): Unit =
    Using.resource(connection.createStatement())(_.execute(sql))
    ()

  private def assertSqlState(
      result: Either[Throwable, Unit],
      expected: String
  ): Unit =
    result match
      case Left(error: PersistenceError) =>
        assertEquals(error.sqlState, Some(expected))
        assertEquals(error.kind, PersistenceFailureKind.Authorization)
      case _ => fail("Expected PostgreSQL permission error")
