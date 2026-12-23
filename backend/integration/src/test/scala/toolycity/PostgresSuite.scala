package toolycity

import cats.effect.{IO, Resource}
import java.sql.Connection
import javax.sql.DataSource
import munit.CatsEffectSuite
import org.flywaydb.core.Flyway
import org.flywaydb.core.api.MigrationVersion
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.persistence.{
  PersistenceError,
  PersistenceFailureKind,
  PersistenceTelemetry,
  TelemetryOutcome
}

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
            _ = assertEquals((first, second), (26, 0))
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
            _ <- transactionFixture(admin).use(_ => checkTransactions(database))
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
        _ = assertEquals(afterV13, 13)
        ready <- Database.resource(fixture.database).use(_.ready)
        _ = assert(ready)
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
        _ = assertEquals(afterV25, 1)
        ready <- Database.resource(fixture.database).use(_.ready)
        budget <- Database.resource(fixture.database).use(_.transaction { connection =>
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
                throw new IllegalStateException("receipt budget row is missing")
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

  private def checkTransactions(database: Database): IO[Unit] =
    for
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
    yield ()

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
