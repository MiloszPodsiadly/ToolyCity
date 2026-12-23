package toolycity

import cats.effect.{IO, Resource}
import org.flywaydb.core.Flyway
import java.sql.Connection
import scala.util.Using
import scala.util.control.NonFatal
import toolycity.persistence.CatalogRepository
import toolycity.persistence.JdbcTransactionRunner
import toolycity.persistence.ScheduleRepository
import toolycity.persistence.ScheduleImportRepository
import toolycity.persistence.RealtimeRepository
import toolycity.persistence.RetentionRepository
import toolycity.persistence.PersistenceTelemetry

final class Database private (
    transactions: JdbcTransactionRunner,
    timeoutSeconds: Int,
    persistenceTelemetry: PersistenceTelemetry,
    val storageAdmission: StorageAdmissionController
):
  val catalog: CatalogRepository = CatalogRepository(transactions)
  val schedules: ScheduleRepository = ScheduleRepository(transactions, catalog)
  val scheduleImports: ScheduleImportRepository =
    ScheduleImportRepository(transactions, schedules)
  val realtime: RealtimeRepository =
    RealtimeRepository(transactions, storageAdmission)
  val retention: RetentionRepository =
    RetentionRepository(transactions, persistenceTelemetry)

  private[toolycity] def transaction[A](work: Connection => A): IO[A] =
    transactions.transaction(work)

  private[toolycity] def realtimeProjectionLease: Resource[IO, Boolean] =
    transactions.advisoryLock("toolycity:realtime-projection-worker")

  def ready: IO[Boolean] = transaction { connection =>
    Using.Manager { use =>
      val statement = use(
        connection.prepareStatement(
          s"""SELECT current_setting('server_version_num')::integer,
             |  (SELECT extversion FROM pg_extension WHERE extname = 'postgis'),
             |  EXISTS (
             |    SELECT 1 FROM ${DatabaseContract.schemaName}.flyway_schema_history
             |    WHERE version = ? AND success
             |  )""".stripMargin
        )
      )
      statement.setString(1, DatabaseContract.requiredSchemaVersion)
      statement.setQueryTimeout(timeoutSeconds)
      val result = use(statement.executeQuery())
      result.next() &&
      DatabaseContract.supportsPostgresVersionNum(result.getInt(1)) &&
      Option(result.getString(2)).exists(
        DatabaseContract.supportsPostgisVersion
      ) &&
      result.getBoolean(3)
    }.get
  }.handleError(_ => false)

object Database:
  def resource(
      config: DatabaseConfig,
      persistenceTelemetry: PersistenceTelemetry = PersistenceTelemetry.noop,
      admissionTelemetry: StorageAdmissionTelemetry =
        StorageAdmissionTelemetry.noop
  ): Resource[IO, Database] =
    val target = config.target
    JdbcTransactionRunner
      .resource(
        target.dataSource(config.credentials),
        poolName = "toolycity-postgres",
        maxPoolSize = config.maxPoolSize,
        connectionTimeoutMillis = target.timeoutSeconds * 1000L,
        validationTimeoutMillis = 500L,
        telemetry = persistenceTelemetry
      )
      .flatMap { transactions =>
        StorageAdmissionController
          .resource(transactions, admissionTelemetry)
          .map { storageAdmission =>
            new Database(
              transactions,
              target.timeoutSeconds,
              persistenceTelemetry,
              storageAdmission
            )
          }
      }

  def migrate(
      target: DatabaseTarget,
      credentials: DatabaseCredentials
  ): IO[Int] =
    (preflight(target, credentials) *> IO.blocking {
      Flyway
        .configure()
        .dataSource(target.dataSource(credentials))
        .defaultSchema(DatabaseContract.schemaName)
        .createSchemas(false)
        .cleanDisabled(true)
        .validateOnMigrate(true)
        .load()
        .migrate()
        .migrationsExecuted
    }).adaptError {
      case rejected: MigrationPreflightRejected =>
        new IllegalStateException(
          s"Database migration rejected: ${rejected.getMessage}"
        )
      case NonFatal(error) =>
        new IllegalStateException(
          s"Database migration failed (${error.getClass.getSimpleName})",
          error
        )
    }

  private def preflight(
      target: DatabaseTarget,
      credentials: DatabaseCredentials
  ): IO[Unit] =
    IO.blocking {
      val dataSource = target.dataSource(credentials)
      Using.Manager { use =>
        val connection = use(dataSource.getConnection())
        val statement = use(
          connection.prepareStatement(
            s"""SELECT current_database(), current_user,
               |  current_setting('server_version_num')::integer,
               |  (SELECT extversion FROM pg_extension WHERE extname = 'postgis'),
               |  (SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = '${DatabaseContract.schemaName}'),
               |  (SELECT rolsuper OR rolcreatedb OR rolcreaterole
               |   FROM pg_roles WHERE rolname = current_user)""".stripMargin
          )
        )
        statement.setQueryTimeout(target.timeoutSeconds)
        val result = use(statement.executeQuery())
        if !result.next() then
          throw new MigrationPreflightRejected("target could not be inspected")

        val rejection = DatabaseContract.targetRejection(
          expectedDatabase = target.name,
          actualDatabase = result.getString(1),
          currentUser = result.getString(2),
          serverVersionNum = result.getInt(3),
          postgisVersion = Option(result.getString(4)),
          schemaOwner = Option(result.getString(5)),
          migrationRoleIsElevated = result.getBoolean(6)
        )
        rejection.foreach(reason =>
          throw new MigrationPreflightRejected(reason)
        )
      }.get
    }

private final class MigrationPreflightRejected(reason: String)
    extends IllegalStateException(reason)
