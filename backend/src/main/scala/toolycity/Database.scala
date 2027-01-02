package toolycity

import cats.effect.{IO, Resource}
import org.flywaydb.core.Flyway
import java.sql.Connection
import scala.concurrent.duration.FiniteDuration
import scala.util.Using
import scala.util.control.NonFatal
import toolycity.persistence.CatalogRepository
import toolycity.persistence.JdbcTransactionRunner
import toolycity.persistence.ScheduleRepository
import toolycity.persistence.ScheduleImportRepository
import toolycity.persistence.RealtimeRepository
import toolycity.persistence.RetentionRepository
import toolycity.persistence.PersistenceTelemetry
import toolycity.persistence.AdvisoryLockSession

private[toolycity] final case class RealtimeProjectionOwnership(
    generation: Long,
    session: AdvisoryLockSession
)

final class Database private (
    transactions: JdbcTransactionRunner,
    timeoutSeconds: Int,
    val maxPoolSize: Int,
    persistenceTelemetry: PersistenceTelemetry,
    val storageAdmission: StorageAdmissionController
):
  val catalog: CatalogRepository = CatalogRepository(transactions)
  val schedules: ScheduleRepository = ScheduleRepository(transactions, catalog)
  val scheduleImports: ScheduleImportRepository =
    ScheduleImportRepository(transactions, schedules)
  val realtime: RealtimeRepository =
    RealtimeRepository(transactions, storageAdmission, schedules)
  val retention: RetentionRepository =
    RetentionRepository(transactions, persistenceTelemetry)

  private[toolycity] def transaction[A](work: Connection => A): IO[A] =
    transactions.transaction(work)

  private[toolycity] def readTransaction[A](
      timeout: FiniteDuration,
      isolationLevel: Int
  )(work: Connection => A): IO[A] =
    transactions.readTransaction(timeout, isolationLevel)(work)

  private[toolycity] def realtimeProjectionOwnership
      : Resource[IO, Option[RealtimeProjectionOwnership]] =
    transactions
      .advisoryLockSession(DatabaseContract.realtimeProjectionAdvisoryLock)
      .evalMap {
        case None          => IO.pure(None)
        case Some(session) =>
          session
            .withConnection { connection =>
              Using.resource(
                connection.prepareStatement(
                  "SELECT toolycity.acquire_realtime_projection_owner_generation()"
                )
              ) { statement =>
                val result = statement.executeQuery()
                try
                  if !result.next() then
                    throw new IllegalStateException(
                      "realtime projection owner generation is unavailable"
                    )
                  result.getLong(1)
                finally result.close()
              }
            }
            .map(generation =>
              Some(RealtimeProjectionOwnership(generation, session))
            )
      }

  private[toolycity] def providerIngestionOwnership: Resource[IO, Boolean] =
    transactions.advisoryLock(DatabaseContract.providerIngestionAdvisoryLock)

  private[toolycity] def warsawStaticScheduleOwnership: Resource[IO, Boolean] =
    transactions.advisoryLock(
      DatabaseContract.warsawStaticScheduleAdvisoryLock
    )

  def ready: IO[Boolean] = transaction { connection =>
    Using.Manager { use =>
      val statement = use(
        connection.prepareStatement(
          s"""SELECT current_setting('server_version_num')::integer,
             |  (SELECT extversion FROM pg_extension WHERE extname = 'postgis'),
             |  EXISTS (
             |    SELECT 1 FROM ${DatabaseContract.schemaName}.flyway_schema_history
             |    WHERE version = ? AND success
             |  ),
             |  EXISTS (
             |    SELECT 1
             |    FROM ${DatabaseContract.schemaName}.realtime_vehicle_identity_capacity
             |    WHERE capacity_scope = 'global'
             |      AND provider_id IS NULL
             |      AND namespace_kind IS NULL
             |      AND namespace_value IS NULL
             |  ),
             |  NOT EXISTS (
             |    SELECT 1
             |    FROM ${DatabaseContract.schemaName}.catalog_provider AS provider
             |    WHERE NOT EXISTS (
             |      SELECT 1
             |      FROM ${DatabaseContract.schemaName}.realtime_vehicle_identity_capacity AS capacity
             |      WHERE capacity.capacity_scope = 'provider'
             |        AND capacity.provider_id = provider.provider_id
             |        AND capacity.namespace_kind IS NULL
             |        AND capacity.namespace_value IS NULL
             |    )
             |  ),
             |  NOT EXISTS (
             |    SELECT 1
             |    FROM ${DatabaseContract.schemaName}.catalog_feed_identity_scope AS identity_scope
             |    WHERE NOT EXISTS (
             |      SELECT 1
             |      FROM ${DatabaseContract.schemaName}.realtime_vehicle_identity_capacity AS capacity
             |      WHERE capacity.capacity_scope = 'namespace'
             |        AND capacity.provider_id = identity_scope.provider_id
             |        AND capacity.namespace_kind = identity_scope.namespace_kind
             |        AND capacity.namespace_value = identity_scope.namespace_value
             |    )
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
      result.getBoolean(3) &&
      result.getBoolean(4) &&
      result.getBoolean(5) &&
      result.getBoolean(6)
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
              config.maxPoolSize,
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
      Using.resource(target.dataSource(credentials).getConnection()) {
        lockConnection =>
          val lockStatement = lockConnection.prepareStatement(
            "SELECT pg_try_advisory_lock(hashtextextended(?, 0))"
          )
          val acquired =
            try
              lockStatement.setString(
                1,
                DatabaseContract.realtimeProjectionAdvisoryLock
              )
              Using.resource(lockStatement.executeQuery()) { result =>
                result.next() && result.getBoolean(1)
              }
            finally lockStatement.close()

          if !acquired then
            throw new IllegalStateException(
              "database migration refused while a realtime projection worker owns the advisory lock"
            )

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
      }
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
