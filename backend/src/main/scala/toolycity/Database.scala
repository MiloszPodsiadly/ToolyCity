package toolycity

import cats.effect.{IO, Resource}
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.flywaydb.core.Flyway
import java.sql.Connection
import scala.util.Using
import scala.util.control.NonFatal

final class Database private (pool: HikariDataSource, timeoutSeconds: Int):
  def transaction[A](work: Connection => A): IO[A] =
    Resource.fromAutoCloseable(IO.blocking(pool.getConnection())).use {
      connection =>
        IO.blocking {
          connection.setAutoCommit(false)
          try
            val result = work(connection)
            connection.commit()
            result
          catch
            case NonFatal(error) =>
              try connection.rollback()
              catch
                case NonFatal(rollbackError) =>
                  error.addSuppressed(rollbackError)
              throw error
        }
    }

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
  def resource(config: DatabaseConfig): Resource[IO, Database] =
    val target = config.target
    val open = IO.blocking {
      val pool = new HikariConfig()
      pool.setDataSource(target.dataSource(config.credentials))
      pool.setPoolName("toolycity-postgres")
      pool.setMaximumPoolSize(config.maxPoolSize)
      pool.setMinimumIdle(0)
      pool.setConnectionTimeout(target.timeoutSeconds * 1000L)
      pool.setValidationTimeout(500L)
      pool.setInitializationFailTimeout(-1L)
      new HikariDataSource(pool)
    }
    Resource.fromAutoCloseable(open).map(new Database(_, target.timeoutSeconds))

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
          s"Database migration failed (${error.getClass.getSimpleName})"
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
