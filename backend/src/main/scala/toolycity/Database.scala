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
      val statement = use(connection.createStatement())
      statement.setQueryTimeout(timeoutSeconds)
      val result = use(
        statement.executeQuery(
          """SELECT current_setting('server_version_num')::integer / 10000 = 19
          |  AND EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'postgis')
          |  AND EXISTS (
          |    SELECT 1 FROM toolycity.flyway_schema_history
          |    WHERE version = '1' AND success
          |  )""".stripMargin
        )
      )
      result.next() && result.getBoolean(1)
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
    IO.blocking {
      Flyway
        .configure()
        .dataSource(target.dataSource(credentials))
        .defaultSchema("toolycity")
        .createSchemas(false)
        .cleanDisabled(true)
        .load()
        .migrate()
        .migrationsExecuted
    }.adaptError { case NonFatal(error) =>
      new IllegalStateException(
        s"Database migration failed (${error.getClass.getSimpleName})"
      )
    }
