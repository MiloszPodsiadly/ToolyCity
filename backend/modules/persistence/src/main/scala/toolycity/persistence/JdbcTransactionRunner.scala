package toolycity.persistence

import cats.effect.{IO, Resource}
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import java.sql.{Connection, SQLException}
import javax.sql.DataSource

enum PersistenceFailureKind:
  case ConstraintViolation
  case Authorization
  case TransactionConflict
  case Timeout
  case ConnectionUnavailable
  case DatabaseFailure

final class PersistenceError private (
    val kind: PersistenceFailureKind,
    val sqlState: Option[String],
    cause: SQLException
) extends RuntimeException(
      PersistenceError.message(kind, sqlState),
      cause
    )

object PersistenceError:
  private def message(
      kind: PersistenceFailureKind,
      sqlState: Option[String]
  ): String =
    val state = sqlState.fold("")(value => s"; SQLSTATE $value")
    s"Persistence operation failed (${kind.toString.toLowerCase}$state)"

  private[persistence] def from(error: Throwable): Throwable =
    error match
      case persistenceError: PersistenceError => persistenceError
      case sql: SQLException                  =>
        val state = Option(sql.getSQLState).filter(_.matches("[A-Z0-9]{5}"))
        val kind = state match
          case Some(value) if value.startsWith("23") =>
            PersistenceFailureKind.ConstraintViolation
          case Some(value) if value.startsWith("28") || value == "42501" =>
            PersistenceFailureKind.Authorization
          case Some(value) if value.startsWith("40") =>
            PersistenceFailureKind.TransactionConflict
          case Some("57014" | "55P03" | "57000") =>
            PersistenceFailureKind.Timeout
          case Some(value) if value.startsWith("08") =>
            PersistenceFailureKind.ConnectionUnavailable
          case _ => PersistenceFailureKind.DatabaseFailure
        new PersistenceError(kind, state, sql)
      case other => other

final class JdbcTransactionRunner private (
    pool: HikariDataSource,
    lockDataSource: DataSource
):
  def advisoryLock(key: String): Resource[IO, Boolean] =
    Resource
      .make {
        IO.blocking {
          val connection = lockDataSource.getConnection()
          try
            val statement = connection.prepareStatement(
              "SELECT pg_try_advisory_lock(hashtextextended(?, 0))"
            )
            try
              statement.setString(1, key)
              val result = statement.executeQuery()
              try
                if !result.next() then
                  throw new IllegalStateException(
                    "database advisory lock returned no result"
                  )
                (connection, result.getBoolean(1))
              finally result.close()
            finally statement.close()
          catch
            case error =>
              connection.close()
              throw error
        }
      } { case (connection, acquired) =>
        IO.blocking {
          try
            if acquired then
              val statement = connection.prepareStatement(
                "SELECT pg_advisory_unlock(hashtextextended(?, 0))"
              )
              try
                statement.setString(1, key)
                val result = statement.executeQuery()
                try
                  if !result.next() || !result.getBoolean(1) then
                    throw new IllegalStateException(
                      "database advisory lock could not be released"
                    )
                finally result.close()
              finally statement.close()
          catch
            case error =>
              throw error
          finally connection.close()
        }
      }
      .map(_._2)

  def transaction[A](work: Connection => A): IO[A] =
    IO.uncancelable { _ =>
      Resource
        .make(IO.blocking(pool.getConnection()))(connection =>
          IO.blocking(connection.close())
        )
        .use(connection => IO.blocking(runTransaction(connection, work)))
    }

  private def runTransaction[A](
      connection: Connection,
      work: Connection => A
  ): A =
    var originalState: Option[ConnectionState] = None
    var transactionStarted = false
    var primaryFailure: Throwable = null

    try
      val state = ConnectionState(
        autoCommit = connection.getAutoCommit,
        readOnly = connection.isReadOnly,
        isolation = connection.getTransactionIsolation
      )
      originalState = Some(state)
      connection.setAutoCommit(false)
      transactionStarted = true
      val result = work(connection)
      connection.commit()
      result
    catch
      case error =>
        val mapped = PersistenceError.from(error)
        if transactionStarted then
          try connection.rollback()
          catch case rollbackError => mapped.addSuppressed(rollbackError)
        primaryFailure = mapped
        throw mapped
    finally
      originalState.foreach { state =>
        val restorationErrors = restoreState(connection, state)
        if restorationErrors.nonEmpty then
          primaryFailure match
            case null =>
              val mapped = PersistenceError.from(restorationErrors.head)
              restorationErrors.tail.foreach(mapped.addSuppressed)
              throw mapped
            case failure => restorationErrors.foreach(failure.addSuppressed)
      }

  private def restoreState(
      connection: Connection,
      state: ConnectionState
  ): List[Throwable] =
    val errors = List.newBuilder[Throwable]
    def restore(action: => Unit): Unit =
      try action
      catch case error => errors += error

    restore(connection.setTransactionIsolation(state.isolation))
    restore(connection.setReadOnly(state.readOnly))
    restore(connection.setAutoCommit(state.autoCommit))
    errors.result()

private final case class ConnectionState(
    autoCommit: Boolean,
    readOnly: Boolean,
    isolation: Int
)

object JdbcTransactionRunner:
  def resource(
      dataSource: DataSource,
      poolName: String,
      maxPoolSize: Int,
      connectionTimeoutMillis: Long,
      validationTimeoutMillis: Long
  ): Resource[IO, JdbcTransactionRunner] =
    Resource
      .make(IO.blocking {
        val config = new HikariConfig()
        config.setDataSource(dataSource)
        config.setPoolName(poolName)
        config.setMaximumPoolSize(maxPoolSize)
        config.setMinimumIdle(0)
        config.setConnectionTimeout(connectionTimeoutMillis)
        config.setValidationTimeout(validationTimeoutMillis)
        config.setInitializationFailTimeout(-1L)
        new HikariDataSource(config)
      })(pool => IO.blocking(pool.close()))
      .map(new JdbcTransactionRunner(_, dataSource))
