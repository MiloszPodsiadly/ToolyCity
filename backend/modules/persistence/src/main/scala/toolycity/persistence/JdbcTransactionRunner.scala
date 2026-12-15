package toolycity.persistence

import cats.effect.{IO, Outcome, Resource}
import cats.effect.std.Semaphore
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import java.sql.{Connection, SQLException}
import javax.sql.DataSource
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.control.NonFatal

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

final class AdvisoryLockCapacityExceeded
    extends RuntimeException("database advisory lock capacity is saturated")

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
    lockDataSource: DataSource,
    lockPermits: Semaphore[IO],
    telemetry: PersistenceTelemetry
):
  def advisoryLock(key: String): Resource[IO, Boolean] =
    Resource
      .makeFull[IO, Unit] { poll =>
        poll {
          lockPermits.acquire.timeoutTo(
            JdbcTransactionRunner.AdvisoryLockWait,
            IO.raiseError(new AdvisoryLockCapacityExceeded)
          )
        }.void
      }(_ => lockPermits.release)
      .flatMap(_ =>
        Resource.make(
          IO.blocking(acquireAdvisorySession(key))
            .flatTap(_ =>
              IO.delay {
                val active = sessionLockConnections.incrementAndGet()
                recordTelemetry(
                  telemetry.sessionLockSnapshot(
                    active,
                    JdbcTransactionRunner.AdvisoryLockConnections
                  )
                )
              }
            )
        ) { case (connection, acquired) =>
          IO.blocking(releaseAdvisorySession(connection, key, acquired))
            .guarantee(IO.delay {
              val active = sessionLockConnections.decrementAndGet()
              recordTelemetry(
                telemetry.sessionLockSnapshot(
                  active,
                  JdbcTransactionRunner.AdvisoryLockConnections
                )
              )
            })
        }
      )
      .map(_._2)

  private val sessionLockConnections = new AtomicInteger(0)

  private def acquireAdvisorySession(
      key: String
  ): (Connection, Boolean) =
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
        try connection.close()
        catch case closeError => error.addSuppressed(closeError)
        throw error

  private def releaseAdvisorySession(
      connection: Connection,
      key: String,
      acquired: Boolean
  ): Unit =
    var failure: Throwable = null
    if acquired then
      try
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
      catch case error => failure = error
    try connection.close()
    catch
      case closeError =>
        if failure == null then failure = closeError
        else failure.addSuppressed(closeError)
    if failure != null then throw failure

  def transaction[A](work: Connection => A): IO[A] =
    IO.monotonic.flatMap { started =>
      val operation = IO.uncancelable { _ =>
        Resource
          .make(
            IO.blocking(pool.getConnection())
              .flatTap(_ => IO.delay(recordPoolSnapshot()))
          )(connection =>
            IO.blocking(connection.close())
              .guarantee(
                IO.delay(recordPoolSnapshot())
              )
          )
          .use(connection => IO.blocking(runTransaction(connection, work)))
      }
      operation.guaranteeCase { outcome =>
        IO.monotonic.flatMap { finished =>
          val result = outcome match
            case Outcome.Succeeded(_) => TelemetryOutcome.Success
            case Outcome.Errored(_)   => TelemetryOutcome.Failure
            case Outcome.Canceled()   => TelemetryOutcome.Canceled
          IO.delay {
            recordPoolSnapshot()
            recordTelemetry(
              telemetry.transactionCompleted(
                result,
                math.max(0L, (finished - started).toNanos)
              )
            )
          }
        }
      }
    }

  private def recordPoolSnapshot(): Unit =
    val bean = pool.getHikariPoolMXBean
    if bean != null then
      recordTelemetry(
        telemetry.poolSnapshot(
          bean.getActiveConnections,
          bean.getIdleConnections,
          bean.getThreadsAwaitingConnection,
          pool.getMaximumPoolSize
        )
      )

  private def recordTelemetry(record: => Unit): Unit =
    try record
    catch case NonFatal(_) => ()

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
  private val AdvisoryLockConnections = 2
  private val AdvisoryLockWait = 5.seconds

  def resource(
      dataSource: DataSource,
      poolName: String,
      maxPoolSize: Int,
      connectionTimeoutMillis: Long,
      validationTimeoutMillis: Long,
      telemetry: PersistenceTelemetry = PersistenceTelemetry.noop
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
      .evalMap(pool =>
        Semaphore[IO](AdvisoryLockConnections).map(
          new JdbcTransactionRunner(pool, dataSource, _, telemetry)
        )
      )
