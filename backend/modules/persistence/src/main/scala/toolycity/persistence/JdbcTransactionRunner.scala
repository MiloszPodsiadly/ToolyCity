package toolycity.persistence

import cats.effect.{IO, Outcome, Resource}
import cats.effect.std.Semaphore
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import java.sql.{Connection, SQLException, Statement}
import javax.sql.DataSource
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.ForkJoinPool
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.*
import scala.util.control.NonFatal

trait AdvisoryLockSession:
  def isHealthy: IO[Boolean]
  private[toolycity] def backendPid: IO[Int]
  private[toolycity] def withConnection[A](work: Connection => A): IO[A]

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
    advisoryLocks(Vector(key))

  def advisoryLocks(keys: Vector[String]): Resource[IO, Boolean] =
    if keys == null || keys.isEmpty || keys.size > 2 || keys.exists(key =>
        key == null || key.isEmpty
      )
    then
      Resource.eval(
        IO.raiseError(new IllegalArgumentException("invalid advisory lock set"))
      )
    else advisorySession(keys).map(_.acquired)

  def advisoryLockSession(
      key: String
  ): Resource[IO, Option[AdvisoryLockSession]] =
    if key == null || key.isEmpty then
      Resource.eval(
        IO.raiseError(new IllegalArgumentException("invalid advisory lock set"))
      )
    else
      advisorySession(Vector(key)).map { state =>
        Option.when(state.acquired) {
          new AdvisoryLockSession:
            def isHealthy: IO[Boolean] = IO.blocking {
              try state.connection.isValid(1)
              catch case NonFatal(_) => false
            }

            private[toolycity] def withConnection[A](
                work: Connection => A
            ): IO[A] = IO.blocking(work(state.connection))

            private[toolycity] def backendPid: IO[Int] = IO.blocking {
              val statement = state.connection.prepareStatement(
                "SELECT pg_backend_pid()"
              )
              try
                val result = statement.executeQuery()
                try
                  if !result.next() then
                    throw new IllegalStateException(
                      "advisory lock session returned no backend pid"
                    )
                  result.getInt(1)
                finally result.close()
              finally statement.close()
            }
        }
      }

  private final case class AdvisorySessionState(
      connection: Connection,
      acquiredKeys: Vector[String],
      acquired: Boolean
  )

  private def advisorySession(
      keys: Vector[String]
  ): Resource[IO, AdvisorySessionState] =
    val orderedKeys = keys.distinct.sorted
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
          IO.blocking(acquireAdvisorySession(orderedKeys))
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
        ) { case (connection, acquiredKeys, _) =>
          IO.blocking(releaseAdvisorySession(connection, acquiredKeys))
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
      .map { case (connection, acquiredKeys, acquired) =>
        AdvisorySessionState(connection, acquiredKeys, acquired)
      }

  private val sessionLockConnections = new AtomicInteger(0)

  private def acquireAdvisorySession(
      keys: Vector[String]
  ): (Connection, Vector[String], Boolean) =
    val connection = lockDataSource.getConnection()
    try
      val statement = connection.prepareStatement(
        "SELECT pg_try_advisory_lock(hashtextextended(?, 0))"
      )
      try
        val acquired = Vector.newBuilder[String]
        var index = 0
        var complete = true
        while index < keys.size && complete do
          statement.setString(1, keys(index))
          val result = statement.executeQuery()
          try
            if !result.next() then
              throw new IllegalStateException(
                "database advisory lock returned no result"
              )
            complete = result.getBoolean(1)
            if complete then acquired += keys(index)
          finally result.close()
          index += 1
        (connection, acquired.result(), complete)
      finally statement.close()
    catch
      case error =>
        try connection.close()
        catch case closeError => error.addSuppressed(closeError)
        throw error

  private def releaseAdvisorySession(
      connection: Connection,
      acquiredKeys: Vector[String]
  ): Unit =
    var failure: Throwable = null
    val connectionUnavailable = (error: Throwable) =>
      error match
        case sql: SQLException =>
          Option(sql.getSQLState).exists(state =>
            state.startsWith("08") ||
              Set("57P01", "57P02", "57P03").contains(state)
          )
        case _ => false

    val canRelease =
      try !connection.isClosed
      catch case NonFatal(_) => false

    if acquiredKeys.nonEmpty && canRelease then
      try
        val statement = connection.prepareStatement(
          "SELECT pg_advisory_unlock(hashtextextended(?, 0))"
        )
        try
          acquiredKeys.reverse.foreach { key =>
            try
              statement.setString(1, key)
              val result = statement.executeQuery()
              try
                if !result.next() || !result.getBoolean(1) then
                  throw new IllegalStateException(
                    "database advisory lock could not be released"
                  )
              finally result.close()
            catch
              case error =>
                if !connectionUnavailable(error) then
                  if failure == null then failure = error
                  else failure.addSuppressed(error)
          }
        finally statement.close()
      catch
        case error =>
          if !connectionUnavailable(error) then
            if failure == null then failure = error
            else failure.addSuppressed(error)
    try connection.close()
    catch
      case closeError =>
        if !connectionUnavailable(closeError) then
          if failure == null then failure = closeError
          else failure.addSuppressed(closeError)
    if failure != null then throw failure

  def transaction[A](work: Connection => A): IO[A] =
    IO.monotonic.flatMap { started =>
      val operation = IO.uncancelable { _ =>
        Resource
          .make(
            measuredStage("database_connection_acquire")(
              IO.blocking(pool.getConnection())
            )
              .flatTap(_ => IO.delay(recordPoolSnapshot()))
          )(connection =>
            IO.blocking(connection.close())
              .guarantee(
                IO.delay(recordPoolSnapshot())
              )
          )
          .use(connection =>
            IO.blocking(
              runTransactionWithRetry(
                connection,
                work,
                JdbcTransactionRunner.TransactionConflictRetries
              )
            )
          )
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

  private def runTransactionWithRetry[A](
      connection: Connection,
      work: Connection => A,
      retriesRemaining: Int
  ): A =
    try runTransaction(connection, work)
    catch
      case error: PersistenceError
          if error.kind == PersistenceFailureKind.TransactionConflict &&
            retriesRemaining > 0 =>
        runTransactionWithRetry(connection, work, retriesRemaining - 1)

  /** Runs bounded, read-only evidence work without changing write transactions.
    */
  def readTransaction[A](
      timeout: FiniteDuration
  )(work: Connection => A): IO[A] =
    readTransaction(timeout, None)(work)

  /** Runs bounded read-only evidence work from one repeatable PostgreSQL
    * snapshot. The isolation level is set before the transaction begins so
    * authorization checks and returned rows observe the same database state.
    */
  def readTransaction[A](
      timeout: FiniteDuration,
      isolationLevel: Int
  )(work: Connection => A): IO[A] =
    if isolationLevel != Connection.TRANSACTION_REPEATABLE_READ then
      IO.raiseError(JdbcTransactionRunner.readDeadlineExceeded())
    else readTransaction(timeout, Some(isolationLevel))(work)

  private def readTransaction[A](
      timeout: FiniteDuration,
      isolationLevel: Option[Int]
  )(work: Connection => A): IO[A] =
    if timeout <= Duration.Zero || work == null then
      IO.raiseError(JdbcTransactionRunner.readDeadlineExceeded())
    else
      IO.monotonic.flatMap { started =>
        val checkout = IO
          .interruptibleMany(pool.getConnection())
          .timeoutTo(
            timeout,
            IO.raiseError(JdbcTransactionRunner.readDeadlineExceeded())
          )
        val operation = Resource
          .makeFull[IO, Connection](poll =>
            poll(
              measuredStage("database_connection_acquire")(checkout)
            ).flatTap(_ => IO.delay(recordPoolSnapshot()))
          )(connection =>
            IO.blocking(connection.close())
              .guarantee(IO.delay(recordPoolSnapshot()))
          )
          .use { connection =>
            IO.monotonic.flatMap { now =>
              val remaining = timeout - (now - started)
              if remaining <= Duration.Zero then
                IO.raiseError(JdbcTransactionRunner.readDeadlineExceeded())
              else
                val context = new JdbcTransactionRunner.ReadOperationContext
                IO.interruptibleMany(
                  runReadTransaction(
                    connection,
                    remaining,
                    context,
                    isolationLevel,
                    work
                  )
                ).onCancel(
                  IO.blocking(context.cancel()).handleError(_ => ())
                )
            }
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

  private[persistence] def recordStage(
      stage: String,
      elapsedNanos: Long
  ): Unit =
    recordTelemetry(telemetry.stageCompleted(stage, math.max(0L, elapsedNanos)))

  private def measuredStage[A](stage: String)(operation: IO[A]): IO[A] =
    IO.monotonic.flatMap { started =>
      operation.guarantee(
        IO.monotonic.flatMap { finished =>
          IO.delay(
            recordTelemetry(
              telemetry.stageCompleted(stage, (finished - started).toNanos)
            )
          )
        }
      )
    }

  private def measuredBlockingStage[A](stage: String)(operation: => A): A =
    val started = System.nanoTime()
    try operation
    finally
      recordTelemetry(
        telemetry.stageCompleted(
          stage,
          math.max(0L, System.nanoTime() - started)
        )
      )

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
      val result = measuredBlockingStage("database_transaction_execution") {
        work(connection)
      }
      measuredBlockingStage("database_transaction_commit")(connection.commit())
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

  private def runReadTransaction[A](
      connection: Connection,
      timeout: FiniteDuration,
      context: JdbcTransactionRunner.ReadOperationContext,
      isolationLevel: Option[Int],
      work: Connection => A
  ): A =
    var originalState: Option[ReadConnectionState] = None
    var transactionStarted = false
    var primaryFailure: Throwable = null
    var deadlineNanos = 0L

    try
      val state = ReadConnectionState(
        autoCommit = connection.getAutoCommit,
        readOnly = connection.isReadOnly,
        isolation = connection.getTransactionIsolation,
        networkTimeoutMillis = connection.getNetworkTimeout
      )
      originalState = Some(state)
      connection.setNetworkTimeout(
        ForkJoinPool.commonPool(),
        JdbcTransactionRunner.networkTimeoutMillis(timeout)
      )
      connection.setReadOnly(true)
      isolationLevel.foreach(connection.setTransactionIsolation)
      connection.setAutoCommit(false)
      transactionStarted = true
      deadlineNanos = System.nanoTime() + timeout.toNanos
      JdbcTransactionRunner.withReadDeadline(deadlineNanos, context) {
        JdbcTransactionRunner.applyReadDeadline(connection)
        val result = measuredBlockingStage("database_transaction_execution") {
          work(connection)
        }
        JdbcTransactionRunner.ensureReadDeadline()
        measuredBlockingStage("database_transaction_commit")(
          connection.commit()
        )
        result
      }
    catch
      case error =>
        val mapped = PersistenceError.from(error)
        if transactionStarted then
          try connection.rollback()
          catch
            case rollbackError =>
              mapped.addSuppressed(rollbackError)
              pool.evictConnection(connection)
        primaryFailure = mapped
        throw mapped
    finally
      originalState.foreach { state =>
        val restorationErrors = restoreReadState(connection, state)
        if restorationErrors.nonEmpty then
          pool.evictConnection(connection)
          primaryFailure match
            case null =>
              val mapped = PersistenceError.from(restorationErrors.head)
              restorationErrors.tail.foreach(mapped.addSuppressed)
              throw mapped
            case failure => restorationErrors.foreach(failure.addSuppressed)
      }

  private def restoreReadState(
      connection: Connection,
      state: ReadConnectionState
  ): List[Throwable] =
    val errors = List.newBuilder[Throwable]
    def restore(action: => Unit): Unit =
      try action
      catch case error => errors += error

    restore(connection.setTransactionIsolation(state.isolation))
    restore(connection.setReadOnly(state.readOnly))
    restore(connection.setAutoCommit(state.autoCommit))
    restore(
      connection.setNetworkTimeout(
        ForkJoinPool.commonPool(),
        state.networkTimeoutMillis
      )
    )
    errors.result()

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

private final case class ReadConnectionState(
    autoCommit: Boolean,
    readOnly: Boolean,
    isolation: Int,
    networkTimeoutMillis: Int
)

object JdbcTransactionRunner:
  private val AdvisoryLockConnections = 2
  private val AdvisoryLockWait = 5.seconds
  private[persistence] val TransactionConflictRetries = 2
  private val activeReadDeadline = new ThreadLocal[java.lang.Long]
  private val activeReadContext = new ThreadLocal[ReadOperationContext]

  private[persistence] final class ReadOperationContext:
    private val activeStatement = new AtomicReference[Statement](null)

    private[persistence] def register(statement: Statement): Unit =
      activeStatement.set(statement)

    private[persistence] def clear(statement: Statement): Unit =
      activeStatement.compareAndSet(statement, null)

    private[persistence] def cancel(): Unit =
      Option(activeStatement.get()).foreach(_.cancel())

  private[persistence] def withReadDeadline[A](
      deadlineNanos: Long,
      context: ReadOperationContext
  )(operation: => A): A =
    val previous = activeReadDeadline.get()
    val previousContext = activeReadContext.get()
    activeReadDeadline.set(deadlineNanos)
    activeReadContext.set(context)
    try operation
    finally
      if previous == null then activeReadDeadline.remove()
      else activeReadDeadline.set(previous)
      if previousContext == null then activeReadContext.remove()
      else activeReadContext.set(previousContext)

  private[toolycity] def registerReadStatement(statement: Statement): Unit =
    Option(activeReadContext.get()).foreach(_.register(statement))

  private[toolycity] def clearReadStatement(statement: Statement): Unit =
    Option(activeReadContext.get()).foreach(_.clear(statement))

  private[persistence] def applyReadDeadline(connection: Connection): Unit =
    Option(activeReadDeadline.get()).foreach { deadline =>
      val remainingNanos = deadline.longValue() - System.nanoTime()
      if remainingNanos <= 0L then throw readDeadlineExceeded()
      val millis = math.max(1L, (remainingNanos + 999999L) / 1000000L)
      val statement = connection.prepareStatement(
        "SELECT set_config('statement_timeout', ?, true), set_config('lock_timeout', ?, true)"
      )
      registerReadStatement(statement)
      try
        statement.setString(1, s"${millis}ms")
        statement.setString(2, s"${millis}ms")
        val result = statement.executeQuery()
        try
          if !result.next() then
            throw new SQLException(
              "could not apply read deadline",
              "57014"
            )
        finally result.close()
      finally
        clearReadStatement(statement)
        statement.close()
    }

  private[persistence] def ensureReadDeadline(): Unit =
    Option(activeReadDeadline.get()).foreach { deadline =>
      if System.nanoTime() >= deadline.longValue() then
        throw readDeadlineExceeded()
    }

  private def readDeadlineExceeded(): PersistenceError =
    PersistenceError
      .from(
        new SQLException("read deadline exceeded", "57014")
      )
      .asInstanceOf[PersistenceError]

  private def networkTimeoutMillis(timeout: FiniteDuration): Int =
    val millis = math.max(1L, (timeout.toNanos + 999999L) / 1000000L)
    math.min(Int.MaxValue.toLong, millis + 1000L).toInt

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
