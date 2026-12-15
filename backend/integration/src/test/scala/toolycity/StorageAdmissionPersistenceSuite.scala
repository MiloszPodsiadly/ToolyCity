package toolycity

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import java.sql.Connection
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import org.postgresql.ds.PGSimpleDataSource
import org.http4s.implicits.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.{
  AdvisoryLockCapacityExceeded,
  JdbcTransactionRunner,
  StorageReservationGate
}

class StorageAdmissionPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test("advisory lock sessions stay within the local connection cap") {
    IntegrationServices.postgres.use { fixture =>
      Database.resource(fixture.database).use { db =>
        val firstKey = UUID.randomUUID()
        val secondKey = UUID.randomUUID()
        val thirdKey = UUID.randomUUID()
        for
          firstAcquired <- Deferred[IO, Unit]
          first <- db.scheduleImports
            .importOwnerLock(firstKey)
            .use { acquired =>
              IO.raiseWhen(!acquired)(
                new AssertionError("first advisory lock was not acquired")
              ) *> firstAcquired.complete(()).void *> IO.never[Unit]
            }
            .start
          _ <- firstAcquired.get
          _ <- Resource
            .make(
              db.scheduleImports.importOwnerLock(secondKey).allocated
            )(allocated => allocated._2)
            .use { secondResult =>
              for
                _ = assert(secondResult._1)
                saturated <- db.scheduleImports
                  .importOwnerLock(thirdKey)
                  .use(acquired => IO.pure(acquired))
                  .attempt
                _ = assert(saturated match
                  case Left(_: AdvisoryLockCapacityExceeded) => true
                  case _                                     => false)
                waiting <- db.scheduleImports
                  .importOwnerLock(UUID.randomUUID())
                  .use(acquired => IO.pure(acquired))
                  .map(Right(_))
                  .timeoutTo(50.millis, IO.pure(Left(())))
                _ = assertEquals(waiting, Left(()))
                firstTransaction <- db
                  .transaction(connection => scalarInt(connection, "SELECT 1"))
                secondTransaction <- db
                  .transaction(connection => scalarInt(connection, "SELECT 1"))
                _ = assertEquals(firstTransaction, 1)
                _ = assertEquals(secondTransaction, 1)
                _ <- first.cancel
                recovered <- db.scheduleImports
                  .importOwnerLock(thirdKey)
                  .use(acquired => IO.pure(acquired))
                _ = assert(recovered)
              yield ()
            }
          failedDataSource = new PGSimpleDataSource()
          _ = failedDataSource.setServerNames(Array("127.0.0.1"))
          _ = failedDataSource.setPortNumbers(Array(1))
          _ = failedDataSource.setDatabaseName("toolycity")
          _ = failedDataSource.setUser("unavailable")
          _ = failedDataSource.setPassword("unavailable")
          _ = failedDataSource.setConnectTimeout(1)
          connectFailure <- JdbcTransactionRunner
            .resource(
              failedDataSource,
              "toolycity-advisory-failure-test",
              maxPoolSize = 1,
              connectionTimeoutMillis = 1000L,
              validationTimeoutMillis = 500L
            )
            .flatMap(_.advisoryLock("connection-failure-test"))
            .use(_ => IO.unit)
            .attempt
          _ = assert(connectFailure.isLeft)
          afterConnectFailure <- db.scheduleImports
            .importOwnerLock(UUID.randomUUID())
            .use(acquired => IO.pure(acquired))
          _ = assert(afterConnectFailure)
          unlockResult <- Database
            .resource(DatabaseConfig(fixture.database.target, fixture.admin, 1))
            .use { adminDatabase =>
              val unlockKey = UUID.randomUUID()
              val lockKey = s"toolycity:schedule-import:$unlockKey"
              db.scheduleImports
                .importOwnerLock(unlockKey)
                .use { acquired =>
                  IO.raiseWhen(!acquired)(
                    new AssertionError("unlock-failure lock was not acquired")
                  ) *> terminateAdvisoryBackend(adminDatabase, lockKey)
                    .flatMap(terminated =>
                      IO.raiseUnless(terminated)(
                        new AssertionError(
                          "advisory lock session was not terminated"
                        )
                      )
                    )
                }
                .attempt
            }
          _ = assert(unlockResult.isLeft)
          afterUnlockFailure <- db.scheduleImports
            .importOwnerLock(UUID.randomUUID())
            .use(acquired => IO.pure(acquired))
          _ = assert(afterUnlockFailure)
        yield ()
      }
    }
  }

  test(
    "storage reservations serialize, fence stale writers and reconcile consumed growth"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val provider = right(ProviderId.from("storage-admission-provider"))
      val dataset = right(DatasetId.from(provider, "city-data"))
      val firstId = UUID.randomUUID()
      val secondId = UUID.randomUUID()

      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use {
          firstDatabase =>
            Database.resource(fixture.database, metrics, metrics).use {
              secondDatabase =>
                val concurrent =
                  Vector(
                    firstDatabase.storageAdmission
                      .reserve(firstId, dataset, 100000001L, 10_000_000_000L)
                      .attempt,
                    secondDatabase.storageAdmission
                      .reserve(secondId, dataset, 100000001L, 10_000_000_000L)
                      .attempt
                  ).parSequence
                for
                  concurrentResults <- concurrent
                  accepted = concurrentResults.collect { case Right(value) =>
                    value
                  }
                  _ = assertEquals(accepted.size, 1)
                  _ <- accepted.traverse_(_.release)
                yield ()
            }
        }
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          val restartId = UUID.randomUUID()
          for
            initial <- db.storageAdmission.reserve(
              restartId,
              dataset,
              100L,
              100_000L
            )
            _ <- db.transaction(connection =>
              StorageReservationGate.consume(
                connection,
                initial.reservationId,
                "schedule_import",
                restartId.toString,
                initial.fenceEpoch,
                1L,
                1000L
              )
            )
            _ <- db.transaction(connection =>
              execute(
                connection,
                """UPDATE toolycity.storage_reservation
                  |SET heartbeat_at = clock_timestamp() - interval '46 minutes',
                  |expires_at = clock_timestamp() - interval '1 second'
                  |WHERE reservation_id = ?""".stripMargin
              )(_.setObject(1, restartId))
            )
            resumed <- db.storageAdmission.reserve(
              restartId,
              dataset,
              100L,
              100_000L
            )
            _ = assert(resumed.fenceEpoch > initial.fenceEpoch)
            staleWriter <- db
              .transaction(connection =>
                StorageReservationGate.consume(
                  connection,
                  initial.reservationId,
                  "schedule_import",
                  restartId.toString,
                  initial.fenceEpoch,
                  1L,
                  1000L
                )
              )
              .attempt
            _ = assert(staleWriter.isLeft)
            _ <- db.transaction(connection =>
              StorageReservationGate.consume(
                connection,
                resumed.reservationId,
                "schedule_import",
                restartId.toString,
                resumed.fenceEpoch,
                1L,
                1000L
              )
            )
            _ <- resumed.commit(1L, 2000L)
            committedBeforeSample <- scalarLong(
              db,
              "SELECT committed_growth_watermark FROM toolycity.storage_budget_state WHERE singleton"
            )
            _ = assertEquals(committedBeforeSample, 2000L)
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L,
              2000L
            )
            afterSampleId = UUID.randomUUID()
            afterSample <- db.storageAdmission.reserve(
              afterSampleId,
              dataset,
              100L,
              10000L
            )
            coveredAfterSample <- scalarLong(
              db,
              "SELECT covered_growth_watermark FROM toolycity.storage_budget_state WHERE singleton"
            )
            _ = assertEquals(coveredAfterSample, 2000L)
            _ <- afterSample.release
            releasedState <- reservationState(db, afterSampleId)
            _ = assertEquals(releasedState, "released")

            pressureId = UUID.randomUUID()
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              34_999_999_000L,
              1_002_000L,
              2000L
            )
            pressureReservation <- db.storageAdmission.reserve(
              pressureId,
              dataset,
              100L,
              1000L
            )
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              35_000_000_001L,
              1_002_000L,
              2000L
            )
            pressureChange <- pressureReservation.beforeBatch(1L, 10L).attempt
            _ = assert(pressureChange.isLeft)
            _ <- pressureReservation.release

            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L,
              2000L
            )
            cleanupRows <- insertTerminalReservations(db, 1002)
            _ = assertEquals(cleanupRows, 1002L)
            cleanupId = UUID.randomUUID()
            cleanupReservation <- db.storageAdmission.reserve(
              cleanupId,
              dataset,
              10L,
              10_000L
            )
            staleCount <- scalarLong(
              db,
              "SELECT count(*) FROM toolycity.storage_reservation WHERE owner_id LIKE 'cleanup-%'"
            )
            _ = assertEquals(staleCount, 2L)
            _ <- cleanupReservation.release

            missingPath = fixture.storageMeasurementPath
            _ <- IO.blocking(java.nio.file.Files.deleteIfExists(missingPath))
            missingEvidence <- db.storageAdmission
              .reserve(UUID.randomUUID(), dataset, 10L, 10_000L)
              .attempt
            _ = assert(missingEvidence.isLeft)
            _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L,
              2000L
            )
            _ <- verifyBudgetBeforeReservationLock(db, dataset)
          yield ()
        }
        response <- metrics.routes.orNotFound
          .run(org.http4s.Request[IO](uri = uri"/metrics"))
        body <- response.bodyText.compile.string
        _ = assert(
          body.matches(
            "(?s).*toolycity_storage_admissions_total\\{growth=\"schedule_import\",outcome=\"accepted\"\\} [1-9][0-9]*.*"
          )
        )
        _ = assert(
          body.matches(
            "(?s).*toolycity_storage_admission_denials_total\\{growth=\"schedule_import\",reason=\"capacity_limit\"\\} [1-9][0-9]*.*"
          )
        )
        _ = assert(
          body.contains(
            "toolycity_storage_observed_allocated_bytes_available 1"
          )
        )
      yield ()
    }
  }

  private def insertTerminalReservations(db: Database, count: Int): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """INSERT INTO toolycity.storage_reservation
            |(reservation_id, operation_kind, owner_id, project_name,
            |storage_identity, sampled_at, reserved_rows, reserved_bytes,
            |state, heartbeat_at, expires_at)
            |SELECT gen_random_uuid(), 'realtime_history', 'cleanup-' || value,
            |'toolycity', ?, clock_timestamp(), 1, 1, 'released',
            |clock_timestamp() - interval '2 days',
            |clock_timestamp() - interval '2 days'
            |FROM generate_series(1, ?) AS value""".stripMargin
        )
      ) { statement =>
        statement.setString(1, "0" * 64)
        statement.setInt(2, count)
        statement.executeUpdate().toLong
      }
    }

  private def verifyBudgetBeforeReservationLock(
      db: Database,
      dataset: DatasetId
  ): IO[Unit] =
    val reservationId = UUID.randomUUID()
    db.storageAdmission
      .reserve(reservationId, dataset, 10L, 10_000L)
      .flatMap { reservation =>
        val budgetLocked = new CountDownLatch(1)
        val consumerStarted = new CountDownLatch(1)
        val consumerBlocked = new CountDownLatch(1)
        val reservationLocked = new CountDownLatch(1)
        val releaseBudget = new CountDownLatch(1)
        val budgetPid = new AtomicInteger(0)
        val consumerPid = new AtomicInteger(0)

        val holder = db.transaction { connection =>
          lockBudget(connection)
          budgetPid.set(scalarInt(connection, "SELECT pg_backend_pid()"))
          budgetLocked.countDown()
          awaitLatch(consumerBlocked, "consumer to wait on the budget lock")
          lockReservation(connection, reservationId)
          reservationLocked.countDown()
          awaitLatch(releaseBudget, "budget lock release")
        }

        val operation = for
          holderFiber <- holder.start
          _ <- awaitLatchIO(budgetLocked, "budget lock acquisition")
          consumerFiber <- db.transaction { connection =>
            consumerPid.set(scalarInt(connection, "SELECT pg_backend_pid()"))
            consumerStarted.countDown()
            StorageReservationGate.consume(
              connection,
              reservation.reservationId,
              "schedule_import",
              reservationId.toString,
              reservation.fenceEpoch,
              1L,
              1L
            )
          }.start
          _ <- awaitLatchIO(consumerStarted, "consumer start")
          _ <- waitUntilBlockedBy(
            db,
            consumerPid,
            budgetPid,
            500
          )
          _ <- IO.blocking(consumerBlocked.countDown())
          acquired <- awaitLatchResult(reservationLocked, 5.seconds)
          _ <- IO.blocking(releaseBudget.countDown())
          _ <- holderFiber.joinWithNever
          _ <- consumerFiber.joinWithNever
          _ = assert(
            acquired,
            "reservation was not acquired after the budget lock"
          )
        yield ()

        operation
          .guarantee(IO.blocking(releaseBudget.countDown()))
          .guarantee(reservation.release)
      }

  private def waitUntilBlockedBy(
      db: Database,
      blockedPid: AtomicInteger,
      blockerPid: AtomicInteger,
      attempts: Int
  ): IO[Unit] =
    def blocked: IO[Boolean] = db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT EXISTS (
            |SELECT 1 FROM pg_stat_activity
            |WHERE pid = ? AND wait_event_type = 'Lock'
            |  AND ? = ANY(pg_blocking_pids(pid)))""".stripMargin
        )
      ) { statement =>
        statement.setInt(1, blockedPid.get())
        statement.setInt(2, blockerPid.get())
        Using.resource(statement.executeQuery()) { result =>
          result.next() && result.getBoolean(1)
        }
      }
    }
    blocked.flatMap {
      case true                  => IO.unit
      case false if attempts > 0 =>
        IO.sleep(10.millis) *> waitUntilBlockedBy(
          db,
          blockedPid,
          blockerPid,
          attempts - 1
        )
      case false =>
        IO.raiseError(
          new AssertionError("consumer did not block on budget lock")
        )
    }

  private def lockBudget(connection: Connection): Unit =
    Using.resource(
      connection.prepareStatement(
        "SELECT singleton FROM toolycity.storage_budget_state WHERE singleton FOR UPDATE"
      )
    ) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("budget row missing")
      }
    }

  private def lockReservation(
      connection: Connection,
      reservationId: UUID
  ): Unit =
    Using.resource(
      connection.prepareStatement(
        "SELECT reservation_id FROM toolycity.storage_reservation WHERE reservation_id = ? FOR UPDATE"
      )
    ) { statement =>
      statement.setObject(1, reservationId)
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("storage reservation missing")
      }
    }

  private def scalarInt(connection: Connection, sql: String): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if result.next() then result.getInt(1)
        else throw new IllegalStateException("database returned no scalar")
      }
    }

  private def terminateAdvisoryBackend(
      db: Database,
      key: String
  ): IO[Boolean] = db.transaction { connection =>
    val backendPid = Using.resource(
      connection.prepareStatement(
        """SELECT pid FROM pg_locks
          |WHERE locktype = 'advisory' AND objsubid = 1 AND granted
          |AND ((classid::bigint << 32) | objid::bigint) = hashtextextended(?, 0)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, key)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(result.getInt(1))
      }
    }
    backendPid.exists { pid =>
      Using.resource(
        connection.prepareStatement("SELECT pg_terminate_backend(?)")
      ) { statement =>
        statement.setInt(1, pid)
        Using.resource(statement.executeQuery()) { result =>
          result.next() && result.getBoolean(1)
        }
      }
    }
  }

  private def awaitLatch(
      latch: CountDownLatch,
      description: String
  ): Unit =
    if !latch.await(10, TimeUnit.SECONDS) then
      throw new IllegalStateException(s"timed out waiting for $description")

  private def awaitLatchIO(
      latch: CountDownLatch,
      description: String
  ): IO[Unit] = IO.blocking(awaitLatch(latch, description))

  private def awaitLatchResult(
      latch: CountDownLatch,
      timeout: FiniteDuration
  ): IO[Boolean] =
    IO.blocking(latch.await(timeout.toMillis, TimeUnit.MILLISECONDS))

  private def reservationState(db: Database, id: UUID): IO[String] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT state FROM toolycity.storage_reservation WHERE reservation_id = ?"
        )
      ) { statement =>
        statement.setObject(1, id)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getString(1)
          else throw new IllegalStateException("reservation disappeared")
        }
      }
    }

  private def scalarLong(db: Database, sql: String): IO[Long] =
    db.transaction { connection =>
      Using.resource(connection.prepareStatement(sql)) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getLong(1)
          else throw new IllegalStateException("storage counter is unavailable")
        }
      }
    }

  private def execute(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)
