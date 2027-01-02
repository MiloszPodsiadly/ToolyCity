package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import java.sql.Connection
import java.time.Instant
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.postgresql.ds.PGSimpleDataSource
import org.http4s.implicits.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.{
  AdvisoryLockCapacityExceeded,
  JdbcTransactionRunner,
  ScheduleImportFailure,
  StorageAdmissionFailureKind,
  StorageReservationGate
}

class StorageAdmissionPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test("concurrent Kafka retention admissions share only the in-flight check") {
    IntegrationServices.postgres.use { fixture =>
      val acceptedChecks = new java.util.concurrent.atomic.AtomicInteger(0)
      val admissionStarted = new CountDownLatch(1)
      val releaseAdmission = new CountDownLatch(1)
      val callsStarted = new CountDownLatch(16)
      val telemetry = new StorageAdmissionTelemetry:
        def measurementAccepted(
            growth: StorageGrowthKind,
            measurement: StorageMeasurement,
            reservations: StorageReservationMetrics
        ): Unit =
          if growth == StorageGrowthKind.KafkaRetention then
            acceptedChecks.incrementAndGet()
            admissionStarted.countDown()
            if !releaseAdmission.await(10, TimeUnit.SECONDS) then
              throw new IllegalStateException(
                "test admission barrier timed out"
              )
        def measurementRefreshed(
            measurement: StorageMeasurement,
            reservations: StorageReservationMetrics
        ): Unit = ()
        def reservationSnapshot(reservations: StorageReservationMetrics): Unit =
          ()
        def admissionDenied(
            growth: StorageGrowthKind,
            reason: StorageAdmissionDenial
        ): Unit = ()

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database
          .resource(fixture.database, admissionTelemetry = telemetry)
          .use { db =>
            val retainedBytes = KafkaTopicLifecycle
              .estimatedFootprintBytes(KafkaTopicLifecycle.specs)
              .fold(
                message => throw new IllegalStateException(message),
                identity
              )
            val concurrentCalls = (1 to 16).toList.parTraverse_ { _ =>
              IO.blocking(callsStarted.countDown()) *>
                db.storageAdmission.admitKafkaRetention(retainedBytes)
            }
            concurrentCalls.start.flatMap { fiber =>
              val coordinated = for
                leaderReachedCheck <- IO.blocking(
                  admissionStarted.await(5, TimeUnit.SECONDS)
                )
                allCallersStarted <- IO.blocking(
                  callsStarted.await(5, TimeUnit.SECONDS)
                )
                _ = assert(leaderReachedCheck)
                _ = assert(allCallersStarted)
                _ <- IO.cede *> IO.blocking(releaseAdmission.countDown())
                _ <- fiber.joinWithNever
                _ = assertEquals(acceptedChecks.get(), 1)
                _ <- db.storageAdmission.admitKafkaRetention(retainedBytes)
                _ = assertEquals(acceptedChecks.get(), 2)
              yield ()
              coordinated.guarantee(
                IO.blocking(releaseAdmission.countDown()).void *>
                  fiber.join.void
              )
            }
          }
      yield ()
    }
  }

  test(
    "parser-valid incomplete storage evidence is a recoverable denial and cannot replace the accepted sample"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val dataset = right(
        DatasetId.from(
          right(ProviderId.from("storage-evidence-provider")),
          "storage-evidence-dataset"
        )
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            accepted <- db.storageAdmission.reserve(
              UUID.randomUUID(),
              dataset,
              1L,
              1000L
            )
            _ <- accepted.release
            originalSample <- acceptedStorageMeasurement(db)
            gaps = Vector(
              IntegrationServices.StorageEvidenceGap.PartialPhysicalWithoutIdentity ->
                StorageAdmissionFailureKind.MeasurementIncomplete,
              IntegrationServices.StorageEvidenceGap.PartialPhysicalWithoutIdentityChangedComposite ->
                StorageAdmissionFailureKind.MeasurementIncomplete,
              IntegrationServices.StorageEvidenceGap.UnavailableFilesystem ->
                StorageAdmissionFailureKind.MeasurementUnavailable,
              IntegrationServices.StorageEvidenceGap.PartialFilesystem ->
                StorageAdmissionFailureKind.MeasurementIncomplete,
              IntegrationServices.StorageEvidenceGap.MissingPostgresAllocation ->
                StorageAdmissionFailureKind.MeasurementIncomplete,
              IntegrationServices.StorageEvidenceGap.PartialWithConflictingDatabaseIdentity ->
                StorageAdmissionFailureKind.IntegrityViolation
            )
            _ <- gaps.traverse_ { (gap, expectedKind) =>
              val deniedId = UUID.randomUUID()
              for
                _ <- IntegrationServices.restoreStorageMeasurementIdentity(
                  fixture
                )
                _ <- IntegrationServices.writeStorageEvidenceGap(
                  fixture.storageMeasurementPath,
                  gap
                )
                denied <- db.storageAdmission
                  .reserve(deniedId, dataset, 1L, 1000L)
                  .attempt
                currentSample <- acceptedStorageMeasurement(db)
                reservationCount <- storageReservationCount(db, deniedId)
                _ <- IO {
                  val actualKind = denied.left.toOption.collect {
                    case failure: ScheduleImportFailure =>
                      failure.storageAdmissionFailure
                  }.flatten
                  assertEquals(actualKind, Some(expectedKind))
                  assertEquals(currentSample, originalSample)
                  assertEquals(reservationCount, 0L)
                }
              yield ()
            }
            _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
            recovered <- db.storageAdmission.reserve(
              UUID.randomUUID(),
              dataset,
              1L,
              1000L
            )
            _ <- recovered.release
          yield ()
        }
      yield ()
    }
  }

  test(
    "parser-valid invalid storage evidence is fatal and cannot replace the accepted sample"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val dataset = right(
        DatasetId.from(
          right(ProviderId.from("storage-evidence-provider")),
          "storage-evidence-dataset"
        )
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            accepted <- db.storageAdmission.reserve(
              UUID.randomUUID(),
              dataset,
              1L,
              1000L
            )
            _ <- accepted.release
            originalSample <- acceptedStorageMeasurement(db)
            deniedId = UUID.randomUUID()
            _ <- IntegrationServices.writeStorageEvidenceGap(
              fixture.storageMeasurementPath,
              IntegrationServices.StorageEvidenceGap.ExplicitInvalidInventory
            )
            denied <- db.storageAdmission
              .reserve(deniedId, dataset, 1L, 1000L)
              .attempt
            currentSample <- acceptedStorageMeasurement(db)
            reservationCount <- storageReservationCount(db, deniedId)
            _ <- IO {
              val actualKind = denied.left.toOption.collect {
                case failure: ScheduleImportFailure =>
                  failure.storageAdmissionFailure
              }.flatten
              assertEquals(
                actualKind,
                Some(StorageAdmissionFailureKind.MeasurementInvalid)
              )
              assertEquals(currentSample, originalSample)
              assertEquals(reservationCount, 0L)
            }
            _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
          yield ()
        }
      yield ()
    }
  }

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
          _ = assert(unlockResult.isRight)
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
            _ <- verifyReservationConsumptionAvoidsBudgetLock(db, dataset)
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

  test("realtime storage admission shares bounded durable reservation pools") {
    IntegrationServices.postgres.use { fixture =>
      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        reservationId <- Database
          .resource(fixture.database, metrics, metrics)
          .use { db =>
            val pooled = (0 until 15).toVector.flatMap { partition =>
              List.fill(9) {
                Resource
                  .make(
                    db.storageAdmission
                      .reservePooled(
                        8L,
                        32768L,
                        s"toolycity.vehicle.observed.v1:$partition"
                      )
                      .allocated
                  )(_._2)
                  .map(_._1)
              }
            }
            pooled.sequence.use { reservations =>
              val ids = reservations.map(_.reservationId)
              val reused = ids.groupMapReduce(identity)(_ => 1)(_ + _)
              for
                activePools <- scalarLong(
                  db,
                  "SELECT count(*) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history' AND state = 'active'"
                )
                reservedBytes <- scalarLong(
                  db,
                  "SELECT sum(reserved_bytes) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history' AND state = 'active'"
                )
                _ = assertEquals(ids.distinct.size, 15)
                _ = assertEquals(activePools, 15L)
                _ = assertEquals(reservedBytes, 15L * 5_000_000L)
                _ = assertEquals(reused.values.max, 9)
                reservation = reservations.head
                _ <- db.transaction(connection =>
                  StorageReservationGate.consume(
                    connection,
                    reservation.reservationId,
                    "realtime_history",
                    reservation.ownerId,
                    reservation.fenceEpoch,
                    1L,
                    1000L,
                    phase = "realtime"
                  )
                )
                (retained, consumed) <- reservationGrowth(
                  db,
                  reservation.reservationId
                )
                _ = assertEquals(retained, 5_000_000L)
                _ = assertEquals(consumed, 1000L)
              yield reservation.reservationId
            }
          }
        finalized <- Database
          .resource(fixture.database, metrics, metrics)
          .use { db =>
            for
              state <- reservationState(db, reservationId)
              watermark <- scalarLong(
                db,
                "SELECT committed_growth_watermark FROM toolycity.storage_budget_state WHERE singleton"
              )
            yield (state, watermark)
          }
        _ = assertEquals(finalized, ("released", 1000L))
      yield ()
    }
  }

  test("pooled leases refund only known durable consumption") {
    IntegrationServices.postgres.use { fixture =>
      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          val lane = "toolycity.vehicle.observed.v1:0"
          def consumeOne: IO[Unit] =
            db.storageAdmission
              .reservePooled(13L, 73728L, lane)
              .use { reservation =>
                db.transaction { connection =>
                  StorageReservationGate.consume(
                    connection,
                    reservation.reservationId,
                    "realtime_history",
                    reservation.ownerId,
                    reservation.fenceEpoch,
                    rows = 1L,
                    bytes = 1000L,
                    phase = "realtime"
                  )
                } *> reservation.commit(1L, 1000L)
              }
          for
            _ <- (1 to 75).toList.traverse_(_ => consumeOne)
            reservationCount <- scalarLong(
              db,
              "SELECT count(*) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history'"
            )
            consumedRows <- scalarLong(
              db,
              "SELECT sum(consumed_rows) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history'"
            )
            consumedBytes <- scalarLong(
              db,
              "SELECT sum(consumed_bytes) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history'"
            )
            _ = assertEquals(reservationCount, 1L)
            _ = assertEquals(consumedRows, 75L)
            _ = assertEquals(consumedBytes, 75000L)
            _ <- (1 to 70).toList.traverse_ { _ =>
              db.storageAdmission
                .reservePooled(
                  13L,
                  73728L,
                  "toolycity.vehicle.observed.v1:1"
                )
                .use(_.commit(0L, 0L))
            }
            reservationCountAfterUnknown <- scalarLong(
              db,
              "SELECT count(*) FROM toolycity.storage_reservation WHERE operation_kind = 'realtime_history'"
            )
            _ = assertEquals(reservationCountAfterUnknown, 3L)
          yield ()
        }
      yield ()
    }
  }

  test("shared pool replenishment does not block unrelated pool leases") {
    IntegrationServices.postgres.use { fixture =>
      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          val replenishingLane = "toolycity.vehicle.observed.v1:0"
          val availableLane = "toolycity.vehicle.observed.v1:1"
          def lease(
              lane: String,
              rows: Long = 8L,
              bytes: Long = 32768L
          ): IO[Unit] =
            db.storageAdmission
              .reservePooled(rows, bytes, lane)
              .use(_ => IO.unit)
          val budgetLocked = new CountDownLatch(1)
          val releaseBudget = new CountDownLatch(1)
          val holder = db.transaction { connection =>
            lockBudget(connection)
            budgetLocked.countDown()
            awaitLatch(releaseBudget, "budget lock release")
          }

          val exercise = for
            _ <- lease(replenishingLane, 1000L, 5_000_000L)
            _ <- lease(availableLane)
            holderFiber <- holder.start
            _ <- awaitLatchIO(budgetLocked, "budget lock acquisition")
            replenishing <- lease(replenishingLane).start
            _ <- awaitBlockedReservationCreation(db)
            available <- lease(availableLane).attempt.timeoutTo(
              1.second,
              IO.pure(
                Left(
                  new java.util.concurrent.TimeoutException(
                    "lease waited behind pool creation"
                  )
                )
              )
            )
            _ = assert(
              available.isRight,
              "unrelated pool lease waited for Postgres"
            )
            _ <- IO.blocking(releaseBudget.countDown())
            _ <- replenishing.joinWithNever
            _ <- holderFiber.joinWithNever
          yield ()
          exercise.guarantee(IO.blocking(releaseBudget.countDown()))
        }
      yield ()
    }
  }

  test(
    "shared pool renewal runs outside the mutex and coalesces same-pool callers"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          val renewingLane = "toolycity.vehicle.observed.v1:0"
          val availableLane = "toolycity.vehicle.observed.v1:1"
          def lease(lane: String): IO[UUID] =
            db.storageAdmission
              .reservePooled(8L, 32768L, lane)
              .use(reservation => IO.pure(reservation.reservationId))

          val reservationLocked = new CountDownLatch(1)
          val releaseReservation = new CountDownLatch(1)
          def holdReservationRow(id: UUID): IO[Unit] =
            db.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  "SELECT reservation_id FROM toolycity.storage_reservation WHERE reservation_id = ? FOR UPDATE"
                )
              ) { statement =>
                statement.setObject(1, id)
                Using.resource(statement.executeQuery()) { result =>
                  if !result.next() then
                    throw new IllegalStateException(
                      "shared pool reservation disappeared"
                    )
                }
              }
              reservationLocked.countDown()
              awaitLatch(releaseReservation, "shared reservation lock release")
            }

          val exercise = for
            renewingReservation <- lease(renewingLane)
            availableReservation <- lease(availableLane)
            beforeFence <- reservationFence(db, renewingReservation)
            _ <- db.storageAdmission.markSharedPoolRenewalDueForTest(
              renewingLane
            )
            holderFiber <- holdReservationRow(renewingReservation).start
            _ <- awaitLatchIO(reservationLocked, "shared reservation lock")
            renewalFibers <- Ref.of[
              IO,
              Vector[cats.effect.FiberIO[UUID]]
            ](Vector.empty)
            runRenewals =
              for
                first <- lease(renewingLane).start
                _ <- renewalFibers.update(_ :+ first)
                _ <- awaitBlockedReservationRenewal(db)
                second <- lease(renewingLane).start
                _ <- renewalFibers.update(_ :+ second)
                unrelated <- lease(availableLane).attempt.timeoutTo(
                  1.second,
                  IO.pure(
                    Left(
                      new java.util.concurrent.TimeoutException(
                        "unrelated lane waited behind pool renewal"
                      )
                    )
                  )
                )
                _ <- IO {
                  assertEquals(unrelated, Right(availableReservation))
                }
                _ <- IO.blocking(releaseReservation.countDown())
                renewed <- (first.joinWithNever, second.joinWithNever).tupled
                afterFence <- reservationFence(db, renewingReservation)
                rendered <- metrics.renderedMetrics
                _ <- IO {
                  assertEquals(
                    renewed,
                    (renewingReservation, renewingReservation)
                  )
                  assertEquals(afterFence, beforeFence)
                  assertEquals(afterFence._2, "active")
                  val prefix =
                    "toolycity_realtime_stage_duration_seconds_count{stage=\"storage_shared_pool_renewal\"} "
                  val count = rendered.linesIterator
                    .find(_.startsWith(prefix))
                    .flatMap(_.drop(prefix.length).toLongOption)
                  assertEquals(count, Some(1L))
                }
              yield ()
            _ <- runRenewals.guarantee(
              IO.blocking(releaseReservation.countDown()).void *>
                renewalFibers.get.flatMap(_.traverse_(_.join.void)) *>
                holderFiber.join.void
            )
          yield ()
          exercise
        }
      yield ()
    }
  }

  test("an expired shared pool renewal is fenced and replaced safely") {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          val lane = "toolycity.vehicle.observed.v1:0"
          def lease(): IO[UUID] =
            db.storageAdmission
              .reservePooled(8L, 32768L, lane)
              .use(reservation => IO.pure(reservation.reservationId))

          for
            previousReservation <- lease()
            previousFence <- reservationFence(db, previousReservation)
            _ <- db.storageAdmission.markSharedPoolRenewalDueForTest(lane)
            _ <- db.transaction { connection =>
              execute(
                connection,
                """UPDATE toolycity.storage_reservation
                  |SET heartbeat_at = clock_timestamp() - interval '2 hours',
                  |    expires_at = clock_timestamp() - interval '1 hour'
                  |WHERE reservation_id = ? AND state = 'active'""".stripMargin
              )(_.setObject(1, previousReservation))
            }
            replacementReservation <- lease()
            previousState <- reservationState(db, previousReservation)
            replacementFence <- reservationFence(db, replacementReservation)
            activeCount <- scalarLong(
              db,
              """SELECT count(*) FROM toolycity.storage_reservation
                |WHERE operation_kind = 'realtime_history' AND state = 'active'
                |  AND expires_at > clock_timestamp()""".stripMargin
            )
            _ <- IO {
              assertNotEquals(replacementReservation, previousReservation)
              assertEquals(previousFence._2, "active")
              assertEquals(previousState, "expired")
              assertEquals(replacementFence._2, "active")
              assertEquals(replacementFence._1, 1L)
              assertEquals(activeCount, 1L)
            }
          yield ()
        }
      yield ()
    }
  }

  test("a canceled shared pool renewal clears the claim for a safe retry") {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          val lane = "toolycity.vehicle.observed.v1:0"
          def lease(): IO[UUID] =
            db.storageAdmission
              .reservePooled(8L, 32768L, lane)
              .use(reservation => IO.pure(reservation.reservationId))

          val reservationLocked = new CountDownLatch(1)
          val releaseReservation = new CountDownLatch(1)
          def holdReservationRow(id: UUID): IO[Unit] =
            db.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  "SELECT reservation_id FROM toolycity.storage_reservation WHERE reservation_id = ? FOR UPDATE"
                )
              ) { statement =>
                statement.setObject(1, id)
                Using.resource(statement.executeQuery()) { result =>
                  if !result.next() then
                    throw new IllegalStateException(
                      "shared pool reservation disappeared"
                    )
                }
              }
              reservationLocked.countDown()
              awaitLatch(releaseReservation, "shared reservation lock release")
            }

          val exercise = for
            reservationId <- lease()
            fenceBefore <- reservationFence(db, reservationId)
            _ <- db.storageAdmission.markSharedPoolRenewalDueForTest(lane)
            holderFiber <- holdReservationRow(reservationId).start
            _ <- awaitLatchIO(reservationLocked, "shared reservation row lock")
            renewalFiber <- lease().start
            _ <- awaitBlockedReservationRenewal(db)
            _ <- renewalFiber.cancel.timeoutTo(
              5.seconds,
              IO.raiseError(
                new java.util.concurrent.TimeoutException(
                  "shared pool renewal cancellation did not finish"
                )
              )
            )
            renewalOutcome <- renewalFiber.join
            _ <- IO {
              assert(renewalOutcome match
                case cats.effect.Outcome.Succeeded(_) => false
                case _                                => true)
            }
            _ <- IO.blocking(releaseReservation.countDown())
            _ <- holderFiber.joinWithNever
            retryReservation <- lease()
            fenceAfter <- reservationFence(db, retryReservation)
            _ <- IO {
              assertEquals(retryReservation, reservationId)
              assertEquals(fenceAfter, fenceBefore)
              assertEquals(fenceAfter._2, "active")
            }
          yield ()

          exercise.guarantee(IO.blocking(releaseReservation.countDown()))
        }
      yield ()
    }
  }

  private def awaitBlockedReservationCreation(db: Database): IO[Unit] =
    def loop(remaining: Int): IO[Unit] =
      scalarLong(
        db,
        """SELECT count(*) FROM pg_stat_activity
          |WHERE wait_event_type = 'Lock'
          |  AND query LIKE '%storage_budget_state%'
          |  AND pid <> pg_backend_pid()""".stripMargin
      ).flatMap { blocked =>
        if blocked > 0L then IO.unit
        else if remaining <= 0 then
          IO.raiseError(
            new AssertionError(
              "pool reservation never waited on the budget lock"
            )
          )
        else IO.sleep(10.millis) *> loop(remaining - 1)
      }
    loop(500)

  private def awaitBlockedReservationRenewal(db: Database): IO[Unit] =
    def loop(remaining: Int): IO[Unit] =
      scalarLong(
        db,
        """SELECT count(*) FROM pg_stat_activity
          |WHERE wait_event_type = 'Lock'
          |  AND query LIKE '%UPDATE toolycity.storage_reservation%'
          |  AND pid <> pg_backend_pid()""".stripMargin
      ).flatMap { blocked =>
        if blocked > 0L then IO.unit
        else if remaining <= 0 then
          IO.raiseError(
            new AssertionError(
              "pool renewal never waited on its reservation row"
            )
          )
        else IO.sleep(10.millis) *> loop(remaining - 1)
      }
    loop(500)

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

  private def verifyReservationConsumptionAvoidsBudgetLock(
      db: Database,
      dataset: DatasetId
  ): IO[Unit] =
    val reservationId = UUID.randomUUID()
    db.storageAdmission
      .reserve(reservationId, dataset, 10L, 10_000L)
      .flatMap { reservation =>
        val budgetLocked = new CountDownLatch(1)
        val releaseBudget = new CountDownLatch(1)

        val holder = db.transaction { connection =>
          lockBudget(connection)
          budgetLocked.countDown()
          awaitLatch(releaseBudget, "budget lock release")
        }

        val operation = for
          holderFiber <- holder.start
          _ <- awaitLatchIO(budgetLocked, "budget lock acquisition")
          consumed <- db
            .transaction { connection =>
              StorageReservationGate.consume(
                connection,
                reservation.reservationId,
                "schedule_import",
                reservationId.toString,
                reservation.fenceEpoch,
                1L,
                1L
              )
            }
            .as(true)
            .timeoutTo(2.seconds, IO.pure(false))
          _ = assert(
            consumed,
            "reservation consumption waited for the global budget row"
          )
          _ <- IO.blocking(releaseBudget.countDown())
          _ <- holderFiber.joinWithNever
        yield ()

        operation
          .guarantee(IO.blocking(releaseBudget.countDown()))
          .guarantee(reservation.release)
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

  private def reservationFence(db: Database, id: UUID): IO[(Long, String)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT fence_epoch, state FROM toolycity.storage_reservation WHERE reservation_id = ?"
        )
      ) { statement =>
        statement.setObject(1, id)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then (result.getLong(1), result.getString(2))
          else throw new IllegalStateException("reservation disappeared")
        }
      }
    }

  private def reservationGrowth(db: Database, id: UUID): IO[(Long, Long)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT reserved_bytes, consumed_bytes FROM toolycity.storage_reservation WHERE reservation_id = ?"
        )
      ) { statement =>
        statement.setObject(1, id)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then (result.getLong(1), result.getLong(2))
          else
            throw new IllegalStateException("storage reservation disappeared")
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

  private def acceptedStorageMeasurement(db: Database): IO[String] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT concat_ws('|', sampled_at::text, project_name,
            |storage_identity, database_incarnation_id::text,
            |persistent_inventory_identity, observed_bytes::text,
            |postgres_bytes::text, available_bytes::text,
            |covered_growth_watermark::text)
            |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getString(1)
          else throw new IllegalStateException("storage budget row is missing")
        }
      }
    }

  private def storageReservationCount(db: Database, id: UUID): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT count(*) FROM toolycity.storage_reservation WHERE reservation_id = ?"
        )
      ) { statement =>
        statement.setObject(1, id)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getLong(1)
          else throw new IllegalStateException("reservation count is missing")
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
