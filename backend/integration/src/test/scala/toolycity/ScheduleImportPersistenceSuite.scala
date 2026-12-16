package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.{ByteArrayOutputStream, DataOutputStream}
import java.sql.{Connection, PreparedStatement}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
import java.util.UUID
import javax.sql.DataSource
import munit.CatsEffectSuite
import org.flywaydb.core.Flyway
import org.flywaydb.core.api.MigrationVersion
import org.http4s.implicits.*
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.*
import toolycity.provider.*

class ScheduleImportPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  private val zone = ZoneId.of("Europe/Warsaw")
  private val effective =
    right(
      EffectivePeriod.from(
        LocalDate.parse("2026-01-01"),
        LocalDate.parse("2026-12-31")
      )
    )
  private val futureEffective =
    right(
      EffectivePeriod.from(
        LocalDate.parse("2026-12-01"),
        LocalDate.parse("2027-11-30")
      )
    )
  private val activationDate = LocalDate.parse("2026-06-15")
  private val futureActivationDate = LocalDate.parse("2026-12-15")

  test("Flyway upgrades the actual V1 schema while preserving existing data") {
    IntegrationServices.postgres.use { fixture =>
      val target = fixture.database.target
      val admin = target.dataSource(fixture.admin)
      for
        v1Migrations <- IO.blocking(migrateTo(target, fixture.migrator, "1"))
        _ = assertEquals(v1Migrations, 1)
        originalChecksum <- IO.blocking(migrationChecksum(admin, "1"))
        throughV8 <- IO.blocking(migrateTo(target, fixture.migrator, "8"))
        _ = assertEquals(throughV8, 7)
        _ <- IO.blocking(insertExistingRegion(admin))
        finalMigrations <- IntegrationServices.migrate(fixture)
        _ = assertEquals(finalMigrations, 7)
        upgradedChecksum <- IO.blocking(migrationChecksum(admin, "1"))
        _ = assertEquals(upgradedChecksum, originalChecksum)
        regionPreserved <- IO.blocking(
          existingRegionPresent(admin)
        )
        _ = assert(regionPreserved)
        ready <- Database.resource(fixture.database).use(_.ready)
        _ = assert(ready)
        secondStart <- IntegrationServices.migrate(fixture)
        _ = assertEquals(secondStart, 0)
      yield ()
    }
  }

  test(
    "schedule imports stage, validate, deduplicate and activate by service date"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val v1 = version(datasetId, "version-1", effective, "source-label")
      val v2 = version(datasetId, "version-2", futureEffective, "source-label")
      val v3 = version(datasetId, "version-3", futureEffective, "source-label")
      val v4 = version(datasetId, "version-4", futureEffective, "parallel-four")
      val v5 = version(datasetId, "version-5", futureEffective, "parallel-five")
      val recordsV1 = scheduleRecords(v1, namespace, "Transit")
      val recordsV2 = scheduleRecords(v2, namespace, "Transit future")
      val recordsV3 = scheduleRecords(v3, namespace, "Transit revised")
      val recordsV4 = scheduleRecords(v4, namespace, "Transit parallel four")
      val recordsV5 = scheduleRecords(v5, namespace, "Transit parallel five")
      val duplicateVersion =
        version(datasetId, "version-duplicate", effective, "source-label")
      val duplicateRecords =
        scheduleRecords(duplicateVersion, namespace, "Transit")
      val firstAttempt = UUID.randomUUID()
      val deduplicatedAttempt = UUID.randomUUID()
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val service = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(
                  maxTotalBytes = 3L * 1024L * 1024L * 1024L
                )
              )
              for
                first <- service.importSchedule(
                  firstAttempt,
                  request,
                  v1,
                  acquisition(request, v1, recordsV1)
                )
                retried <- service.importSchedule(
                  firstAttempt,
                  request,
                  v1,
                  acquisition(request, v1, recordsV1)
                )
                _ = assertEquals(retried, v1.id)
                storedTrip <- db.schedules.findTrip(v1.id, tripId(namespace))
                _ = assert(storedTrip.nonEmpty)
                storedShape <- db.schedules.findShape(
                  v1.id,
                  shapeId(namespace)
                )
                _ = assertEquals(
                  storedShape.map(_.points.map(_.sequence.value)),
                  Some(Vector(1L, 2L))
                )
                importedShapeGeometry <- db.transaction(connection =>
                  readShapeGeometry(
                    connection,
                    providerId.value,
                    datasetId.value,
                    v1.id.value,
                    "shape-1"
                  )
                )
                _ = assertEquals(
                  importedShapeGeometry,
                  Some((4326, 2, 21.01, 52.23, 21.02, 52.24))
                )
                capacityPlans <- db.transaction(connection =>
                  explainScheduleCapacityQueries(
                    connection,
                    providerId.value,
                    datasetId.value,
                    v1.id.value
                  )
                )
                _ = capacityPlans.foreach(println)
                _ <- service.activate(v1.id, activationDate)
                activeBefore <- service.activeVersion(datasetId, activationDate)
                _ = assertEquals(activeBefore, Some(v1.id))
                future <- service.importSchedule(
                  UUID.randomUUID(),
                  request,
                  v2,
                  acquisition(request, v2, recordsV2)
                )
                _ = assertEquals(future, v2.id)
                activeUnchanged <- service.activeVersion(
                  datasetId,
                  activationDate
                )
                _ = assertEquals(activeUnchanged, Some(v1.id))
                invalidFutureActivation <- service
                  .activate(v2.id, activationDate)
                  .attempt
                _ = assert(invalidFutureActivation.isLeft)
                activeAfterRejected <- service.activeVersion(
                  datasetId,
                  activationDate
                )
                _ = assertEquals(activeAfterRejected, Some(v1.id))
                reordered <- service.importSchedule(
                  deduplicatedAttempt,
                  request,
                  duplicateVersion,
                  acquisition(
                    request,
                    duplicateVersion,
                    duplicateRecords.reverse
                  )
                )
                _ = assertEquals(reordered, v1.id)
                contentAttempts <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_attempt WHERE content_version_id = ? AND state IN ('ready', 'active', 'superseded')"
                  )(_.setString(1, v1.id.value))
                )
                _ = assertEquals(contentAttempts, 2L)
                _ <- configureActivationFailure(
                  fixture.database.target,
                  fixture.admin,
                  install = true
                )
                failedAtCommit <- service
                  .activate(v2.id, futureActivationDate)
                  .attempt
                activeAfterCommitFailure <- service.activeVersion(
                  datasetId,
                  futureActivationDate
                )
                stillReady <- db.schedules.findVersion(v2.id)
                _ = assert(failedAtCommit.isLeft)
                _ = assertEquals(activeAfterCommitFailure, Some(v1.id))
                _ = assert(stillReady.nonEmpty)
                _ <- configureActivationFailure(
                  fixture.database.target,
                  fixture.admin,
                  install = false
                )
                _ <- service.activate(v2.id, futureActivationDate)
                activeEarlier <- service.activeVersion(
                  datasetId,
                  activationDate
                )
                _ = assertEquals(activeEarlier, Some(v1.id))
                activeFuture <- service.activeVersion(
                  datasetId,
                  futureActivationDate
                )
                _ = assertEquals(activeFuture, Some(v2.id))
                third <- service.importSchedule(
                  UUID.randomUUID(),
                  request,
                  v3,
                  acquisition(request, v3, recordsV3)
                )
                _ = assertEquals(third, v3.id)
                concurrent <- Vector(
                  service.activate(v2.id, futureActivationDate).attempt,
                  service.activate(v3.id, futureActivationDate).attempt
                ).parSequence
                _ = assert(concurrent.exists(_.isRight))
                activeCount <- db.transaction(connection =>
                  queryLong(
                    connection,
                    """SELECT count(*) FROM toolycity.schedule_version
                      |WHERE provider_id = ? AND dataset_id = ? AND visibility_state = 'active'""".stripMargin
                  ) { statement =>
                    statement.setString(1, providerId.value)
                    statement.setString(2, datasetId.value)
                  }
                )
                _ = assertEquals(activeCount, 1L)
                activeId <- service.activeVersion(
                  datasetId,
                  futureActivationDate
                )
                _ = assert(activeId.contains(v2.id) || activeId.contains(v3.id))
                concurrentImports <- Vector(
                  service
                    .importSchedule(
                      UUID.randomUUID(),
                      request,
                      v4,
                      acquisition(request, v4, recordsV4)
                    )
                    .attempt,
                  service
                    .importSchedule(
                      UUID.randomUUID(),
                      request,
                      v5,
                      acquisition(request, v5, recordsV5)
                    )
                    .attempt
                ).parSequence
                _ = assert(
                  concurrentImports.forall(_.isRight),
                  concurrentImports.flatMap(_.left.toOption.map(_.toString))
                )
                _ = assertEquals(first, v1.id)
                _ <- IO.blocking {
                  val admin = fixture.database.target.dataSource(fixture.admin)
                  Using.resource(admin.getConnection()) { connection =>
                    Using.resource(
                      connection.prepareStatement(
                        "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id IN (?, ?)"
                      )
                    ) { statement =>
                      statement.setObject(
                        1,
                        Instant
                          .now()
                          .minusSeconds(2 * 24 * 60 * 60L)
                          .atZone(ZoneId.of("UTC"))
                          .toOffsetDateTime
                      )
                      statement.setObject(2, firstAttempt)
                      statement.setObject(3, deduplicatedAttempt)
                      assertEquals(statement.executeUpdate(), 2)
                    }
                  }
                }
                cleaned <- cats.Monad[IO].tailRecM(0) { pass =>
                  db.retention
                    .cleanup(
                      RetentionPolicy(batchRows = 1),
                      Instant
                        .now()
                        .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
                    ) *> db
                    .transaction { connection =>
                      queryLong(
                        connection,
                        """WITH targets AS (SELECT unnest(ARRAY[?::uuid, ?::uuid]) AS attempt_id)
                        |SELECT
                        |  (SELECT count(*) FROM toolycity.schedule_import_staged_agency row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_operator row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_route row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop_area row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar_weekly row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar_exception row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_shape row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_shape_point row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_trip row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop_time row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_frequency row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_record_identity row JOIN targets USING (attempt_id))
                        |+ (SELECT count(*) FROM toolycity.schedule_import_materialization row JOIN targets USING (attempt_id))""".stripMargin
                      ) { statement =>
                        statement.setObject(1, firstAttempt)
                        statement.setObject(2, deduplicatedAttempt)
                      }
                    }
                    .map { remaining =>
                      if remaining == 0 then Left(pass)
                      else if pass >= 100 then
                        throw new IllegalStateException(
                          "completed staging cleanup did not finish within its bounded test passes"
                        )
                      else Right(pass + 1)
                    }
                }
                _ = assert(cleaned > 0)
                retainedAttempts <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_attempt WHERE attempt_id IN (?, ?)"
                  ) { statement =>
                    statement.setObject(1, firstAttempt)
                    statement.setObject(2, deduplicatedAttempt)
                  }
                )
                _ = assertEquals(retainedAttempts, 2L)
                retainedTrip <- db.schedules.findTrip(v1.id, tripId(namespace))
                _ = assert(retainedTrip.nonEmpty)
                retainedActive <- service.activeVersion(
                  datasetId,
                  futureActivationDate
                )
                _ = assertEquals(retainedActive, activeId)
                replayedFirst <- service.importSchedule(
                  firstAttempt,
                  request,
                  v1,
                  acquisition(request, v1, recordsV1)
                )
                replayedDedup <- service.importSchedule(
                  deduplicatedAttempt,
                  request,
                  duplicateVersion,
                  acquisition(request, duplicateVersion, duplicateRecords)
                )
                _ = assertEquals(replayedFirst, v1.id)
                _ = assertEquals(replayedDedup, v1.id)
              yield ()
            }
        }
      yield ()
    }
  }

  test(
    "bounded staging cleanup reports work across eligible attempts and locks"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val oldestVersion =
        version(datasetId, "cleanup-oldest", effective, "cleanup-oldest")
      val laterVersion =
        version(datasetId, "cleanup-later", futureEffective, "cleanup-later")
      val oldestAttempt = UUID.randomUUID()
      val laterAttempt = UUID.randomUUID()
      val cleanupNow =
        Instant
          .now()
          .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
          .plusSeconds(120)
      val completedBefore = cleanupNow.minusSeconds(1)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *> IO.defer {
            val service = ScheduleImportService(
              db.scheduleImports,
              db.storageAdmission,
              ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
            )
            for
              oldestImported <- service.importSchedule(
                oldestAttempt,
                request,
                oldestVersion,
                acquisition(
                  request,
                  oldestVersion,
                  scheduleRecords(oldestVersion, namespace, "Oldest")
                )
              )
              laterImported <- service.importSchedule(
                laterAttempt,
                request,
                laterVersion,
                acquisition(
                  request,
                  laterVersion,
                  scheduleRecords(laterVersion, namespace, "Later")
                )
              )
              _ = assertEquals(oldestImported, oldestVersion.id)
              _ = assertEquals(laterImported, laterVersion.id)
              _ <- IO.blocking {
                val admin = fixture.database.target.dataSource(fixture.admin)
                Using.resource(admin.getConnection()) { connection =>
                  Using.resource(
                    connection.prepareStatement(
                      "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
                    )
                  ) { statement =>
                    statement.setObject(
                      1,
                      cleanupNow
                        .minusSeconds(30)
                        .atZone(ZoneId.of("UTC"))
                        .toOffsetDateTime
                    )
                    statement.setObject(2, oldestAttempt)
                    assertEquals(statement.executeUpdate(), 1)
                  }
                  Using.resource(
                    connection.prepareStatement(
                      "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
                    )
                  ) { statement =>
                    statement.setObject(
                      1,
                      cleanupNow
                        .minusSeconds(20)
                        .atZone(ZoneId.of("UTC"))
                        .toOffsetDateTime
                    )
                    statement.setObject(2, laterAttempt)
                    assertEquals(statement.executeUpdate(), 1)
                  }

                  val stagingTables = Vector(
                    "schedule_import_staged_calendar_weekly",
                    "schedule_import_staged_calendar_exception",
                    "schedule_import_staged_shape_point",
                    "schedule_import_staged_stop_time",
                    "schedule_import_staged_frequency",
                    "schedule_import_staged_route",
                    "schedule_import_staged_stop",
                    "schedule_import_staged_trip",
                    "schedule_import_staged_operator",
                    "schedule_import_staged_stop_area",
                    "schedule_import_staged_calendar",
                    "schedule_import_staged_shape",
                    "schedule_import_record_identity",
                    "schedule_import_materialization"
                  )
                  stagingTables.foreach { table =>
                    Using.resource(
                      connection.prepareStatement(
                        s"DELETE FROM toolycity.$table WHERE attempt_id = ?"
                      )
                    ) { statement =>
                      statement.setObject(1, oldestAttempt)
                      statement.executeUpdate()
                    }
                  }
                  Using.resource(
                    connection.prepareStatement(
                      "DELETE FROM toolycity.schedule_import_staged_agency WHERE attempt_id = ? AND row_id NOT IN (SELECT row_id FROM toolycity.schedule_import_staged_agency WHERE attempt_id = ? ORDER BY row_id LIMIT 1)"
                    )
                  ) { statement =>
                    statement.setObject(1, oldestAttempt)
                    statement.setObject(2, oldestAttempt)
                    statement.executeUpdate()
                  }
                }
              }
              oldestInitiallyHadRows <- IO.blocking(
                hasCompletedStagingRows(fixture, oldestAttempt)
              )
              laterInitiallyHadRows <- IO.blocking(
                hasCompletedStagingRows(fixture, laterAttempt)
              )
              _ = assert(oldestInitiallyHadRows && laterInitiallyHadRows)
              firstBatch <- IO.blocking(
                runCompletedStagingBatch(
                  fixture,
                  cleanupNow,
                  completedBefore,
                  1
                )
              )
              _ = assertEquals(firstBatch, (1, true))
              oldestAfterFirst <- IO.blocking(
                hasCompletedStagingRows(fixture, oldestAttempt)
              )
              laterAfterFirst <- IO.blocking(
                hasCompletedStagingRows(fixture, laterAttempt)
              )
              _ = assert(!oldestAfterFirst)
              _ = assert(laterAfterFirst)
              repositoryReportsLockedWork <- Resource
                .make(IO.blocking(lockScheduleAttempt(fixture, laterAttempt))) {
                  connection =>
                    IO.blocking {
                      connection.rollback()
                      connection.close()
                    }
                }
                .use { _ =>
                  db.retention
                    .cleanup(
                      RetentionPolicy(
                        completedStagingAge = 1.second,
                        batchRows = 1
                      ),
                      cleanupNow
                    )
                    .map(_.workRemains)
                }
              _ = assert(repositoryReportsLockedWork)
              boundedResults <- cats
                .Monad[IO]
                .tailRecM(
                  Vector.empty[(Int, Boolean)]
                ) { results =>
                  IO.blocking(
                    runCompletedStagingBatch(
                      fixture,
                      cleanupNow,
                      completedBefore,
                      1
                    )
                  ).map { batch =>
                    val next = results :+ batch
                    if batch._2 then
                      if next.size >= 500 then
                        throw new IllegalStateException(
                          "completed staging cleanup exceeded its bounded test passes"
                        )
                      Left(next)
                    else Right(next)
                  }
                }
              _ = assert(boundedResults.nonEmpty)
              _ = assert(boundedResults.dropRight(1).forall(_._2))
              _ = assertEquals(boundedResults.last._2, false)
              _ = assertEquals(boundedResults.last._1, 1)
              laterAfterCleanup <- IO.blocking(
                hasCompletedStagingRows(fixture, laterAttempt)
              )
              retainedOldestTrip <- db.schedules.findTrip(
                oldestVersion.id,
                tripId(namespace)
              )
              retainedLaterTrip <- db.schedules.findTrip(
                laterVersion.id,
                tripId(namespace)
              )
              _ = assert(!laterAfterCleanup)
              _ = assert(retainedOldestTrip.nonEmpty)
              _ = assert(retainedLaterTrip.nonEmpty)
            yield ()
          }
        }
      yield ()
    }
  }

  test(
    "controlled-validation imports cannot be activated, read, or deduplicated into production"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, _, datasetId, namespace) = scopeFixture()
      val validationRequest = right(
        ScheduleRequest.from(
          metadata,
          request.feedId,
          datasetId,
          namespace,
          AdmissionPurpose.ControlledValidation
        )
      )
      val validationVersion =
        version(datasetId, "validation-only", effective, "same-source")
      val productionVersion =
        version(datasetId, "production-copy", effective, "same-source")
      val validationRecords =
        scheduleRecords(validationVersion, namespace, "Transit")
      val productionRecords =
        scheduleRecords(productionVersion, namespace, "Transit")
      val validationAttempt = UUID.randomUUID()

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val service = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
              )
              for
                validationImported <- service.importSchedule(
                  validationAttempt,
                  validationRequest,
                  validationVersion,
                  acquisition(
                    validationRequest,
                    validationVersion,
                    validationRecords
                  )
                )
                validationVisible <- db.schedules.findVersion(
                  validationVersion.id
                )
                activation <- service
                  .activate(validationVersion.id, activationDate)
                  .attempt
                active <- service.activeVersion(datasetId, activationDate)
                productionImported <- service.importSchedule(
                  UUID.randomUUID(),
                  request,
                  productionVersion,
                  acquisition(request, productionVersion, productionRecords)
                )
                productionVisible <- db.schedules.findVersion(
                  productionVersion.id
                )
                _ <- IO.blocking {
                  val admin = fixture.database.target.dataSource(fixture.admin)
                  Using.resource(admin.getConnection()) { connection =>
                    Using.resource(
                      connection.prepareStatement(
                        "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
                      )
                    ) { statement =>
                      statement.setObject(
                        1,
                        Instant
                          .now()
                          .minusSeconds(10)
                          .atZone(ZoneId.of("UTC"))
                          .toOffsetDateTime
                      )
                      statement.setObject(2, validationAttempt)
                      assertEquals(statement.executeUpdate(), 1)
                    }
                  }
                }
                cleanedValidation <- cats.Monad[IO].tailRecM(0) { pass =>
                  db.retention
                    .cleanup(
                      RetentionPolicy(
                        completedStagingAge = 1.second,
                        batchRows = 1
                      ),
                      Instant
                        .now()
                        .truncatedTo(
                          java.time.temporal.ChronoUnit.MICROS
                        )
                    ) *> db
                    .transaction { connection =>
                      queryLong(
                        connection,
                        """SELECT
                        |  (SELECT count(*) FROM toolycity.schedule_import_staged_agency WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_operator WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_route WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop_area WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar_weekly WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_calendar_exception WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_shape WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_shape_point WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_trip WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_stop_time WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_staged_frequency WHERE attempt_id = ?)
                      |+ (SELECT count(*) FROM toolycity.schedule_import_record_identity WHERE attempt_id = ?)
                        |+ (SELECT count(*) FROM toolycity.schedule_import_materialization WHERE attempt_id = ?)""".stripMargin
                      ) { statement =>
                        (1 to 15).foreach(
                          statement.setObject(_, validationAttempt)
                        )
                      }
                    }
                    .map { remaining =>
                      if remaining == 0 then Left(pass)
                      else if pass >= 100 then
                        throw new IllegalStateException(
                          "controlled-validation staging cleanup did not finish in bounded passes"
                        )
                      else Right(pass + 1)
                    }
                }
                validationLifecycle <- db.transaction(connection =>
                  queryLong(
                    connection,
                    """SELECT count(*) FROM toolycity.schedule_version
                      |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
                    |  AND visibility_state = 'ready' AND content_identity IS NULL""".stripMargin
                  ) { statement =>
                    statement.setString(1, datasetId.providerId.value)
                    statement.setString(2, datasetId.value)
                    statement.setString(3, validationVersion.id.value)
                  }
                )
                validationReadableAfterCleanup <- db.schedules.findVersion(
                  validationVersion.id
                )
                validationActivationAfterCleanup <- service
                  .activate(validationVersion.id, activationDate)
                  .attempt
                violations = Vector(
                  Option.when(validationImported != validationVersion.id)(
                    "controlled import result changed"
                  ),
                  Option.when(validationVisible.nonEmpty)(
                    "controlled version is readable"
                  ),
                  Option.when(activation.isRight)(
                    "controlled version was activated"
                  ),
                  Option.when(active.contains(validationVersion.id))(
                    "controlled version is active"
                  ),
                  Option.when(productionImported != productionVersion.id)(
                    "production import deduplicated to controlled content"
                  ),
                  Option.when(productionVisible.isEmpty)(
                    "production version was not persisted"
                  ),
                  Option.when(cleanedValidation == 0)(
                    "controlled-validation staging was not removed"
                  ),
                  Option.when(validationLifecycle != 1L)(
                    "controlled version lifecycle changed during staging cleanup"
                  ),
                  Option.when(validationReadableAfterCleanup.nonEmpty)(
                    "cleaned controlled version became readable"
                  ),
                  Option.when(validationActivationAfterCleanup.isRight)(
                    "cleaned controlled version became activatable"
                  )
                ).flatten
                _ = assertEquals(violations, Vector.empty)
              yield ()
            }
        }
      yield ()
    }
  }

  test(
    "schedule import rechecks provider admission before its first mutation"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val pendingVersion =
        version(datasetId, "stale-catalog-version", effective, "stale")
      val records = scheduleRecords(pendingVersion, namespace, "Transit")
      val attemptId = UUID.randomUUID()
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    "UPDATE toolycity.catalog_provider SET certification = 'rejected' WHERE provider_id = ?"
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            } *>
            IO.defer {
              val service = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
              )
              for
                imported <- service
                  .importSchedule(
                    attemptId,
                    request,
                    pendingVersion,
                    acquisition(request, pendingVersion, records)
                  )
                  .attempt
                attempts <- attemptCount(db, attemptId)
                _ = assert(imported.isLeft)
                _ = assertEquals(attempts, 0L)
              yield ()
            }
        }
      yield ()
    }
  }

  test(
    "provider errors and storage denial keep incomplete versions unreadable"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val partialVersion =
        version(datasetId, "partial-version", effective, "partial")
      val deniedVersion =
        version(datasetId, "denied-version", effective, "denied")
      val batchDeniedVersion =
        version(datasetId, "batch-denied-version", effective, "batch-denied")
      val invalidReferenceVersion =
        version(
          datasetId,
          "invalid-reference-version",
          effective,
          "invalid-reference"
        )
      val oversizedVersion =
        version(datasetId, "oversized-version", effective, "oversized")
      val oversizedStringVersion = version(
        datasetId,
        "oversized-string-version",
        effective,
        "oversized-string"
      )
      val emptyVersion =
        version(datasetId, "empty-version", effective, "empty")
      val cancelledVersion =
        version(datasetId, "cancelled-version", effective, "cancelled")
      val scopeMismatchVersion =
        version(
          datasetId,
          "scope-mismatch-version",
          effective,
          "scope-mismatch"
        )
      val validationRequest = right(
        ScheduleRequest.from(
          metadata,
          request.feedId,
          datasetId,
          namespace,
          AdmissionPurpose.ControlledValidation
        )
      )
      val records = scheduleRecords(partialVersion, namespace, "Transit")
      val invalidReferenceRecords = scheduleRecords(
        invalidReferenceVersion,
        namespace,
        "Transit"
      ).filter {
        case ScheduleRecord.RouteValue(_) => false
        case _                            => true
      }
      val cancelledRecords = scheduleRecords(
        cancelledVersion,
        namespace,
        "Transit"
      )
      val oneRecordChunk = right(ScheduleChunk.from(Vector(records.head)))
      val failedAcquisition = right(
        ScheduleAcquisition.from(
          request,
          partialVersion,
          Stream
            .emits(
              Vector(
                Right(oneRecordChunk),
                Left(ProviderError.Unavailable(providerId, request.feedId))
              )
            )
            .covary[IO]
        )
      )
      val twoChunks = right(
        ScheduleAcquisition.from(
          request,
          batchDeniedVersion,
          Stream
            .emits(
              Vector(
                Right(
                  right(
                    ScheduleChunk.from(
                      Vector(
                        scheduleRecords(
                          batchDeniedVersion,
                          namespace,
                          "Transit"
                        ).head
                      )
                    )
                  )
                ),
                Right(
                  right(
                    ScheduleChunk.from(
                      Vector(
                        scheduleRecords(
                          batchDeniedVersion,
                          namespace,
                          "Transit"
                        ).tail.head
                      )
                    )
                  )
                )
              )
            )
            .covary[IO]
        )
      )
      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val providerFailureService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(db.storageAdmission),
                telemetry = metrics
              )
              val noAdmissionService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(
                  db.storageAdmission,
                  rejectReservation = true
                ),
                telemetry = metrics
              )
              val laterDenialService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(
                  db.storageAdmission,
                  rejectBatch = Some(2)
                ),
                telemetry = metrics
              )
              val boundedService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(db.storageAdmission),
                ScheduleImportLimits(maxChildrenPerRecord = 1),
                metrics
              )
              val boundedStringService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(db.storageAdmission),
                ScheduleImportLimits(
                  maxBytesPerBatch = 1024L,
                  maxTotalRecords = 10000L,
                  maxTotalSqlRows = 10000L,
                  maxTotalBytes = 16L * 1024L * 1024L
                ),
                metrics
              )
              val oversizedAgency = right(
                Agency.from(
                  agencyId(namespace),
                  Some("x" * (1024 * 1024)),
                  Some(zone)
                )
              )
              val oversizedStringRecords =
                ScheduleRecord.AgencyValue(oversizedAgency) +:
                  scheduleRecords(
                    oversizedStringVersion,
                    namespace,
                    "Transit"
                  ).filter {
                    case ScheduleRecord.AgencyValue(_) => false
                    case _                             => true
                  }
              for
                bypassAttempt = UUID.randomUUID()
                bypassOwner = ScheduleImportOwner(
                  request.providerId,
                  request.datasetId,
                  request.feedId,
                  request.purpose
                )
                bypassWrite <- db.scheduleImports
                  .begin(
                    bypassAttempt,
                    bypassOwner,
                    partialVersion,
                    2,
                    UUID.randomUUID(),
                    1L
                  )
                  .attempt
                bypassRows <- attemptCount(db, bypassAttempt)
                _ = assert(bypassWrite.isLeft)
                _ = assertEquals(bypassRows, 0L)
                failed <- providerFailureService
                  .importSchedule(
                    UUID.randomUUID(),
                    request,
                    partialVersion,
                    Resource
                      .pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
                        Right(failedAcquisition)
                      )
                  )
                  .attempt
                hiddenAgency <- db.schedules.findAgency(
                  partialVersion.id,
                  agencyId(namespace)
                )
                _ = assert(failed.isLeft)
                _ = assertEquals(hiddenAgency, None)
                deniedAttempt = UUID.randomUUID()
                denied <- noAdmissionService
                  .importSchedule(
                    deniedAttempt,
                    request,
                    deniedVersion,
                    acquisition(request, deniedVersion, records)
                  )
                  .attempt
                deniedRows <- attemptCount(db, deniedAttempt)
                _ = assert(denied.isLeft)
                _ = assertEquals(deniedRows, 0L)
                partialBatchAttempt = UUID.randomUUID()
                batchDenied <- laterDenialService
                  .importSchedule(
                    partialBatchAttempt,
                    request,
                    batchDeniedVersion,
                    Resource
                      .pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
                        Right(twoChunks)
                      )
                  )
                  .attempt
                stageCount <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_staged_trip WHERE attempt_id = ?"
                  )(_.setObject(1, partialBatchAttempt))
                )
                hiddenVersion <- db.schedules.findVersion(batchDeniedVersion.id)
                _ = assert(batchDenied.isLeft)
                _ = assertEquals(stageCount, 1L)
                _ = assertEquals(hiddenVersion, None)
                invalidAttempt = UUID.randomUUID()
                invalidResult <- providerFailureService
                  .importSchedule(
                    invalidAttempt,
                    request,
                    invalidReferenceVersion,
                    acquisition(
                      request,
                      invalidReferenceVersion,
                      invalidReferenceRecords
                    )
                  )
                  .attempt
                invalidTripRows <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_staged_trip WHERE attempt_id = ?"
                  )(_.setObject(1, invalidAttempt))
                )
                invalidState <- attemptState(db, invalidAttempt)
                invalidVisible <- db.schedules.findVersion(
                  invalidReferenceVersion.id
                )
                _ = assert(invalidResult.isLeft)
                _ = assertEquals(invalidTripRows, 1L)
                _ = assertEquals(invalidState, Some("failed"))
                _ = assertEquals(invalidVisible, None)
                oversizedAttempt = UUID.randomUUID()
                oversized <- boundedService
                  .importSchedule(
                    oversizedAttempt,
                    request,
                    oversizedVersion,
                    acquisition(
                      request,
                      oversizedVersion,
                      scheduleRecords(oversizedVersion, namespace, "Transit")
                    )
                  )
                  .attempt
                oversizedRows <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_record_identity WHERE attempt_id = ?"
                  )(_.setObject(1, oversizedAttempt))
                )
                _ = assert(oversized.isLeft)
                _ = assertEquals(oversizedRows, 0L)
                oversizedStringAttempt = UUID.randomUUID()
                oversizedString <- boundedStringService
                  .importSchedule(
                    oversizedStringAttempt,
                    request,
                    oversizedStringVersion,
                    acquisition(
                      request,
                      oversizedStringVersion,
                      oversizedStringRecords
                    )
                  )
                  .attempt
                oversizedStringRows <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_record_identity WHERE attempt_id = ?"
                  )(_.setObject(1, oversizedStringAttempt))
                )
                _ = assert(oversizedString.isLeft)
                _ = assertEquals(oversizedStringRows, 0L)
                emptyAttempt = UUID.randomUUID()
                emptyResult <- providerFailureService
                  .importSchedule(
                    emptyAttempt,
                    request,
                    emptyVersion,
                    acquisition(request, emptyVersion, Vector.empty)
                  )
                  .attempt
                emptyState <- attemptState(db, emptyAttempt)
                emptyVisible <- db.schedules.findVersion(emptyVersion.id)
                _ = assert(emptyResult.isLeft)
                _ = assertEquals(emptyState, Some("failed"))
                _ = assertEquals(emptyVisible, None)
                mismatchedAttempt = UUID.randomUUID()
                mismatchedScope <- providerFailureService
                  .importSchedule(
                    mismatchedAttempt,
                    request,
                    scopeMismatchVersion,
                    acquisition(
                      validationRequest,
                      scopeMismatchVersion,
                      scheduleRecords(
                        scopeMismatchVersion,
                        namespace,
                        "Transit"
                      )
                    )
                  )
                  .attempt
                mismatchedState <- attemptState(db, mismatchedAttempt)
                mismatchedVisible <- db.schedules.findVersion(
                  scopeMismatchVersion.id
                )
                _ = assert(mismatchedScope.isLeft)
                _ = assertEquals(mismatchedState, Some("failed"))
                _ = assertEquals(mismatchedVisible, None)
                cancelSignal <- Deferred[IO, Unit]
                cancelChunk = right(
                  ScheduleChunk.from(cancelledRecords.take(3))
                )
                cancelStream =
                  Stream
                    .emit(
                      Right(cancelChunk): Either[ProviderError, ScheduleChunk]
                    )
                    .covary[IO] ++
                    Stream.eval(cancelSignal.complete(())).drain ++
                    Stream.eval(
                      IO.never[Either[ProviderError, ScheduleChunk]]
                    )
                cancelAcquisition = right(
                  ScheduleAcquisition.from(
                    request,
                    cancelledVersion,
                    cancelStream
                  )
                )
                cancelAttempt = UUID.randomUUID()
                cancelFiber <- providerFailureService
                  .importSchedule(
                    cancelAttempt,
                    request,
                    cancelledVersion,
                    Resource
                      .pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
                        Right(cancelAcquisition)
                      )
                  )
                  .start
                _ <- cancelSignal.get
                _ <- cancelFiber.cancel
                cancelState <- attemptState(db, cancelAttempt)
                cancelledTripRows <- db.transaction(connection =>
                  queryLong(
                    connection,
                    "SELECT count(*) FROM toolycity.schedule_import_staged_trip WHERE attempt_id = ?"
                  )(_.setObject(1, cancelAttempt))
                )
                cancelledVisible <- db.schedules.findVersion(
                  cancelledVersion.id
                )
                _ = assertEquals(cancelState, Some("failed"))
                _ = assertEquals(cancelledTripRows, 1L)
                _ = assertEquals(cancelledVisible, None)
                metricsSuccessVersion = version(
                  datasetId,
                  "metrics-success",
                  effective,
                  "metrics-success"
                )
                metricsSuccessRecords = scheduleRecords(
                  metricsSuccessVersion,
                  namespace,
                  "Metrics test"
                )
                metricsSuccess <- providerFailureService.importSchedule(
                  UUID.randomUUID(),
                  request,
                  metricsSuccessVersion,
                  acquisition(
                    request,
                    metricsSuccessVersion,
                    metricsSuccessRecords
                  )
                )
                _ = assertEquals(metricsSuccess, metricsSuccessVersion.id)
              yield ()
            }
        }
        response <- metrics.routes.orNotFound
          .run(org.http4s.Request[IO](uri = uri"/metrics"))
        body <- response.bodyText.compile.string
        _ = assert(
          body.matches(
            "(?s).*toolycity_schedule_imports_total\\{outcome=\"success\"\\} [1-9][0-9]*.*"
          )
        )
        _ = assert(
          body.matches(
            "(?s).*toolycity_schedule_imports_total\\{outcome=\"failure\"\\} [1-9][0-9]*.*"
          )
        )
        _ = assert(
          body.matches(
            "(?s).*toolycity_schedule_import_batches_total [1-9][0-9]*.*"
          )
        )
      yield ()
    }
  }

  test("materialization resumes from its last committed page") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val importedVersion =
        version(datasetId, "resumed-version", effective, "resumable")
      val firstAgency = right(
        Agency.from(
          right(AgencyId.from(namespace, "agency-resume-1")),
          Some("First agency"),
          Some(zone)
        )
      )
      val secondAgency = right(
        Agency.from(
          right(AgencyId.from(namespace, "agency-resume-2")),
          Some("Second agency"),
          Some(zone)
        )
      )
      val owner = ScheduleImportOwner(
        providerId,
        datasetId,
        request.feedId,
        AdmissionPurpose.Production
      )
      val attemptId = UUID.randomUUID()
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *> {
            for
              reservation <- db.storageAdmission.reserve(
                attemptId,
                datasetId,
                maxRows = 41L,
                maxBytes = 20000L
              )
              phase <- db.scheduleImports.begin(
                attemptId,
                owner,
                importedVersion,
                maxConcurrentAttempts = 2,
                reservationId = reservation.reservationId,
                fenceEpoch = reservation.fenceEpoch
              )
              _ = assertEquals(phase, ScheduleImportPhase.Staging)
              _ <- db.scheduleImports.append(
                attemptId,
                Vector(agencyRecord(firstAgency), agencyRecord(secondAgency)),
                maxTotalRecords = 10,
                maxTotalSqlRows = 20,
                maxTotalBytes = 10000,
                reservationId = reservation.reservationId,
                fenceEpoch = reservation.fenceEpoch
              )
              pageCount <- Ref.of[IO, Int](0)
              secondPageReached <- Deferred[IO, Unit]
              interruptAfterFirstPage = pageCount.updateAndGet(_ + 1).flatMap {
                case 2 => secondPageReached.complete(()).void *> IO.never[Unit]
                case _ => IO.unit
              }
              materialization <- db.scheduleImports
                .complete(
                  attemptId,
                  allowEmpty = false,
                  materializationPageRows = 1,
                  reservationId = reservation.reservationId,
                  fenceEpoch = reservation.fenceEpoch,
                  beforeMaterializationPage = interruptAfterFirstPage
                )
                .start
              _ <- secondPageReached.get
              _ <- materialization.cancel
              cursor <- db.transaction(connection =>
                queryLong(
                  connection,
                  "SELECT last_row_id FROM toolycity.schedule_import_materialization WHERE attempt_id = ? AND table_name = 'agency'"
                )(_.setObject(1, attemptId))
              )
              stateAfterInterruption <- attemptState(db, attemptId)
              hiddenDuringMaterialization <- db.schedules.findAgency(
                importedVersion.id,
                firstAgency.id
              )
              _ = assert(cursor > 0L)
              _ = assertEquals(stateAfterInterruption, Some("staging"))
              _ = assertEquals(hiddenDuringMaterialization, None)
              resumed <- db.scheduleImports.complete(
                attemptId,
                allowEmpty = false,
                materializationPageRows = 1,
                reservationId = reservation.reservationId,
                fenceEpoch = reservation.fenceEpoch,
                beforeMaterializationPage = IO.unit
              )
              firstStored <- db.schedules.findAgency(
                importedVersion.id,
                firstAgency.id
              )
              secondStored <- db.schedules.findAgency(
                importedVersion.id,
                secondAgency.id
              )
              _ = assertEquals(resumed, Some(importedVersion.id))
              _ = assert(firstStored.nonEmpty && secondStored.nonEmpty)
              readyState <- attemptState(db, attemptId)
              _ = assertEquals(readyState, Some("ready"))
              _ <- reservation.commit(0L, 0L)
            yield ()
          }
        }
      yield ()
    }
  }

  test(
    "content identity streams across JDBC fetch pages and detects changed retries"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val largeVersion =
        version(datasetId, "paged-content-version", effective, "paged-source")
      val duplicateVersion = version(
        datasetId,
        "paged-content-duplicate",
        effective,
        "paged-source"
      )
      val records = (1 to 1105).toVector.map { index =>
        val agency = right(
          Agency.from(
            right(AgencyId.from(namespace, s"paged-agency-$index")),
            Some(s"Agency $index"),
            Some(zone)
          )
        )
        ScheduleRecord.AgencyValue(agency)
      }
      val retryVersion =
        version(datasetId, "changed-retry-version", effective, "retry-source")
      val canonicalVersion =
        version(
          datasetId,
          "canonical-retry-version",
          effective,
          "canonical-source"
        )
      val retryAttempt = UUID.randomUUID()
      val canonicalAttempt = UUID.randomUUID()
      val owner = ScheduleImportOwner(
        providerId,
        datasetId,
        request.feedId,
        request.purpose
      )
      val originalAgency = right(
        Agency.from(
          right(AgencyId.from(namespace, "changed-retry-agency")),
          Some("Original value"),
          Some(zone)
        )
      )
      val changedAgency = right(
        Agency.from(
          originalAgency.id,
          Some("Changed value"),
          Some(zone)
        )
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            (for
              imported <- IntegrationServices.importSchedule(
                db,
                request,
                largeVersion,
                records
              )
              duplicate <- IntegrationServices.importSchedule(
                db,
                request,
                duplicateVersion,
                records.reverse
              )
              _ = assertEquals(imported, largeVersion.id)
              _ = assertEquals(duplicate, largeVersion.id)
              identityCount <- db.transaction(connection =>
                queryLong(
                  connection,
                  """SELECT count(*) FROM toolycity.schedule_import_record_identity
                    |WHERE attempt_id IN (
                    |  SELECT attempt_id FROM toolycity.schedule_import_attempt
                    |  WHERE requested_version_id = ?
                    |)""".stripMargin
                )(_.setString(1, largeVersion.id.value))
              )
              _ = assertEquals(identityCount, 1105L)
              limits = ScheduleImportLimits(
                maxRecordsPerBatch = 10,
                maxSqlRowsPerBatch = 20,
                maxParametersPerBatch = 100,
                maxBytesPerBatch = 10000L,
                maxTotalRecords = 10L,
                maxTotalSqlRows = 20L,
                maxTotalBytes = 10000L
              )
              canonicalReservation <- db.storageAdmission.reserve(
                canonicalAttempt,
                datasetId,
                maxRows = 41L,
                maxBytes = 28672L
              )
              canonicalPhase <- db.scheduleImports.begin(
                canonicalAttempt,
                owner,
                canonicalVersion,
                maxConcurrentAttempts = 2,
                reservationId = canonicalReservation.reservationId,
                fenceEpoch = canonicalReservation.fenceEpoch
              )
              _ = assertEquals(canonicalPhase, ScheduleImportPhase.Staging)
              _ <- db.scheduleImports.append(
                canonicalAttempt,
                Vector(canonicalAgencyRecord(originalAgency)),
                maxTotalRecords = 10L,
                maxTotalSqlRows = 20L,
                maxTotalBytes = 10000L,
                reservationId = canonicalReservation.reservationId,
                fenceEpoch = canonicalReservation.fenceEpoch
              )
              canonicalRetry <- ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                limits
              ).importSchedule(
                canonicalAttempt,
                request,
                canonicalVersion,
                acquisition(
                  request,
                  canonicalVersion,
                  Vector(ScheduleRecord.AgencyValue(originalAgency))
                )
              )
              _ = assertEquals(canonicalRetry, canonicalVersion.id)
              reservation <- db.storageAdmission.reserve(
                retryAttempt,
                datasetId,
                maxRows = 41L,
                maxBytes = 28672L
              )
              phase <- db.scheduleImports.begin(
                retryAttempt,
                owner,
                retryVersion,
                maxConcurrentAttempts = 2,
                reservationId = reservation.reservationId,
                fenceEpoch = reservation.fenceEpoch
              )
              _ = assertEquals(phase, ScheduleImportPhase.Staging)
              _ <- db.scheduleImports.append(
                retryAttempt,
                Vector(canonicalAgencyRecord(originalAgency)),
                maxTotalRecords = 10L,
                maxTotalSqlRows = 20L,
                maxTotalBytes = 10000L,
                reservationId = reservation.reservationId,
                fenceEpoch = reservation.fenceEpoch
              )
              idempotent <- db.scheduleImports
                .append(
                  retryAttempt,
                  Vector(canonicalAgencyRecord(originalAgency)),
                  maxTotalRecords = 10L,
                  maxTotalSqlRows = 20L,
                  maxTotalBytes = 10000L,
                  reservationId = reservation.reservationId,
                  fenceEpoch = reservation.fenceEpoch
                )
                .attempt
              _ = assert(idempotent.isRight)
              changedRetry <- ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                limits
              )
                .importSchedule(
                  retryAttempt,
                  request,
                  retryVersion,
                  acquisition(
                    request,
                    retryVersion,
                    Vector(ScheduleRecord.AgencyValue(changedAgency))
                  )
                )
                .attempt
              _ = assert(changedRetry.isLeft)
              changedCode <- db.transaction(connection =>
                Using.resource(
                  connection.prepareStatement(
                    "SELECT failure_code FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
                  )
                ) { statement =>
                  statement.setObject(1, retryAttempt)
                  Using.resource(statement.executeQuery()) { result =>
                    assert(result.next())
                    result.getString(1)
                  }
                }
              )
              _ = assertEquals(changedCode, "content_conflict")
            yield ())
        }
      yield ()
    }
  }

  private def scopeFixture(): (
      ProviderMetadata,
      ScheduleRequest,
      ProviderId,
      DatasetId,
      SourceNamespace
  ) =
    val providerId = right(ProviderId.from("schedule-import-provider"))
    val datasetId = right(DatasetId.from(providerId, "city-schedule"))
    val feedId = right(FeedId.from(providerId, "static-feed"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some("City schedule"),
        SourceFormat.GtfsSchedule,
        Some(zone),
        Set.empty
      )
    )
    val scope = right(FeedIdentityScope.from(namespace, Set(datasetId)))
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scope),
        Vector(capability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("Schedule import provider"),
        right(
          ProviderCoverage.from(
            DeclaredCoverage.ProviderWide,
            DeclaredCoverage.ProviderWide
          )
        ),
        Vector(dataset),
        Vector(feed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val request = right(
      ScheduleRequest.from(
        metadata,
        feedId,
        datasetId,
        namespace,
        AdmissionPurpose.Production
      )
    )
    (metadata, request, providerId, datasetId, namespace)

  private def migrateTo(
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

  private def migrationChecksum(admin: DataSource, version: String): Int =
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          s"""SELECT checksum FROM ${DatabaseContract.schemaName}.flyway_schema_history
             |WHERE version = ? AND success""".stripMargin
        )
      ) { statement =>
        statement.setString(1, version)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          result.getInt(1)
        }
      }
    }

  private def explainScheduleCapacityQueries(
      connection: java.sql.Connection,
      providerId: String,
      datasetId: String,
      versionId: String
  ): List[String] =
    def explain(sql: String)(bind: PreparedStatement => Unit): String =
      Using.resource(
        connection.prepareStatement(s"EXPLAIN (ANALYZE, BUFFERS) $sql")
      ) { statement =>
        bind(statement)
        Using.resource(statement.executeQuery()) { rows =>
          Iterator
            .continually(rows.next())
            .takeWhile(identity)
            .map(_ => rows.getString(1))
            .mkString("\n")
        }
      }

    def bindVersion(statement: PreparedStatement): Unit =
      statement.setString(1, providerId)
      statement.setString(2, datasetId)
      statement.setString(3, versionId)

    val versioned = explain(
      """SELECT version_id FROM toolycity.schedule_version_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
    )(bindVersion)
    val nearby = explain(
      """SELECT stop.stop_id FROM toolycity.schedule_stop_readable AS stop
        |JOIN toolycity.schedule_version_readable AS version
        |  USING (provider_id, dataset_id, version_id)
        |WHERE version.provider_id = ? AND version.dataset_id = ? AND version.version_id = ?
        |  AND (?::text IS NULL OR stop.stop_id COLLATE "C" > ?::text COLLATE "C")
        |  AND stop.position IS NOT NULL AND ST_DWithin(
        |    stop.position::geography,
        |    ST_SetSRID(ST_MakePoint(?, ?), 4326)::geography, ?
        |  )
        |ORDER BY stop.stop_id COLLATE "C" LIMIT ?""".stripMargin
    ) { statement =>
      bindVersion(statement)
      statement.setString(4, null)
      statement.setString(5, null)
      statement.setDouble(6, 21.01)
      statement.setDouble(7, 52.23)
      statement.setDouble(8, 1000.0)
      statement.setInt(9, 101)
    }
    val viewport = explain(
      """SELECT stop.stop_id FROM toolycity.schedule_stop_readable AS stop
        |JOIN toolycity.schedule_version_readable AS version
        |  USING (provider_id, dataset_id, version_id)
        |WHERE version.provider_id = ? AND version.dataset_id = ? AND version.version_id = ?
        |  AND (?::text IS NULL OR stop.stop_id COLLATE "C" > ?::text COLLATE "C")
        |  AND stop.position && ST_MakeEnvelope(?, ?, ?, ?, 4326)
        |  AND ST_Intersects(stop.position, ST_MakeEnvelope(?, ?, ?, ?, 4326))
        |ORDER BY stop.stop_id COLLATE "C" LIMIT ?""".stripMargin
    ) { statement =>
      bindVersion(statement)
      statement.setString(4, null)
      statement.setString(5, null)
      val bounds = Vector(20.9, 52.1, 21.2, 52.4)
      bounds.zipWithIndex.foreach { case (value, index) =>
        statement.setDouble(6 + index, value)
        statement.setDouble(10 + index, value)
      }
      statement.setInt(14, 101)
    }
    val relationSizes = Using.resource(
      connection.createStatement()
    ) { statement =>
      Using.resource(
        statement.executeQuery(
          """SELECT pg_total_relation_size('toolycity.schedule_version'),
            |pg_total_relation_size('toolycity.schedule_stop')""".stripMargin
        )
      ) { rows =>
        assert(rows.next())
        s"schedule_version=${rows.getLong(1)} bytes, schedule_stop=${rows.getLong(2)} bytes"
      }
    }
    List(
      s"Capacity evidence: versioned schedule lookup\n$versioned",
      s"Capacity evidence: nearby-stop query\n$nearby",
      s"Capacity evidence: viewport query\n$viewport",
      s"Capacity evidence: relation sizes\n$relationSizes"
    )

  private def insertExistingRegion(admin: DataSource): Unit =
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          s"""INSERT INTO ${DatabaseContract.schemaName}.catalog_region
             |(region_id, name) VALUES (?, ?)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, "migration-upgrade-test")
        statement.setString(2, "Migration upgrade test region")
        assertEquals(statement.executeUpdate(), 1)
      }
    }

  private def existingRegionPresent(admin: DataSource): Boolean =
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          s"""SELECT EXISTS (
             |  SELECT 1 FROM ${DatabaseContract.schemaName}.catalog_region
             |  WHERE region_id = ? AND name = ?
             |)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, "migration-upgrade-test")
        statement.setString(2, "Migration upgrade test region")
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          result.getBoolean(1)
        }
      }
    }

  private def version(
      datasetId: DatasetId,
      id: String,
      period: EffectivePeriod,
      sourceLabel: String
  ): ScheduleVersion =
    right(
      ScheduleVersion.from(
        right(ScheduleVersionId.from(datasetId, id)),
        Some(sourceLabel),
        Some(Instant.parse("2026-01-01T00:00:00Z")),
        Some(Instant.parse("2026-01-02T00:00:00Z")),
        Some(period),
        Some(zone)
      )
    )

  private def scheduleRecords(
      version: ScheduleVersion,
      namespace: SourceNamespace,
      agencyName: String
  ): Vector[ScheduleRecord] =
    val agency = right(
      Agency.from(agencyId(namespace), Some(agencyName), Some(zone))
    )
    val route = right(
      Route.from(
        right(RouteId.from(namespace, "route-1")),
        Some("Central route"),
        None,
        TransportMode.Bus,
        None,
        Some(agency.id)
      )
    )
    val area = right(
      StopArea.from(
        right(StopAreaId.from(namespace, "area-1")),
        Some("Central area"),
        Some(position(52.23, 21.01))
      )
    )
    val firstStop = right(
      Stop.from(
        right(StopId.from(namespace, "stop-1")),
        Some("First stop"),
        Some(position(52.23, 21.01)),
        Some(area.id),
        Some(AccessibilityStatus.Accessible)
      )
    )
    val secondStop = right(
      Stop.from(
        right(StopId.from(namespace, "stop-2")),
        Some("Second stop"),
        Some(position(52.24, 21.02)),
        Some(area.id),
        Some(AccessibilityStatus.Unknown)
      )
    )
    val shape = right(
      RouteShape.from(
        shapeId(namespace),
        version.id,
        Vector(
          right(
            ShapePoint.from(
              right(ShapeSequence.from(1)),
              position(52.23, 21.01),
              None
            )
          ),
          right(
            ShapePoint.from(
              right(ShapeSequence.from(2)),
              position(52.24, 21.02),
              None
            )
          )
        )
      )
    )
    val serviceId = right(ServiceId.from(namespace, "weekday"))
    val weekly = right(
      WeeklyService.from(
        right(ServiceDate.from(version.effectivePeriod.get.start)),
        right(ServiceDate.from(version.effectivePeriod.get.end)),
        Set(
          DayOfWeek.MONDAY,
          DayOfWeek.TUESDAY,
          DayOfWeek.WEDNESDAY,
          DayOfWeek.THURSDAY,
          DayOfWeek.FRIDAY
        )
      )
    )
    val calendar = right(
      ServiceCalendar.from(version.id, serviceId, Some(weekly), Vector.empty)
    )
    val stops = Vector(
      right(
        StopTime.from(
          right(StopSequence.from(1)),
          firstStop.id,
          Some(right(ServiceTime.parse("10:00:00"))),
          Some(right(ServiceTime.parse("10:00:00"))),
          Some(TimepointPrecision.Exact)
        )
      ),
      right(
        StopTime.from(
          right(StopSequence.from(2)),
          secondStop.id,
          Some(right(ServiceTime.parse("10:10:00"))),
          Some(right(ServiceTime.parse("10:10:00"))),
          Some(TimepointPrecision.Exact)
        )
      )
    )
    val trip = right(
      Trip.from(
        tripId(namespace),
        version.id,
        route.id,
        serviceId,
        None,
        Some("Central - East"),
        Some(shape.id),
        stops,
        Vector.empty,
        Some(zone)
      )
    )
    // Reference rows deliberately follow their consumers in the stream.
    Vector(
      ScheduleRecord.TripValue(trip),
      ScheduleRecord.RouteValue(route),
      ScheduleRecord.StopValue(secondStop),
      ScheduleRecord.ShapeValue(shape),
      ScheduleRecord.CalendarValue(calendar),
      ScheduleRecord.AgencyValue(agency),
      ScheduleRecord.StopAreaValue(area),
      ScheduleRecord.StopValue(firstStop)
    )

  private def acquisition(
      request: ScheduleRequest,
      version: ScheduleVersion,
      records: Vector[ScheduleRecord]
  ): Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]] =
    val chunks = records
      .grouped(3)
      .map(values => right(ScheduleChunk.from(values.toVector)))
      .toVector
    val stream = Stream
      .emits(
        chunks.map(chunk => Right(chunk): Either[ProviderError, ScheduleChunk])
      )
      .covary[IO]
    val value = right(ScheduleAcquisition.from(request, version, stream))
    Resource.pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
      Right(value)
    )

  private def attemptCount(db: Database, attemptId: UUID): IO[Long] =
    db.transaction(connection =>
      queryLong(
        connection,
        "SELECT count(*) FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
      )(_.setObject(1, attemptId))
    )

  private def configureActivationFailure(
      target: DatabaseTarget,
      credentials: DatabaseCredentials,
      install: Boolean
  ): IO[Unit] =
    val admin = DatabaseConfig(target, credentials, maxPoolSize = 1)
    val statements =
      if install then
        Vector(
          """CREATE FUNCTION toolycity.test_reject_activation() RETURNS trigger
            |LANGUAGE plpgsql AS $$
            |BEGIN
            |  IF NEW.active_version_id IS DISTINCT FROM OLD.active_version_id THEN
            |    RAISE EXCEPTION 'test activation failure' USING ERRCODE = '23514';
            |  END IF;
            |  RETURN NEW;
            |END;
            |$$""".stripMargin,
          """CREATE TRIGGER test_activation_reject
            |BEFORE UPDATE OF active_version_id ON toolycity.schedule_dataset_control
            |FOR EACH ROW EXECUTE FUNCTION toolycity.test_reject_activation()""".stripMargin
        )
      else
        Vector(
          "DROP TRIGGER test_activation_reject ON toolycity.schedule_dataset_control",
          "DROP FUNCTION toolycity.test_reject_activation()"
        )
    Database
      .resource(admin)
      .use(_.transaction { connection =>
        statements.foreach { sql =>
          Using.resource(connection.createStatement()) { statement =>
            statement.execute(sql)
            ()
          }
        }
      })

  private def attemptState(
      db: Database,
      attemptId: UUID
  ): IO[Option[String]] = db.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        "SELECT state FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
      )
    ) { statement =>
      statement.setObject(1, attemptId)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(result.getString(1))
      }
    }
  }

  private def agencyRecord(value: Agency): ScheduleImportRecord =
    val canonical =
      s"${value.id.value}:${value.name}:${value.timeZone.map(_.getId)}"
        .getBytes(StandardCharsets.UTF_8)
    ScheduleImportRecord(
      "agency",
      value.id.value,
      MessageDigest.getInstance("SHA-256").digest(canonical),
      canonical.length.toLong + 80L,
      2,
      ScheduleImportEntity.AgencyValue(value),
      0,
      8
    )

  private def canonicalAgencyRecord(value: Agency): ScheduleImportRecord =
    val output = new ByteArrayOutputStream()
    val data = new DataOutputStream(output)
    data.writeUTF("agency")
    writeCanonicalString(data, value.id.value)
    data.writeBoolean(value.name.nonEmpty)
    value.name.foreach(writeCanonicalString(data, _))
    data.writeBoolean(value.timeZone.nonEmpty)
    value.timeZone.foreach(zone => writeCanonicalString(data, zone.getId))
    data.flush()
    val canonical = output.toByteArray
    ScheduleImportRecord(
      "agency",
      value.id.value,
      MessageDigest.getInstance("SHA-256").digest(canonical),
      canonical.length.toLong + 80L,
      2,
      ScheduleImportEntity.AgencyValue(value),
      0,
      8
    )

  private def writeCanonicalString(
      data: DataOutputStream,
      value: String
  ): Unit =
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    data.writeInt(bytes.length)
    data.write(bytes)

  private def queryLong(
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      Using.resource(statement.executeQuery()) { result =>
        assert(result.next())
        result.getLong(1)
      }
    }

  private def runCompletedStagingBatch(
      fixture: IntegrationServices.Postgres,
      now: Instant,
      completedBefore: Instant,
      limit: Int
  ): (Int, Boolean) =
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT rows_deleted, work_remains FROM toolycity.cleanup_completed_schedule_staging_batch(?, ?, ?)"
        )
      ) { statement =>
        statement.setObject(1, now.atZone(ZoneId.of("UTC")).toOffsetDateTime)
        statement.setObject(
          2,
          completedBefore.atZone(ZoneId.of("UTC")).toOffsetDateTime
        )
        statement.setInt(3, limit)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          (result.getInt(1), result.getBoolean(2))
        }
      }
    }

  private def hasCompletedStagingRows(
      fixture: IntegrationServices.Postgres,
      attemptId: UUID
  ): Boolean =
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT toolycity.completed_schedule_staging_has_rows(?)"
        )
      ) { statement =>
        statement.setObject(1, attemptId)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          result.getBoolean(1)
        }
      }
    }

  private def lockScheduleAttempt(
      fixture: IntegrationServices.Postgres,
      attemptId: UUID
  ): Connection =
    val admin = fixture.database.target.dataSource(fixture.admin)
    val connection = admin.getConnection()
    connection.setAutoCommit(false)
    try
      Using.resource(
        connection.prepareStatement(
          "SELECT attempt_id FROM toolycity.schedule_import_attempt WHERE attempt_id = ? FOR UPDATE"
        )
      ) { statement =>
        statement.setObject(1, attemptId)
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException("test schedule attempt was missing")
        }
      }
      connection
    catch
      case error =>
        try connection.close()
        catch case closeError => error.addSuppressed(closeError)
        throw error

  private def readShapeGeometry(
      connection: Connection,
      provider: String,
      dataset: String,
      version: String,
      shape: String
  ): Option[(Int, Int, Double, Double, Double, Double)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT ST_SRID(line_geometry), ST_NPoints(line_geometry),
          |  ST_X(ST_PointN(line_geometry, 1)), ST_Y(ST_PointN(line_geometry, 1)),
          |  ST_X(ST_PointN(line_geometry, 2)), ST_Y(ST_PointN(line_geometry, 2))
          |FROM toolycity.schedule_route_shape_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND shape_id = ? AND line_geometry IS NOT NULL""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, version)
      statement.setString(4, shape)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(
          (
            result.getInt(1),
            result.getInt(2),
            result.getDouble(3),
            result.getDouble(4),
            result.getDouble(5),
            result.getDouble(6)
          )
        )
      }
    }

  private def position(latitude: Double, longitude: Double): GeoPosition =
    right(GeoPosition.from(latitude, longitude).toEither.left.map(_.head))

  private def agencyId(namespace: SourceNamespace): AgencyId =
    right(AgencyId.from(namespace, "agency-1"))

  private def shapeId(namespace: SourceNamespace): ShapeId =
    right(ShapeId.from(namespace, "shape-1"))

  private def tripId(namespace: SourceNamespace): TripId =
    right(TripId.from(namespace, "trip-1"))

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private final class FixtureAdmission(
      delegate: ScheduleStorageAdmission,
      rejectReservation: Boolean = false,
      rejectBatch: Option[Int] = None
  ) extends ScheduleStorageAdmission:
    def reserve(
        attemptId: UUID,
        datasetId: DatasetId,
        maxRows: Long,
        maxBytes: Long
    ): IO[ScheduleStorageReservation] =
      if rejectReservation then
        IO.raiseError(
          ScheduleImportFailure(
            "storage_rejected",
            "test storage admission denied"
          )
        )
      else
        delegate.reserve(attemptId, datasetId, maxRows, maxBytes).flatMap {
          underlying =>
            Ref.of[IO, Int](0).map { batches =>
              new ScheduleStorageReservation:
                def reservationId: UUID = underlying.reservationId
                def fenceEpoch: Long = underlying.fenceEpoch
                def beforeBatch(rows: Long, approximateBytes: Long): IO[Unit] =
                  batches.updateAndGet(_ + 1).flatMap { number =>
                    if rejectBatch.contains(number) then
                      IO.raiseError(
                        ScheduleImportFailure(
                          "storage_rejected",
                          "test storage batch denied"
                        )
                      )
                    else underlying.beforeBatch(rows, approximateBytes)
                  }
                def commit(actualRows: Long, approximateBytes: Long): IO[Unit] =
                  underlying.commit(actualRows, approximateBytes)
                def release: IO[Unit] = underlying.release
            }
        }
