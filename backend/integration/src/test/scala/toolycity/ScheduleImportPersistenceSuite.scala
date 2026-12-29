package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import com.google.transit.realtime.GtfsRealtime
import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataOutputStream}
import java.sql.{Connection, PreparedStatement}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
import java.util.UUID
import java.util.zip.{ZipEntry, ZipInputStream, ZipOutputStream}
import scala.jdk.CollectionConverters.*
import javax.sql.DataSource
import munit.CatsEffectSuite
import org.flywaydb.core.Flyway
import org.flywaydb.core.api.MigrationVersion
import org.http4s.implicits.*
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.*
import toolycity.provider.*

class ScheduleImportPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  private final case class CompletedReuseRegressionState(
      firstVersion: ScheduleVersionId,
      firstReceiptAttemptId: UUID,
      materializingAttemptId: UUID,
      reuseReceiptAttemptIds: Vector[UUID],
      secondVersion: ScheduleVersionId
  )

  private final case class ScheduleVersionRetentionBatch(
      scheduleRowsDeleted: Int,
      attemptRowsDeleted: Int,
      attemptsDeleted: Int,
      versionsMarkedDeleting: Int,
      versionsDeleted: Int,
      workRemains: Boolean
  )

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
        _ = assertEquals(finalMigrations, 31)
        identityVersionDefault <- IO.blocking(
          contentIdentityVersionDefault(admin)
        )
        _ = assert(identityVersionDefault.startsWith("3"))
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

  test("V21 backfills canonical retention age for completed aliases") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val versionId = right(
        ScheduleVersionId.from(datasetId, "legacy-retention-v21")
      )
      val materializerAttemptId = UUID.randomUUID()
      val aliasAttemptId = UUID.randomUUID()
      val completedAt = Instant.parse("2025-01-01T00:00:00Z")
      val contentIdentity = Array.fill[Byte](32)(0x2a)

      for
        throughV20 <- IO.blocking(
          migrateTo(fixture.database.target, fixture.migrator, "20")
        )
        _ = assertEquals(throughV20, 20)
        _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
        _ <- Database
          .resource(fixture.database)
          .use(
            _.catalog.registerProviderMetadata(metadata)
          )
        _ <- IO.blocking(
          seedCompletedRetentionAlias(
            fixture,
            providerId,
            datasetId,
            request.feedId,
            versionId.value,
            materializerAttemptId,
            aliasAttemptId,
            completedAt,
            contentIdentity
          )
        )
        beforeMigration <- scheduleVersionRetentionAge(
          fixture,
          providerId,
          datasetId,
          versionId
        )
        _ = assertEquals(beforeMigration, None)
        migrated <- IO.blocking(
          migrateTo(fixture.database.target, fixture.migrator, "21")
        )
        _ = assertEquals(migrated, 1)
        afterMigration <- scheduleVersionRetentionAge(
          fixture,
          providerId,
          datasetId,
          versionId
        )
        _ = assertEquals(afterMigration, Some(completedAt))
      yield ()
    }
  }

  test(
    "schedule versions retain source terms and attribution across activation"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, _, datasetId, namespace) = scopeFixture()
      val terms = Vector(
        ScheduleSourceTermsReference(
          java.net.URI.create("https://terms.example.test/schedule"),
          "GTFS schedule data",
          Some("2026-12"),
          publisherDeclared = true
        ),
        ScheduleSourceTermsReference(
          java.net.URI.create("https://opendatacommons.org/licenses/odbl/"),
          "shapes.txt",
          None,
          publisherDeclared = true
        )
      )
      val firstAttribution =
        "organization_name,is_producer,is_operator,is_authority\n" +
          "Community publisher,1,0,0\n"
      val firstLicense =
        "licensed_table_name,license_spdx_id,custom_license_url\n" +
          "shapes,ODbL-1.0,\n"
      val firstProvenance = right(
        ScheduleSourceProvenance.from(
          Some(
            java.net.URI.create("https://publisher.example.test/warsaw.zip")
          ),
          Some("a" * 64),
          terms,
          Some(firstAttribution),
          Some(firstLicense)
        )
      )
      val secondProvenance = right(
        ScheduleSourceProvenance.from(
          Some(
            java.net.URI.create("https://publisher.example.test/warsaw.zip")
          ),
          Some("b" * 64),
          terms.updated(0, terms.head.copy(version = Some("2027-01"))),
          Some(
            firstAttribution.replace("Community publisher", "Updated publisher")
          ),
          Some(firstLicense)
        )
      )
      val first = right(
        ScheduleVersion.from(
          right(ScheduleVersionId.from(datasetId, "provenance-first")),
          Some("warsaw-2026-12"),
          None,
          Some(Instant.parse("2026-12-01T00:00:00Z")),
          Some(effective),
          Some(zone),
          Some(firstProvenance)
        )
      )
      val second = right(
        ScheduleVersion.from(
          right(ScheduleVersionId.from(datasetId, "provenance-second")),
          Some("warsaw-2026-12"),
          None,
          Some(Instant.parse("2026-12-02T00:00:00Z")),
          Some(effective),
          Some(zone),
          Some(secondProvenance)
        )
      )
      val firstRecords = scheduleRecords(first, namespace, "Transit")
      val secondRecords = scheduleRecords(second, namespace, "Transit")

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IntegrationServices
              .importSchedule(db, request, first, firstRecords)
              .flatMap { importedFirst =>
                val service = ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(maxTotalBytes =
                    3L * 1024L * 1024L * 1024L
                  )
                )
                for
                  _ <- service.activate(importedFirst, activationDate)
                  importedSecond <- IntegrationServices.importSchedule(
                    db,
                    request,
                    second,
                    secondRecords
                  )
                  _ = assertNotEquals(importedFirst, importedSecond)
                  _ <- service.activate(importedSecond, activationDate)
                  stored <- db.schedules.findVersion(importedSecond)
                  provenance = stored.flatMap(_.sourceProvenance)
                  _ = assertEquals(
                    provenance.flatMap(_.sourceUri).map(_.toString),
                    secondProvenance.sourceUri.map(_.toString)
                  )
                  _ = assertEquals(
                    provenance.flatMap(_.archiveSha256),
                    secondProvenance.archiveSha256
                  )
                  _ = assertEquals(
                    provenance.flatMap(_.attributionsCsv),
                    secondProvenance.attributionsCsv
                  )
                  _ = assertEquals(
                    provenance.flatMap(_.licensesCsv),
                    secondProvenance.licensesCsv
                  )
                  _ = assertEquals(
                    provenance.map(_.terms),
                    Some(secondProvenance.terms)
                  )
                  active <- service.activeVersion(datasetId, activationDate)
                  _ = assertEquals(active, Some(importedSecond))
                yield ()
              }
        }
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
                  concurrentImports.flatMap(_.swap.toOption.map(_.toString))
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
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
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
        canonical <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val service = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(
                  maxTotalBytes = 3L * 1024L * 1024L * 1024L,
                  maxCompletedReuseReceiptsPerDataset = 1
                )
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
                productionAliasVersion = version(
                  datasetId,
                  "production-copy-alias",
                  effective,
                  "same-source"
                )
                productionAliasRecords = scheduleRecords(
                  productionAliasVersion,
                  namespace,
                  "Transit"
                )
                productionAliasAttempt = UUID.randomUUID()
                productionAlias <- service.importSchedule(
                  productionAliasAttempt,
                  request,
                  productionAliasVersion,
                  acquisition(
                    request,
                    productionAliasVersion,
                    productionAliasRecords
                  )
                )
                overCapVersion = version(
                  datasetId,
                  "production-copy-over-cap",
                  effective,
                  "same-source"
                )
                overCapRecords = scheduleRecords(
                  overCapVersion,
                  namespace,
                  "Transit"
                )
                overCapAttempt = UUID.randomUUID()
                overCap <- service
                  .importSchedule(
                    overCapAttempt,
                    request,
                    overCapVersion,
                    acquisition(request, overCapVersion, overCapRecords)
                  )
                  .attempt
                overCapState <- attemptState(db, overCapAttempt)
                overCapVisible <- db.schedules.findVersion(overCapVersion.id)
                overCapReservations <- activeScheduleReservations(
                  db,
                  overCapAttempt
                )
                genericReceiptCount <- completedReuseReceiptCount(
                  db,
                  providerId,
                  datasetId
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
                  Option.when(productionAlias != productionVersion.id)(
                    "generic production import did not reuse its canonical version"
                  ),
                  Option.when(overCap.isRight)(
                    "generic content alias exceeded the completed reuse receipt cap"
                  ),
                  Option.when(
                    !overCap.left.toOption
                      .collect { case error: ScheduleImportFailure => error }
                      .exists(_.code == "limit_exceeded")
                  )("generic over-cap alias did not return limit_exceeded"),
                  Option.when(overCapState != Some("failed"))(
                    "generic over-cap staging attempt was not failed"
                  ),
                  Option.when(overCapReservations != 0L)(
                    "generic over-cap alias leaked its reservation"
                  ),
                  Option.when(overCapVisible.nonEmpty)(
                    "generic over-cap alias left a readable duplicate version"
                  ),
                  Option.when(genericReceiptCount != 1L)(
                    "generic alias was not counted as a completed reuse receipt"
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
    "GTFS canonical reuse stays isolated by purpose in both import orderings"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture()
      val validationRequest = right(
        ScheduleRequest.from(
          metadata,
          request.feedId,
          datasetId,
          namespace,
          AdmissionPurpose.ControlledValidation
        )
      )
      val productionFirstArchive = gtfsArchive("Production first agency")
      val productionFirstRepack = gtfsArchiveRepackaged(
        productionFirstArchive
      )
      val validationFirstArchive = gtfsArchive("Validation first agency")
      val validationFirstRepack = gtfsArchiveRepackaged(
        validationFirstArchive
      )
      val retrievedAt = Instant.parse("2026-03-02T10:00:00Z")
      val productionFirstAttemptId = UUID.randomUUID()
      val validationAfterProductionAttemptId = UUID.randomUUID()
      val validationFirstAttemptId = UUID.randomUUID()
      val singleParserPermit = GtfsLimits
        .create(GtfsLimits.DefaultValues.copy(maxConcurrentAcquisitions = 1))
        .fold(error => fail(error.toString), identity)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val service = GtfsScheduleImportService.resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                ),
                singleParserPermit
              )
              service.use { gtfsService =>
                for
                  productionFirst <- gtfsService.importSchedule(
                    productionFirstAttemptId,
                    gtfsInput(request, productionFirstArchive),
                    retrievedAt
                  )
                  _ <- gtfsService.activate(productionFirst, activationDate)
                  activeBefore <- gtfsService.activeVersion(
                    datasetId,
                    activationDate
                  )
                  validationAfterProduction <- gtfsService.importSchedule(
                    validationAfterProductionAttemptId,
                    gtfsInput(validationRequest, productionFirstArchive),
                    retrievedAt.plusSeconds(1)
                  )
                  validationAfterProductionReceipt <- verifyArchiveReuseAttempt(
                    db,
                    gtfsService,
                    validationRequest,
                    validationAfterProductionAttemptId,
                    productionFirstArchive,
                    validationAfterProduction,
                    retrievedAt.plusSeconds(1)
                  )
                  validationAfterProductionRetry <- gtfsService.importSchedule(
                    validationAfterProductionAttemptId,
                    gtfsInput(validationRequest, productionFirstArchive),
                    retrievedAt.plusSeconds(1)
                  )
                  validationVisible <- db.schedules.findVersion(
                    validationAfterProduction
                  )
                  activeAfterValidation <- gtfsService.activeVersion(
                    datasetId,
                    activationDate
                  )
                  validationRepack <- gtfsService.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(validationRequest, productionFirstRepack),
                    retrievedAt.plusSeconds(2)
                  )
                  productionRepack <- gtfsService.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, productionFirstRepack),
                    retrievedAt.plusSeconds(3)
                  )
                  productionVisible <- db.schedules.findVersion(
                    productionRepack
                  )
                  productionCountAfterRepack <- productionCanonicalCount(
                    db,
                    providerId,
                    datasetId,
                    productionFirst
                  )
                  validationFirst <- gtfsService.importSchedule(
                    validationFirstAttemptId,
                    gtfsInput(validationRequest, validationFirstArchive),
                    retrievedAt.plusSeconds(4)
                  )
                  validationFirstReceipt <- verifyArchiveReuseAttempt(
                    db,
                    gtfsService,
                    validationRequest,
                    validationFirstAttemptId,
                    validationFirstArchive,
                    validationFirst,
                    retrievedAt.plusSeconds(4)
                  )
                  productionAfterValidation <- gtfsService.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, validationFirstArchive),
                    retrievedAt.plusSeconds(5)
                  )
                  productionFirstRetry <- gtfsService.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, validationFirstRepack),
                    retrievedAt.plusSeconds(6)
                  )
                  validationFirstRetry <- gtfsService.importSchedule(
                    validationFirstAttemptId,
                    gtfsInput(validationRequest, validationFirstArchive),
                    retrievedAt.plusSeconds(7)
                  )
                  changedPurpose <- gtfsService
                    .importSchedule(
                      validationFirstAttemptId,
                      gtfsInput(request, validationFirstArchive),
                      retrievedAt.plusSeconds(8)
                    )
                    .attempt
                  validationFirstVisible <- db.schedules.findVersion(
                    validationFirst
                  )
                  productionAfterValidationVisible <- db.schedules
                    .findVersion(productionAfterValidation)
                  activeAtEnd <- gtfsService.activeVersion(
                    datasetId,
                    activationDate
                  )
                  _ = assertNotEquals(
                    validationAfterProduction,
                    productionFirst
                  )
                  _ = assertNotEquals(
                    validationAfterProductionReceipt,
                    validationAfterProductionAttemptId
                  )
                  _ = assertEquals(
                    validationAfterProductionRetry,
                    validationAfterProduction
                  )
                  _ = assertEquals(validationVisible, None)
                  _ = assertEquals(activeAfterValidation, activeBefore)
                  _ = assertEquals(productionRepack, productionFirst)
                  _ = assert(productionVisible.nonEmpty)
                  _ = assertEquals(productionCountAfterRepack, 1L)
                  _ = assertNotEquals(
                    validationFirst,
                    productionAfterValidation
                  )
                  _ = assertNotEquals(validationFirst, productionFirst)
                  _ = assertEquals(
                    productionFirstRetry,
                    productionAfterValidation
                  )
                  _ = assertEquals(validationFirstRetry, validationFirst)
                  _ = assertNotEquals(
                    validationFirstReceipt,
                    validationFirstAttemptId
                  )
                  _ = assertScheduleImportFailure(
                    changedPurpose,
                    "content_conflict"
                  )
                  _ = assertEquals(validationFirstVisible, None)
                  _ = assert(productionAfterValidationVisible.nonEmpty)
                  _ = assertEquals(activeAtEnd, activeBefore)
                  firstValidationPurpose <- attemptPurpose(
                    db,
                    validationFirstAttemptId
                  )
                  _ = assertEquals(
                    firstValidationPurpose,
                    Some("controlled_validation")
                  )
                yield ()
              }
            }
        }
      yield ()
    }
  }

  test(
    "activation promotes the canonical materializer despite earlier and tied reuse receipts"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val firstArchive = gtfsArchive("Canonical activation agency")
      val firstRepack = gtfsArchiveRepackaged(firstArchive)
      val secondArchive = gtfsArchive("Next canonical activation agency")
      val secondRepack = gtfsArchiveRepackaged(secondArchive)
      val firstMaterializerAttemptId =
        UUID.fromString("00000000-0000-4000-8000-0000000000f0")
      val firstExactReceiptAttemptId =
        UUID.fromString("00000000-0000-4000-8000-000000000001")
      val firstRepackReceiptAttemptId =
        UUID.fromString("00000000-0000-4000-8000-000000000002")
      val secondMaterializerAttemptId =
        UUID.fromString("00000000-0000-4000-8000-0000000000f1")
      val secondRepackReceiptAttemptId =
        UUID.fromString("00000000-0000-4000-8000-000000000003")
      val retrievedAt = Instant.parse("2026-03-05T10:00:00Z")
      val tiedCompletionAt = Instant.parse("2026-03-05T10:30:00Z")
      val secondCompletionAt = tiedCompletionAt.plusSeconds(5)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              GtfsScheduleImportService
                .resource(
                  ScheduleImportService(
                    db.scheduleImports,
                    db.storageAdmission,
                    ScheduleImportLimits(
                      maxTotalBytes = 3L * 1024L * 1024L * 1024L
                    )
                  )
                )
                .use { service =>
                  for
                    firstVersion <- verifyCanonicalInitialActivation(
                      fixture,
                      service,
                      db,
                      request,
                      providerId,
                      datasetId,
                      firstArchive,
                      firstRepack,
                      firstMaterializerAttemptId,
                      firstExactReceiptAttemptId,
                      firstRepackReceiptAttemptId,
                      retrievedAt,
                      tiedCompletionAt
                    )
                    _ <- verifyCanonicalRetries(
                      service,
                      db,
                      request,
                      providerId,
                      datasetId,
                      firstArchive,
                      firstRepack,
                      firstExactReceiptAttemptId,
                      firstRepackReceiptAttemptId,
                      firstVersion,
                      retrievedAt
                    )
                    _ <- verifyCanonicalSupersession(
                      fixture,
                      service,
                      db,
                      request,
                      providerId,
                      datasetId,
                      firstVersion,
                      secondArchive,
                      secondRepack,
                      firstMaterializerAttemptId,
                      firstExactReceiptAttemptId,
                      firstRepackReceiptAttemptId,
                      secondMaterializerAttemptId,
                      secondRepackReceiptAttemptId,
                      retrievedAt,
                      secondCompletionAt
                    )
                  yield ()
                }
            }
        }
      yield ()
    }
  }

  private def verifyCanonicalInitialActivation(
      fixture: IntegrationServices.Postgres,
      service: GtfsScheduleImportService,
      db: Database,
      request: ScheduleRequest,
      providerId: ProviderId,
      datasetId: DatasetId,
      archive: Array[Byte],
      repack: Array[Byte],
      materializerAttemptId: UUID,
      exactReceiptAttemptId: UUID,
      repackReceiptAttemptId: UUID,
      retrievedAt: Instant,
      tiedCompletionAt: Instant
  ): IO[ScheduleVersionId] =
    for
      versionId <- service.importSchedule(
        materializerAttemptId,
        gtfsInput(request, archive),
        retrievedAt
      )
      exactReceipt <- service.importSchedule(
        exactReceiptAttemptId,
        gtfsInput(request, archive),
        retrievedAt.plusSeconds(1)
      )
      repackReceipt <- service.importSchedule(
        repackReceiptAttemptId,
        gtfsInput(request, repack),
        retrievedAt.plusSeconds(2)
      )
      _ = assertEquals(exactReceipt, versionId)
      _ = assertEquals(repackReceipt, versionId)
      _ <- setScheduleRetentionFixtureTimes(
        fixture,
        versionId,
        materializerAttemptId,
        Vector(exactReceiptAttemptId),
        tiedCompletionAt,
        tiedCompletionAt,
        clearRetiredAt = false
      )
      _ <- setScheduleRetentionFixtureTimes(
        fixture,
        versionId,
        materializerAttemptId,
        Vector(repackReceiptAttemptId),
        tiedCompletionAt,
        tiedCompletionAt.minusSeconds(1),
        clearRetiredAt = false
      )
      _ <- service.activate(versionId, activationDate)
      materializerState <- attemptState(db, materializerAttemptId)
      exactReceiptState <- attemptState(db, exactReceiptAttemptId)
      repackReceiptState <- attemptState(db, repackReceiptAttemptId)
      versionState <- scheduleVersionVisibility(
        db,
        providerId,
        datasetId,
        versionId
      )
      activeBinding <- activeScheduleBinding(db, providerId, datasetId)
      _ = assertEquals(materializerState, Some("active"))
      _ = assertEquals(exactReceiptState, Some("ready"))
      _ = assertEquals(repackReceiptState, Some("ready"))
      _ = assertEquals(versionState, Some("active"))
      _ = assertEquals(
        activeBinding,
        (Some(versionId.value), Some(materializerAttemptId))
      )
    yield versionId

  private def verifyCanonicalRetries(
      service: GtfsScheduleImportService,
      db: Database,
      request: ScheduleRequest,
      providerId: ProviderId,
      datasetId: DatasetId,
      archive: Array[Byte],
      repack: Array[Byte],
      exactReceiptAttemptId: UUID,
      repackReceiptAttemptId: UUID,
      versionId: ScheduleVersionId,
      retrievedAt: Instant
  ): IO[Unit] =
    for
      exactRetry <- service.importSchedule(
        exactReceiptAttemptId,
        gtfsInput(request, archive),
        retrievedAt.plusSeconds(3)
      )
      repackRetry <- service.importSchedule(
        repackReceiptAttemptId,
        gtfsInput(request, repack),
        retrievedAt.plusSeconds(4)
      )
      versionCount <- scheduleVersionCount(db, providerId, datasetId)
      _ = assertEquals(exactRetry, versionId)
      _ = assertEquals(repackRetry, versionId)
      _ = assertEquals(versionCount, 1L)
    yield ()

  private def verifyCanonicalSupersession(
      fixture: IntegrationServices.Postgres,
      service: GtfsScheduleImportService,
      db: Database,
      request: ScheduleRequest,
      providerId: ProviderId,
      datasetId: DatasetId,
      firstVersionId: ScheduleVersionId,
      secondArchive: Array[Byte],
      secondRepack: Array[Byte],
      firstMaterializerAttemptId: UUID,
      firstExactReceiptAttemptId: UUID,
      firstRepackReceiptAttemptId: UUID,
      secondMaterializerAttemptId: UUID,
      secondRepackReceiptAttemptId: UUID,
      retrievedAt: Instant,
      secondCompletionAt: Instant
  ): IO[Unit] =
    for
      secondVersionId <- service.importSchedule(
        secondMaterializerAttemptId,
        gtfsInput(request, secondArchive),
        retrievedAt.plusSeconds(5)
      )
      secondReceipt <- service.importSchedule(
        secondRepackReceiptAttemptId,
        gtfsInput(request, secondRepack),
        retrievedAt.plusSeconds(6)
      )
      _ = assertEquals(secondReceipt, secondVersionId)
      _ <- setScheduleRetentionFixtureTimes(
        fixture,
        secondVersionId,
        secondMaterializerAttemptId,
        Vector(secondRepackReceiptAttemptId),
        secondCompletionAt,
        secondCompletionAt.minusSeconds(1),
        clearRetiredAt = false
      )
      _ <- service.activate(secondVersionId, activationDate)
      firstVersionState <- scheduleVersionVisibility(
        db,
        providerId,
        datasetId,
        firstVersionId
      )
      firstMaterializerState <- attemptState(db, firstMaterializerAttemptId)
      firstExactReceiptState <- attemptState(db, firstExactReceiptAttemptId)
      firstRepackReceiptState <- attemptState(db, firstRepackReceiptAttemptId)
      secondMaterializerState <- attemptState(db, secondMaterializerAttemptId)
      secondReceiptState <- attemptState(db, secondRepackReceiptAttemptId)
      secondVersionState <- scheduleVersionVisibility(
        db,
        providerId,
        datasetId,
        secondVersionId
      )
      activeBinding <- activeScheduleBinding(db, providerId, datasetId)
      versionCount <- scheduleVersionCount(db, providerId, datasetId)
      _ = assertEquals(firstVersionState, Some("superseded"))
      _ = assertEquals(firstMaterializerState, Some("superseded"))
      _ = assertEquals(firstExactReceiptState, Some("ready"))
      _ = assertEquals(firstRepackReceiptState, Some("ready"))
      _ = assertEquals(secondMaterializerState, Some("active"))
      _ = assertEquals(secondReceiptState, Some("ready"))
      _ = assertEquals(secondVersionState, Some("active"))
      _ = assertEquals(
        activeBinding,
        (Some(secondVersionId.value), Some(secondMaterializerAttemptId))
      )
      _ = assertEquals(versionCount, 2L)
    yield ()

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
    "schedule imports reject an unfiltered multi-region scope before reservation"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val regionA = right(RegionId.from("multi-region-a"))
      val regionB = right(RegionId.from("multi-region-b"))
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture(
        providerRegions = Some(Set(regionA, regionB))
      )
      val pendingVersion =
        version(
          datasetId,
          "partial-region-version",
          effective,
          "partial-region"
        )
      val records = scheduleRecords(pendingVersion, namespace, "Transit")
      val attemptId = UUID.randomUUID()

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.putRegion(right(Region.from(regionA, Some("A"))))
            _ <- db.catalog.putRegion(right(Region.from(regionB, Some("B"))))
            _ <- db.catalog.registerProviderMetadata(metadata)
            service = ScheduleImportService(
              db.scheduleImports,
              db.storageAdmission,
              ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
            )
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
            _ = assertEquals(request.sourceScope.region, Some(regionA))
            _ = assert(!request.sourceScope.isEntireDeclaredCoverageSelection)
            _ = assertEquals(providerId, request.providerId)
          yield ()
        }
      yield ()
    }
  }

  test(
    "schedule imports recheck that current catalog subset scopes remain singletons"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val regionA = right(RegionId.from("current-single-region"))
      val regionB = right(RegionId.from("current-extra-region"))
      val (metadata, request, providerId, datasetId, namespace) = scopeFixture(
        providerRegions = Some(Set(regionA)),
        capabilityRegions = Some(Set(regionA))
      )
      val pendingVersion =
        version(datasetId, "catalog-scope-version", effective, "catalog-scope")
      val records = scheduleRecords(pendingVersion, namespace, "Transit")
      val attemptId = UUID.randomUUID()

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.putRegion(right(Region.from(regionA, Some("A"))))
            _ <- db.catalog.putRegion(right(Region.from(regionB, Some("B"))))
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    "INSERT INTO toolycity.catalog_provider_region_coverage (provider_id, region_id) VALUES (?, ?)"
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  statement.setString(2, regionB.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            }
            service = ScheduleImportService(
              db.scheduleImports,
              db.storageAdmission,
              ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
            )
            imported <- service
              .importSchedule(
                attemptId,
                request,
                pendingVersion,
                acquisition(request, pendingVersion, records)
              )
              .attempt
            attempts <- attemptCount(db, attemptId)
            _ = assert(request.sourceScope.isEntireDeclaredCoverageSelection)
            _ = assert(imported.isLeft)
            _ = assertEquals(attempts, 0L)
          yield ()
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

  test("GTFS archive reuse receipts bind the attempt to its request") {
    IntegrationServices.postgres.use { fixture =>
      val (baseMetadata, _, providerId, datasetId, namespace) = scopeFixture()
      val (
        otherProviderMetadata,
        otherProviderRequest,
        _,
        _,
        _
      ) = scopeFixture("other-schedule-receipt-provider")
      val otherDatasetId = right(
        DatasetId.from(providerId, "receipt-other-schedule")
      )
      val otherNamespace = SourceNamespace.forDataset(otherDatasetId)
      val otherDataset = right(
        DatasetDescriptor.from(
          otherDatasetId,
          Some("Receipt test schedule"),
          SourceFormat.GtfsSchedule,
          Some(zone),
          Set.empty
        )
      )
      val alternateFeedId = right(FeedId.from(providerId, "receipt-static-alt"))
      val otherDatasetFeedId = right(
        FeedId.from(providerId, "receipt-other-static")
      )
      val metadata = right(
        ProviderMetadata.from(
          baseMetadata.providerId,
          baseMetadata.name,
          baseMetadata.coverage,
          baseMetadata.datasets :+ otherDataset,
          baseMetadata.feeds ++ Vector(
            staticScheduleFeed(alternateFeedId, datasetId, namespace),
            staticScheduleFeed(
              otherDatasetFeedId,
              otherDatasetId,
              otherNamespace
            )
          ),
          baseMetadata.certification,
          baseMetadata.operationalState
        )
      )
      val request = right(
        ScheduleRequest.from(
          metadata,
          right(FeedId.from(providerId, "static-feed")),
          datasetId,
          namespace
        )
      )
      val alternateFeedRequest = right(
        ScheduleRequest.from(
          metadata,
          alternateFeedId,
          datasetId,
          namespace
        )
      )
      val otherDatasetRequest = right(
        ScheduleRequest.from(
          metadata,
          otherDatasetFeedId,
          otherDatasetId,
          otherNamespace
        )
      )
      val controlledRequest = right(
        ScheduleRequest.from(
          metadata,
          request.feedId,
          datasetId,
          namespace,
          AdmissionPurpose.ControlledValidation
        )
      )
      val scopes = Vector(
        alternateFeedRequest,
        otherDatasetRequest,
        otherProviderRequest,
        controlledRequest
      )
      val originalBytes = gtfsArchive("Receipt agency")
      val repackedBytes = gtfsArchiveRepackaged(originalBytes)
      val changedBytes = gtfsArchive("Changed receipt agency")
      val retrievedAt = Instant.parse("2026-02-02T10:00:00Z")
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            db.catalog.registerProviderMetadata(otherProviderMetadata) *>
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                )
              )
              .use { service =>
                runFreshReceiptRegression(
                  fixture.database,
                  db,
                  service,
                  request,
                  scopes,
                  otherDatasetRequest,
                  originalBytes,
                  repackedBytes,
                  changedBytes,
                  retrievedAt
                )
              }
        }
      yield ()
    }
  }

  test("pre-current source identity mismatch cannot authorize archive replay") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val archive = gtfsArchive("Historical identity agency")
      val repackedArchive = gtfsArchiveRepackaged(archive)
      val retrievedAt = Instant.parse("2026-03-01T10:00:00Z")
      val materializingAttemptId = UUID.randomUUID()
      val receiptAttemptId = UUID.randomUUID()
      val freshAttemptId = UUID.randomUUID()
      val freshAttemptAgainstOldTargetId = UUID.randomUUID()
      val repackedAttemptAgainstOldTargetId = UUID.randomUUID()
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val importService = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(
                  maxTotalBytes = 3L * 1024L * 1024L * 1024L
                )
              )
              GtfsScheduleImportService.resource(importService).use {
                gtfsService =>
                  for
                    canonical <- gtfsService.importSchedule(
                      materializingAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt
                    )
                    receipt <- gtfsService.importSchedule(
                      receiptAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt.plusSeconds(1)
                    )
                    _ = assertEquals(receipt, canonical)
                    storedVersion <- db.schedules.findVersion(canonical)
                    _ = assert(storedVersion.nonEmpty)
                    historicalIdentity <- preCurrentContentIdentity(
                      importService,
                      request,
                      storedVersion.get,
                      archive
                    )
                    canonicalIdentity <- db.transaction { connection =>
                      Using.resource(
                        connection.prepareStatement(
                          "SELECT content_identity FROM toolycity.schedule_version WHERE provider_id = ? AND dataset_id = ? AND version_id = ?"
                        )
                      ) { statement =>
                        statement.setString(1, providerId.value)
                        statement.setString(2, datasetId.value)
                        statement.setString(3, canonical.value)
                        Using.resource(statement.executeQuery()) { result =>
                          assert(result.next())
                          result.getBytes(1)
                        }
                      }
                    }
                    _ = assert(
                      !MessageDigest.isEqual(
                        historicalIdentity,
                        canonicalIdentity
                      ),
                      "station accessibility must distinguish the current identity from its pre-current normalized digest"
                    )
                    _ <- gtfsService.activate(canonical, activationDate)
                    activeBeforeRejectedAlias <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ <- IO.blocking {
                      val admin = fixture.database.target.dataSource(
                        fixture.admin
                      )
                      Using.resource(admin.getConnection()) { connection =>
                        Using.resource(
                          connection.prepareStatement(
                            "UPDATE toolycity.schedule_import_attempt SET content_identity_version = 1, content_identity = ?, completed_at = ? WHERE attempt_id = ?"
                          )
                        ) { statement =>
                          statement.setBytes(1, historicalIdentity)
                          statement.setObject(
                            2,
                            Instant
                              .parse("2025-01-01T00:00:00Z")
                              .atZone(ZoneId.of("UTC"))
                              .toOffsetDateTime
                          )
                          statement.setObject(3, receiptAttemptId)
                          assertEquals(statement.executeUpdate(), 1)
                        }
                      }
                    }
                    replayOfBoundAttempt <- gtfsService
                      .importSchedule(
                        receiptAttemptId,
                        gtfsInput(request, archive),
                        retrievedAt.plusSeconds(2)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      replayOfBoundAttempt,
                      "content_conflict"
                    )
                    replayWithFreshAttempt <- gtfsService
                      .importSchedule(
                        freshAttemptId,
                        gtfsInput(request, archive),
                        retrievedAt.plusSeconds(3)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      replayWithFreshAttempt,
                      "content_conflict"
                    )
                    freshAttemptCount <- attemptCount(db, freshAttemptId)
                    versionCount <- scheduleVersionCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(freshAttemptCount, 0L)
                    _ = assertEquals(versionCount, 1L)
                    _ <- IO.blocking {
                      val admin = fixture.database.target.dataSource(
                        fixture.admin
                      )
                      Using.resource(admin.getConnection()) { connection =>
                        Using.resource(
                          connection.prepareStatement(
                            "UPDATE toolycity.schedule_import_attempt SET content_identity_version = 2, content_identity = ? WHERE attempt_id = ?"
                          )
                        ) { statement =>
                          statement.setBytes(1, canonicalIdentity)
                          statement.setObject(2, receiptAttemptId)
                          assertEquals(statement.executeUpdate(), 1)
                        }
                        Using.resource(
                          connection.prepareStatement(
                            "UPDATE toolycity.schedule_import_attempt SET content_identity_version = 1, content_identity = ? WHERE attempt_id = ?"
                          )
                        ) { statement =>
                          statement.setBytes(1, historicalIdentity)
                          statement.setObject(2, materializingAttemptId)
                          assertEquals(statement.executeUpdate(), 1)
                        }
                      }
                    }
                    replayOfBoundReceiptWithOldTargetEvidence <- gtfsService
                      .importSchedule(
                        receiptAttemptId,
                        gtfsInput(request, archive),
                        retrievedAt.plusSeconds(4)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      replayOfBoundReceiptWithOldTargetEvidence,
                      "content_conflict"
                    )
                    replayWithFreshIdAgainstOldTargetEvidence <- gtfsService
                      .importSchedule(
                        freshAttemptAgainstOldTargetId,
                        gtfsInput(request, archive),
                        retrievedAt.plusSeconds(5)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      replayWithFreshIdAgainstOldTargetEvidence,
                      "content_conflict"
                    )
                    rejectedTargetReceiptCount <- attemptCount(
                      db,
                      freshAttemptAgainstOldTargetId
                    )
                    _ = assertEquals(rejectedTargetReceiptCount, 0L)
                    repackedTargetMismatch <- gtfsService
                      .importSchedule(
                        repackedAttemptAgainstOldTargetId,
                        gtfsInput(request, repackedArchive),
                        retrievedAt.plusSeconds(6)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      repackedTargetMismatch,
                      "content_conflict"
                    )
                    repackedAliasState <- attemptState(
                      db,
                      repackedAttemptAgainstOldTargetId
                    )
                    _ = assertEquals(repackedAliasState, None)
                    repackedAliasReceiptCount <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(repackedAliasReceiptCount, 1L)
                    activeAfterRejectedAlias <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(
                      activeAfterRejectedAlias,
                      activeBeforeRejectedAlias
                    )
                  yield ()
              }
            }
        }
      yield ()
    }
  }

  test(
    "completed archive reuse receipts are bounded and follow target retention"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val firstArchive = gtfsArchive("Receipt bound agency")
      val secondArchive = gtfsArchive("Different receipt bound agency")
      val thirdArchive = gtfsArchive("Retired receipt bound agency")
      val retrievedAt = Instant.parse("2026-03-01T10:00:00Z")
      val limits = ScheduleImportLimits(
        maxTotalBytes = 3L * 1024L * 1024L * 1024L,
        maxCompletedReuseReceiptsPerDataset = 2
      )
      val firstReceiptAttemptId = UUID.randomUUID()
      val firstMaterializingAttemptId = UUID.randomUUID()
      val racingAttemptIds = Vector.fill(2)(UUID.randomUUID())
      val rejectedAttemptId = UUID.randomUUID()
      val secondReceiptIds = Vector.fill(2)(UUID.randomUUID())
      for
        _ <- IntegrationServices.migrate(fixture)
        state <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val imports = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                limits
              )
              GtfsScheduleImportService.resource(imports).use { service =>
                verifyCompletedReuseReceiptCap(
                  fixture,
                  db,
                  service,
                  request,
                  providerId,
                  datasetId,
                  firstArchive,
                  secondArchive,
                  retrievedAt,
                  firstMaterializingAttemptId,
                  firstReceiptAttemptId,
                  racingAttemptIds,
                  rejectedAttemptId
                )
              }
            }
        }
        _ <- Database.resource(fixture.database).use { db =>
          val imports = ScheduleImportService(
            db.scheduleImports,
            db.storageAdmission,
            limits
          )
          GtfsScheduleImportService.resource(imports).use { service =>
            for
              retainedRetry <- service.importSchedule(
                state.firstReceiptAttemptId,
                gtfsInput(request, firstArchive),
                retrievedAt.plusSeconds(10)
              )
              _ = assertEquals(retainedRetry, state.firstVersion)
              _ <- verifyCanonicalReuseAgeAndCleanup(
                db,
                service,
                providerId,
                datasetId,
                state.firstVersion,
                state.materializingAttemptId,
                state.reuseReceiptAttemptIds,
                state.secondVersion
              )
              _ <- verifyActiveReuseReceiptRetention(
                db,
                service,
                request,
                providerId,
                datasetId,
                secondArchive,
                thirdArchive,
                retrievedAt,
                state.secondVersion,
                secondReceiptIds
              )
            yield ()
          }
        }
      yield ()
    }
  }

  test(
    "repackaged aliases and exact-source receipts share the dataset reuse cap"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val archive = gtfsArchive("Repackaged cap agency")
      val repackedArchive = gtfsArchiveRepackaged(archive)
      val changedArchive = gtfsArchive("Changed repackaged cap agency")
      val retrievedAt = Instant.parse("2026-03-03T10:00:00Z")
      val limits = ScheduleImportLimits(
        maxTotalBytes = 3L * 1024L * 1024L * 1024L,
        maxCompletedReuseReceiptsPerDataset = 2
      )
      val materializingAttemptId = UUID.randomUUID()
      val repackAttemptId = UUID.randomUUID()
      val exactReceiptAttemptId = UUID.randomUUID()
      val rejectedExactAttemptId = UUID.randomUUID()
      val rejectedRepackAttemptId = UUID.randomUUID()

      for
        _ <- IntegrationServices.migrate(fixture)
        canonical <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              GtfsScheduleImportService
                .resource(
                  ScheduleImportService(
                    db.scheduleImports,
                    db.storageAdmission,
                    limits
                  )
                )
                .use { service =>
                  for
                    canonical <- service.importSchedule(
                      materializingAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt
                    )
                    repacked <- service.importSchedule(
                      repackAttemptId,
                      gtfsInput(request, repackedArchive),
                      retrievedAt.plusSeconds(1)
                    )
                    _ = assertEquals(repacked, canonical)
                    _ = assert(
                      !MessageDigest.isEqual(
                        MessageDigest.getInstance("SHA-256").digest(archive),
                        MessageDigest
                          .getInstance("SHA-256")
                          .digest(repackedArchive)
                      ),
                      "the supported repackaging fixture must have a distinct raw archive digest"
                    )
                    countAfterRepack <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(countAfterRepack, 1L)
                    exactReceipt <- service.importSchedule(
                      exactReceiptAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt.plusSeconds(2)
                    )
                    _ = assertEquals(exactReceipt, canonical)
                    countAtCapacity <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(countAtCapacity, 2L)
                    exactAtCapacity <- service
                      .importSchedule(
                        rejectedExactAttemptId,
                        gtfsInput(request, archive),
                        retrievedAt.plusSeconds(3)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      exactAtCapacity,
                      "limit_exceeded"
                    )
                    repackAtCapacity <- service
                      .importSchedule(
                        rejectedRepackAttemptId,
                        gtfsInput(request, repackedArchive),
                        retrievedAt.plusSeconds(4)
                      )
                      .attempt
                    _ = assertScheduleImportFailure(
                      repackAtCapacity,
                      "limit_exceeded"
                    )
                    exactRows <- attemptCount(db, rejectedExactAttemptId)
                    repackRows <- attemptCount(db, rejectedRepackAttemptId)
                    exactReservations <- activeScheduleReservations(
                      db,
                      rejectedExactAttemptId
                    )
                    repackReservations <- activeScheduleReservations(
                      db,
                      rejectedRepackAttemptId
                    )
                    _ = assertEquals(exactRows, 0L)
                    _ = assertEquals(repackRows, 0L)
                    _ = assertEquals(exactReservations, 0L)
                    _ = assertEquals(repackReservations, 0L)
                    retainedRepackRetry <- service.importSchedule(
                      repackAttemptId,
                      gtfsInput(request, repackedArchive),
                      retrievedAt.plusSeconds(5)
                    )
                    retainedExactRetry <- service.importSchedule(
                      exactReceiptAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt.plusSeconds(6)
                    )
                    _ = assertEquals(retainedRepackRetry, canonical)
                    _ = assertEquals(retainedExactRetry, canonical)
                    countAfterRetries <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(countAfterRetries, 2L)
                  yield canonical
                }
            }
        }
        _ <- Database.resource(fixture.database).use { db =>
          IO.defer {
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  limits
                )
              )
              .use { service =>
                for
                  retainedRepackRetry <- service.importSchedule(
                    repackAttemptId,
                    gtfsInput(request, repackedArchive),
                    retrievedAt.plusSeconds(5)
                  )
                  retainedExactRetry <- service.importSchedule(
                    exactReceiptAttemptId,
                    gtfsInput(request, archive),
                    retrievedAt.plusSeconds(6)
                  )
                  _ = assertEquals(retainedRepackRetry, canonical)
                  _ = assertEquals(retainedExactRetry, canonical)
                  countAfterRecreatedServiceRetries <-
                    completedReuseReceiptCount(db, providerId, datasetId)
                  _ = assertEquals(countAfterRecreatedServiceRetries, 2L)
                  conflictingRepackRetry <- service
                    .importSchedule(
                      repackAttemptId,
                      gtfsInput(request, archive),
                      retrievedAt.plusSeconds(7)
                    )
                    .attempt
                  _ = assertScheduleImportFailure(
                    conflictingRepackRetry,
                    "content_conflict"
                  )
                  changed <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, changedArchive),
                    retrievedAt.plusSeconds(8)
                  )
                  _ = assertNotEquals(changed, canonical)
                  finalReceiptCount <- completedReuseReceiptCount(
                    db,
                    providerId,
                    datasetId
                  )
                  _ = assertEquals(finalReceiptCount, 2L)
                  finalVersionCount <- scheduleVersionCount(
                    db,
                    providerId,
                    datasetId
                  )
                  _ = assertEquals(finalVersionCount, 2L)
                yield ()
              }
          }
        }
      yield ()
    }
  }

  test(
    "schedule retention uses canonical completion age for exact and repacked aliases"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId, _) = scopeFixture()
      val repackedSource = gtfsArchive("Repacked retention agency")
      val repackedEquivalent = gtfsArchiveRepackaged(repackedSource)
      val exactSource = gtfsArchive("Exact retention agency")
      val repackedMaterializerId = UUID.randomUUID()
      val repackedAliasId = UUID.randomUUID()
      val exactMaterializerId = UUID.randomUUID()
      val exactAliasId = UUID.randomUUID()
      val materializedAt = Instant.parse("2025-01-01T00:00:00Z")
      val aliasAt = Instant.parse("2026-06-01T00:00:00Z")
      val cutoffBeforeMaterializer = materializedAt.minusSeconds(1)
      val cutoffBetween = Instant.parse("2025-07-01T00:00:00Z")
      val cleanupAt = Instant.parse("2027-02-01T00:00:00Z")
      val limits = ScheduleImportLimits(
        maxTotalBytes = 3L * 1024L * 1024L * 1024L,
        maxCompletedReuseReceiptsPerDataset = 1
      )

      for
        migratedToCurrent <- IntegrationServices.migrate(fixture)
        _ = assertEquals(migratedToCurrent, 39)
        _ <- IntegrationServices.restoreStorageMeasurementIdentity(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              GtfsScheduleImportService
                .resource(
                  ScheduleImportService(
                    db.scheduleImports,
                    db.storageAdmission,
                    limits
                  )
                )
                .use { service =>
                  for
                    repackedCanonical <- service.importSchedule(
                      repackedMaterializerId,
                      gtfsInput(request, repackedSource),
                      Instant.parse("2026-03-04T10:00:00Z")
                    )
                    _ <- setScheduleRetentionFixtureTimes(
                      fixture,
                      repackedCanonical,
                      repackedMaterializerId,
                      Vector.empty,
                      materializedAt,
                      aliasAt,
                      clearRetiredAt = true
                    )
                    repackedAlias <- service.importSchedule(
                      repackedAliasId,
                      gtfsInput(request, repackedEquivalent),
                      Instant.parse("2026-03-04T10:00:01Z")
                    )
                    _ = assertEquals(repackedAlias, repackedCanonical)
                    _ <- setScheduleRetentionFixtureTimes(
                      fixture,
                      repackedCanonical,
                      repackedMaterializerId,
                      Vector(repackedAliasId),
                      materializedAt,
                      aliasAt,
                      clearRetiredAt = true
                    )
                    repackedRetiredAt <- scheduleVersionRetentionAge(
                      fixture,
                      providerId,
                      datasetId,
                      repackedCanonical
                    )
                    repackedMaterializerAt <- attemptCompletionTime(
                      db,
                      repackedMaterializerId
                    )
                    repackedAliasAt <- attemptCompletionTime(
                      db,
                      repackedAliasId
                    )
                    latestRepackedTargetAttemptAt <-
                      scheduleVersionLatestAttemptCompletion(
                        fixture,
                        providerId,
                        datasetId,
                        repackedCanonical
                      )
                    _ = assertEquals(repackedRetiredAt, None)
                    _ = assertEquals(
                      repackedMaterializerAt,
                      Some(materializedAt)
                    )
                    _ = assertEquals(repackedAliasAt, Some(aliasAt))
                    _ = assertEquals(
                      latestRepackedTargetAttemptAt,
                      Some(aliasAt)
                    )
                    oldAgeResult <- scheduleVersionRetentionBatch(
                      db,
                      cleanupAt,
                      cutoffBetween,
                      batchRows = 1,
                      failedBefore = Some(cutoffBetween)
                    )
                    oldAgeVisible <- db.schedules.findVersion(repackedCanonical)
                    _ = assertEquals(oldAgeResult.versionsMarkedDeleting, 0)
                    _ = assert(!oldAgeResult.workRemains)
                    _ = assert(oldAgeVisible.nonEmpty)
                    _ <- setScheduleVersionRetiredAt(
                      fixture,
                      repackedCanonical,
                      materializedAt
                    )
                    materializedAge <- scheduleVersionRetentionAge(
                      fixture,
                      providerId,
                      datasetId,
                      repackedCanonical
                    )
                    _ = assertEquals(materializedAge, Some(materializedAt))
                    tooYoung <- scheduleVersionRetentionBatch(
                      db,
                      cleanupAt,
                      cutoffBeforeMaterializer,
                      batchRows = 1,
                      failedBefore = Some(cutoffBetween)
                    )
                    tooYoungVisible <- db.schedules.findVersion(
                      repackedCanonical
                    )
                    _ = assertEquals(tooYoung.versionsMarkedDeleting, 0)
                    _ = assert(!tooYoung.workRemains)
                    _ = assert(tooYoungVisible.nonEmpty)
                    repackedBatches <- scheduleVersionRetentionBatches(
                      db,
                      cleanupAt,
                      cutoffBetween,
                      batchRows = 1,
                      failedBefore = Some(cutoffBetween)
                    )
                    repackedAfter <- db.schedules.findVersion(repackedCanonical)
                    repackedReceiptCount <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assert(repackedBatches.length > 1)
                    _ = assert(repackedBatches.head.workRemains)
                    _ = assertEquals(
                      repackedBatches.head.versionsMarkedDeleting,
                      1
                    )
                    _ = assert(repackedBatches.exists(_.versionsDeleted > 0))
                    _ = assert(!repackedBatches.last.workRemains)
                    _ = assertEquals(repackedAfter, None)
                    _ = assertEquals(repackedReceiptCount, 0L)
                    exactCanonical <- service.importSchedule(
                      exactMaterializerId,
                      gtfsInput(request, exactSource),
                      Instant.parse("2026-03-04T10:00:02Z")
                    )
                    _ <- setScheduleRetentionFixtureTimes(
                      fixture,
                      exactCanonical,
                      exactMaterializerId,
                      Vector.empty,
                      materializedAt,
                      aliasAt,
                      clearRetiredAt = true
                    )
                    exactAlias <- service.importSchedule(
                      exactAliasId,
                      gtfsInput(request, exactSource),
                      Instant.parse("2026-03-04T10:00:03Z")
                    )
                    _ = assertEquals(exactAlias, exactCanonical)
                    _ <- setScheduleRetentionFixtureTimes(
                      fixture,
                      exactCanonical,
                      exactMaterializerId,
                      Vector(exactAliasId),
                      materializedAt,
                      aliasAt,
                      clearRetiredAt = false
                    )
                    _ <- setScheduleVersionRetiredAt(
                      fixture,
                      exactCanonical,
                      materializedAt
                    )
                    exactAge <- scheduleVersionRetentionAge(
                      fixture,
                      providerId,
                      datasetId,
                      exactCanonical
                    )
                    _ = assertEquals(exactAge, Some(materializedAt))
                    exactTooYoung <- scheduleVersionRetentionBatch(
                      db,
                      cleanupAt,
                      cutoffBeforeMaterializer,
                      batchRows = 1,
                      failedBefore = Some(cutoffBetween)
                    )
                    _ = assertEquals(exactTooYoung.versionsMarkedDeleting, 0)
                    exactBatches <- scheduleVersionRetentionBatches(
                      db,
                      cleanupAt,
                      cutoffBetween,
                      batchRows = 1,
                      failedBefore = Some(cutoffBetween)
                    )
                    exactAfter <- db.schedules.findVersion(exactCanonical)
                    exactReceiptCount <- completedReuseReceiptCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assert(exactBatches.length > 1)
                    _ = assert(exactBatches.head.workRemains)
                    _ = assert(exactBatches.exists(_.versionsDeleted > 0))
                    _ = assert(!exactBatches.last.workRemains)
                    _ = assertEquals(exactAfter, None)
                    _ = assertEquals(exactReceiptCount, 0L)
                  yield ()
                }
            }
        }
      yield ()
    }
  }
  test(
    "GTFS archive imports by content identity and activates only explicitly"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (baseMetadata, _, providerId, datasetId, namespace) = scopeFixture()
      val (
        otherProviderMetadata,
        otherProviderRequest,
        otherProviderId,
        otherProviderDatasetId,
        _
      ) =
        scopeFixture("other-schedule-import-provider")
      val otherDatasetId = right(
        DatasetId.from(providerId, "other-schedule")
      )
      val otherNamespace = SourceNamespace.forDataset(otherDatasetId)
      val otherDataset = right(
        DatasetDescriptor.from(
          otherDatasetId,
          Some("Other schedule"),
          SourceFormat.GtfsSchedule,
          Some(zone),
          Set.empty
        )
      )
      val alternateFeedId = right(FeedId.from(providerId, "static-feed-alt"))
      val otherDatasetFeedId = right(
        FeedId.from(providerId, "other-static-feed")
      )
      val metadata = right(
        ProviderMetadata.from(
          baseMetadata.providerId,
          baseMetadata.name,
          baseMetadata.coverage,
          baseMetadata.datasets :+ otherDataset,
          baseMetadata.feeds ++ Vector(
            staticScheduleFeed(alternateFeedId, datasetId, namespace),
            staticScheduleFeed(
              otherDatasetFeedId,
              otherDatasetId,
              otherNamespace
            )
          ),
          baseMetadata.certification,
          baseMetadata.operationalState
        )
      )
      val request = right(
        ScheduleRequest.from(
          metadata,
          right(FeedId.from(providerId, "static-feed")),
          datasetId,
          namespace
        )
      )
      val alternateFeedRequest = right(
        ScheduleRequest.from(
          metadata,
          alternateFeedId,
          datasetId,
          namespace
        )
      )
      val otherDatasetRequest = right(
        ScheduleRequest.from(
          metadata,
          otherDatasetFeedId,
          otherDatasetId,
          otherNamespace
        )
      )
      val controlledRequest = right(
        ScheduleRequest.from(
          metadata,
          request.feedId,
          datasetId,
          namespace,
          AdmissionPurpose.ControlledValidation
        )
      )
      val attemptId = UUID.randomUUID()
      val receivedAt = Instant.parse("2026-02-01T10:00:00Z")
      val originalBytes = gtfsArchive("Original agency")
      val repackedBytes = gtfsArchiveRepackaged(originalBytes)
      val revisedBytes = gtfsArchive("Revised agency")

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            db.catalog.registerProviderMetadata(otherProviderMetadata) *>
            IO.defer {
              val importService = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission,
                ScheduleImportLimits(maxTotalBytes = 3L * 1024L * 1024L * 1024L)
              )
              GtfsScheduleImportService
                .resource(
                  importService
                )
                .use { gtfsService =>
                  for {
                    first <- gtfsService.importSchedule(
                      attemptId,
                      gtfsInput(request, originalBytes),
                      receivedAt
                    )
                    activeBefore <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeBefore, None)
                    storedVersion <- db.schedules.findVersion(first)
                    _ = assertEquals(
                      storedVersion.flatMap(_.sourceVersionLabel),
                      Some("same-source-label")
                    )
                    _ = assertEquals(
                      storedVersion.flatMap(_.retrievedAt),
                      Some(receivedAt)
                    )
                    sameAttemptRetry <- gtfsService.importSchedule(
                      attemptId,
                      gtfsInput(request, originalBytes),
                      receivedAt.plusSeconds(30)
                    )
                    _ = assertEquals(sameAttemptRetry, first)
                    changedAttemptContent <- gtfsService
                      .importSchedule(
                        attemptId,
                        gtfsInput(request, revisedBytes),
                        receivedAt.plusSeconds(45)
                      )
                      .attempt
                    _ = assert(changedAttemptContent.isLeft)
                    changedAttemptFeed <- gtfsService
                      .importSchedule(
                        attemptId,
                        gtfsInput(alternateFeedRequest, originalBytes),
                        receivedAt.plusSeconds(46)
                      )
                      .attempt
                    _ = assert(changedAttemptFeed.isLeft)
                    changedAttemptDataset <- gtfsService
                      .importSchedule(
                        attemptId,
                        gtfsInput(otherDatasetRequest, originalBytes),
                        receivedAt.plusSeconds(47)
                      )
                      .attempt
                    _ = assert(changedAttemptDataset.isLeft)
                    changedAttemptPurpose <- gtfsService
                      .importSchedule(
                        attemptId,
                        gtfsInput(controlledRequest, originalBytes),
                        receivedAt.plusSeconds(48)
                      )
                      .attempt
                    _ = assert(changedAttemptPurpose.isLeft)
                    initialVersionCount <- scheduleVersionCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(initialVersionCount, 1L)
                    agency <- db.schedules.findAgency(
                      first,
                      right(AgencyId.from(namespace, "agency"))
                    )
                    route <- db.schedules.findRoute(
                      first,
                      right(RouteId.from(namespace, "route"))
                    )
                    tramRoute <- db.schedules.findRoute(
                      first,
                      right(RouteId.from(namespace, "tram-route"))
                    )
                    stop <- db.schedules.findStop(
                      first,
                      right(StopId.from(namespace, "stop-a"))
                    )
                    station <- db.schedules.findStopArea(
                      first,
                      right(StopAreaId.from(namespace, "station"))
                    )
                    weekdayCalendar <- db.schedules.findCalendar(
                      first,
                      right(ServiceId.from(namespace, "weekday"))
                    )
                    exceptionCalendar <- db.schedules.findCalendar(
                      first,
                      right(ServiceId.from(namespace, "special"))
                    )
                    shape <- db.schedules.findShape(
                      first,
                      right(ShapeId.from(namespace, "shape"))
                    )
                    tramShape <- db.schedules.findShape(
                      first,
                      right(ShapeId.from(namespace, "tram-shape"))
                    )
                    trip <- db.schedules.findTrip(
                      first,
                      right(TripId.from(namespace, "trip"))
                    )
                    tramTrip <- db.schedules.findTrip(
                      first,
                      right(TripId.from(namespace, "tram-trip"))
                    )
                    _ = assert(
                      agency.nonEmpty && route.nonEmpty && tramRoute.nonEmpty
                    )
                    _ = assert(stop.nonEmpty && station.nonEmpty)
                    _ = assert(
                      weekdayCalendar.nonEmpty && exceptionCalendar.nonEmpty &&
                        shape.nonEmpty && tramShape.nonEmpty && trip.nonEmpty &&
                        tramTrip.nonEmpty
                    )
                    _ = assertEquals(route.get.mode, TransportMode.Bus)
                    _ = assertEquals(tramRoute.get.mode, TransportMode.Tram)
                    _ = assertEquals(
                      stop.get.parentAreaId.map(_.value),
                      Some("station")
                    )
                    _ = assert(
                      weekdayCalendar.get.runsOn(
                        right(ServiceDate.from(LocalDate.parse("2026-06-15")))
                      )
                    )
                    _ = assert(
                      exceptionCalendar.get.runsOn(
                        right(ServiceDate.from(LocalDate.parse("2026-06-14")))
                      )
                    )
                    _ = assert(
                      !exceptionCalendar.get.runsOn(
                        right(ServiceDate.from(LocalDate.parse("2026-06-15")))
                      )
                    )
                    _ = assertEquals(trip.get.frequencyWindows.size, 1)
                    _ = assertEquals(
                      trip.get.frequencyWindows.head.semantics,
                      FrequencySemantics.ExactHeadwaySchedule
                    )
                    _ = assertEquals(
                      trip.get.stopTimes.map(_.stopId.value),
                      Vector("stop-a", "stop-b", "stop-a")
                    )
                    _ = assertEquals(
                      tramTrip.get.frequencyWindows.head.semantics,
                      FrequencySemantics.HeadwayBased
                    )
                    _ = assertEquals(
                      tramTrip.get.stopTimes(1).arrival.map(_.seconds),
                      Some(87000L)
                    )
                    retry <- gtfsService.importSchedule(
                      UUID.randomUUID(),
                      gtfsInput(request, originalBytes),
                      receivedAt.plusSeconds(60)
                    )
                    _ = assertEquals(retry, first)
                    repackAttempt = UUID.randomUUID()
                    repacked <- gtfsService.importSchedule(
                      repackAttempt,
                      gtfsInput(request, repackedBytes),
                      receivedAt.plusSeconds(75)
                    )
                    _ = assertNotEquals(
                      MessageDigest
                        .getInstance("SHA-256")
                        .digest(originalBytes)
                        .toVector,
                      MessageDigest
                        .getInstance("SHA-256")
                        .digest(repackedBytes)
                        .toVector
                    )
                    _ = assertEquals(repacked, first)
                    repackState <- attemptState(db, repackAttempt)
                    _ = assertEquals(repackState, Some("ready"))
                    repackedRetryAttempt <- verifyArchiveReuseAttempt(
                      db,
                      gtfsService,
                      request,
                      repackAttempt,
                      repackedBytes,
                      first,
                      receivedAt.plusSeconds(76)
                    )
                    afterRepackVersionCount <- scheduleVersionCount(
                      db,
                      providerId,
                      datasetId
                    )
                    _ = assertEquals(afterRepackVersionCount, 1L)
                    _ <- verifyControlledValidationReceipt(
                      db,
                      gtfsService,
                      controlledRequest,
                      request,
                      gtfsArchive("Validation agency"),
                      receivedAt.plusSeconds(105),
                      first
                    )
                    revised <- gtfsService.importSchedule(
                      UUID.randomUUID(),
                      gtfsInput(request, revisedBytes),
                      receivedAt.plusSeconds(120)
                    )
                    _ = assertNotEquals(revised, first)
                    activeAfterRevision <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeAfterRevision, None)
                    _ <- gtfsService.activate(first, activationDate)
                    active <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(active, Some(first))
                    _ <- verifyBoundReceiptCannotChangeActiveVersion(
                      db,
                      gtfsService,
                      repackedRetryAttempt,
                      request,
                      revisedBytes,
                      first,
                      activationDate,
                      receivedAt.plusSeconds(150)
                    )
                    resolutionTripId = right(TripId.from(namespace, "trip"))
                    aliasEvidence <- importService.versionSelections(
                      datasetId,
                      Vector(activationDate -> resolutionTripId),
                      Some("same-source-label")
                    )
                    _ = assertEquals(
                      aliasEvidence(
                        (activationDate, resolutionTripId)
                      ).sourceLabelMatches,
                      Vector(first)
                    )
                    realtimeFeedId = right(
                      FeedId.from(providerId, "trip-updates")
                    )
                    realtimeScope <- IO.fromEither(
                      RealtimeFeedScope
                        .from(
                          metadata,
                          realtimeFeedId,
                          datasetId,
                          realtimeIdentityNamespace(providerId),
                          TransitCapability.TripUpdates,
                          purpose = AdmissionPurpose.ControlledValidation
                        )
                        .left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    realtimeReceivedAt = Instant.parse("2026-06-15T08:30:00Z")
                    realtimeRequest <- IO.fromEither(
                      TripUpdatesRequest
                        .from(realtimeScope, realtimeReceivedAt)
                        .left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    realtimeInput <- IO.fromEither(
                      GtfsRealtimeInput
                        .from(
                          realtimeRequest,
                          Resource.pure(
                            Stream.emits[IO, Byte](
                              realtimeTripUpdateBytes.toVector
                            )
                          )
                        )
                        .left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    parsedRealtime <- GtfsRealtimeParser.parse(realtimeInput)
                    rawSnapshot <- IO.fromEither(
                      parsedRealtime.left
                        .map(error =>
                          new IllegalStateException(error.diagnostic.toString)
                        )
                        .flatMap {
                          case GtfsRealtimeSnapshot.TripUpdates(snapshot) =>
                            Right(snapshot)
                          case _ =>
                            Left(
                              new IllegalStateException(
                                "unexpected realtime capability"
                              )
                            )
                        }
                    )
                    realtimeResolver <- IO.fromEither(
                      GtfsRealtimeScheduleResolution(
                        importService,
                        db.schedules
                      ).left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    resolvedRealtime <- realtimeResolver.tripUpdates(
                      rawSnapshot
                    )
                    resolvedSnapshot <- IO.fromEither(
                      resolvedRealtime.left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    rawRecord = rawSnapshot.result
                      .asInstanceOf[AdmittedFeedSnapshotResult.Records[
                        TripUpdate
                      ]]
                      .upserts
                      .head
                    resolvedRecord = resolvedSnapshot.result
                      .asInstanceOf[AdmittedFeedSnapshotResult.Records[
                        TripUpdate
                      ]]
                      .upserts
                      .head
                    reference = resolvedRecord.value.tripReference.get
                    _ = assert(
                      reference.status
                        .isInstanceOf[TripReferenceStatus.Resolved]
                    )
                    _ = assertEquals(
                      reference.status
                        .asInstanceOf[TripReferenceStatus.Resolved]
                        .key
                        .trip
                        .scheduleVersionId,
                      first
                    )
                    _ = assertEquals(
                      reference.source.tripId.map(_.value),
                      Some("trip")
                    )
                    _ = assertEquals(
                      reference.source.startTime.map(_.seconds),
                      Some(25800L)
                    )
                    _ = assertEquals(
                      rawRecord.value.stopUpdates.head.departure.get.prediction,
                      Some(
                        TimePrediction
                          .UnresolvedDelay(SignedDelay.fromSeconds(-30))
                      )
                    )
                    resolvedEvent =
                      resolvedRecord.value.stopUpdates.head.departure.get
                    _ = assertEquals(
                      resolvedEvent.scheduledTime,
                      Some(Instant.parse("2026-06-15T05:25:00Z"))
                    )
                    _ = assertEquals(
                      resolvedEvent.prediction.map {
                        case TimePrediction
                              .DelayFromSchedule(delay, occurrence) =>
                          (delay.seconds, occurrence.scheduledAt)
                        case other => fail(s"unexpected prediction: $other")
                      },
                      Some((-30L, Instant.parse("2026-06-15T05:25:00Z")))
                    )
                    _ = assertEquals(
                      resolvedSnapshot.publishedAt,
                      rawSnapshot.publishedAt
                    )
                    _ = assertEquals(
                      resolvedSnapshot.receivedAt,
                      rawSnapshot.receivedAt
                    )
                    malformed <- gtfsService
                      .importSchedule(
                        UUID.randomUUID(),
                        gtfsInput(
                          request,
                          "invalid zip".getBytes(StandardCharsets.UTF_8)
                        ),
                        receivedAt.plusSeconds(180)
                      )
                      .attempt
                    _ = assert(malformed.isLeft)
                    activeAfterMalformed <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeAfterMalformed, Some(first))
                    lateCsvAttempt = UUID.randomUUID()
                    lateCsvArchive <- gtfsService
                      .importSchedule(
                        lateCsvAttempt,
                        gtfsInput(
                          request,
                          gtfsArchive(
                            "Invalid late CSV",
                            invalidLateCsv = true
                          )
                        ),
                        receivedAt.plusSeconds(210)
                      )
                      .attempt
                    _ = assert(lateCsvArchive.isLeft)
                    lateCsvState <- attemptState(db, lateCsvAttempt)
                    _ = assertEquals(lateCsvState, Some("failed"))
                    activeAfterLateCsv <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeAfterLateCsv, Some(first))
                    lateInvalidAttempt = UUID.randomUUID()
                    lateInvalidArchive <- gtfsService
                      .importSchedule(
                        lateInvalidAttempt,
                        gtfsInput(
                          request,
                          gtfsArchive(
                            "Invalid final reference",
                            invalidFinalStopReference = true
                          )
                        ),
                        receivedAt.plusSeconds(240)
                      )
                      .attempt
                    _ = assert(lateInvalidArchive.isLeft)
                    lateInvalidState <- attemptState(db, lateInvalidAttempt)
                    _ = assertEquals(lateInvalidState, Some("failed"))
                    lateInvalidRetry <- gtfsService
                      .importSchedule(
                        lateInvalidAttempt,
                        gtfsInput(
                          request,
                          gtfsArchive(
                            "Invalid final reference",
                            invalidFinalStopReference = true
                          )
                        ),
                        receivedAt.plusSeconds(241)
                      )
                      .attempt
                    _ = assert(lateInvalidRetry.isLeft)
                    activeAfterLateInvalid <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeAfterLateInvalid, Some(first))
                    _ <- gtfsService.activate(revised, activationDate)
                    reusedLabelEvidence <- importService.versionSelections(
                      datasetId,
                      Vector(activationDate -> resolutionTripId),
                      Some("same-source-label")
                    )
                    _ = assertEquals(
                      reusedLabelEvidence(
                        (activationDate, resolutionTripId)
                      ).sourceLabelMatches.toSet,
                      Set(first, revised)
                    )
                    ambiguousAfterRevision <- realtimeResolver.tripUpdates(
                      rawSnapshot
                    )
                    ambiguousSnapshot <- IO.fromEither(
                      ambiguousAfterRevision.left
                        .map(error => new IllegalStateException(error.toString))
                    )
                    ambiguousRecord = ambiguousSnapshot.result
                      .asInstanceOf[AdmittedFeedSnapshotResult.Records[
                        TripUpdate
                      ]]
                      .upserts
                      .head
                    _ = assertEquals(
                      ambiguousRecord.value.tripReference.get.status,
                      TripReferenceStatus.Ambiguous(
                        TripResolutionReason.MultipleMatchingVersions,
                        2
                      )
                    )
                    _ = assertEquals(
                      ambiguousSnapshot.publishedAt,
                      rawSnapshot.publishedAt
                    )
                    _ = assertEquals(
                      ambiguousSnapshot.receivedAt,
                      rawSnapshot.receivedAt
                    )
                    _ <- IO.blocking {
                      Using.resource(
                        fixture.database.target
                          .dataSource(fixture.admin)
                          .getConnection()
                      ) { connection =>
                        Using.resource(
                          connection.prepareStatement(
                            "UPDATE toolycity.catalog_provider SET operational_state = 'disabled' WHERE provider_id = ?"
                          )
                        ) { statement =>
                          statement.setString(1, providerId.value)
                          assertEquals(statement.executeUpdate(), 1)
                        }
                      }
                    }
                    revokedRetry <- gtfsService
                      .importSchedule(
                        attemptId,
                        gtfsInput(request, originalBytes),
                        receivedAt.plusSeconds(300)
                      )
                      .attempt
                    _ = assert(revokedRetry.isLeft)
                    revokedReceiptRetry <- gtfsService
                      .importSchedule(
                        repackedRetryAttempt,
                        gtfsInput(request, repackedBytes),
                        receivedAt.plusSeconds(301)
                      )
                      .attempt
                    _ = assert(revokedReceiptRetry.isLeft)
                    activeAfterRevocation <- gtfsService.activeVersion(
                      datasetId,
                      activationDate
                    )
                    _ = assertEquals(activeAfterRevocation, Some(revised))
                  } yield ()
                }
            }
        }
      yield ()
    }
  }

  test("calendar_dates-only GTFS imports activate on evidenced service dates") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, _, datasetId, namespace) = scopeFixture()
      val serviceDate = LocalDate.parse("2026-06-14")
      val bytes = gtfsArchive("Calendar dates only", calendarDatesOnly = true)
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                )
              )
              .use { service =>
                for
                  versionId <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, bytes),
                    Instant.parse("2026-06-15T10:00:00Z")
                  )
                  stored <- db.schedules.findVersion(versionId)
                  _ = assertEquals(
                    stored.flatMap(_.effectivePeriod).map(_.start),
                    Some(serviceDate)
                  )
                  before <- service.activeVersion(datasetId, serviceDate)
                  _ = assertEquals(before, None)
                  _ <- service.activate(versionId, serviceDate)
                  active <- service.activeVersion(datasetId, serviceDate)
                  trip <- db.schedules.findTrip(
                    versionId,
                    right(TripId.from(namespace, "trip"))
                  )
                yield
                  assertEquals(active, Some(versionId))
                  assert(trip.nonEmpty)
              }
        }
      yield ()
    }
  }

  test("partitioned GTFS coverage uses archive-wide service evidence") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, _, datasetId, namespace) = scopeFixture()
      def tripIdInPartition(prefix: String, partition: Int): String =
        (1 to 1000).iterator
          .map(index => s"$prefix-$index")
          .find(id => Math.floorMod(id.hashCode, 4) == partition)
          .get
      val inWindowTripId = tripIdInPartition("global-in-window", 0)
      val outWindowTripId = tripIdInPartition("global-out-window", 3)
      val validArchive = gtfsArchiveWithPartitionedCoverage(
        Vector(
          inWindowTripId -> "in-window",
          outWindowTripId -> "out-window"
        )
      )
      val rejectedArchive = gtfsArchiveWithPartitionedCoverage(
        Vector(outWindowTripId -> "out-window")
      )
      val serviceDate = LocalDate.parse("2026-12-15")
      val outsideDate = LocalDate.parse("2027-01-15")
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                )
              )
              .use { service =>
                for
                  versionId <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, validArchive),
                    Instant.parse("2026-12-01T10:00:00Z")
                  )
                  stored <- db.schedules.findVersion(versionId)
                  inWindowTrip <- db.schedules.findTrip(
                    versionId,
                    right(TripId.from(namespace, inWindowTripId))
                  )
                  outWindowTrip <- db.schedules.findTrip(
                    versionId,
                    right(TripId.from(namespace, outWindowTripId))
                  )
                  _ = assertEquals(
                    stored
                      .flatMap(_.effectivePeriod)
                      .map(period => (period.start, period.end)),
                    Some(
                      (
                        LocalDate.parse("2026-12-01"),
                        LocalDate.parse("2026-12-31")
                      )
                    )
                  )
                  _ = assert(inWindowTrip.nonEmpty)
                  _ = assert(outWindowTrip.nonEmpty)
                  beforeActivation <- service.activeVersion(
                    datasetId,
                    serviceDate
                  )
                  _ = assertEquals(beforeActivation, None)
                  _ <- service.activate(versionId, serviceDate)
                  outOfRangeActivation <- service
                    .activate(versionId, outsideDate)
                    .attempt
                  activeInRange <- service.activeVersion(datasetId, serviceDate)
                  activeOutOfRange <- service.activeVersion(
                    datasetId,
                    outsideDate
                  )
                  rejectedImport <- service
                    .importSchedule(
                      UUID.randomUUID(),
                      gtfsInput(request, rejectedArchive),
                      Instant.parse("2026-12-02T10:00:00Z")
                    )
                    .attempt
                  activeAfterRejectedImport <- service.activeVersion(
                    datasetId,
                    serviceDate
                  )
                yield
                  assert(outOfRangeActivation.isLeft)
                  assertEquals(activeInRange, Some(versionId))
                  assertEquals(activeOutOfRange, None)
                  assert(rejectedImport.isLeft)
                  assertEquals(activeAfterRejectedImport, Some(versionId))
              }
        }
      yield ()
    }
  }

  test(
    "GTFS station accessibility survives staging and changes normalized identity"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, _, datasetId, namespace) = scopeFixture()
      val receivedAt = Instant.parse("2026-06-15T10:00:00Z")
      val accessibleBytes = gtfsArchive(
        "Accessibility Transit",
        stationWheelchairBoarding = "1",
        stopCWheelchairBoarding = "0",
        includeAccessibilityStops = true
      )
      val equivalentEmptyBytes = gtfsArchive(
        "Accessibility Transit",
        stationWheelchairBoarding = "1",
        stopCWheelchairBoarding = "",
        includeAccessibilityStops = true
      )
      val repackedBytes = gtfsArchiveRepackaged(accessibleBytes)
      val inaccessibleBytes = gtfsArchive(
        "Accessibility Transit",
        stationWheelchairBoarding = "2",
        stopCWheelchairBoarding = "0",
        includeAccessibilityStops = true
      )
      val unknownBytes = gtfsArchive(
        "Accessibility Transit",
        stationWheelchairBoarding = "0",
        stopCWheelchairBoarding = "",
        includeAccessibilityStops = true
      )
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                )
              )
              .use { service =>
                for
                  accessibleVersion <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, accessibleBytes),
                    receivedAt
                  )
                  emptyEquivalentVersion <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, equivalentEmptyBytes),
                    receivedAt.plusSeconds(1)
                  )
                  repackedVersion <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, repackedBytes),
                    receivedAt.plusSeconds(2)
                  )
                  inaccessibleVersion <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, inaccessibleBytes),
                    receivedAt.plusSeconds(3)
                  )
                  unknownVersion <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, unknownBytes),
                    receivedAt.plusSeconds(4)
                  )
                  accessibleArea <- db.schedules.findStopArea(
                    accessibleVersion,
                    right(StopAreaId.from(namespace, "station"))
                  )
                  inaccessibleArea <- db.schedules.findStopArea(
                    inaccessibleVersion,
                    right(StopAreaId.from(namespace, "station"))
                  )
                  accessibleChild <- db.schedules.findStop(
                    accessibleVersion,
                    right(StopId.from(namespace, "stop-c"))
                  )
                  inaccessibleChild <- db.schedules.findStop(
                    inaccessibleVersion,
                    right(StopId.from(namespace, "stop-c"))
                  )
                  unknownArea <- db.schedules.findStopArea(
                    unknownVersion,
                    right(StopAreaId.from(namespace, "station"))
                  )
                  unknownChild <- db.schedules.findStop(
                    unknownVersion,
                    right(StopId.from(namespace, "stop-c"))
                  )
                  parentlessUnknown <- db.schedules.findStop(
                    accessibleVersion,
                    right(StopId.from(namespace, "parentless-unknown"))
                  )
                  parentlessAccessible <- db.schedules.findStop(
                    accessibleVersion,
                    right(StopId.from(namespace, "parentless-accessible"))
                  )
                  parentlessInaccessible <- db.schedules.findStop(
                    accessibleVersion,
                    right(StopId.from(namespace, "parentless-inaccessible"))
                  )
                  explicitOverride <- db.schedules.findStop(
                    accessibleVersion,
                    right(StopId.from(namespace, "explicit-inaccessible"))
                  )
                  identityVersion <- db.transaction(connection =>
                    queryLong(
                      connection,
                      """SELECT content_identity_version
                        |FROM toolycity.schedule_import_attempt
                        |WHERE requested_version_id = ? AND state = 'ready'
                        |ORDER BY completed_at LIMIT 1""".stripMargin
                    )(_.setString(1, accessibleVersion.value))
                  )
                yield
                  assertEquals(emptyEquivalentVersion, accessibleVersion)
                  assertEquals(repackedVersion, accessibleVersion)
                  assertNotEquals(inaccessibleVersion, accessibleVersion)
                  assertEquals(
                    accessibleArea.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.Accessible)
                  )
                  assertEquals(
                    inaccessibleArea.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.NotAccessible)
                  )
                  assertEquals(
                    accessibleChild.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.InheritedFromParent)
                  )
                  assertEquals(
                    inaccessibleChild.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.InheritedFromParent)
                  )
                  assertEquals(
                    unknownArea.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.Unknown)
                  )
                  assertEquals(
                    unknownChild.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.InheritedFromParent)
                  )
                  assertEquals(
                    parentlessUnknown.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.Unknown)
                  )
                  assertEquals(
                    parentlessUnknown.flatMap(_.parentAreaId),
                    None
                  )
                  assertEquals(
                    parentlessAccessible.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.Accessible)
                  )
                  assertEquals(
                    parentlessInaccessible.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.NotAccessible)
                  )
                  assertEquals(
                    explicitOverride.flatMap(_.wheelchairBoarding),
                    Some(AccessibilityStatus.NotAccessible)
                  )
                  assertEquals(identityVersion, 3L)
              }
        }
      yield ()
    }
  }

  private def scopeFixture(
      providerValue: String = "schedule-import-provider",
      providerRegions: Option[Set[RegionId]] = None,
      capabilityRegions: Option[Set[RegionId]] = None
  ): (
      ProviderMetadata,
      ScheduleRequest,
      ProviderId,
      DatasetId,
      SourceNamespace
  ) =
    val providerId = right(ProviderId.from(providerValue))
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
        capabilityRegions.fold[DeclaredCoverage[RegionId]](
          DeclaredCoverage.ProviderWide
        )(values => right(DeclaredCoverage.subset(values))),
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
    val realtimeRoles = Set(
      SourceReferenceRole.Direction,
      SourceReferenceRole.Route,
      SourceReferenceRole.Stop,
      SourceReferenceRole.Trip,
      SourceReferenceRole.Vehicle
    )
    val identityNamespace = realtimeIdentityNamespace(providerId)
    val realtimeFeed = right(
      FeedDescriptor.from(
        right(FeedId.from(providerId, "trip-updates")),
        FeedKind.TripUpdates,
        SourceFormat.GtfsRealtime,
        Vector(
          right(
            FeedIdentityScope.from(
              identityNamespace,
              Set(datasetId),
              realtimeRoles
            )
          ),
          right(
            FeedIdentityScope.from(namespace, Set(datasetId), realtimeRoles)
          )
        ),
        Vector(
          right(
            CapabilityDeclaration.from(
              TransitCapability.TripUpdates,
              CapabilitySupport.Supported,
              DeclaredCoverage.ProviderWide,
              DeclaredCoverage.ProviderWide
            )
          )
        ),
        FeedUpdateSemantics.FullOnly
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("Schedule import provider"),
        right(
          ProviderCoverage.from(
            providerRegions.fold[DeclaredCoverage[RegionId]](
              DeclaredCoverage.ProviderWide
            )(values => right(DeclaredCoverage.subset(values))),
            DeclaredCoverage.ProviderWide
          )
        ),
        Vector(dataset),
        Vector(feed, realtimeFeed),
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
        AdmissionPurpose.Production,
        region = providerRegions
          .orElse(capabilityRegions)
          .flatMap(_.toVector.sortBy(_.value).headOption)
      )
    )
    (metadata, request, providerId, datasetId, namespace)

  private def staticScheduleFeed(
      feedId: FeedId,
      datasetId: DatasetId,
      namespace: SourceNamespace
  ): FeedDescriptor =
    val scope = right(FeedIdentityScope.from(namespace, Set(datasetId)))
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    right(
      FeedDescriptor.from(
        feedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scope),
        Vector(capability),
        FeedUpdateSemantics.NotApplicable
      )
    )

  private def realtimeIdentityNamespace(
      providerId: ProviderId
  ): SourceNamespace =
    SourceNamespace.forIdentityAuthority(
      right(IdentityAuthorityId.from(providerId, "realtime-identity"))
    )

  private def realtimeTripUpdateBytes: Array[Byte] =
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip")
      .setRouteId("route")
      .setStartDate("20260615")
      .setStartTime("07:10:00")
      .build()
    val departure = GtfsRealtime.TripUpdate.StopTimeEvent
      .newBuilder()
      .setDelay(-30)
      .build()
    val stop = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopSequence(2)
      .setStopId("stop-b")
      .setDeparture(departure)
      .build()
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(trip)
      .addStopTimeUpdate(stop)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("trip-update-entity")
      .setTripUpdate(update)
      .build()
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("2.0")
          .setIncrementality(
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
          )
          .setTimestamp(Instant.parse("2026-06-15T08:29:00Z").getEpochSecond)
          .setFeedVersion("same-source-label")
      )
      .addAllEntity(Vector(entity).asJava)
      .build()
      .toByteArray

  private def gtfsInput(
      request: ScheduleRequest,
      bytes: Array[Byte]
  ): GtfsScheduleInput[IO] =
    val source = ReplayableZipInput
      .from[IO](() =>
        Resource.pure(
          Stream.chunk(fs2.Chunk.array(bytes)).covary[IO]
        )
      )
      .fold(
        error => throw new IllegalArgumentException(error.toString),
        identity
      )
    GtfsScheduleInput
      .from(request, source)
      .fold(
        error => throw new IllegalArgumentException(error.toString),
        identity
      )

  private def gtfsArchive(
      agencyName: String,
      invalidFinalStopReference: Boolean = false,
      calendarDatesOnly: Boolean = false,
      invalidLateCsv: Boolean = false,
      stationWheelchairBoarding: String = "1",
      stopBWheelchairBoarding: String = "1",
      stopCWheelchairBoarding: String = "0",
      includeAccessibilityStops: Boolean = false
  ): Array[Byte] =
    val finalStopId =
      if invalidFinalStopReference then "missing-stop" else "stop-a"
    val specialTripId =
      if invalidFinalStopReference then
        (1 to 100)
          .map(index => s"late-partition-trip-$index")
          .find(id => Math.floorMod(id.hashCode, 4) == 3)
          .get
      else "special-trip"
    val invalidCsvRecord =
      if invalidLateCsv then "broken,unterminated\"quoted-field\n" else ""
    val earlyPartitionTripId =
      if invalidFinalStopReference then
        (1 to 100)
          .map(index => s"early-partition-trip-$index")
          .find(id => Math.floorMod(id.hashCode, 4) == 0)
          .get
      else "special-trip"
    val tables = Vector(
      (
        "stop_times.txt",
        "stop_sequence,departure_time,stop_id,trip_id,arrival_time\n" +
          "3,06:30:00,stop-a,trip,06:30:00\n" +
          "2,06:15:00,stop-b,trip,06:15:00\n" +
          "1,06:00:00,stop-a,trip,06:00:00\n" +
          "2,24:10:00,stop-a,tram-trip,24:10:00\n" +
          "1,23:50:00,stop-c,tram-trip,23:50:00\n" +
          "3,24:20:00,stop-b,tram-trip,24:20:00\n" +
          s"1,09:00:00,$finalStopId,$specialTripId,09:00:00\n" +
          (if invalidFinalStopReference then
             s"1,09:15:00,stop-a,$earlyPartitionTripId,09:15:00\n"
           else "")
      ),
      (
        "trips.txt",
        "trip_headsign,shape_id,trip_id,service_id,route_id\n" +
          "Central,shape,trip,weekday,route\n" +
          "Tram,tram-shape,tram-trip,weekday,tram-route\n" +
          s"Sunday,shape,$specialTripId,special,route\n" +
          (if invalidFinalStopReference then
             s"Early,shape,$earlyPartitionTripId,weekday,route\n"
           else "") + invalidCsvRecord
      ),
      (
        "agency.txt",
        "agency_id,agency_name,agency_url,agency_timezone\n" +
          s"agency,$agencyName,https://example.test,Europe/Warsaw\n"
      ),
      (
        "calendar.txt",
        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
          "weekday,1,1,1,1,1,0,0,20260101,20261231\n"
      ),
      (
        "stops.txt",
        "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,wheelchair_boarding\n" +
          s"stop-b,Central,52.2400,21.0200,0,station,$stopBWheelchairBoarding\n" +
          s"station,Central Station,52.2400,21.0200,1,,$stationWheelchairBoarding\n" +
          "stop-a,Origin,52.2300,21.0100,0,station,1\n" +
          s"stop-c,Tram platform,52.2450,21.0250,0,station,$stopCWheelchairBoarding\n" +
          (if includeAccessibilityStops then
             "parentless-unknown,Unknown stop,52.2500,21.0300,0,,\n" +
               "parentless-accessible,Accessible stop,52.2510,21.0310,0,,1\n" +
               "parentless-inaccessible,Inaccessible stop,52.2520,21.0320,0,,2\n" +
               "explicit-inaccessible,Explicit override,52.2530,21.0330,0,station,2\n"
           else "")
      ),
      (
        "routes.txt",
        "route_id,route_type,agency_id,route_short_name,route_long_name\n" +
          "route,3,agency,7,City bus\n" +
          "tram-route,0,agency,T1,City tram\n"
      ),
      (
        "shapes.txt",
        "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence\n" +
          "tram-shape,52.2400,21.0200,2\n" +
          "shape,52.2400,21.0200,2\n" +
          "shape,52.2300,21.0100,1\n" +
          "tram-shape,52.2300,21.0100,1\n"
      ),
      (
        "frequencies.txt",
        "trip_id,start_time,end_time,headway_secs,exact_times\n" +
          "tram-trip,23:50:00,25:00:00,900,0\n" +
          "trip,07:00:00,08:00:00,600,1\n"
      ),
      (
        "calendar_dates.txt",
        "service_id,date,exception_type\n" +
          "special,20260614,1\n" +
          "weekday,20260616,2\n"
      ),
      (
        "feed_info.txt",
        "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_version\n" +
          "Example Transit,https://example.test,en,20260101,20261231,same-source-label\n"
      )
    )
    val selectedTables =
      if calendarDatesOnly then
        tables
          .filterNot { case (name, _) =>
            name == "calendar.txt" || name == "feed_info.txt"
          }
          .map {
            case ("trips.txt", content) =>
              "trips.txt" -> content.replace(",weekday,", ",special,")
            case entry => entry
          }
      else tables
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    selectedTables.foreach { case (name, content) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(content.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def gtfsArchiveWithPartitionedCoverage(
      trips: Vector[(String, String)]
  ): Array[Byte] =
    val tripRows = trips.map { (tripId, serviceId) =>
      s"bus,$serviceId,$tripId,$tripId,"
    }
    val stopTimeRows = trips.map { (tripId, _) =>
      s"$tripId,09:00:00,09:00:00,platform-a,1,1"
    }
    val tables = Vector(
      "agency.txt" ->
        ("agency_id,agency_name,agency_url,agency_timezone\n" +
          "agency,Example Transit,https://example.test,Europe/Warsaw\n"),
      "stops.txt" ->
        ("stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n" +
          "platform-a,Platform,52.2300,21.0100,0,\n"),
      "routes.txt" ->
        ("route_id,route_type,agency_id,route_short_name,route_long_name\n" +
          "bus,3,agency,7,City bus\n"),
      "trips.txt" ->
        ("route_id,service_id,trip_id,trip_headsign,shape_id\n" +
          tripRows.mkString("\n") + "\n"),
      "stop_times.txt" ->
        ("trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n" +
          stopTimeRows.mkString("\n") + "\n"),
      "calendar.txt" ->
        ("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
          "in-window,1,1,1,1,1,1,1,20261201,20261231\n" +
          "out-window,1,1,1,1,1,1,1,20270101,20270131\n"),
      "feed_info.txt" ->
        ("feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_version\n" +
          "Example Transit,https://example.test,en,20261201,20261231,partition-period\n")
    )
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    tables.foreach { case (name, content) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(content.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def gtfsArchiveRepackaged(bytes: Array[Byte]): Array[Byte] =
    val input = new ZipInputStream(new ByteArrayInputStream(bytes))
    val entries = Vector.newBuilder[(String, Array[Byte])]
    try
      var entry = input.getNextEntry
      while entry != null do
        val content = new ByteArrayOutputStream()
        input.transferTo(content)
        val lines = new String(content.toByteArray, StandardCharsets.UTF_8)
          .split("\\r?\\n", -1)
        val shuffled =
          if lines.length <= 2 then lines.mkString("\n")
          else
            (lines.head +: lines.tail.filter(_.nonEmpty).reverse)
              .mkString("\n") + "\n"
        entries += entry.getName -> shuffled.getBytes(StandardCharsets.UTF_8)
        input.closeEntry()
        entry = input.getNextEntry
    finally input.close()
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    entries.result().reverse.foreach { case (name, content) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(content)
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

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

  private def contentIdentityVersionDefault(admin: DataSource): String =
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT column_default FROM information_schema.columns
            |WHERE table_schema = 'toolycity'
            |  AND table_name = 'schedule_import_attempt'
            |  AND column_name = 'content_identity_version'""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          result.getString(1)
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

  private def preCurrentContentIdentity(
      imports: ScheduleImportService,
      request: ScheduleRequest,
      version: ScheduleVersion,
      archive: Array[Byte]
  ): IO[Array[Byte]] =
    GtfsScheduleParser
      .acquisitionFromBytes[IO](request, version, archive)
      .use {
        case Left(error) =>
          IO.raiseError(new AssertionError(error.toString))
        case Right(acquisition) =>
          val historicalChunks = acquisition.chunks.map(_.map { chunk =>
            val records = chunk.records.map {
              case ScheduleRecord.StopAreaValue(area) =>
                ScheduleRecord.StopAreaValue(
                  StopArea
                    .from(area.id, area.name, area.position)
                    .fold(
                      error => throw new AssertionError(error.toString),
                      identity
                    )
                )
              case record => record
            }
            ScheduleChunk
              .from(records)
              .fold(error => throw new AssertionError(error.toString), identity)
          })
          imports.contentIdentityFor(
            request,
            version,
            historicalChunks,
            GtfsLimits.defaults.maxIdentityStateBytes
          )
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

  private def completedReuseReceiptCount(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId
  ): IO[Long] =
    db.transaction { connection =>
      queryLong(
        connection,
        """SELECT count(*)
          |FROM toolycity.schedule_import_attempt AS receipt
          |JOIN toolycity.schedule_version AS version
          |  ON version.provider_id = receipt.provider_id
          | AND version.dataset_id = receipt.dataset_id
          | AND version.version_id = receipt.content_version_id
          |WHERE receipt.provider_id = ? AND receipt.dataset_id = ?
          |  AND receipt.state IN ('ready', 'active', 'superseded')
          |  AND receipt.phase = 'complete'
          |  AND receipt.content_identity IS NOT NULL
          |  AND receipt.attempt_id IS DISTINCT FROM version.materializing_attempt_id""".stripMargin
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
      }
    }

  private def attemptCompletionTime(
      db: Database,
      attemptId: UUID
  ): IO[Option[Instant]] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT completed_at FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
        )
      ) { statement =>
        statement.setObject(1, attemptId)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          Option(result.getObject(1, classOf[java.time.OffsetDateTime]))
            .map(_.toInstant)
        }
      }
    }

  private def setScheduleRetentionFixtureTimes(
      fixture: IntegrationServices.Postgres,
      versionId: ScheduleVersionId,
      materializerAttemptId: UUID,
      aliasAttemptIds: Vector[UUID],
      materializerCompletedAt: Instant,
      aliasCompletedAt: Instant,
      clearRetiredAt: Boolean
  ): IO[Unit] = IO.blocking {
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      connection.setAutoCommit(false)
      var committed = false
      try
        Using.resource(
          connection.prepareStatement(
            "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
          )
        ) { statement =>
          statement.setObject(
            1,
            materializerCompletedAt
              .atZone(ZoneId.of("UTC"))
              .toOffsetDateTime
          )
          statement.setObject(2, materializerAttemptId)
          assertEquals(statement.executeUpdate(), 1)
        }
        Using.resource(
          connection.prepareStatement(
            "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
          )
        ) { statement =>
          aliasAttemptIds.foreach { attemptId =>
            statement.setObject(
              1,
              aliasCompletedAt.atZone(ZoneId.of("UTC")).toOffsetDateTime
            )
            statement.setObject(2, attemptId)
            assertEquals(statement.executeUpdate(), 1)
          }
        }
        if clearRetiredAt then
          Using.resource(
            connection.prepareStatement(
              "UPDATE toolycity.schedule_version SET retired_at = NULL WHERE provider_id = ? AND dataset_id = ? AND version_id = ?"
            )
          ) { statement =>
            statement.setString(1, versionId.datasetId.providerId.value)
            statement.setString(2, versionId.datasetId.value)
            statement.setString(3, versionId.value)
            assertEquals(statement.executeUpdate(), 1)
          }
        connection.commit()
        committed = true
      finally if !committed then connection.rollback()
    }
  }

  private def setScheduleVersionRetiredAt(
      fixture: IntegrationServices.Postgres,
      versionId: ScheduleVersionId,
      retiredAt: Instant
  ): IO[Unit] = IO.blocking {
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          """UPDATE toolycity.schedule_version SET retired_at = ?
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setObject(
          1,
          retiredAt.atZone(ZoneId.of("UTC")).toOffsetDateTime
        )
        statement.setString(2, versionId.datasetId.providerId.value)
        statement.setString(3, versionId.datasetId.value)
        statement.setString(4, versionId.value)
        assertEquals(statement.executeUpdate(), 1)
      }
    }
  }

  private def seedCompletedRetentionAlias(
      fixture: IntegrationServices.Postgres,
      providerId: ProviderId,
      datasetId: DatasetId,
      feedId: FeedId,
      versionId: String,
      materializerAttemptId: UUID,
      aliasAttemptId: UUID,
      completedAt: Instant,
      contentIdentity: Array[Byte]
  ): Unit =
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      def insertStagingAttempt(
          attemptId: UUID,
          requestedVersionId: String
      ): Unit =
        Using.resource(
          connection.prepareStatement(
            """INSERT INTO toolycity.schedule_import_attempt
              |  (attempt_id, provider_id, dataset_id, requested_version_id,
              |   feed_id, admission_purpose, state, phase)
              |VALUES (?, ?, ?, ?, ?, 'production', 'staging', 'staging')""".stripMargin
          )
        ) { statement =>
          statement.setObject(1, attemptId)
          statement.setString(2, providerId.value)
          statement.setString(3, datasetId.value)
          statement.setString(4, requestedVersionId)
          statement.setString(5, feedId.value)
          assertEquals(statement.executeUpdate(), 1)
        }

      def completeAttempt(attemptId: UUID): Unit =
        Using.resource(
          connection.prepareStatement(
            """UPDATE toolycity.schedule_import_attempt
              |SET state = 'ready', phase = 'complete', content_version_id = ?,
              |    content_identity = ?, completed_at = ?
              |WHERE attempt_id = ?""".stripMargin
          )
        ) { statement =>
          statement.setString(1, versionId)
          statement.setBytes(2, contentIdentity)
          statement.setObject(
            3,
            completedAt.atZone(ZoneId.of("UTC")).toOffsetDateTime
          )
          statement.setObject(4, attemptId)
          assertEquals(statement.executeUpdate(), 1)
        }

      insertStagingAttempt(materializerAttemptId, versionId)
      Using.resource(
        connection.prepareStatement(
          """INSERT INTO toolycity.schedule_version
            |  (provider_id, dataset_id, version_id, source_version_label,
            |   retrieved_at, visibility_state, content_identity,
            |   materializing_attempt_id)
            |VALUES (?, ?, ?, 'legacy-retention-fixture', ?, 'ready', ?, ?)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId)
        statement.setObject(
          4,
          completedAt.atZone(ZoneId.of("UTC")).toOffsetDateTime
        )
        statement.setBytes(5, contentIdentity)
        statement.setObject(6, materializerAttemptId)
        assertEquals(statement.executeUpdate(), 1)
      }
      completeAttempt(materializerAttemptId)
      insertStagingAttempt(aliasAttemptId, s"$versionId-alias")
      completeAttempt(aliasAttemptId)
    }

  private def verifyCompletedReuseReceiptCap(
      fixture: IntegrationServices.Postgres,
      db: Database,
      service: GtfsScheduleImportService,
      request: ScheduleRequest,
      providerId: ProviderId,
      datasetId: DatasetId,
      firstArchive: Array[Byte],
      secondArchive: Array[Byte],
      retrievedAt: Instant,
      materializingAttemptId: UUID,
      firstReceiptAttemptId: UUID,
      racingAttemptIds: Vector[UUID],
      rejectedAttemptId: UUID
  ): IO[CompletedReuseRegressionState] =
    val materializerCompletedAt = Instant.parse("2025-01-01T00:00:00Z")
    val aliasCompletedAt = Instant.parse("2026-06-01T00:00:00Z")
    for
      firstVersion <- service.importSchedule(
        materializingAttemptId,
        gtfsInput(request, firstArchive),
        retrievedAt
      )
      _ <- setScheduleRetentionFixtureTimes(
        fixture,
        firstVersion,
        materializingAttemptId,
        Vector.empty,
        materializerCompletedAt,
        aliasCompletedAt,
        clearRetiredAt = true
      )
      firstReceipt <- service.importSchedule(
        firstReceiptAttemptId,
        gtfsInput(request, firstArchive),
        retrievedAt.plusSeconds(1)
      )
      _ = assertEquals(firstReceipt, firstVersion)
      racingReceiptAttemptId <- verifyCompetingReuseReceipts(
        db,
        service,
        request,
        firstArchive,
        firstVersion,
        racingAttemptIds,
        retrievedAt.plusSeconds(2)
      )
      _ <- setScheduleRetentionFixtureTimes(
        fixture,
        firstVersion,
        materializingAttemptId,
        Vector(firstReceiptAttemptId, racingReceiptAttemptId),
        materializerCompletedAt,
        aliasCompletedAt,
        clearRetiredAt = false
      )
      _ <- verifyCappedReuseBinding(
        db,
        service,
        request,
        firstArchive,
        secondArchive,
        firstVersion,
        firstReceiptAttemptId,
        rejectedAttemptId,
        providerId,
        datasetId,
        retrievedAt.plusSeconds(4)
      )
      secondVersion <- service.importSchedule(
        UUID.randomUUID(),
        gtfsInput(request, secondArchive),
        retrievedAt.plusSeconds(8)
      )
      _ = assertNotEquals(secondVersion, firstVersion)
      receiptCount <- completedReuseReceiptCount(db, providerId, datasetId)
      _ = assertEquals(receiptCount, 2L)
      versionCount <- scheduleVersionCount(db, providerId, datasetId)
      _ = assertEquals(versionCount, 2L)
    yield CompletedReuseRegressionState(
      firstVersion,
      firstReceiptAttemptId,
      materializingAttemptId,
      Vector(firstReceiptAttemptId, racingReceiptAttemptId),
      secondVersion
    )

  private def verifyCompetingReuseReceipts(
      db: Database,
      service: GtfsScheduleImportService,
      request: ScheduleRequest,
      archive: Array[Byte],
      expectedVersion: ScheduleVersionId,
      attemptIds: Vector[UUID],
      retrievedAt: Instant
  ): IO[UUID] =
    val archives = Vector(archive, gtfsArchiveRepackaged(archive))
    val requests = attemptIds.zip(archives)
    val secondService = GtfsScheduleImportService.resource(
      ScheduleImportService(
        db.scheduleImports,
        db.storageAdmission,
        ScheduleImportLimits(
          maxTotalBytes = 3L * 1024L * 1024L * 1024L,
          maxCompletedReuseReceiptsPerDataset = 2
        )
      )
    )
    secondService.use { otherService =>
      def importer(index: Int): GtfsScheduleImportService =
        if index % 2 == 0 then service else otherService

      for
        countBefore <- completedReuseReceiptCount(
          db,
          request.providerId,
          request.datasetId
        )
        _ = assertEquals(countBefore, 1L)
        indexedRequests = requests.zipWithIndex
        results <- indexedRequests.parTraverse {
          case ((id, candidateArchive), index) =>
            importer(index)
              .importSchedule(
                id,
                gtfsInput(request, candidateArchive),
                retrievedAt
              )
              .attempt
        }
        successful = results.zip(indexedRequests).collect {
          case (Right(versionId), ((attemptId, _), _))
              if versionId == expectedVersion =>
            attemptId
        }
        _ = assertEquals(
          successful.length,
          1,
          "the exact and repackaged imports must race for one durable receipt slot"
        )
        _ <- results.zip(indexedRequests).traverse_ {
          case (Right(versionId), _) =>
            IO(assertEquals(versionId, expectedVersion))
          case (
                Left(_: ScheduleImportInProgress),
                ((id, candidateArchive), index)
              ) =>
            importer(index)
              .importSchedule(
                id,
                gtfsInput(request, candidateArchive),
                retrievedAt.plusSeconds(1)
              )
              .attempt
              .map(assertScheduleImportFailure(_, "limit_exceeded"))
          case (Left(failure: ScheduleImportFailure), _)
              if failure.code == "limit_exceeded" =>
            IO.unit
          case (Left(error), _) => IO.raiseError(error)
        }
        countAfter <- completedReuseReceiptCount(
          db,
          request.providerId,
          request.datasetId
        )
        _ = assertEquals(countAfter, 2L)
      yield successful.head
    }

  private def verifyCappedReuseBinding(
      db: Database,
      service: GtfsScheduleImportService,
      request: ScheduleRequest,
      archive: Array[Byte],
      changedArchive: Array[Byte],
      expectedVersion: ScheduleVersionId,
      retainedAttemptId: UUID,
      rejectedAttemptId: UUID,
      providerId: ProviderId,
      datasetId: DatasetId,
      retrievedAt: Instant
  ): IO[Unit] =
    for
      retained <- service.importSchedule(
        retainedAttemptId,
        gtfsInput(request, archive),
        retrievedAt
      )
      _ = assertEquals(retained, expectedVersion)
      conflict <- service
        .importSchedule(
          retainedAttemptId,
          gtfsInput(request, changedArchive),
          retrievedAt.plusSeconds(1)
        )
        .attempt
      _ = assertScheduleImportFailure(conflict, "content_conflict")
      rejected <- service
        .importSchedule(
          rejectedAttemptId,
          gtfsInput(request, archive),
          retrievedAt.plusSeconds(2)
        )
        .attempt
      _ = assertScheduleImportFailure(rejected, "limit_exceeded")
      _ = assert(
        rejected.left.toOption
          .collect { case error: ScheduleImportFailure => error }
          .exists(_.getMessage.contains("reuse receipt limit"))
      )
      attemptRows <- attemptCount(db, rejectedAttemptId)
      reservations <- activeScheduleReservations(db, rejectedAttemptId)
      _ = assertEquals(attemptRows, 0L)
      _ = assertEquals(reservations, 0L)
      receiptCount <- completedReuseReceiptCount(db, providerId, datasetId)
      _ = assertEquals(receiptCount, 2L)
    yield ()

  private def verifyCanonicalReuseAgeAndCleanup(
      db: Database,
      service: GtfsScheduleImportService,
      providerId: ProviderId,
      datasetId: DatasetId,
      firstVersion: ScheduleVersionId,
      materializingAttemptId: UUID,
      reuseReceiptAttemptIds: Vector[UUID],
      secondVersion: ScheduleVersionId
  ): IO[Unit] =
    val serviceDate = LocalDate.parse("2026-06-15")
    for
      _ <- service.activate(secondVersion, serviceDate)
      canonicalCompletedAt <- attemptCompletionTime(db, materializingAttemptId)
      reuseReceiptTimes <- reuseReceiptAttemptIds.traverse(
        attemptCompletionTime(db, _)
      )
      latestReceiptAt = reuseReceiptTimes.flatten.max
      retiredBefore = canonicalCompletedAt.get
        .plusSeconds(30L * 24L * 60L * 60L)
      cleanupAt = Instant.parse("2027-02-01T00:00:00Z")
      _ = assert(canonicalCompletedAt.exists(_.isBefore(retiredBefore)))
      _ = assert(retiredBefore.isBefore(latestReceiptAt))
      _ <- cleanupScheduleVersions(db, cleanupAt, retiredBefore)
      firstVersionAfter <- db.schedules.findVersion(firstVersion)
      secondVersionAfter <- db.schedules.findVersion(secondVersion)
      receiptsAfter <- completedReuseReceiptCount(db, providerId, datasetId)
      _ = assertEquals(firstVersionAfter, None)
      _ = assert(secondVersionAfter.nonEmpty)
      _ = assertEquals(receiptsAfter, 0L)
    yield ()

  private def cleanupScheduleVersions(
      db: Database,
      now: Instant,
      retiredBefore: Instant
  ): IO[Unit] =
    db.transaction { connection =>
      val _ = queryLong(
        connection,
        """SELECT schedule_rows_deleted
          |FROM toolycity.cleanup_schedule_version_batch(?, ?, ?, ?)""".stripMargin
      ) { statement =>
        statement.setObject(1, now.atOffset(java.time.ZoneOffset.UTC))
        statement.setObject(2, retiredBefore.atOffset(java.time.ZoneOffset.UTC))
        statement.setObject(3, now.atOffset(java.time.ZoneOffset.UTC))
        statement.setInt(4, 10000)
      }
    }

  private def scheduleVersionRetentionAge(
      fixture: IntegrationServices.Postgres,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId
  ): IO[Option[Instant]] = IO.blocking {
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT retired_at FROM toolycity.schedule_version WHERE provider_id = ? AND dataset_id = ? AND version_id = ?"
        )
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId.value)
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then None
          else
            Option(
              result.getObject(1, classOf[java.time.OffsetDateTime])
            ).map(_.toInstant)
        }
      }
    }
  }

  private def scheduleVersionLatestAttemptCompletion(
      fixture: IntegrationServices.Postgres,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId
  ): IO[Option[Instant]] = IO.blocking {
    val admin = fixture.database.target.dataSource(fixture.admin)
    Using.resource(admin.getConnection()) { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT max(attempt.completed_at)
            |FROM toolycity.schedule_import_attempt AS attempt
            |WHERE attempt.provider_id = ? AND attempt.dataset_id = ?
            |  AND attempt.content_version_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId.value)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          Option(
            result.getObject(1, classOf[java.time.OffsetDateTime])
          ).map(_.toInstant)
        }
      }
    }
  }

  private def scheduleVersionRetentionBatch(
      db: Database,
      now: Instant,
      retiredBefore: Instant,
      batchRows: Int,
      failedBefore: Option[Instant] = None
  ): IO[ScheduleVersionRetentionBatch] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT schedule_rows_deleted, attempt_rows_deleted,
          |attempts_deleted, versions_marked_deleting, versions_deleted,
          |work_remains
          |FROM toolycity.cleanup_schedule_version_batch(?, ?, ?, ?)""".stripMargin
        )
      ) { statement =>
        statement.setObject(1, now.atOffset(java.time.ZoneOffset.UTC))
        statement.setObject(2, retiredBefore.atOffset(java.time.ZoneOffset.UTC))
        statement.setObject(
          3,
          failedBefore.getOrElse(now).atOffset(java.time.ZoneOffset.UTC)
        )
        statement.setInt(4, batchRows)
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException(
              "schedule retention batch returned no progress row"
            )
          ScheduleVersionRetentionBatch(
            result.getInt(1),
            result.getInt(2),
            result.getInt(3),
            result.getInt(4),
            result.getInt(5),
            result.getBoolean(6)
          )
        }
      }
    }

  private def scheduleVersionRetentionBatches(
      db: Database,
      now: Instant,
      retiredBefore: Instant,
      batchRows: Int,
      failedBefore: Option[Instant] = None
  ): IO[Vector[ScheduleVersionRetentionBatch]] =
    def loop(
        batches: Vector[ScheduleVersionRetentionBatch]
    ): IO[Vector[ScheduleVersionRetentionBatch]] =
      if batches.lastOption.exists(!_.workRemains) then IO.pure(batches)
      else if batches.length >= 1000 then
        IO.raiseError(
          new IllegalStateException(
            "bounded schedule retention did not finish in 1000 batches"
          )
        )
      else
        scheduleVersionRetentionBatch(
          db,
          now,
          retiredBefore,
          batchRows,
          failedBefore
        )
          .flatMap(batch => IO.defer(loop(batches :+ batch)))
    loop(Vector.empty)

  private def verifyActiveReuseReceiptRetention(
      db: Database,
      service: GtfsScheduleImportService,
      request: ScheduleRequest,
      providerId: ProviderId,
      datasetId: DatasetId,
      activeArchive: Array[Byte],
      replacementArchive: Array[Byte],
      retrievedAt: Instant,
      activeVersionId: ScheduleVersionId,
      receiptIds: Vector[UUID]
  ): IO[Unit] =
    val serviceDate = LocalDate.parse("2026-06-15")
    val currentCleanupAt = Instant.now()
    val finalCleanupAt = Instant.parse("2028-03-01T00:00:00Z")
    for
      _ <- receiptIds.traverse_(id =>
        service
          .importSchedule(
            id,
            gtfsInput(request, activeArchive),
            retrievedAt.plusSeconds(11)
          )
          .map(versionId => assertEquals(versionId, activeVersionId))
      )
      activeBefore <- service.activeVersion(datasetId, serviceDate)
      rowsBefore <- scheduleContentRowCount(
        db,
        providerId,
        datasetId,
        activeVersionId
      )
      _ <- cleanupScheduleVersions(db, currentCleanupAt, currentCleanupAt)
      activeAfter <- service.activeVersion(datasetId, serviceDate)
      receiptCount <- completedReuseReceiptCount(db, providerId, datasetId)
      rowsAfter <- scheduleContentRowCount(
        db,
        providerId,
        datasetId,
        activeVersionId
      )
      _ = assertEquals(activeBefore, Some(activeVersionId))
      _ = assertEquals(activeAfter, activeBefore)
      _ = assertEquals(receiptCount, 2L)
      _ = assertEquals(rowsAfter, rowsBefore)
      replacementVersion <- service.importSchedule(
        UUID.randomUUID(),
        gtfsInput(request, replacementArchive),
        retrievedAt.plusSeconds(12)
      )
      _ <- service.activate(replacementVersion, serviceDate)
      _ <- cleanupScheduleVersions(
        db,
        finalCleanupAt,
        finalCleanupAt.minusSeconds(1)
      )
      retiredVersion <- db.schedules.findVersion(activeVersionId)
      currentVersion <- db.schedules.findVersion(replacementVersion)
      remainingReceipts <- completedReuseReceiptCount(db, providerId, datasetId)
      remainingReceiptAttempts <- receiptIds.traverse(attemptCount(db, _))
      _ = assertEquals(retiredVersion, None)
      _ = assert(currentVersion.nonEmpty)
      _ = assertEquals(remainingReceipts, 0L)
      _ = assertEquals(remainingReceiptAttempts, Vector(0L, 0L))
    yield ()

  private def runFreshReceiptRegression(
      databaseConfig: DatabaseConfig,
      db: Database,
      service: GtfsScheduleImportService,
      request: ScheduleRequest,
      independentlyAdmittedScopes: Vector[ScheduleRequest],
      racingRequest: ScheduleRequest,
      originalArchive: Array[Byte],
      repackedArchive: Array[Byte],
      changedArchive: Array[Byte],
      retrievedAt: Instant
  ): IO[Unit] =
    val materializingAttemptId = UUID.randomUUID()
    val aliasAttemptId = UUID.randomUUID()
    for
      canonicalVersion <- service.importSchedule(
        materializingAttemptId,
        gtfsInput(request, originalArchive),
        retrievedAt
      )
      repackedVersion <- service.importSchedule(
        aliasAttemptId,
        gtfsInput(request, repackedArchive),
        retrievedAt.plusSeconds(1)
      )
      _ = assertEquals(repackedVersion, canonicalVersion)
      receiptAttemptId <- verifyArchiveReuseAttempt(
        db,
        service,
        request,
        aliasAttemptId,
        repackedArchive,
        canonicalVersion,
        retrievedAt.plusSeconds(2)
      )
      _ <- verifyArchiveReuseAuthorization(
        databaseConfig,
        db,
        receiptAttemptId,
        aliasAttemptId,
        materializingAttemptId,
        request,
        repackedArchive,
        originalArchive,
        changedArchive,
        canonicalVersion,
        independentlyAdmittedScopes,
        retrievedAt.plusSeconds(3)
      )
      concurrentIds = Vector.fill(2)(UUID.randomUUID())
      _ <- verifyConcurrentArchiveReceipts(
        db,
        service,
        request,
        originalArchive,
        materializingAttemptId,
        canonicalVersion,
        concurrentIds,
        retrievedAt.plusSeconds(40)
      )
      _ <- verifyRacingAttemptOwnership(
        db,
        service,
        racingRequest,
        originalArchive,
        changedArchive,
        retrievedAt.plusSeconds(50)
      )
    yield ()

  private def verifyArchiveReuseAttempt(
      db: Database,
      gtfsService: GtfsScheduleImportService,
      request: ScheduleRequest,
      sourceAttemptId: UUID,
      archive: Array[Byte],
      expectedVersion: ScheduleVersionId,
      retrievedAt: Instant
  ): IO[UUID] =
    val attemptId = UUID.randomUUID()
    val requestedVersionId = gtfsRequestedVersionId(request, archive)
    for
      reused <- gtfsService.importSchedule(
        attemptId,
        gtfsInput(request, archive),
        retrievedAt
      )
      _ = assertEquals(reused, expectedVersion)
      count <- attemptCount(db, attemptId)
      _ = assertEquals(count, 1L)
      state <- attemptState(db, attemptId)
      _ = assertEquals(state, Some("ready"))
      receipt <- completedReceiptMatches(
        db,
        attemptId,
        sourceAttemptId,
        request,
        requestedVersionId,
        expectedVersion
      )
      _ = assert(
        receipt,
        "successful archive reuse must persist a complete receipt"
      )
    yield attemptId

  private def verifyArchiveReuseAuthorization(
      databaseConfig: DatabaseConfig,
      db: Database,
      receiptAttemptId: UUID,
      sourceAttemptId: UUID,
      materializingAttemptId: UUID,
      request: ScheduleRequest,
      receiptArchive: Array[Byte],
      equivalentArchive: Array[Byte],
      changedArchive: Array[Byte],
      expectedVersion: ScheduleVersionId,
      independentlyAdmittedScopes: Vector[ScheduleRequest],
      retrievedAt: Instant
  ): IO[Unit] =
    for
      sourceBefore <- attemptSnapshotDigest(db, sourceAttemptId)
      materializingBefore <- attemptSnapshotDigest(db, materializingAttemptId)
      receiptBefore <- attemptSnapshotDigest(db, receiptAttemptId)
      _ <- Database.resource(databaseConfig).use { replayDb =>
        val limits = ScheduleImportLimits(
          maxTotalBytes = 3L * 1024L * 1024L * 1024L
        )
        val normalImports = ScheduleImportService(
          replayDb.scheduleImports,
          replayDb.storageAdmission,
          limits
        )
        val rejectingImports = ScheduleImportService(
          replayDb.scheduleImports,
          new FixtureAdmission(
            replayDb.storageAdmission,
            rejectReservation = true
          ),
          limits
        )
        GtfsScheduleImportService.resource(normalImports).use { normalService =>
          GtfsScheduleImportService.resource(rejectingImports).use {
            readOnlyService =>
              for
                _ <- independentlyAdmittedScopes.zipWithIndex.traverse_ {
                  case (scope, index) =>
                    normalService
                      .importSchedule(
                        UUID.randomUUID(),
                        gtfsInput(scope, receiptArchive),
                        retrievedAt.plusSeconds(10L + index)
                      )
                      .void
                }
                _ <- normalService
                  .importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, changedArchive),
                    retrievedAt.plusSeconds(20)
                  )
                  .void
                versionCountBefore <- scheduleVersionCount(
                  replayDb,
                  request.providerId,
                  request.datasetId
                )
                contentRowsBefore <- scheduleContentRowCount(
                  replayDb,
                  request.providerId,
                  request.datasetId,
                  expectedVersion
                )
                activeBefore <- activeScheduleVersion(
                  replayDb,
                  request.providerId,
                  request.datasetId
                )
                existingReplay <- readOnlyService
                  .importSchedule(
                    receiptAttemptId,
                    gtfsInput(request, receiptArchive),
                    retrievedAt.plusSeconds(21)
                  )
                  .attempt
                _ = assertEquals(existingReplay, Right(expectedVersion))
                equivalentPackaging <- normalService
                  .importSchedule(
                    receiptAttemptId,
                    gtfsInput(request, equivalentArchive),
                    retrievedAt.plusSeconds(22)
                  )
                  .attempt
                _ = assertScheduleImportFailure(
                  equivalentPackaging,
                  "content_conflict"
                )
                changedContent <- normalService
                  .importSchedule(
                    receiptAttemptId,
                    gtfsInput(request, changedArchive),
                    retrievedAt.plusSeconds(23)
                  )
                  .attempt
                _ = assertScheduleImportFailure(
                  changedContent,
                  "content_conflict"
                )
                changedScopes <- independentlyAdmittedScopes.traverse(scope =>
                  normalService
                    .importSchedule(
                      receiptAttemptId,
                      gtfsInput(scope, receiptArchive),
                      retrievedAt.plusSeconds(24)
                    )
                    .attempt
                )
                _ = changedScopes.foreach(result =>
                  assertScheduleImportFailure(result, "content_conflict")
                )
                deniedAttemptId <- IO(UUID.randomUUID())
                deniedReceipt <- readOnlyService
                  .importSchedule(
                    deniedAttemptId,
                    gtfsInput(request, receiptArchive),
                    retrievedAt.plusSeconds(25)
                  )
                  .attempt
                _ = assertScheduleImportFailure(
                  deniedReceipt,
                  "storage_rejected"
                )
                deniedAttemptCount <- attemptCount(replayDb, deniedAttemptId)
                _ = assertEquals(deniedAttemptCount, 0L)
                admittedRetry <- normalService.importSchedule(
                  deniedAttemptId,
                  gtfsInput(request, receiptArchive),
                  retrievedAt.plusSeconds(26)
                )
                _ = assertEquals(admittedRetry, expectedVersion)
                versionCountAfter <- scheduleVersionCount(
                  replayDb,
                  request.providerId,
                  request.datasetId
                )
                contentRowsAfter <- scheduleContentRowCount(
                  replayDb,
                  request.providerId,
                  request.datasetId,
                  expectedVersion
                )
                activeAfter <- activeScheduleVersion(
                  replayDb,
                  request.providerId,
                  request.datasetId
                )
                receiptAttemptCount <- attemptCount(
                  replayDb,
                  receiptAttemptId
                )
                receiptState <- attemptState(replayDb, receiptAttemptId)
                deniedState <- attemptState(replayDb, deniedAttemptId)
                activeReceiptReservations <- activeScheduleReservations(
                  replayDb,
                  receiptAttemptId
                )
                activeDeniedReservations <- activeScheduleReservations(
                  replayDb,
                  deniedAttemptId
                )
                _ = assertEquals(versionCountAfter, versionCountBefore)
                _ = assertEquals(contentRowsAfter, contentRowsBefore)
                _ = assertEquals(activeAfter, activeBefore)
                _ = assertEquals(receiptAttemptCount, 1L)
                _ = assertEquals(receiptState, Some("ready"))
                _ = assertEquals(deniedState, Some("ready"))
                _ = assertEquals(activeReceiptReservations, 0L)
                _ = assertEquals(activeDeniedReservations, 0L)
              yield ()
          }
        }
      }
      sourceAfter <- attemptSnapshotDigest(db, sourceAttemptId)
      materializingAfter <- attemptSnapshotDigest(db, materializingAttemptId)
      receiptAfter <- attemptSnapshotDigest(db, receiptAttemptId)
      _ = assertEquals(sourceAfter, sourceBefore)
      _ = assertEquals(materializingAfter, materializingBefore)
      _ = assertEquals(receiptAfter, receiptBefore)
    yield ()

  private def verifyControlledValidationReceipt(
      db: Database,
      gtfsService: GtfsScheduleImportService,
      controlledRequest: ScheduleRequest,
      productionRequest: ScheduleRequest,
      archive: Array[Byte],
      retrievedAt: Instant,
      originalProductionVersion: ScheduleVersionId
  ): IO[Unit] =
    val sourceAttemptId = UUID.randomUUID()
    val limits = ScheduleImportLimits(
      maxTotalBytes = 3L * 1024L * 1024L * 1024L
    )
    for
      controlledVersion <- gtfsService.importSchedule(
        sourceAttemptId,
        gtfsInput(controlledRequest, archive),
        retrievedAt
      )
      receiptAttemptId <- verifyArchiveReuseAttempt(
        db,
        gtfsService,
        controlledRequest,
        sourceAttemptId,
        archive,
        controlledVersion,
        retrievedAt.plusSeconds(1)
      )
      visible <- db.schedules.findVersion(controlledVersion)
      _ = assertEquals(visible, None)
      readOnlyImports = ScheduleImportService(
        db.scheduleImports,
        new FixtureAdmission(db.storageAdmission, rejectReservation = true),
        limits
      )
      _ <- GtfsScheduleImportService.resource(readOnlyImports).use { service =>
        service
          .importSchedule(
            receiptAttemptId,
            gtfsInput(controlledRequest, archive),
            retrievedAt.plusSeconds(2)
          )
          .flatMap(result => IO(assertEquals(result, controlledVersion)))
      }
      productionVersion <- gtfsService.importSchedule(
        UUID.randomUUID(),
        gtfsInput(productionRequest, archive),
        retrievedAt.plusSeconds(3)
      )
      productionVisible <- db.schedules.findVersion(productionVersion)
      _ = assert(productionVisible.nonEmpty)
      _ = assertNotEquals(productionVersion, controlledVersion)
      _ = assertNotEquals(productionVersion, originalProductionVersion)
    yield ()

  private def verifyBoundReceiptCannotChangeActiveVersion(
      db: Database,
      gtfsService: GtfsScheduleImportService,
      receiptAttemptId: UUID,
      request: ScheduleRequest,
      changedArchive: Array[Byte],
      expectedActiveVersion: ScheduleVersionId,
      serviceDate: LocalDate,
      retrievedAt: Instant
  ): IO[Unit] =
    for
      activeBefore <- gtfsService.activeVersion(request.datasetId, serviceDate)
      _ = assertEquals(activeBefore, Some(expectedActiveVersion))
      changedReuse <- gtfsService
        .importSchedule(
          receiptAttemptId,
          gtfsInput(request, changedArchive),
          retrievedAt
        )
        .attempt
      _ = assertScheduleImportFailure(changedReuse, "content_conflict")
      activeAfter <- gtfsService.activeVersion(request.datasetId, serviceDate)
      _ = assertEquals(activeAfter, activeBefore)
      receiptCount <- attemptCount(db, receiptAttemptId)
      _ = assertEquals(receiptCount, 1L)
    yield ()

  private def verifyConcurrentArchiveReceipts(
      db: Database,
      gtfsService: GtfsScheduleImportService,
      request: ScheduleRequest,
      archive: Array[Byte],
      sourceAttemptId: UUID,
      expectedVersion: ScheduleVersionId,
      attemptIds: Vector[UUID],
      retrievedAt: Instant
  ): IO[Unit] =
    for
      versionCountBefore <- scheduleVersionCount(
        db,
        request.providerId,
        request.datasetId
      )
      contentRowsBefore <- scheduleContentRowCount(
        db,
        request.providerId,
        request.datasetId,
        expectedVersion
      )
      results <- attemptIds.parTraverse(id =>
        gtfsService
          .importSchedule(
            id,
            gtfsInput(request, archive),
            retrievedAt
          )
          .attempt
      )
      _ = results.foreach {
        case Right(versionId) => assertEquals(versionId, expectedVersion)
        case Left(_: ScheduleImportInProgress) => ()
        case Left(error)                       =>
          fail(s"concurrent archive receipt failed: ${error.getClass.getName}")
      }
      _ = assert(results.exists(_.isRight))
      _ <- results.zip(attemptIds).traverse_ {
        case (Left(_: ScheduleImportInProgress), id) =>
          gtfsService
            .importSchedule(
              id,
              gtfsInput(request, archive),
              retrievedAt.plusSeconds(1)
            )
            .void
        case _ => IO.unit
      }
      counts <- attemptIds.traverse(attemptCount(db, _))
      states <- attemptIds.traverse(attemptState(db, _))
      receipts <- attemptIds.traverse(id =>
        completedReceiptMatches(
          db,
          id,
          sourceAttemptId,
          request,
          gtfsRequestedVersionId(request, archive),
          expectedVersion
        )
      )
      activeReservations <- attemptIds.traverse(
        activeScheduleReservations(db, _)
      )
      versionCountAfter <- scheduleVersionCount(
        db,
        request.providerId,
        request.datasetId
      )
      contentRowsAfter <- scheduleContentRowCount(
        db,
        request.providerId,
        request.datasetId,
        expectedVersion
      )
      _ = assertEquals(counts, Vector.fill(attemptIds.length)(1L))
      _ = assertEquals(states, Vector.fill(attemptIds.length)(Some("ready")))
      _ = assert(receipts.forall(identity))
      _ = assertEquals(activeReservations, Vector.fill(attemptIds.length)(0L))
      _ = assertEquals(versionCountAfter, versionCountBefore)
      _ = assertEquals(contentRowsAfter, contentRowsBefore)
    yield ()

  private def verifyRacingAttemptOwnership(
      db: Database,
      gtfsService: GtfsScheduleImportService,
      request: ScheduleRequest,
      firstArchive: Array[Byte],
      secondArchive: Array[Byte],
      retrievedAt: Instant
  ): IO[Unit] =
    val attemptId = UUID.randomUUID()
    val archives = Vector(firstArchive, secondArchive)
    for
      versionCountBefore <- scheduleVersionCount(
        db,
        request.providerId,
        request.datasetId
      )
      results <- archives.zipWithIndex.parTraverse { (archive, index) =>
        gtfsService
          .importSchedule(
            attemptId,
            gtfsInput(request, archive),
            retrievedAt.plusSeconds(index.toLong)
          )
          .attempt
      }
      successes = results.zip(archives).collect {
        case (Right(versionId), archive) => versionId -> archive
      }
      _ = assertEquals(
        successes.length,
        1,
        "only one of two different archive identities may bind the attempt"
      )
      _ <- results.zip(archives).traverse_ {
        case (Left(_: ScheduleImportInProgress), archive) =>
          gtfsService
            .importSchedule(
              attemptId,
              gtfsInput(request, archive),
              retrievedAt.plusSeconds(3)
            )
            .attempt
            .map(result =>
              assertScheduleImportFailure(result, "content_conflict")
            )
        case (Left(error: ScheduleImportFailure), _) =>
          IO(assertEquals(error.code, "content_conflict"))
        case (Left(error), _) =>
          IO(fail(s"racing archive import failed: ${error.getClass.getName}"))
        case (Right(_), _) => IO.unit
      }
      count <- attemptCount(db, attemptId)
      state <- attemptState(db, attemptId)
      targetMatches <- importAttemptTargetsVersion(
        db,
        attemptId,
        request,
        successes.head._2,
        successes.head._1
      )
      activeReservations <- activeScheduleReservations(db, attemptId)
      versionCountAfter <- scheduleVersionCount(
        db,
        request.providerId,
        request.datasetId
      )
      _ = assertEquals(count, 1L)
      _ = assertEquals(state, Some("ready"))
      _ = assert(targetMatches)
      _ = assertEquals(activeReservations, 0L)
      _ = assert(versionCountAfter >= versionCountBefore)
      _ = assert(versionCountAfter <= versionCountBefore + 1L)
    yield ()

  private def importAttemptTargetsVersion(
      db: Database,
      attemptId: UUID,
      request: ScheduleRequest,
      archive: Array[Byte],
      canonicalVersionId: ScheduleVersionId
  ): IO[Boolean] = db.transaction { connection =>
    queryLong(
      connection,
      """SELECT CASE WHEN attempt.state IN ('ready', 'active', 'superseded')
        | AND attempt.phase = 'complete' AND attempt.requested_version_id = ?
        | AND attempt.provider_id = ? AND attempt.dataset_id = ?
        | AND attempt.feed_id = ? AND attempt.admission_purpose = ?
        | AND attempt.content_version_id = version.version_id
        | AND attempt.content_version_id = ?
        | AND attempt.content_identity = version.content_identity
        | THEN 1 ELSE 0 END
        |FROM toolycity.schedule_import_attempt AS attempt
        |JOIN toolycity.schedule_version AS version
        |  ON version.provider_id = attempt.provider_id
        | AND version.dataset_id = attempt.dataset_id
        | AND version.version_id = attempt.content_version_id
        |WHERE attempt.attempt_id = ?""".stripMargin
    ) { statement =>
      statement.setString(1, gtfsRequestedVersionId(request, archive))
      statement.setString(2, request.providerId.value)
      statement.setString(3, request.datasetId.value)
      statement.setString(4, request.feedId.value)
      statement.setString(
        5,
        request.purpose match
          case AdmissionPurpose.Production           => "production"
          case AdmissionPurpose.ControlledValidation => "controlled_validation"
      )
      statement.setString(6, canonicalVersionId.value)
      statement.setObject(7, attemptId)
    } == 1L
  }

  private def completedReceiptMatches(
      db: Database,
      receiptAttemptId: UUID,
      sourceAttemptId: UUID,
      request: ScheduleRequest,
      requestedVersionId: String,
      canonicalVersionId: ScheduleVersionId
  ): IO[Boolean] = db.transaction { connection =>
    queryLong(
      connection,
      """SELECT CASE WHEN receipt.state = 'ready' AND receipt.phase = 'complete'
        | AND receipt.provider_id = ? AND receipt.dataset_id = ?
        | AND receipt.feed_id = ? AND receipt.admission_purpose = ?
        | AND receipt.requested_version_id = ?
        | AND receipt.content_identity_version = 3
        | AND receipt.content_identity = source.content_identity
        | AND receipt.content_version_id = ? AND receipt.completed_at IS NOT NULL
        | AND receipt.record_count = 0 AND receipt.sql_row_count = 0
        | AND receipt.estimated_bytes = 0 AND receipt.failure_code IS NULL
        | THEN 1 ELSE 0 END
        |FROM toolycity.schedule_import_attempt AS receipt
        |JOIN toolycity.schedule_import_attempt AS source
        |  ON source.attempt_id = ?
        |WHERE receipt.attempt_id = ?""".stripMargin
    ) { statement =>
      statement.setString(1, request.providerId.value)
      statement.setString(2, request.datasetId.value)
      statement.setString(3, request.feedId.value)
      statement.setString(
        4,
        request.purpose match
          case AdmissionPurpose.Production           => "production"
          case AdmissionPurpose.ControlledValidation => "controlled_validation"
      )
      statement.setString(5, requestedVersionId)
      statement.setString(6, canonicalVersionId.value)
      statement.setObject(7, sourceAttemptId)
      statement.setObject(8, receiptAttemptId)
    } == 1L
  }

  private def gtfsRequestedVersionId(
      request: ScheduleRequest,
      archive: Array[Byte]
  ): String =
    val fingerprint = java.util.HexFormat
      .of()
      .formatHex(
        MessageDigest.getInstance("SHA-256").digest(archive)
      )
    GtfsArchiveIdentity
      .versionId(request, fingerprint)
      .fold(error => fail(error.message), _.value)

  private def assertScheduleImportFailure[A](
      result: Either[Throwable, A],
      expectedCode: String
  ): Unit =
    result match
      case Left(failure: ScheduleImportFailure) =>
        assertEquals(failure.code, expectedCode)
      case Left(error) =>
        fail(
          s"expected schedule import failure '$expectedCode', got ${error.getClass.getName}"
        )
      case Right(_) =>
        fail(
          s"expected schedule import failure '$expectedCode', but import succeeded"
        )

  private def attemptSnapshotDigest(db: Database, attemptId: UUID): IO[String] =
    db.transaction(connection =>
      queryString(
        connection,
        "SELECT md5(to_jsonb(attempt)::text) FROM toolycity.schedule_import_attempt AS attempt WHERE attempt_id = ?"
      )(_.setObject(1, attemptId))
    )

  private def scheduleContentRowCount(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId
  ): IO[Long] =
    val contentTables = Vector(
      "schedule_agency_readable",
      "schedule_operator_readable",
      "schedule_route_readable",
      "schedule_stop_area_readable",
      "schedule_stop_readable",
      "schedule_service_calendar_readable",
      "schedule_calendar_weekly_readable",
      "schedule_calendar_exception_readable",
      "schedule_shape_point_readable",
      "schedule_route_shape_readable",
      "schedule_trip_readable",
      "schedule_stop_time_readable",
      "schedule_frequency_window_readable"
    )
    val counts = contentTables.map(table =>
      s"(SELECT count(*) FROM toolycity.$table WHERE provider_id = ? AND dataset_id = ? AND version_id = ?)"
    )
    db.transaction { connection =>
      queryLong(connection, s"SELECT ${counts.mkString(" + ")}") { statement =>
        contentTables.indices.foreach { index =>
          val offset = index * 3
          statement.setString(offset + 1, providerId.value)
          statement.setString(offset + 2, datasetId.value)
          statement.setString(offset + 3, versionId.value)
        }
      }
    }

  private def activeScheduleVersion(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId
  ): IO[Option[String]] = db.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        "SELECT active_version_id FROM toolycity.schedule_dataset_control WHERE provider_id = ? AND dataset_id = ?"
      )
    ) { statement =>
      statement.setString(1, providerId.value)
      statement.setString(2, datasetId.value)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(Option(result.getString(1))).flatten
      }
    }
  }

  private def activeScheduleBinding(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId
  ): IO[(Option[String], Option[UUID])] = db.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        """SELECT active_version_id, active_attempt_id
          |FROM toolycity.schedule_dataset_control
          |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, providerId.value)
      statement.setString(2, datasetId.value)
      Using.resource(statement.executeQuery()) { result =>
        if result.next() then
          (
            Option(result.getString(1)),
            Option(result.getObject(2, classOf[UUID]))
          )
        else (None, None)
      }
    }
  }

  private def scheduleVersionVisibility(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId
  ): IO[Option[String]] = db.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        """SELECT visibility_state FROM toolycity.schedule_version
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, providerId.value)
      statement.setString(2, datasetId.value)
      statement.setString(3, versionId.value)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(result.getString(1))
      }
    }
  }

  private def activeScheduleReservations(
      db: Database,
      attemptId: UUID
  ): IO[Long] = db.transaction(connection =>
    queryLong(
      connection,
      """SELECT count(*) FROM toolycity.storage_reservation
        |WHERE operation_kind = 'schedule_import' AND owner_id = ?
        |  AND state = 'active'""".stripMargin
    )(_.setString(1, attemptId.toString))
  )

  private def scheduleVersionCount(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId
  ): IO[Long] =
    db.transaction(connection =>
      queryLong(
        connection,
        """SELECT count(*) FROM toolycity.schedule_version
          |WHERE provider_id = ? AND dataset_id = ?
          |  AND visibility_state IN ('ready', 'active', 'superseded')""".stripMargin
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
      }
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

  private def attemptPurpose(
      db: Database,
      attemptId: UUID
  ): IO[Option[String]] = db.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        "SELECT admission_purpose FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
      )
    ) { statement =>
      statement.setObject(1, attemptId)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(result.getString(1))
      }
    }
  }

  private def productionCanonicalCount(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId
  ): IO[Long] = db.transaction { connection =>
    queryLong(
      connection,
      """SELECT count(*)
        |FROM toolycity.schedule_version AS version
        |JOIN toolycity.schedule_import_attempt AS materializer
        |  ON materializer.attempt_id = version.materializing_attempt_id
        |WHERE version.provider_id = ? AND version.dataset_id = ?
        |  AND version.version_id = ?
        |  AND materializer.admission_purpose = 'production'
        |  AND materializer.content_identity IS NOT NULL""".stripMargin
    ) { statement =>
      statement.setString(1, providerId.value)
      statement.setString(2, datasetId.value)
      statement.setString(3, versionId.value)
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

  private def queryString(
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit): String =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      Using.resource(statement.executeQuery()) { result =>
        assert(result.next())
        result.getString(1)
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
    right(GeoPosition.from(latitude, longitude).toEither.swap.map(_.head).swap)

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
      else wrap(delegate.reserve(attemptId, datasetId, maxRows, maxBytes))

    override def reserveForAttempt(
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
        wrap(
          delegate.reserveForAttempt(
            attemptId,
            datasetId,
            maxRows,
            maxBytes
          )
        )

    private def wrap(
        reservation: IO[ScheduleStorageReservation]
    ): IO[ScheduleStorageReservation] = reservation.flatMap { underlying =>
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
