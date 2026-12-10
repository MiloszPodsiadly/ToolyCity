package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.sql.{Connection, PreparedStatement}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
import java.util.UUID
import munit.CatsEffectSuite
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
      for
        _ <- Database.migrate(fixture.database.target, fixture.migrator)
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
                  UUID.randomUUID(),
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
                _ = assert(concurrentImports.forall(_.isRight))
                _ = assertEquals(first, v1.id)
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
        _ <- Database.migrate(fixture.database.target, fixture.migrator)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            IO.defer {
              val providerFailureService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(db.storageAdmission)
              )
              val noAdmissionService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(
                  db.storageAdmission,
                  rejectReservation = true
                )
              )
              val laterDenialService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(
                  db.storageAdmission,
                  rejectBatch = Some(2)
                )
              )
              val boundedService = ScheduleImportService(
                db.scheduleImports,
                new FixtureAdmission(db.storageAdmission),
                ScheduleImportLimits(maxChildrenPerRecord = 1)
              )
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
              yield ()
            }
        }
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
        _ <- Database.migrate(fixture.database.target, fixture.migrator)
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
              _ <- reservation.commit(40L, 4000L)
            yield ()
          }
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
