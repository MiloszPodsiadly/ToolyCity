package toolycity.provider.krakow

import cats.effect.{Clock, IO}
import cats.syntax.all.*
import java.sql.Connection
import java.util.UUID
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.{
  Database,
  GtfsScheduleImportService,
  IntegrationServices,
  KrakowProviderBootstrap,
  KrakowScheduleImportService,
  ScheduleImportService
}
import toolycity.domain.*
import toolycity.gtfs.GtfsRealtimeSnapshot
import toolycity.provider.{
  RealtimeFeedScope,
  ScheduleRequest,
  VehicleObservationsRequest
}

/** Live source plus disposable PostgreSQL acceptance. This stays opt-in so
  * ordinary integration CI never calls the public ZTP service.
  */
final class KrakowLiveAcceptanceSuite extends CatsEffectSuite:
  private def stagingAttempt(
      connection: Connection,
      attemptId: UUID
  ): (String, String, String, Long, Long) =
    Using.resource(
      connection.prepareStatement(
        """SELECT admission_purpose, state, phase, sql_row_count, estimated_bytes
          |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, attemptId)
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new AssertionError("live import attempt is missing")
        (
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getLong(4),
          result.getLong(5)
        )
      }
    }

  test("opt-in ZTP A/M/T diagnostic compatibility acceptance") {
    assume(
      sys.env.get("TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE") == Some("1"),
      "set TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE=1 to run the bounded A/M/T diagnostic scenario"
    )
    val validationConfig = KrakowValidationSessionConfig(
      datasets = Set(
        KrakowDatasetCode.A,
        KrakowDatasetCode.M,
        KrakowDatasetCode.T
      ),
      realtimeSamples = 1,
      maxSessionDuration = 30.minutes,
      maxRealtimeDuration = 4.minutes,
      maxHttpAttempts = 48,
      maxWireBytes = 480L * 1024L * 1024L,
      maxStaticDownloads = 3
    )
    KrakowTransitProvider.resource().use { provider =>
      for
        session <- KrakowValidationSession.injected(
          validationConfig,
          provider,
          Clock[IO].monotonic,
          Clock[IO].realTimeInstant,
          IO.sleep
        )
        report <- session.run.timeoutTo(
          30.minutes,
          IO.raiseError(
            new RuntimeException("bounded live validation exceeded 30 minutes")
          )
        )
        staticOutcomes = KrakowDatasetCode.values.map { dataset =>
          dataset -> report.feeds.find(result =>
            result.dataset == dataset.value &&
              result.feedKind == KrakowFeedKind.StaticSchedule.key
          )
        }.toMap
        compatibility = report.feeds.flatMap(_.compatibility)
      yield
        assertEquals(report.outcome, KrakowValidationOutcome.Accepted)
        KrakowDatasetCode.values.foreach { dataset =>
          assertEquals(
            staticOutcomes(dataset).map(_.outcome),
            Some("normalized"),
            s"live static ${dataset.value} must be normalized"
          )
          assert(
            report.feeds.exists(result =>
              result.dataset == dataset.value &&
                result.compatibility.exists(_.status == "assessed")
            ),
            s"live ${dataset.value} realtime references must be assessed against accepted static evidence"
          )
        }
        assert(
          compatibility.exists(value =>
            value.tripIds.total + value.routeIds.total +
              value.directionIds.total + value.stopIds.total > 0L
          ),
          "live compatibility must contain actual reference measurements"
        )
    }
  }

  test("opt-in ZTP A controlled import and typed realtime acceptance") {
    assume(
      sys.env.get("TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE") == Some("1"),
      "set TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE=1 to run the bounded A import and realtime scenario"
    )
    val acceptanceWindow = 5.minutes
    val realtimeAttemptLimit = 2
    val realtimeBodyLimit = 16L * 1024L * 1024L
    val staticAttemptLimit = KrakowScheduleImportService.MaxStaticHttpAttempts
    val staticDownloadLimit = 1
    def remainingBudget(started: FiniteDuration): IO[FiniteDuration] =
      Clock[IO].monotonic.map(now =>
        (acceptanceWindow - (now - started)).max(Duration.Zero)
      )
    Clock[IO].monotonic.flatMap { started =>
      IntegrationServices.postgres.use { fixture =>
        for
          _ <- IntegrationServices.migrate(fixture)
          _ <- Database.resource(fixture.database).use { db =>
            for
              metadata <- KrakowProviderBootstrap.registerIfMissing(db)
              feed = KrakowProviderCatalog
                .feed(
                  KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                  KrakowFeedKind.StaticSchedule
                )
                .get
              request <- IO.fromEither(
                ScheduleRequest
                  .from(
                    metadata,
                    feed.id,
                    feed.datasetId,
                    feed.identityNamespace,
                    AdmissionPurpose.ControlledValidation,
                    region = Some(KrakowProviderCatalog.regionId),
                    network = Some(KrakowProviderCatalog.networkId)
                  )
                  .leftMap(error => new RuntimeException(error.message))
              )
              attemptId = UUID.randomUUID()
              imports = ScheduleImportService(
                db.scheduleImports,
                db.storageAdmission
              )
              _ <- KrakowTransitProvider.resource().use { provider =>
                for
                  aggregateBodyLimit = realtimeBodyLimit +
                    provider.maximumStaticBodyBytes
                  _ <- IO.raiseWhen(
                    aggregateBodyLimit > 512L * 1024L * 1024L ||
                      realtimeAttemptLimit + staticAttemptLimit > 50 ||
                      staticDownloadLimit > 3
                  )(
                    new AssertionError(
                      "aggregate live acceptance limits exceed the TC-005 bounds"
                    )
                  )
                  realtimeFeed = KrakowProviderCatalog
                    .feed(
                      KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                      KrakowFeedKind.VehiclePositions
                    )
                    .get
                  realtimeScope <- IO.fromEither(
                    RealtimeFeedScope
                      .from(
                        metadata,
                        realtimeFeed.id,
                        realtimeFeed.datasetId,
                        realtimeFeed.identityNamespace,
                        TransitCapability.VehiclePositions,
                        region = Some(KrakowProviderCatalog.regionId),
                        network = Some(KrakowProviderCatalog.networkId),
                        purpose = AdmissionPurpose.ControlledValidation
                      )
                      .leftMap(error => new RuntimeException(error.message))
                  )
                  requestAt <- Clock[IO].realTimeInstant
                  realtimeRequest <- IO.fromEither(
                    VehicleObservationsRequest
                      .from(realtimeScope, requestAt)
                      .leftMap(error => new RuntimeException(error.message))
                  )
                  realtimeBudget <- remainingBudget(started)
                  _ <- IO.raiseWhen(realtimeBudget <= Duration.Zero)(
                    new RuntimeException(
                      "aggregate live acceptance deadline expired before realtime acquisition"
                    )
                  )
                  realtime <- provider
                    .fetchRealtimeForValidation(
                      realtimeRequest,
                      KrakowFeedKind.VehiclePositions,
                      Some(realtimeBudget.min(1.minute)),
                      realtimeAttemptLimit,
                      Some(realtimeBodyLimit)
                    )
                    .timeoutTo(
                      realtimeBudget.min(1.minute),
                      IO.raiseError(
                        new RuntimeException(
                          "live realtime acquisition exceeded its aggregate remaining deadline"
                        )
                      )
                    )
                  _ <- IO.raiseWhen(
                    realtime.statistics.requestCount > realtimeAttemptLimit ||
                      realtime.statistics.bodyBytesRead > realtimeBodyLimit
                  )(
                    new AssertionError(
                      "live realtime acquisition exceeded its attempt or body budget"
                    )
                  )
                  importBudget <- remainingBudget(started)
                  _ <- IO.raiseWhen(importBudget <= Duration.Zero)(
                    new RuntimeException(
                      "aggregate live acceptance deadline expired before canonical import"
                    )
                  )
                  result <- GtfsScheduleImportService
                    .resource(imports)
                    .use { gtfsImports =>
                      KrakowScheduleImportService
                        .resource(provider, gtfsImports)
                        .use(
                          _.importSchedule(
                            attemptId,
                            request,
                            Some(importBudget)
                          )
                        )
                    }
                    .timeoutTo(
                      importBudget,
                      IO.raiseError(
                        new RuntimeException(
                          "canonical import exceeded the aggregate remaining deadline"
                        )
                      )
                    )
                  versionId <- IO
                    .fromEither(
                      result
                        .leftMap(error => new RuntimeException(error.toString))
                    )
                    .flatMap(
                      _.fold[IO[ScheduleVersionId]](
                        IO.raiseError(
                          new AssertionError(
                            "live source returned not-modified without a prior accepted representation"
                          )
                        )
                      )(IO.pure)
                    )
                  usage <- db.scheduleImports.usage(attemptId)
                  resultVersion <- db.scheduleImports.resultVersion(attemptId)
                  visible <- db.schedules.findVersion(versionId)
                  attempt <- db.transaction(connection =>
                    stagingAttempt(connection, attemptId)
                  )
                  completed <- Clock[IO].monotonic
                yield
                  assert(completed - started <= acceptanceWindow)
                  assertEquals(
                    realtime.statistics.requestCount <= realtimeAttemptLimit,
                    true
                  )
                  assert(staticAttemptLimit + realtimeAttemptLimit <= 50)
                  assert(staticDownloadLimit == 1)
                  assert(aggregateBodyLimit <= 512L * 1024L * 1024L)
                  assert(
                    realtime.value.exists {
                      case GtfsRealtimeSnapshot.VehiclePositions(value) =>
                        value.scope.purpose == AdmissionPurpose.ControlledValidation &&
                        (value.result match
                          case records: AdmittedFeedSnapshotResult.Records[
                                VehicleObservation
                              ] =>
                            records.completeness == SnapshotCompleteness.Complete &&
                            records.upserts.nonEmpty
                          case _ => false)
                      case _ => false
                    },
                    "live vehicle positions must parse into a non-empty typed GTFS realtime snapshot"
                  )
                  assert(usage._1 > 0L && usage._2 > 0L)
                  assertEquals(
                    attempt,
                    (
                      "controlled_validation",
                      "ready",
                      "complete",
                      usage._1,
                      usage._2
                    )
                  )
                  assertEquals(resultVersion, None)
                  assertEquals(visible, None)
              }
            yield ()
          }
        yield ()
      }
    }
  }
