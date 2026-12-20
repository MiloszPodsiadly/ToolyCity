package toolycity.provider.krakow

import cats.effect.IO
import cats.syntax.all.*
import java.time.LocalDate
import java.util.UUID
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.{
  Database,
  GtfsScheduleImportService,
  IntegrationServices,
  KrakowProviderBootstrap,
  KrakowScheduleImportService,
  ScheduleImportService
}
import toolycity.domain.*
import toolycity.provider.ScheduleRequest

/** Live source plus disposable PostgreSQL acceptance. This stays opt-in so
  * ordinary integration CI never calls the public ZTP service.
  */
final class KrakowLiveAcceptanceSuite extends CatsEffectSuite:
  test("opt-in ZTP A import is admitted as controlled staging only") {
    if sys.env.get("TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE") != Some("1") then
      IO.println(
        "[NOT RUN] set TOOLYCITY_KRAKOW_LIVE_ACCEPTANCE=1 to run the bounded live import against disposable PostgreSQL"
      )
    else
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
              result <- GtfsScheduleImportService
                .resource(imports)
                .use { gtfsImports =>
                  KrakowTransitProvider.resource().use { provider =>
                    KrakowScheduleImportService
                      .resource(provider, gtfsImports)
                      .use(_.importSchedule(attemptId, request))
                  }
                }
                .timeoutTo(
                  10.minutes,
                  IO.raiseError(
                    new RuntimeException(
                      "bounded live Krakow static import exceeded ten minutes"
                    )
                  )
                )
              versionId <- IO
                .fromEither(
                  result.leftMap(error => new RuntimeException(error.toString))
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
              active <- imports.activeVersion(
                request.datasetId,
                LocalDate.parse("2026-12-19")
              )
              visible <- db.schedules.findVersion(versionId)
            yield
              assert(usage._1 > 0L && usage._2 > 0L)
              assertEquals(resultVersion, Some(versionId))
              assertEquals(active, None)
              assertEquals(visible, None)
          }
        yield ()
      }
  }
