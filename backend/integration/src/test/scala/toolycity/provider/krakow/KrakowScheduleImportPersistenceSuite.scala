package toolycity.provider.krakow

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Instant, LocalDate}
import java.util.UUID
import java.util.zip.{ZipEntry, ZipInputStream, ZipOutputStream}
import munit.CatsEffectSuite
import org.http4s.{Header, Headers, Request, Response, Status}
import org.http4s.client.Client
import org.typelevel.ci.CIString
import toolycity.{
  Database,
  GtfsScheduleImportService,
  IntegrationServices,
  KrakowProviderBootstrap,
  KrakowScheduleImportService,
  ScheduleImportService
}
import toolycity.domain.*
import toolycity.gtfs.{GtfsLimits, GtfsSchedulePreparation}
import toolycity.provider.ScheduleRequest

final class KrakowScheduleImportPersistenceSuite extends CatsEffectSuite:
  private val retrievedAt = Instant.parse("2026-12-19T12:00:00Z")
  private val activationDate = LocalDate.parse("2026-12-17")

  private def right[E, A](value: Either[E, A]): A =
    value.fold(error => fail(String.valueOf(error)), identity)

  private def archive(
      code: KrakowDatasetCode,
      invalidCsv: Boolean = false
  ): Array[Byte] =
    val suffix = code.key
    val stopTimes =
      "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
        s"trip-$suffix,08:00:00,08:00:00,stop-$suffix,1\n" +
        (if invalidCsv then "\"unterminated,08:05:00,08:05:00,stop-a,2\n"
         else "")
    val tables = Vector(
      "agency.txt" ->
        s"agency_id,agency_name,agency_url,agency_timezone\nagency-$suffix,Agency $suffix,https://example.test,Europe/Warsaw\n",
      "stops.txt" ->
        s"stop_id,stop_name,stop_lat,stop_lon\nstop-$suffix,Stop $suffix,50.0600,19.9400\n",
      "routes.txt" ->
        s"route_id,route_type,agency_id,route_short_name\nroute-$suffix,3,agency-$suffix,1\n",
      "trips.txt" ->
        s"route_id,service_id,trip_id\nroute-$suffix,service-$suffix,trip-$suffix\n",
      "stop_times.txt" -> stopTimes,
      "calendar_dates.txt" ->
        s"service_id,date,exception_type\nservice-$suffix,20261217,1\n",
      "feed_info.txt" ->
        (
          "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\n" +
            "Example Transit,https://example.test,en,fixture-2026\n"
        )
    )
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    tables.foreach { case (name, value) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(value.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def repackArchive(bytes: Array[Byte]): Array[Byte] =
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

  private def response(
      bytes: Array[Byte],
      etag: String,
      status: Status = Status.Ok
  ): Response[IO] =
    Response[IO](
      status = status,
      headers = Headers(Header.Raw(CIString("ETag"), etag))
    ).withBodyStream(Stream.emits(bytes).covary[IO])

  private def requestHeader(
      request: Request[IO],
      name: String
  ): Option[String] =
    request.headers.headers.find(_.name == CIString(name)).map(_.value)

  private def runScenario(
      db: Database,
      importService: GtfsScheduleImportService,
      app: KrakowScheduleImportService,
      observedRequests: Ref[IO, Vector[Request[IO]]],
      requestsForDatasets: Vector[(KrakowDatasetCode, ScheduleRequest)],
      originalArchive: Array[Byte],
      repackedArchive: Array[Byte]
  ): IO[Unit] =
    for
      scheduleImports = ScheduleImportService(
        db.scheduleImports,
        db.storageAdmission
      )
      originalIdentity <- normalizedIdentity(
        scheduleImports,
        requestsForDatasets.head._2,
        originalArchive
      )
      repackedIdentity <- normalizedIdentity(
        scheduleImports,
        requestsForDatasets.head._2,
        repackedArchive
      )
      initial <- requestsForDatasets.traverse { case (code, request) =>
        app
          .importSchedule(UUID.randomUUID(), request)
          .flatMap(result =>
            IO.fromEither(
              result.leftMap(error => new AssertionError(error.toString))
            )
          )
          .map {
            case Some(version) => code -> version
            case None          =>
              fail("modified GTFS archive was reported as not modified")
          }
      }
      initialByCode = initial.toMap
      same <- app.importSchedule(
        UUID.randomUUID(),
        requestsForDatasets.head._2
      )
      repacked <- app.importSchedule(
        UUID.randomUUID(),
        requestsForDatasets.head._2
      )
      rejected <- app
        .importSchedule(
          UUID.randomUUID(),
          requestsForDatasets.head._2
        )
        .attempt
      notModified <- app.importSchedule(
        UUID.randomUUID(),
        requestsForDatasets.head._2
      )
      requestsSeen <- observedRequests.get
      aVersion <- db.schedules.findVersion(initialByCode(KrakowDatasetCode.A))
      active <- requestsForDatasets.traverse { case (_, request) =>
        importService.activeVersion(request.datasetId, activationDate)
      }
    yield
      assert(
        MessageDigest.isEqual(originalIdentity, repackedIdentity),
        "the repackaged fixture must retain the canonical GTFS identity"
      )
      assertEquals(initial.map(_._2).distinct.size, 3)
      assertEquals(initialByCode.keySet, KrakowDatasetCode.values.toSet)
      assertEquals(same, Right(Some(initialByCode(KrakowDatasetCode.A))))
      assert(
        repacked.exists(_ != initialByCode(KrakowDatasetCode.A)),
        "controlled validation keeps distinct source archive evidence instead of reusing a production schedule"
      )
      assert(rejected.isLeft, "invalid update must be rejected")
      assertEquals(notModified, Right(None))
      assert(
        aVersion.isEmpty,
        "controlled validation must not expose a stored schedule"
      )
      assertEquals(active, Vector(None, None, None))

  private def normalizedIdentity(
      imports: ScheduleImportService,
      request: ScheduleRequest,
      bytes: Array[Byte]
  ): IO[Array[Byte]] =
    GtfsSchedulePreparation
      .prepare[IO](request, bytes, retrievedAt, GtfsLimits.defaults)
      .flatMap { result =>
        IO.fromEither(
          result.leftMap(error => new AssertionError(error.message))
        )
      }
      .flatMap { prepared =>
        IO.fromEither(
          prepared.acquisition
            .leftMap(error => new AssertionError(error.toString))
        ).flatMap { acquisition =>
          imports.contentIdentityFor(
            request,
            prepared.version,
            acquisition.chunks,
            GtfsLimits.defaults.maxIdentityStateBytes
          )
        }
      }

  test(
    "A, M and T use one canonical import path; controlled staging preserves normalized aliases and rejected updates keep accepted validators"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            metadata <- KrakowProviderBootstrap.registerIfMissing(db)
            requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
            counts <- Ref.of[IO, Map[org.http4s.Uri, Int]](Map.empty)
            aFeed = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
            mFeed = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
                KrakowFeedKind.StaticSchedule
              )
              .get
            tFeed = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.T),
                KrakowFeedKind.StaticSchedule
              )
              .get
            aArchive = archive(KrakowDatasetCode.A)
            aRepackedArchive = repackArchive(aArchive)
            aInvalidArchive = archive(KrakowDatasetCode.A, invalidCsv = true)
            mArchive = archive(KrakowDatasetCode.M)
            tArchive = archive(KrakowDatasetCode.T)
            client = Client[IO] { request =>
              val reply = for
                _ <- requests.update(_ :+ request)
                ordinal <- counts.modify { current =>
                  val next = current.getOrElse(request.uri, 0)
                  (current.updated(request.uri, next + 1), next)
                }
              yield
                if request.uri == aFeed.endpoint then
                  ordinal match
                    case 0 => response(aArchive, "A-v1")
                    case 1 => response(aArchive, "A-v1")
                    case 2 => response(aRepackedArchive, "A-v2")
                    case 3 => response(aInvalidArchive, "A-rejected")
                    case _ =>
                      assertEquals(
                        requestHeader(request, "If-None-Match"),
                        Some("A-v2")
                      )
                      response(Array.emptyByteArray, "A-v2", Status.NotModified)
                else if request.uri == mFeed.endpoint then
                  response(mArchive, "M-v1")
                else if request.uri == tFeed.endpoint then
                  response(tArchive, "T-v1")
                else Response[IO](status = Status.NotFound)
              Resource.eval(reply)
            }
            transport <- KrakowHttpTransport.injected(
              client,
              GtfsLimits.defaults,
              KrakowTransportSettings(),
              IO.pure(retrievedAt),
              _ => IO.unit,
              base => IO.pure(base)
            )
            provider <- KrakowTransitProvider.injected(transport)
            requestsForDatasets = Vector(
              (KrakowDatasetCode.A, aFeed),
              (KrakowDatasetCode.M, mFeed),
              (KrakowDatasetCode.T, tFeed)
            ).map { case (code, feed) =>
              code -> right(
                ScheduleRequest.from(
                  metadata,
                  feed.id,
                  feed.datasetId,
                  feed.identityNamespace,
                  AdmissionPurpose.ControlledValidation,
                  region = Some(KrakowProviderCatalog.regionId),
                  network = Some(KrakowProviderCatalog.networkId)
                )
              )
            }
            _ <- GtfsScheduleImportService
              .resource(
                ScheduleImportService(db.scheduleImports, db.storageAdmission)
              )
              .use { importService =>
                KrakowScheduleImportService
                  .resource(provider, importService)
                  .use { app =>
                    runScenario(
                      db,
                      importService,
                      app,
                      requests,
                      requestsForDatasets,
                      aArchive,
                      aRepackedArchive
                    )
                  }
              }
          yield ()
        }
      yield ()
    }
  }
