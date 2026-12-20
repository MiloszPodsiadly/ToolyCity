package toolycity.provider.krakow

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.google.transit.realtime.GtfsRealtime
import fs2.Stream
import java.io.{ByteArrayInputStream, ByteArrayOutputStream}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Instant, LocalDate}
import java.util.UUID
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using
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
import toolycity.gtfs.{
  GtfsParserConcurrency,
  GtfsLimits,
  GtfsRealtimeSnapshot,
  GtfsSchedulePreparation
}
import toolycity.provider.{
  RealtimeFeedScope,
  ScheduleRequest,
  VehicleObservationsRequest
}
import toolycity.persistence.{RetentionPolicy, ScheduleImportFailure}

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

  private def realtimeFixture: Array[Byte] =
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip-a")
      .setRouteId("route-a")
      .setStartDate("20261217")
      .setStartTime("08:00:00")
    val vehicle = GtfsRealtime.VehiclePosition
      .newBuilder()
      .setTrip(trip)
      .setVehicle(
        GtfsRealtime.VehicleDescriptor.newBuilder().setId("vehicle-a")
      )
      .setPosition(
        GtfsRealtime.Position
          .newBuilder()
          .setLatitude(50.06f)
          .setLongitude(19.94f)
      )
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("vehicle-entity-a")
      .setVehicle(vehicle)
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
          .setTimestamp(retrievedAt.getEpochSecond)
          .setFeedVersion("fixture-2026")
      )
      .addAllEntity(Vector(entity).asJava)
      .build()
      .toByteArray

  private def requestHeader(
      request: Request[IO],
      name: String
  ): Option[String] =
    request.headers.headers.find(_.name == CIString(name)).map(_.value)

  private def runScenario(
      db: Database,
      importService: GtfsScheduleImportService,
      app: KrakowScheduleImportService,
      provider: KrakowTransitProvider,
      realtimeRequest: VehicleObservationsRequest,
      observedRequests: Ref[IO, Vector[Request[IO]]],
      requestsForDatasets: Vector[(KrakowDatasetCode, ScheduleRequest)],
      originalArchive: Array[Byte],
      repackedArchive: Array[Byte]
  ): IO[Unit] =
    val staticEndpoints = requestsForDatasets.map { case (code, request) =>
      code -> KrakowProviderCatalog
        .feed(request.datasetId, KrakowFeedKind.StaticSchedule)
        .get
        .endpoint
    }.toMap
    val realtimeEndpoint = KrakowProviderCatalog
      .feed(realtimeRequest.scope.datasetId, KrakowFeedKind.VehiclePositions)
      .get
      .endpoint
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
      notModifiedAttempt = UUID.randomUUID()
      notModified <- app.importSchedule(
        notModifiedAttempt,
        requestsForDatasets.head._2
      )
      isolatedAttempt = UUID.randomUUID()
      isolated <- KrakowScheduleImportService
        .resource(provider, importService)
        .use(_.importSchedule(isolatedAttempt, requestsForDatasets.head._2))
      contextCountsAfterIsolated <- provider.validatorStateCounts
      realtime <- provider.fetchRealtimeForValidation(
        realtimeRequest,
        KrakowFeedKind.VehiclePositions,
        None,
        2,
        None
      )
      requestsSeen <- observedRequests.get
      unmodifiedAttemptResult <- db.scheduleImports.resultVersion(
        notModifiedAttempt
      )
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
      assert(isolated.exists(_.nonEmpty))
      assertEquals(contextCountsAfterIsolated._1, 1)
      assert(contextCountsAfterIsolated._2 <= KrakowDatasetCode.values.size)
      assert(contextCountsAfterIsolated._3 <= KrakowDatasetCode.values.size)
      assertEquals(unmodifiedAttemptResult, None)
      assertEquals(
        requestsSeen.count(_.uri == staticEndpoints(KrakowDatasetCode.A)),
        7
      )
      assertEquals(
        requestsSeen.count(_.uri == staticEndpoints(KrakowDatasetCode.M)),
        1
      )
      assertEquals(
        requestsSeen.count(_.uri == staticEndpoints(KrakowDatasetCode.T)),
        1
      )
      assertEquals(requestsSeen.count(_.uri == realtimeEndpoint), 1)
      assertEquals(
        requestHeader(requestsSeen(5), "If-None-Match"),
        Some("A-v2")
      )
      assertEquals(
        requestHeader(requestsSeen(6), "If-None-Match"),
        Some("A-v2")
      )
      assertEquals(requestHeader(requestsSeen(7), "If-None-Match"), None)
      assertEquals(requestHeader(requestsSeen(8), "If-None-Match"), None)
      assert(
        realtime.value.exists {
          case GtfsRealtimeSnapshot.VehiclePositions(snapshot) =>
            snapshot.scope.purpose == AdmissionPurpose.ControlledValidation &&
            (snapshot.result match
              case records: AdmittedFeedSnapshotResult.Records[
                    VehicleObservation
                  ] =>
                records.upserts.exists(
                  _.value.tripReference.exists(_.status match
                    case TripReferenceStatus.Unresolved(_) => true
                    case _                                 => false)
                )
              case _ => false)
          case _ => false
        },
        "actual adapter should return typed controlled-validation vehicle data without resolving unverified identity"
      )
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
    val limits = GtfsLimits.defaults
    GtfsParserConcurrency
      .permit[IO](limits.maxConcurrentAcquisitions, limits.maxElapsed)
      .use { ownership =>
        GtfsSchedulePreparation
          .prepare[IO](request, bytes, retrievedAt, limits, ownership)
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
                limits.maxIdentityStateBytes
              )
            }
          }
      }

  test("a 304 recovery starts after the conditional response Resource closes") {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            metadata <- KrakowProviderBootstrap.registerIfMissing(db)
            requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
            requestCount <- Ref.of[IO, Int](0)
            conditionalStarted <- Deferred[IO, Unit]
            releaseConditional <- Deferred[IO, Unit]
            conditionalClosed <- Deferred[IO, Unit]
            revokedConditionalStarted <- Deferred[IO, Unit]
            releaseRevokedConditional <- Deferred[IO, Unit]
            revokedConditionalClosed <- Deferred[IO, Unit]
            feed = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
            scheduleRequest = right(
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
            archiveBytes = archive(KrakowDatasetCode.A)
            client = Client[IO] { request =>
              Resource
                .eval {
                  for
                    ordinal <- requestCount.getAndUpdate(_ + 1)
                    _ <-
                      if ordinal == 2 then
                        conditionalClosed.tryGet.flatMap {
                          case Some(_) => IO.unit
                          case None    =>
                            IO.raiseError(
                              new AssertionError(
                                "recovery GET began before the 304 Resource closed"
                              )
                            )
                        }
                      else IO.unit
                    _ <- requests.update(_ :+ request)
                  yield ordinal
                }
                .flatMap { ordinal =>
                  ordinal match
                    case 0 =>
                      Resource.eval(IO.pure(response(archiveBytes, "A-v1")))
                    case 1 =>
                      Resource.make(
                        conditionalStarted.complete(()).void *>
                          releaseConditional.get.as(
                            response(
                              Array.emptyByteArray,
                              "A-v1",
                              Status.NotModified
                            )
                          )
                      )(_ => conditionalClosed.complete(()).void)
                    case 2 =>
                      Resource.eval(IO.pure(response(archiveBytes, "A-v2")))
                    case 3 =>
                      Resource.make(
                        revokedConditionalStarted.complete(()).void *>
                          releaseRevokedConditional.get.as(
                            response(
                              Array.emptyByteArray,
                              "A-v2",
                              Status.NotModified
                            )
                          )
                      )(_ => revokedConditionalClosed.complete(()).void)
                    case _ =>
                      Resource.eval(
                        IO.raiseError[Response[IO]](
                          new AssertionError("unexpected extra HTTP request")
                        )
                      )
                }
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
            importer = ScheduleImportService(
              db.scheduleImports,
              db.storageAdmission
            )
            initialAttempt = UUID.randomUUID()
            recoveryAttempt = UUID.randomUUID()
            _ <- GtfsScheduleImportService.resource(importer).use { gtfs =>
              KrakowScheduleImportService.resource(provider, gtfs).use { app =>
                for
                  initial <- app.importSchedule(initialAttempt, scheduleRequest)
                  _ <- IO(assert(initial.exists(_.nonEmpty)))
                  recoveryFiber <- app
                    .importSchedule(recoveryAttempt, scheduleRequest)
                    .start
                  _ <- conditionalStarted.get.timeout(5.seconds)
                  _ <- IO.blocking {
                    val admin =
                      fixture.database.target.dataSource(fixture.admin)
                    Using.resource(admin.getConnection()) { connection =>
                      Using.resource(
                        connection.prepareStatement(
                          "UPDATE toolycity.schedule_import_attempt SET completed_at = ? WHERE attempt_id = ?"
                        )
                      ) { statement =>
                        statement.setObject(
                          1,
                          retrievedAt
                            .minusSeconds(30L * 24L * 60L * 60L)
                            .atOffset(java.time.ZoneOffset.UTC)
                        )
                        statement.setObject(2, initialAttempt)
                        assertEquals(statement.executeUpdate(), 1)
                      }
                    }
                  }
                  retention <- db.retention.cleanup(
                    RetentionPolicy(completedStagingAge = 1.day),
                    retrievedAt.plusSeconds(24L * 60L * 60L)
                  )
                  _ <- IO(assert(retention.completedStagingRowsDeleted > 0))
                  _ <- releaseConditional.complete(()).void
                  recovered <- recoveryFiber.joinWithNever
                  closed <- conditionalClosed.tryGet
                  revokedAttempt = UUID.randomUUID()
                  revokedFiber <- app
                    .importSchedule(revokedAttempt, scheduleRequest)
                    .start
                  _ <- revokedConditionalStarted.get.timeout(5.seconds)
                  _ <- IO.blocking {
                    val admin =
                      fixture.database.target.dataSource(fixture.admin)
                    Using.resource(admin.getConnection()) { connection =>
                      Using.resource(
                        connection.prepareStatement(
                          "UPDATE toolycity.catalog_provider SET operational_state = 'disabled' WHERE provider_id = ?"
                        )
                      ) { statement =>
                        statement.setString(1, scheduleRequest.providerId.value)
                        assertEquals(statement.executeUpdate(), 1)
                      }
                    }
                  }
                  _ <- releaseRevokedConditional.complete(()).void
                  revoked <- revokedFiber.joinWithNever.attempt
                  revokedClosed <- revokedConditionalClosed.tryGet
                  observed <- requests.get
                yield
                  assert(recovered.exists(_.nonEmpty))
                  assert(closed.nonEmpty)
                  assert(
                    revoked.left.toOption.exists {
                      case error: ScheduleImportFailure =>
                        error.code == "invalid_schedule"
                      case _ => false
                    }
                  )
                  assert(revokedClosed.nonEmpty)
                  assertEquals(observed.size, 4)
                  assertEquals(
                    requestHeader(observed(1), "If-None-Match"),
                    Some("A-v1")
                  )
                  assertEquals(
                    requestHeader(observed(2), "If-None-Match"),
                    None
                  )
                  assertEquals(
                    requestHeader(observed(3), "If-None-Match"),
                    Some("A-v2")
                  )
              }
            }
          yield ()
        }
      yield ()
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
            aVehicleFeed = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.VehiclePositions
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
                    case 4 =>
                      assertEquals(
                        requestHeader(request, "If-None-Match"),
                        Some("A-v2")
                      )
                      response(Array.emptyByteArray, "A-v2", Status.NotModified)
                    case 5 =>
                      assertEquals(
                        requestHeader(request, "If-None-Match"),
                        None
                      )
                      response(Array.emptyByteArray, "A-v2", Status.NotModified)
                    case _ =>
                      assertEquals(
                        requestHeader(request, "If-None-Match"),
                        None
                      )
                      response(aArchive, "A-v3")
                else if request.uri == mFeed.endpoint then
                  response(mArchive, "M-v1")
                else if request.uri == tFeed.endpoint then
                  response(tArchive, "T-v1")
                else if request.uri == aVehicleFeed.endpoint then
                  response(realtimeFixture, "RT-A-v1")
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
            realtimeScope <- IO.fromEither(
              RealtimeFeedScope
                .from(
                  metadata,
                  aVehicleFeed.id,
                  aVehicleFeed.datasetId,
                  aVehicleFeed.identityNamespace,
                  TransitCapability.VehiclePositions,
                  region = Some(KrakowProviderCatalog.regionId),
                  network = Some(KrakowProviderCatalog.networkId),
                  purpose = AdmissionPurpose.ControlledValidation
                )
                .left
                .map(error => new IllegalStateException(error.toString))
            )
            realtimeRequest <- IO.fromEither(
              VehicleObservationsRequest
                .from(realtimeScope, retrievedAt)
                .left
                .map(error => new IllegalStateException(error.toString))
            )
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
                      provider,
                      realtimeRequest,
                      requests,
                      requestsForDatasets,
                      aArchive,
                      aRepackedArchive
                    )
                  }
              }
            validatorCountsAfterClose <- provider.validatorStateCounts
            _ = assertEquals(validatorCountsAfterClose, (0, 0, 0))
          yield ()
        }
      yield ()
    }
  }
