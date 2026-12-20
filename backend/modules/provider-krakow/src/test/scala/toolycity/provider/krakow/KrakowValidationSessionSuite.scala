package toolycity.provider.krakow

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import com.google.transit.realtime.GtfsRealtime
import com.google.protobuf.CodedOutputStream
import fs2.Stream
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.zip.{ZipEntry, ZipOutputStream}
import munit.CatsEffectSuite
import org.http4s.{Header, Headers, Request, Response, Status}
import org.http4s.client.Client
import org.typelevel.ci.CIString
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import toolycity.domain.SnapshotCompleteness
import toolycity.gtfs.GtfsLimits

final class KrakowValidationSessionSuite extends CatsEffectSuite:
  private val now = Instant.parse("2026-12-19T12:00:00Z")
  private val settings = KrakowTransportSettings()

  private final case class Fixture(
      session: KrakowValidationSession,
      requests: Ref[IO, Vector[Request[IO]]],
      sleeps: Ref[IO, Vector[FiniteDuration]],
      maxActive: Ref[IO, Int]
  )

  private def emptyRealtime: Array[Byte] =
    realtime(Vector.empty, now.minusSeconds(10))

  private def realtime(
      entities: Vector[GtfsRealtime.FeedEntity],
      publishedAt: Instant,
      feedVersion: Option[String] = None
  ): Array[Byte] =
    val header = GtfsRealtime.FeedHeader
      .newBuilder()
      .setGtfsRealtimeVersion("2.0")
      .setIncrementality(
        GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
      )
      .setTimestamp(publishedAt.getEpochSecond)
    feedVersion.foreach(header.setFeedVersion)
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(header)
      .addAllEntity(entities.asJava)
      .build()
      .toByteArray

  private def vehicleRealtime(
      observedAt: Option[Instant],
      publishedAt: Instant,
      tripId: Option[String] = None,
      occupancyCode: Option[Int] = None,
      serviceDate: String = "20261219",
      feedVersion: Option[String] = None,
      routeId: Option[String] = None,
      stopId: Option[String] = None,
      directionId: Option[Int] = None
  ): Array[Byte] =
    val vehicleBuilder = GtfsRealtime.VehiclePosition
      .newBuilder()
      .setVehicle(GtfsRealtime.VehicleDescriptor.newBuilder().setId("veh-001"))
      .setPosition(
        GtfsRealtime.Position
          .newBuilder()
          .setLatitude(50.0614f)
          .setLongitude(19.9366f)
      )
    observedAt.foreach(at => vehicleBuilder.setTimestamp(at.getEpochSecond))
    tripId.foreach { id =>
      val trip = GtfsRealtime.TripDescriptor
        .newBuilder()
        .setTripId(id)
        .setStartDate(serviceDate)
      routeId.foreach(trip.setRouteId)
      directionId.foreach(trip.setDirectionId)
      vehicleBuilder.setTrip(trip)
    }
    stopId.foreach(vehicleBuilder.setStopId)
    occupancyCode match
      case Some(code) =>
        val positionBytes = vehicleBuilder.getPosition.toByteArray
        val vehicleBytes = wireMessage { output =>
          if vehicleBuilder.hasTrip then
            output.writeByteArray(1, vehicleBuilder.getTrip.toByteArray)
          output.writeByteArray(2, positionBytes)
          observedAt.foreach(at => output.writeInt64(5, at.getEpochSecond))
          output.writeByteArray(8, vehicleBuilder.getVehicle.toByteArray)
          output.writeEnum(9, code)
        }
        val entityBytes = wireMessage { output =>
          output.writeString(1, "entity-vehicle")
          output.writeByteArray(4, vehicleBytes)
        }
        val headerBytes = wireMessage { output =>
          output.writeString(1, "2.0")
          output.writeEnum(
            2,
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET.getNumber
          )
          output.writeInt64(3, publishedAt.getEpochSecond)
        }
        return wireMessage { output =>
          output.writeByteArray(1, headerBytes)
          output.writeByteArray(2, entityBytes)
        }
      case None => ()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-vehicle")
      .setVehicle(vehicleBuilder)
      .build()
    realtime(Vector(entity), publishedAt, feedVersion)

  private def tripUpdateRealtime(
      publishedAt: Instant,
      feedVersion: String
  ): Array[Byte] =
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip-m")
      .setRouteId("route-shared")
      .setStartDate("20261217")
    val stop = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopId("stop-shared")
      .setScheduleRelationship(
        GtfsRealtime.TripUpdate.StopTimeUpdate.ScheduleRelationship.NO_DATA
      )
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(trip)
      .addStopTimeUpdate(stop)
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-trip-update")
      .setTripUpdate(update)
      .build()
    realtime(Vector(entity), publishedAt, Some(feedVersion))

  private def alertRealtime(
      publishedAt: Instant,
      feedVersion: String
  ): Array[Byte] =
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip-m")
      .setRouteId("route-shared")
      .setStartDate("20261217")
    val selector = GtfsRealtime.EntitySelector
      .newBuilder()
      .setRouteId("route-shared")
      .setStopId("stop-shared")
      .setTrip(trip)
    val translatedHeader = GtfsRealtime.TranslatedString
      .newBuilder()
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Fixture alert")
      )
    val translatedDescription = GtfsRealtime.TranslatedString
      .newBuilder()
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Fixture description")
      )
    val alert = GtfsRealtime.Alert
      .newBuilder()
      .addInformedEntity(selector)
      .setHeaderText(translatedHeader)
      .setDescriptionText(translatedDescription)
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-alert")
      .setAlert(alert)
      .build()
    realtime(Vector(entity), publishedAt, Some(feedVersion))

  private def wireMessage(write: CodedOutputStream => Unit): Array[Byte] =
    val bytes = new ByteArrayOutputStream()
    val output = CodedOutputStream.newInstance(bytes)
    write(output)
    output.flush()
    bytes.toByteArray

  private def staticArchive(
      code: KrakowDatasetCode = KrakowDatasetCode.A,
      sharedRouteAndStopIds: Boolean = false
  ): Array[Byte] =
    val suffix = code.key
    val routeId =
      if sharedRouteAndStopIds then "route-shared" else s"route-$suffix"
    val stopId =
      if sharedRouteAndStopIds then "stop-shared" else s"stop-$suffix"
    val tables = Vector(
      "agency.txt" ->
        s"agency_id,agency_name,agency_url,agency_timezone\nagency-$suffix,Agency $suffix,https://example.test,Europe/Warsaw\n",
      "stops.txt" ->
        s"stop_id,stop_name,stop_lat,stop_lon\n$stopId,Stop $suffix,50.0600,19.9400\n",
      "routes.txt" ->
        s"route_id,route_type,agency_id,route_short_name\n$routeId,3,agency-$suffix,1\n",
      "trips.txt" -> s"route_id,service_id,trip_id\n$routeId,service-$suffix,trip-$suffix\n",
      "stop_times.txt" ->
        s"trip_id,arrival_time,departure_time,stop_id,stop_sequence\ntrip-$suffix,08:00:00,08:00:00,$stopId,1\n",
      "calendar_dates.txt" ->
        s"service_id,date,exception_type\nservice-$suffix,20261217,1\n",
      "feed_info.txt" ->
        "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\nExample Transit,https://example.test,en,fixture-2026\n"
    )
    val bytes = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(bytes)
    tables.foreach { case (name, value) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(value.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    bytes.toByteArray

  private def response(
      bytes: Array[Byte],
      status: Status = Status.Ok
  ): Response[IO] =
    Response[IO](status = status).withBodyStream(Stream.emits(bytes).covary[IO])

  private def fixture(
      config: KrakowValidationSessionConfig,
      handler: Request[IO] => IO[Response[IO]],
      compatibilityIdentifierLimit: Long = 100000L
  ): IO[Fixture] =
    for
      requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      sleeps <- Ref.of[IO, Vector[FiniteDuration]](Vector.empty)
      monotonic <- Ref.of[IO, FiniteDuration](Duration.Zero)
      cooldownClock = new java.util.concurrent.atomic.AtomicLong(0L)
      cooldown = KrakowOriginCooldown.controlled(() => cooldownClock.get())
      wallClock <- Ref.of[IO, Instant](now)
      active <- Ref.of[IO, Int](0)
      maxActive <- Ref.of[IO, Int](0)
      client = Client[IO] { request =>
        Resource.make(
          for
            _ <- requests.update(_ :+ request)
            count <- active.updateAndGet(_ + 1)
            _ <- maxActive.update(_.max(count))
            result <- handler(request)
          yield result
        )(_ => active.update(_ - 1))
      }
      sleep = (delay: FiniteDuration) =>
        sleeps.update(_ :+ delay) *>
          monotonic.update(_ + delay) *>
          wallClock.update(_.plusNanos(delay.toNanos)) *>
          IO.delay(cooldownClock.addAndGet(delay.toNanos)).void
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        settings,
        wallClock.get,
        sleep,
        IO.pure,
        cooldown
      )
      provider <- KrakowTransitProvider.injected(transport)
      session <- KrakowValidationSession.injected(
        config,
        provider,
        monotonic.get,
        wallClock.get,
        sleep,
        compatibilityIdentifierLimit = compatibilityIdentifierLimit
      )
    yield Fixture(session, requests, sleeps, maxActive)

  private def config(
      samples: Int = 1,
      attempts: Int = 50,
      bytes: Long = 2L * 1024L * 1024L,
      duration: FiniteDuration = 3.minutes,
      realtime: FiniteDuration = 2.minutes,
      datasets: Set[KrakowDatasetCode] = Set(KrakowDatasetCode.A)
  ): KrakowValidationSessionConfig =
    KrakowValidationSessionConfig(
      datasets,
      samples,
      duration,
      realtime,
      attempts,
      bytes,
      maxStaticDownloads = datasets.size.max(1)
    )

  test(
    "CLI config rejects missing, unknown, duplicate, zero, and unbounded limits"
  ) {
    assert(KrakowValidationSessionConfig.parse(Nil).isLeft)
    assert(
      KrakowValidationSessionConfig.parse(List("--datasets", "A,X")).isLeft
    )
    assert(
      KrakowValidationSessionConfig
        .parse(List("--datasets", "A", "--samples", "0"))
        .isLeft
    )
    assert(
      KrakowValidationSessionConfig
        .parse(List("--datasets", "A", "--max-seconds", "1801"))
        .isLeft
    )
    assert(
      KrakowValidationSessionConfig
        .parse(List("--datasets", "A", "--max-attempts", "51"))
        .isLeft
    )
    assert(
      KrakowValidationSessionConfig
        .parse(List("--datasets", "A", "--datasets", "M"))
        .isLeft
    )
    assert(
      KrakowValidationSessionConfig
        .parse(List("--datasets", "A", "--unknown", "1"))
        .isLeft
    )
  }

  test(
    "bounded rounds are sequential, fixed-delay, and preserve valid empty feeds"
  ) {
    val selected =
      config(samples = 2, duration = 3.minutes, realtime = 2.minutes)
    for
      f <- fixture(
        selected,
        request =>
          if request.uri == KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
              .endpoint
          then IO.pure(response(Array[Byte](1, 2, 3), Status.NotFound))
          else IO.pure(response(emptyRealtime))
      )
      report <- f.session.run
      requests <- f.requests.get
      sleeps <- f.sleeps.get
      maxActive <- f.maxActive.get
    yield
      assertEquals(requests.size, 7)
      assertEquals(report.attempts, 7)
      assertEquals(report.maxConcurrency, 1)
      assertEquals(maxActive, 1)
      assertEquals(sleeps.filter(_ == 60.seconds).size, 1)
      assertEquals(
        report.feeds.filter(_.feedKind != "schedule").map(_.outcome),
        Vector.fill(6)("valid_empty")
      )
      assertEquals(report.outcome, KrakowValidationOutcome.Partial)
      val vehicleState = report.operationalStates
        .find(
          _.feedKind == KrakowFeedKind.VehiclePositions.key
        )
        .get
      assertEquals(vehicleState.freshness, KrakowFeedFreshness.ValidEmpty)
      assertEquals(
        vehicleState.timestampQuality,
        KrakowTimestampQuality.Missing
      )
      assertEquals(
        vehicleState.lastGoodFreshness,
        Some(KrakowFeedFreshness.ValidEmpty)
      )
      assert(
        vehicleState.lastAcceptedParseAt.exists(
          _.isAfter(vehicleState.lastNewAcceptedSnapshotAt.get)
        )
      )
      assert(report.bytes <= selected.maxWireBytes)
  }

  test(
    "one feed failure is isolated while the shared request cap stops later feeds"
  ) {
    for
      f <- fixture(
        config(attempts = 2),
        request =>
          if request.uri == KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
              .endpoint
          then IO.pure(response(Array.emptyByteArray, Status.NotFound))
          else IO.pure(response(emptyRealtime))
      )
      report <- f.session.run
      requests <- f.requests.get
    yield
      assertEquals(report.attempts, 2)
      assertEquals(requests.size, 2)
      assertEquals(report.stopReason, "http_attempt_cap")
      assertEquals(
        report.feeds.map(_.outcome),
        Vector(
          "unavailable",
          "valid_empty",
          "http_attempt_cap",
          "http_attempt_cap"
        )
      )
      assertEquals(report.outcome, KrakowValidationOutcome.Partial)
  }

  test("fully accepted coverage includes valid empty realtime feeds") {
    val selected = config()
    for
      f <- fixture(
        selected,
        request =>
          if request.uri == KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
              .endpoint
          then IO.pure(response(staticArchive()))
          else IO.pure(response(emptyRealtime))
      )
      report <- f.session.run
    yield
      assertEquals(report.outcome, KrakowValidationOutcome.Accepted)
      assertEquals(report.feeds.size, 4)
      assertEquals(
        report.feeds
          .filter(_.feedKind != KrakowFeedKind.StaticSchedule.key)
          .map(_.outcome),
        Vector.fill(3)("valid_empty")
      )
  }

  test(
    "a repeated run opens a fresh validator context without stale conditionals"
  ) {
    val staticFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.StaticSchedule
      )
      .get
    for
      f <- fixture(
        config(),
        request =>
          if request.uri == staticFeed.endpoint then
            if request.headers.headers.exists(header =>
                header.name == CIString("If-None-Match")
              )
            then IO.pure(Response[IO](status = Status.NotModified))
            else
              IO.pure(
                response(staticArchive()).putHeaders(
                  Header.Raw(CIString("ETag"), "\"fixture-v1\"")
                )
              )
          else IO.pure(response(emptyRealtime))
      )
      first <- f.session.run
      second <- f.session.run
      requests <- f.requests.get
    yield
      assertEquals(first.outcome, KrakowValidationOutcome.Accepted)
      assertEquals(second.outcome, KrakowValidationOutcome.Accepted)
      assertEquals(requests.size, 8)
      assert(
        requests.forall(request =>
          request.headers.headers.forall(_.name != CIString("If-None-Match"))
        ),
        "each run must fetch a current Static representation before assessing realtime"
      )
  }

  test("all failed requested checks produce failed validation outcome") {
    for
      f <- fixture(
        config(attempts = 1),
        _ => IO.pure(response(Array.emptyByteArray, Status.ServiceUnavailable))
      )
      report <- f.session.run
    yield
      assertEquals(report.outcome, KrakowValidationOutcome.Failed)
      assert(report.feeds.size > 1)
      assert(report.feeds.drop(1).forall(_.attempts == 0))
      assert(report.feeds.drop(1).forall(_.httpStatus.isEmpty))
  }

  test(
    "wire byte cap includes the failed response and prevents another request"
  ) {
    val byteLimit = 40L * 1024L
    val staticBody = Array.fill[Byte](24 * 1024)(1)
    for
      f <- fixture(
        config(bytes = byteLimit),
        _ => IO.pure(response(staticBody))
      )
      report <- f.session.run
      requests <- f.requests.get
    yield
      assertEquals(requests.size, 1)
      assertEquals(report.bytes, staticBody.length.toLong)
      assertEquals(report.stopReason, "wire_byte_cap")
      assert(report.bytes <= byteLimit)
  }

  test("a cancelled owner releases its selected feeds for a later session") {
    for
      firstStarted <- Deferred[IO, Unit]
      secondStarted <- Deferred[IO, Unit]
      count <- Ref.of[IO, Int](0)
      monotonic <- Ref.of[IO, FiniteDuration](Duration.Zero)
      requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      client = Client[IO] { request =>
        Resource.eval(
          requests.update(_ :+ request) *>
            count.getAndUpdate(_ + 1).flatMap {
              case 0 => firstStarted.complete(()).void *> IO.never[Response[IO]]
              case _ =>
                secondStarted.complete(()).void *> IO.never[Response[IO]]
            }
        )
      }
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        settings,
        IO.pure(now),
        _ => IO.unit,
        IO.pure
      )
      provider <- KrakowTransitProvider.injected(transport)
      first <- KrakowValidationSession.injected(
        config(),
        provider,
        monotonic.get,
        IO.pure(now),
        _ => IO.unit
      )
      second <- KrakowValidationSession.injected(
        config(),
        provider,
        monotonic.get,
        IO.pure(now),
        _ => IO.unit
      )
      firstFiber <- first.run.start
      _ <- firstStarted.get
      overlapping <- second.run.attempt
      _ <- firstFiber.cancel
      nextFiber <- second.run.start
      _ <- secondStarted.get
      _ <- nextFiber.cancel
    yield assert(
      overlapping.swap.toOption.exists(_.isInstanceOf[IllegalStateException])
    )
  }

  test("Retry-After cools down the shared origin before another feed begins") {
    val retryAfter = Header.Raw(CIString("Retry-After"), "2")
    val rateLimited = Response[IO](
      status = Status.TooManyRequests,
      headers = Headers(retryAfter)
    )
    for
      f <- fixture(
        config(),
        request =>
          if request.uri == KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.StaticSchedule
              )
              .get
              .endpoint
          then IO.pure(response(Array.emptyByteArray, Status.NotFound))
          else if request.uri == KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
                KrakowFeedKind.VehiclePositions
              )
              .get
              .endpoint
          then IO.pure(rateLimited)
          else IO.pure(response(emptyRealtime))
      )
      report <- f.session.run
      sleeps <- f.sleeps.get
    yield
      assertEquals(
        report.feeds.find(_.feedKind == "vehicle-positions").map(_.outcome),
        Some("rate_limited")
      )
      assert(sleeps.exists(delay => delay >= 1.5.seconds && delay <= 2.seconds))
      assert(report.feeds.exists(_.outcome == "valid_empty"))
  }

  test("static date coverage comes from service calendars, not ZIP retrieval") {
    val staticFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.StaticSchedule
      )
      .get
    for
      f <- fixture(
        config(),
        request =>
          if request.uri == staticFeed.endpoint then
            IO.pure(response(staticArchive()))
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      state = report.operationalStates.find(_.feedId == staticFeed.id).get
    yield
      assertEquals(
        report.feeds.find(_.feedKind == staticFeed.feedKind.key).map(_.outcome),
        Some("normalized")
      )
      assertEquals(
        state.staticServiceStart,
        Some(java.time.LocalDate.parse("2026-12-17"))
      )
      assertEquals(
        state.staticServiceEnd,
        Some(java.time.LocalDate.parse("2026-12-17"))
      )
      assertEquals(state.staticTimeZone, Some("Europe/Warsaw"))
      assertEquals(
        state.staticDateCoverage,
        KrakowStaticDateCoverage.OutsideServiceDateRange
      )
      assertEquals(state.freshness, KrakowFeedFreshness.Unknown)
  }

  test(
    "compatibility compares normalized identifiers only within each accepted dataset"
  ) {
    val aStatic = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.StaticSchedule
      )
      .get
    val mStatic = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.StaticSchedule
      )
      .get
    val aVehicle = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    val mVehicle = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.VehiclePositions
      )
      .get
    val mTripUpdates = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.TripUpdates
      )
      .get
    val mAlerts = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.ServiceAlerts
      )
      .get
    for
      f <- fixture(
        config(datasets = Set(KrakowDatasetCode.A, KrakowDatasetCode.M)),
        request =>
          if request.uri == aStatic.endpoint then
            IO.pure(response(staticArchive(KrakowDatasetCode.A, true)))
          else if request.uri == mStatic.endpoint then
            IO.pure(response(staticArchive(KrakowDatasetCode.M, true)))
          else if request.uri == aVehicle.endpoint then
            IO.pure(
              response(
                vehicleRealtime(
                  Some(now.minusSeconds(1)),
                  now.minusSeconds(1),
                  Some("trip-m"),
                  serviceDate = "20261219",
                  feedVersion = Some("other-version"),
                  routeId = Some("route-shared"),
                  stopId = Some("stop-shared")
                )
              )
            )
          else if request.uri == mVehicle.endpoint then
            IO.pure(
              response(
                vehicleRealtime(
                  Some(now.minusSeconds(1)),
                  now.minusSeconds(1),
                  Some("trip-m"),
                  serviceDate = "20261217",
                  feedVersion = Some("fixture-2026"),
                  routeId = Some("route-shared"),
                  stopId = Some("stop-shared")
                )
              )
            )
          else if request.uri == mTripUpdates.endpoint then
            IO.pure(
              response(tripUpdateRealtime(now.minusSeconds(1), "fixture-2026"))
            )
          else if request.uri == mAlerts.endpoint then
            IO.pure(
              response(alertRealtime(now.minusSeconds(1), "fixture-2026"))
            )
          else IO.pure(response(emptyRealtime))
      )
      report <- f.session.run
      a = report.feeds
        .find(result =>
          result.dataset == "A" &&
            result.feedKind == KrakowFeedKind.VehiclePositions.key
        )
        .flatMap(_.compatibility)
        .get
      m = report.feeds
        .find(result =>
          result.dataset == "M" &&
            result.feedKind == KrakowFeedKind.VehiclePositions.key
        )
        .flatMap(_.compatibility)
        .get
      tripUpdateCompatibility = report.feeds
        .find(result =>
          result.dataset == "M" &&
            result.feedKind == KrakowFeedKind.TripUpdates.key
        )
        .flatMap(_.compatibility)
        .get
      alertCompatibility = report.feeds
        .find(result =>
          result.dataset == "M" &&
            result.feedKind == KrakowFeedKind.ServiceAlerts.key
        )
        .flatMap(_.compatibility)
        .get
    yield
      assertEquals(a.status, "partial")
      assertEquals(a.tripIds.mismatched, 1L)
      assertEquals(a.tripIds.matched, 0L)
      assertEquals(a.routeIds.matched, 1L)
      assertEquals(a.stopIds.matched, 1L)
      assertEquals(a.serviceDateRange.mismatched, 1L)
      assertEquals(a.serviceCalendar.mismatched, 1L)
      assertEquals(a.scheduleVersion.mismatched, 1L)
      assertEquals(a.tripRelationships.mismatched, 1L)
      assertEquals(m.status, "partial")
      assertEquals(m.tripIds.matched, 1L)
      assertEquals(m.tripRelationships.matched, 1L)
      assertEquals(m.routeIds.matched, 1L)
      assertEquals(m.stopIds.matched, 1L)
      assertEquals(m.serviceDateRange.matched, 1L)
      assertEquals(m.serviceCalendar.matched, 1L)
      assertEquals(m.scheduleVersion.matched, 1L)
      assertEquals(tripUpdateCompatibility.status, "partial")
      assertEquals(tripUpdateCompatibility.tripIds.matched, 1L)
      assertEquals(tripUpdateCompatibility.routeIds.matched, 1L)
      assertEquals(tripUpdateCompatibility.stopIds.matched, 1L)
      assertEquals(tripUpdateCompatibility.serviceCalendar.matched, 1L)
      assertEquals(alertCompatibility.status, "partial")
      assertEquals(alertCompatibility.tripIds.matched, 1L)
      assertEquals(alertCompatibility.routeIds.matched, 2L)
      assertEquals(alertCompatibility.stopIds.matched, 1L)
      assertEquals(alertCompatibility.serviceCalendar.matched, 1L)
  }

  test("compatibility evidence limits are shared across selected datasets") {
    val aStatic = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.StaticSchedule
      )
      .get
    val vehicleEndpoints = Set(
      KrakowProviderCatalog
        .feed(
          KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
          KrakowFeedKind.VehiclePositions
        )
        .get
        .endpoint,
      KrakowProviderCatalog
        .feed(
          KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
          KrakowFeedKind.VehiclePositions
        )
        .get
        .endpoint
    )
    val mStatic = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.StaticSchedule
      )
      .get
    for
      f <- fixture(
        config(datasets = Set(KrakowDatasetCode.A, KrakowDatasetCode.M)),
        request =>
          if request.uri == aStatic.endpoint then
            IO.pure(response(staticArchive(KrakowDatasetCode.A, true)))
          else if request.uri == mStatic.endpoint then
            IO.pure(response(staticArchive(KrakowDatasetCode.M, true)))
          else if vehicleEndpoints.contains(request.uri) then
            IO.pure(
              response(
                vehicleRealtime(
                  Some(now.minusSeconds(1)),
                  now.minusSeconds(1),
                  Some("trip-m"),
                  serviceDate = "20261217",
                  feedVersion = Some("fixture-2026"),
                  routeId = Some("route-shared"),
                  stopId = Some("stop-shared")
                )
              )
            )
          else IO.pure(response(emptyRealtime)),
        compatibilityIdentifierLimit = 1L
      )
      report <- f.session.run
      evidence = report.feeds
        .filter(_.feedKind == KrakowFeedKind.VehiclePositions.key)
        .flatMap(_.compatibility)
    yield
      assertEquals(evidence.map(_.status), Vector("partial", "partial"))
      assert(evidence.forall(_.tripIds.mismatched == 0L))
      assert(evidence.exists(_.tripIds.insufficient > 0L))
      assert(report.attempts <= 8)
  }

  test("a realtime snapshot without accepted static evidence is unavailable") {
    val staticFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.StaticSchedule
      )
      .get
    val vehicleFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    for
      f <- fixture(
        config(),
        request =>
          if request.uri == staticFeed.endpoint then
            IO.pure(response(Array.emptyByteArray, Status.NotFound))
          else if request.uri == vehicleFeed.endpoint then
            IO.pure(
              response(
                vehicleRealtime(
                  Some(now.minusSeconds(1)),
                  now.minusSeconds(1),
                  Some("trip-a"),
                  serviceDate = "20261217",
                  feedVersion = Some("fixture-2026")
                )
              )
            )
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      compatibility = report.feeds
        .find(_.feedKind == KrakowFeedKind.VehiclePositions.key)
        .flatMap(_.compatibility)
        .get
    yield
      assertEquals(compatibility.status, "unavailable")
      assertEquals(
        compatibility.reason,
        Some("static_evidence_not_accepted_in_session")
      )
      assertEquals(compatibility.tripIds.total, 0L)
      assertNotEquals(report.outcome, KrakowValidationOutcome.Accepted)
  }

  test(
    "entity freshness uses the 90-second boundary and rejects future times"
  ) {
    val vehicleFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    def runWith(observedAt: Instant): IO[KrakowFeedOperationalState] =
      fixture(
        config(),
        request =>
          if request.uri == vehicleFeed.endpoint then
            IO.pure(
              response(vehicleRealtime(Some(observedAt), now.minusSeconds(1)))
            )
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      ).flatMap(_.session.run)
        .map(
          _.operationalStates
            .find(_.feedKind == KrakowFeedKind.VehiclePositions.key)
            .get
        )
    for
      boundary <- runWith(now.minusSeconds(90))
      stale <- runWith(now.minusSeconds(91))
      future <- runWith(now.plusSeconds(1))
    yield
      assertEquals(
        boundary.freshness,
        KrakowFeedFreshness.Fresh,
        boundary.toString
      )
      assertEquals(boundary.freshnessAge.map(_.toSeconds), Some(90L))
      assertEquals(boundary.sourceTimestampAge.map(_.toSeconds), Some(1L))
      assertEquals(boundary.freshnessPolicy, Some(90.seconds))
      assertEquals(stale.freshness, KrakowFeedFreshness.Stale)
      assertEquals(stale.freshnessAge.map(_.toSeconds), Some(91L))
      assertEquals(future.freshness, KrakowFeedFreshness.Unknown)
      assertEquals(future.timestampQuality, KrakowTimestampQuality.Future)
  }

  test("a refreshed feed header does not refresh stale entity timestamps") {
    val vehicleFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    for
      vehicleSamples <- Ref.of[IO, Int](0)
      f <- fixture(
        config(samples = 2),
        request =>
          if request.uri == vehicleFeed.endpoint then
            vehicleSamples.getAndUpdate(_ + 1).map { previous =>
              val headerAt =
                if previous == 0 then now else now.plusSeconds(60)
              response(
                vehicleRealtime(Some(now.minusSeconds(1000)), headerAt)
              )
            }
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      state = report.operationalStates
        .find(_.feedKind == vehicleFeed.feedKind.key)
        .get
    yield
      assertEquals(state.sourceFeedTimestamp, Some(now.plusSeconds(60)))
      assertEquals(state.oldestEntityObservedAt, Some(now.minusSeconds(1000)))
      assertEquals(state.freshness, KrakowFeedFreshness.Stale)
      assertEquals(state.freshnessAge.map(_.toSeconds), Some(1060L))
      assertEquals(state.sourceTimestampAge.map(_.toSeconds), Some(0L))
      assertEquals(state.lastNewAcceptedSnapshotAt, Some(now.plusSeconds(60)))
      assertEquals(state.lastAcceptedParseAt, Some(now.plusSeconds(60)))
  }

  test(
    "partial snapshots retain unresolved diagnostics and do not claim freshness"
  ) {
    val vehicleFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    for
      f <- fixture(
        config(),
        request =>
          if request.uri == vehicleFeed.endpoint then
            IO.pure(
              response(
                vehicleRealtime(
                  Some(now.minusSeconds(5)),
                  now.minusSeconds(1),
                  tripId = Some("trip-source-1"),
                  occupancyCode = Some(99)
                )
              )
            )
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      state = report.operationalStates
        .find(_.feedKind == vehicleFeed.feedKind.key)
        .get
    yield
      assertEquals(state.freshness, KrakowFeedFreshness.Partial)
      assertEquals(state.completeness, Some(SnapshotCompleteness.Partial))
      assertEquals(state.entityCount, 1L)
      assertEquals(state.unresolvedReferenceCount, 1L)
      assert(state.unknownOptionalFieldCount >= 1L)
      assertEquals(state.freshnessAge.map(_.toSeconds), Some(5L))
  }

  test(
    "recovery keeps the last good evidence separate from an earlier outage"
  ) {
    val vehicleFeed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    for
      vehicleAttempts <- Ref.of[IO, Int](0)
      f <- fixture(
        config(samples = 2),
        request =>
          if request.uri == vehicleFeed.endpoint then
            vehicleAttempts.getAndUpdate(_ + 1).map { previous =>
              if previous < 2 then
                response(Array.emptyByteArray, Status.ServiceUnavailable)
              else response(vehicleRealtime(Some(now.minusSeconds(5)), now))
            }
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      samples = report.feeds.filter(_.feedKind == vehicleFeed.feedKind.key)
      state = report.operationalStates
        .find(_.feedKind == vehicleFeed.feedKind.key)
        .get
    yield
      assertEquals(samples.map(_.outcome), Vector("unavailable", "normalized"))
      assertEquals(samples.head.attempts, 2)
      assertEquals(state.freshness, KrakowFeedFreshness.Fresh)
      assertEquals(state.lastGoodFreshness, Some(KrakowFeedFreshness.Fresh))
      assertEquals(state.lastOutcome, "normalized")
      assert(state.lastSuccessfulTransportAt.nonEmpty)
      assert(state.lastAcceptedParseAt.nonEmpty)
  }

  test(
    "matching non-empty payload hashes are only possible cross-dataset evidence"
  ) {
    val selected = KrakowValidationSessionConfig(
      Set(KrakowDatasetCode.A, KrakowDatasetCode.M),
      maxSessionDuration = 3.minutes,
      maxRealtimeDuration = 90.seconds,
      maxStaticDownloads = 2
    )
    val vehicleEndpoints = Set(KrakowDatasetCode.A, KrakowDatasetCode.M).map {
      dataset =>
        KrakowProviderCatalog
          .feed(
            KrakowProviderCatalog.datasetIdFor(dataset),
            KrakowFeedKind.VehiclePositions
          )
          .get
          .endpoint
    }
    for
      f <- fixture(
        selected,
        request =>
          if vehicleEndpoints.contains(request.uri) then
            IO.pure(response(vehicleRealtime(Some(now.minusSeconds(5)), now)))
          else IO.pure(response(Array.emptyByteArray, Status.NotFound))
      )
      report <- f.session.run
      states = report.operationalStates.filter(
        _.feedKind == KrakowFeedKind.VehiclePositions.key
      )
    yield
      assertEquals(states.size, 2)
      assert(states.forall(_.entityCount == 1L))
      assert(states.forall(_.possibleDuplicateScopeEvidence))
  }
