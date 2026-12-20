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
      publishedAt: Instant
  ): Array[Byte] =
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("2.0")
          .setIncrementality(
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
          )
          .setTimestamp(publishedAt.getEpochSecond)
      )
      .addAllEntity(entities.asJava)
      .build()
      .toByteArray

  private def vehicleRealtime(
      observedAt: Option[Instant],
      publishedAt: Instant,
      tripId: Option[String] = None,
      occupancyCode: Option[Int] = None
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
      vehicleBuilder.setTrip(
        GtfsRealtime.TripDescriptor
          .newBuilder()
          .setTripId(id)
          .setStartDate("20261219")
      )
    }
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
    realtime(Vector(entity), publishedAt)

  private def wireMessage(write: CodedOutputStream => Unit): Array[Byte] =
    val bytes = new ByteArrayOutputStream()
    val output = CodedOutputStream.newInstance(bytes)
    write(output)
    output.flush()
    bytes.toByteArray

  private def staticArchive: Array[Byte] =
    val tables = Vector(
      "agency.txt" ->
        "agency_id,agency_name,agency_url,agency_timezone\nagency-A,Agency A,https://example.test,Europe/Warsaw\n",
      "stops.txt" ->
        "stop_id,stop_name,stop_lat,stop_lon\nstop-A,Stop A,50.0600,19.9400\n",
      "routes.txt" ->
        "route_id,route_type,agency_id,route_short_name\nroute-A,3,agency-A,1\n",
      "trips.txt" -> "route_id,service_id,trip_id\nroute-A,service-A,trip-A\n",
      "stop_times.txt" ->
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence\ntrip-A,08:00:00,08:00:00,stop-A,1\n",
      "calendar_dates.txt" ->
        "service_id,date,exception_type\nservice-A,20261217,1\n",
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
      handler: Request[IO] => IO[Response[IO]]
  ): IO[Fixture] =
    for
      requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      sleeps <- Ref.of[IO, Vector[FiniteDuration]](Vector.empty)
      monotonic <- Ref.of[IO, FiniteDuration](
        KrakowValidationSession.sharedOriginCooldown
      )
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
          wallClock.update(_.plusNanos(delay.toNanos))
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        settings,
        wallClock.get,
        sleep,
        IO.pure
      )
      provider <- KrakowTransitProvider.injected(transport)
      session <- KrakowValidationSession.injected(
        config,
        provider,
        monotonic.get,
        wallClock.get,
        sleep
      )
    yield Fixture(session, requests, sleeps, maxActive)

  private def config(
      samples: Int = 1,
      attempts: Int = 50,
      bytes: Long = 2L * 1024L * 1024L,
      duration: FiniteDuration = 3.minutes,
      realtime: FiniteDuration = 2.minutes
  ): KrakowValidationSessionConfig =
    KrakowValidationSessionConfig(
      Set(KrakowDatasetCode.A),
      samples,
      duration,
      realtime,
      attempts,
      bytes,
      maxStaticDownloads = 1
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
        Vector("unavailable", "valid_empty")
      )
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
      assert(sleeps.count(_ == 2.seconds) >= 2)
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
            IO.pure(response(staticArchive))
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
