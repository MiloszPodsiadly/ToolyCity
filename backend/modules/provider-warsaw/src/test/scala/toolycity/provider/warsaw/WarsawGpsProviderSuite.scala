package toolycity.provider.warsaw

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import org.http4s.{Header, Headers, Request, Response, Status, Uri}
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.ci.CIString
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.provider.*

final class WarsawGpsProviderSuite extends munit.CatsEffectSuite:
  private val receivedAt = Instant.parse("2026-12-27T21:10:00Z")
  private val sampleRow =
    """{"Lines":"N25","Brigade":"014","VehicleNumber":"001284","Lat":52.29962,"Lon":20.931208,"Time":"2026-12-27 21:09:13","extra":"ignored"}"""
  private val apiKey = WarsawGpsApiKey.from("test.jwt.value").toOption.get

  private final case class Fixture(
      provider: WarsawGpsProvider,
      requests: Ref[IO, Vector[(Request[IO], String)]]
  )

  private final case class CapturedRequest(
      method: String,
      path: String,
      authorization: Option[String],
      contentType: Option[String],
      body: String
  )

  private def scope(
      feed: WarsawGpsFeed,
      purpose: AdmissionPurpose = AdmissionPurpose.ControlledValidation,
      sourceApproved: Boolean = false
  ): RealtimeFeedScope =
    WarsawGpsProviderCatalog
      .scope(feed, purpose, sourceApproved)
      .fold(
        error => throw new AssertionError(error.message),
        identity
      )

  private def request(
      feed: WarsawGpsFeed,
      purpose: AdmissionPurpose = AdmissionPurpose.ControlledValidation,
      sourceApproved: Boolean = false
  ): VehicleObservationsRequest =
    VehicleObservationsRequest
      .from(scope(feed, purpose, sourceApproved), receivedAt)
      .fold(error => throw new AssertionError(error.message), identity)

  private def response(
      body: String,
      status: Status = Status.Ok,
      headers: Headers = Headers.empty
  ): Response[IO] =
    Response[IO](status = status, headers = headers)
      .withBodyStream(
        Stream.emits(body.getBytes(StandardCharsets.UTF_8)).covary[IO]
      )

  private def rawHeader(name: String, value: String): Header.Raw =
    Header.Raw(CIString(name), value)

  private def fixture(
      body: String,
      status: Status = Status.Ok,
      headers: Headers = Headers.empty,
      settings: WarsawGpsSettings = WarsawGpsSettings.defaults,
      sourceApproved: Boolean = false
  ): IO[Fixture] =
    for
      requests <- Ref.of[IO, Vector[(Request[IO], String)]](Vector.empty)
      client = Client[IO] { outgoing =>
        Resource.eval(
          outgoing.bodyText.compile.string.flatMap { requestBody =>
            requests
              .update(_ :+ (outgoing -> requestBody))
              .as(
                response(body, status, headers)
              )
          }
        )
      }
      provider <- IO.fromEither(
        WarsawGpsProvider
          .injected(client, apiKey, settings, sourceApproved = sourceApproved)
          .leftMap(error => new IllegalArgumentException(error.toString))
      )
    yield Fixture(provider, requests)

  private def records(
      snapshot: FeedSnapshot[VehicleObservation]
  ): AdmittedFeedSnapshotResult.Records[VehicleObservation] =
    snapshot.result match
      case value: AdmittedFeedSnapshotResult.Records[VehicleObservation] =>
        value
      case other => throw new AssertionError(s"expected records, got $other")

  private def observations(
      snapshot: FeedSnapshot[VehicleObservation]
  ): Vector[PositionedVehicleObservation] =
    records(snapshot).upserts.map(_.value).map {
      case value: PositionedVehicleObservation => value
      case other => throw new AssertionError(s"expected position, got $other")
    }

  private def localServer(
      responseBody: String,
      status: Int = 200,
      redirectTo: Option[String] = None
  ): Resource[IO, (HttpServer, AtomicReference[Option[CapturedRequest]])] =
    Resource.make(
      IO.blocking {
        val captured = new AtomicReference[Option[CapturedRequest]](None)
        val server = HttpServer.create(
          new InetSocketAddress("127.0.0.1", 0),
          0
        )
        server.createContext(
          "/api/action/get_ztm_lokalizacja_pojazdow",
          (exchange: HttpExchange) =>
            val requestBody = new String(
              exchange.getRequestBody.readAllBytes(),
              StandardCharsets.UTF_8
            )
            captured.set(
              Some(
                CapturedRequest(
                  exchange.getRequestMethod,
                  exchange.getRequestURI.getPath,
                  Option(exchange.getRequestHeaders.getFirst("Authorization")),
                  Option(exchange.getRequestHeaders.getFirst("Content-Type")),
                  requestBody
                )
              )
            )
            redirectTo.foreach(value =>
              exchange.getResponseHeaders.add("Location", value)
            )
            val bytes = responseBody.getBytes(StandardCharsets.UTF_8)
            exchange.sendResponseHeaders(
              status,
              if redirectTo.nonEmpty then -1L else bytes.length.toLong
            )
            if redirectTo.isEmpty then exchange.getResponseBody.write(bytes)
            exchange.close()
        )
        server.start()
        server -> captured
      }
    )(value => IO.blocking(value._1.stop(0)))

  test("bus and tram use distinct typed scopes and production stays gated") {
    val bus = scope(WarsawGpsFeed.Bus)
    val tram = scope(WarsawGpsFeed.Tram)
    assertNotEquals(bus.feedId, tram.feedId)
    assertNotEquals(bus.identityNamespace, tram.identityNamespace)
    assertEquals(bus.sourceScope.mode, Some(TransportMode.Bus))
    assertEquals(tram.sourceScope.mode, Some(TransportMode.Tram))
    assert(WarsawGpsProviderCatalog.scope(WarsawGpsFeed.Bus).isLeft)
    assert(WarsawGpsProviderCatalog.scope(WarsawGpsFeed.Tram).isLeft)
  }

  test("explicitly approved source metadata admits the production GPS feed") {
    for
      f <- fixture(s"{\"result\":[$sampleRow]}", sourceApproved = true)
      result <- f.provider.fetchVehicleObservations(
        request(
          WarsawGpsFeed.Bus,
          AdmissionPurpose.Production,
          sourceApproved = true
        )
      )
    yield assert(result.isRight)
  }

  test("POST request uses only the new endpoint, raw auth and mode type") {
    for
      f <- fixture(s"{\"result\":[$sampleRow]}")
      result <- f.provider.fetchVehicleObservations(request(WarsawGpsFeed.Bus))
      sent <- f.requests.get
    yield
      assert(result.isRight)
      assertEquals(sent.size, 1)
      val (outgoing, body) = sent.head
      assertEquals(outgoing.method, org.http4s.Method.POST)
      assertEquals(
        outgoing.uri.renderString,
        "https://dane.um.warszawa.pl/api/action/get_ztm_lokalizacja_pojazdow"
      )
      assertEquals(outgoing.uri.query.params, Map.empty)
      assertEquals(body, "{\"type\":1}")
      assertEquals(
        outgoing.headers.headers
          .find(_.name == CIString("Authorization"))
          .map(_.value),
        Some("test.jwt.value")
      )
      assertEquals(
        outgoing.headers.headers
          .find(_.name == CIString("Content-Type"))
          .map(_.value),
        Some("application/json")
      )
      assert(!apiKey.toString.contains("test.jwt.value"))
  }

  test("real local HTTP request carries the exact typed request contract") {
    localServer(s"{\"result\":[$sampleRow]}").use { case (server, captured) =>
      val endpoint = Uri.unsafeFromString(
        s"http://127.0.0.1:${server.getAddress.getPort}/api/action/get_ztm_lokalizacja_pojazdow"
      )
      EmberClientBuilder.default[IO].build.use { client =>
        val provider =
          WarsawGpsProvider
            .injected(client, apiKey, endpoint = endpoint)
            .toOption
            .get
        provider
          .fetchVehicleObservations(request(WarsawGpsFeed.Tram))
          .map { result =>
            assert(result.isRight)
            assertEquals(
              captured.get(),
              Some(
                CapturedRequest(
                  "POST",
                  "/api/action/get_ztm_lokalizacja_pojazdow",
                  Some("test.jwt.value"),
                  Some("application/json"),
                  "{\"type\":2}"
                )
              )
            )
          }
      }
    }
  }

  test("HTTP redirects are rejected without forwarding credentials") {
    val targetRequests = new AtomicInteger(0)
    Resource
      .make(
        IO.blocking {
          val server =
            HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
          server.createContext(
            "/target",
            (_: HttpExchange) => targetRequests.incrementAndGet()
          )
          server.start()
          server
        }
      )(server => IO.blocking(server.stop(0)))
      .use { target =>
        val redirectUri =
          s"http://127.0.0.1:${target.getAddress.getPort}/target"
        localServer("", status = 302, redirectTo = Some(redirectUri)).use {
          case (server, _) =>
            val endpoint = Uri.unsafeFromString(
              s"http://127.0.0.1:${server.getAddress.getPort}/api/action/get_ztm_lokalizacja_pojazdow"
            )
            EmberClientBuilder.default[IO].build.use { client =>
              val provider = WarsawGpsProvider
                .injected(
                  client,
                  apiKey,
                  endpoint = endpoint
                )
                .toOption
                .get
              provider
                .fetchVehicleObservations(request(WarsawGpsFeed.Bus))
                .map { result =>
                  assert(result.isLeft)
                  assertEquals(targetRequests.get(), 0)
                }
            }
        }
      }
  }

  test(
    "normalizes Warsaw positions with source time and unresolved trip hints"
  ) {
    for
      f <- fixture(s"{\"result\":[$sampleRow]}")
      result <- f.provider.fetchVehicleObservations(request(WarsawGpsFeed.Bus))
    yield
      val snapshot = result.toOption.get
      val data = records(snapshot)
      val observation = observations(snapshot).head
      assertEquals(data.completeness, SnapshotCompleteness.Partial)
      assertEquals(data.mode, SnapshotUpdateMode.Full)
      assertEquals(data.removals, Vector.empty)
      assertEquals(
        observation.metadata.observedAt,
        Some(Instant.parse("2026-12-27T20:09:13Z"))
      )
      assertEquals(observation.metadata.receivedAt, receivedAt)
      assertEquals(observation.position.latitude.value, 52.29962)
      assertEquals(observation.position.longitude.value, 20.931208)
      assertEquals(observation.vehicleId.map(_.value), Some("001284"))
      assertEquals(observation.fleetNumber.map(_.value), Some("001284"))
      assertEquals(observation.label.map(_.value), Some("N25"))
      val trip = observation.tripReference.get
      assertEquals(trip.source.routeLabel.map(_.value), Some("N25"))
      assertEquals(trip.source.blockOrBrigade.map(_.value), Some("014"))
      assert(trip.status.isInstanceOf[TripReferenceStatus.Unresolved])
      assert(
        snapshot.scope.hasReferenceAuthority(
          trip.source.namespace,
          SourceReferenceRole.Trip
        )
      )
      assertEquals(
        data.upserts.head.entityKey.map(_.entityId.value),
        Some("001284")
      )
  }

  test("the same vehicle number is isolated between bus and tram feeds") {
    val row =
      """{"Lines":"1","Brigade":"01","VehicleNumber":"1001","Lat":52.2,"Lon":21.0,"Time":"2026-12-27 21:09:13"}"""
    for
      busFixture <- fixture(s"[$row]")
      tramFixture <- fixture(s"[$row]")
      bus <- busFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
      tram <- tramFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Tram)
      )
    yield
      val busObservation = observations(bus.toOption.get).head
      val tramObservation = observations(tram.toOption.get).head
      assertNotEquals(busObservation.vehicleId, tramObservation.vehicleId)
      assertNotEquals(
        busObservation.metadata.source.feedId,
        tramObservation.metadata.source.feedId
      )
      assertNotEquals(
        busObservation.metadata.identity,
        tramObservation.metadata.identity
      )
  }

  test("valid empty is unchanged while a 200 error envelope is invalid") {
    for
      emptyFixture <- fixture("{\"result\":[]}")
      empty <- emptyFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
      errorFixture <- fixture("{\"result\":\"invalid key\"}")
      error <- errorFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
    yield
      assertEquals(
        empty.toOption.get.result,
        AdmittedFeedSnapshotResult.Unchanged
      )
      assertEquals(
        error,
        Left(
          ProviderError.InvalidPayload(
            WarsawGpsProviderCatalog.providerId,
            WarsawGpsProviderCatalog.busFeedId,
            PayloadProblem.Malformed
          )
        )
      )
  }

  test("partial malformed rows preserve valid upserts without removals") {
    val invalidRow =
      """{"Lines":"N25","VehicleNumber":"bad","Lat":"52.3","Lon":21.0,"Time":"2026-12-27 21:09:13"}"""
    for
      f <- fixture(s"{\"result\":[$sampleRow,$invalidRow]}")
      result <- f.provider.fetchVehicleObservations(request(WarsawGpsFeed.Bus))
    yield
      val snapshot = result.toOption.get
      val data = records(snapshot)
      assertEquals(data.upserts.size, 1)
      assertEquals(data.removals, Vector.empty)
      assertEquals(data.diagnostics.flatMap(_.rejectedRecordCount), Some(1L))
      assertEquals(data.completeness, SnapshotCompleteness.Partial)
  }

  test(
    "identical duplicate vehicle rows collapse, conflicting duplicates fail"
  ) {
    val row =
      """{"Lines":"N25","Brigade":"014","VehicleNumber":"001284","Lat":52.3,"Lon":21.0,"Time":"2026-12-27 21:09:13"}"""
    val conflicting = row.replace("52.3", "52.4")
    for
      duplicateFixture <- fixture(s"[$row,$row]")
      duplicate <- duplicateFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
      conflictFixture <- fixture(s"[$row,$conflicting]")
      conflict <- conflictFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
    yield
      assertEquals(records(duplicate.toOption.get).upserts.size, 1)
      assertEquals(
        records(duplicate.toOption.get).diagnostics
          .flatMap(_.omittedRecordCount),
        Some(1L)
      )
      assertEquals(
        conflict,
        Left(
          ProviderError.InvalidPayload(
            WarsawGpsProviderCatalog.providerId,
            WarsawGpsProviderCatalog.busFeedId,
            PayloadProblem.Malformed
          )
        )
      )
  }

  test(
    "ambiguous DST time remains unresolved and nonexistent time is rejected"
  ) {
    val ambiguous =
      """{"VehicleNumber":"1001","Lat":52.2,"Lon":21.0,"Time":"2026-10-25 02:30:00"}"""
    val nonexistent =
      """{"VehicleNumber":"1002","Lat":52.2,"Lon":21.0,"Time":"2026-03-29 02:30:00"}"""
    for
      ambiguousFixture <- fixture(s"[$ambiguous]")
      ambiguousResult <- ambiguousFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
      nonexistentFixture <- fixture(s"[$nonexistent]")
      nonexistentResult <- nonexistentFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
    yield
      val observation = observations(ambiguousResult.toOption.get).head
      assertEquals(observation.metadata.observedAt, None)
      assert(observation.metadata.unresolvedObservedAt.nonEmpty)
      assertEquals(
        nonexistentResult,
        Left(
          ProviderError.InvalidPayload(
            WarsawGpsProviderCatalog.providerId,
            WarsawGpsProviderCatalog.busFeedId,
            PayloadProblem.Malformed
          )
        )
      )
  }

  test("rate limits and authorization failures remain typed and bounded") {
    for
      limitedFixture <- fixture(
        "{}",
        Status.TooManyRequests,
        Headers(rawHeader("Retry-After", "15"))
      )
      limited <- limitedFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Tram)
      )
      unauthorizedFixture <- fixture("{}", Status.Unauthorized)
      unauthorized <- unauthorizedFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
    yield
      val retryAt = limited.swap.toOption.get
        .asInstanceOf[ProviderError.RateLimited]
        .retryAfter
        .get
      assert(retryAt.isAfter(Instant.now().minusSeconds(1L)))
      assertEquals(
        unauthorized,
        Left(
          ProviderError.Unauthorized(
            WarsawGpsProviderCatalog.providerId,
            WarsawGpsProviderCatalog.busFeedId
          )
        )
      )
  }

  test("response size and row count are capped before accepting a snapshot") {
    val oneRow =
      """{"VehicleNumber":"1001","Lat":52.2,"Lon":21.0,"Time":"2026-12-27 21:09:13"}"""
    val oneRowLimit =
      WarsawGpsSettings.from(5.seconds, 5.seconds, 1024L, 1).toOption.get
    val oversizedSettings =
      WarsawGpsSettings.from(5.seconds, 5.seconds, 1024L, 10).toOption.get
    for
      rowsFixture <- fixture(s"[$oneRow,$oneRow]", settings = oneRowLimit)
      tooMany <- rowsFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
      sizeFixture <- fixture(
        s"[${oneRow},${" " * 1100}]",
        settings = oversizedSettings
      )
      tooLarge <- sizeFixture.provider.fetchVehicleObservations(
        request(WarsawGpsFeed.Bus)
      )
    yield
      assert(tooMany.isLeft)
      assert(tooLarge.isLeft)
  }
