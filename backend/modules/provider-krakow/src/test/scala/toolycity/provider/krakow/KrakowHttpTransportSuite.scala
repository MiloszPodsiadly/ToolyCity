package toolycity.provider.krakow

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import java.time.Instant
import munit.CatsEffectSuite
import org.http4s.{Header, Headers, Request, Response, Status}
import org.http4s.client.Client
import org.typelevel.ci.CIString
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.GtfsLimits
import toolycity.provider.{PayloadProblem, ProviderError}

final class KrakowHttpTransportSuite extends CatsEffectSuite:
  private val fixedNow = Instant.parse("2026-12-19T12:00:00Z")
  private val settings = KrakowTransportSettings()
  private val staticFeed = feed(KrakowFeedKind.StaticSchedule)
  private val rtFeed = feed(KrakowFeedKind.VehiclePositions)
  private val zip = Array[Byte](0x50, 0x4b, 0x03, 0x04, 1, 2, 3, 4)
  private val realtime = Array[Byte](8, 1, 18, 1, 65)

  private final case class Fixture(
      transport: KrakowHttpTransport[IO],
      requests: Ref[IO, Vector[Request[IO]]],
      sleeps: Ref[IO, Vector[FiniteDuration]]
  )

  private def feed(kind: KrakowFeedKind): KrakowFeed =
    val dataset = KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A)
    KrakowProviderCatalog.feed(dataset, kind).get

  private def fixture(
      handler: Request[IO] => IO[Response[IO]],
      limits: GtfsLimits = GtfsLimits.defaults,
      transportSettings: KrakowTransportSettings = settings,
      originCooldown: Option[KrakowOriginCooldown] = None,
      sleepAction: FiniteDuration => IO[Unit] = _ => IO.unit
  ): IO[Fixture] =
    for
      requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      sleeps <- Ref.of[IO, Vector[FiniteDuration]](Vector.empty)
      defaultClock = new java.util.concurrent.atomic.AtomicLong(0L)
      cooldown = originCooldown.getOrElse(
        KrakowOriginCooldown.controlled(() => defaultClock.get())
      )
      client = Client[IO] { request =>
        Resource.eval(requests.update(_ :+ request) *> handler(request))
      }
      transport <- KrakowHttpTransport.injected(
        client,
        limits,
        transportSettings,
        IO.pure(fixedNow),
        delay =>
          sleeps.update(_ :+ delay) *>
            IO.delay(defaultClock.addAndGet(delay.toNanos)).void *>
            sleepAction(delay),
        base => IO.pure(base),
        cooldown
      )
    yield Fixture(transport, requests, sleeps)

  private def response(
      bytes: Array[Byte],
      status: Status = Status.Ok,
      headers: Headers = Headers.empty
  ): Response[IO] =
    Response[IO](status = status, headers = headers)
      .withBodyStream(Stream.emits(bytes).covary[IO])

  private def rawHeader(name: String, value: String): Header.Raw =
    Header.Raw(CIString(name), value)

  private def requestHeader(
      request: Request[IO],
      name: String
  ): Option[String] =
    request.headers.headers.find(_.name == CIString(name)).map(_.value)

  private def fetch(fixture: Fixture, feed: KrakowFeed = staticFeed) =
    fixture.transport.fetch(feed).use(IO.pure)

  private def smallZipLimit(bytes: Long): GtfsLimits =
    GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxCompressedZipBytes = bytes))
      .toOption
      .get

  private def awaitAdmitted(
      transport: KrakowHttpTransport[IO],
      expected: Int
  ): IO[Unit] =
    def loop: IO[Unit] =
      transport.admittedOperations.flatMap { current =>
        if current >= expected then IO.unit
        else IO.cede *> loop
      }
    loop.timeoutTo(
      2.seconds,
      transport.admittedOperations.flatMap(current =>
        IO.raiseError(
          new AssertionError(s"admitted $current, expected $expected")
        )
      )
    )

  test(
    "GET uses only the typed catalog endpoint and keeps HTTP stats separate"
  ) {
    for
      f <- fixture(_ => IO.pure(response(zip)))
      result <- fetch(f)
      requests <- f.requests.get
    yield
      result match
        case KrakowTransportResult.Modified(payload, _, statistics) =>
          assertEquals(payload.toArray.toVector, zip.toVector)
          assertEquals(statistics.requestCount, 1)
          assertEquals(statistics.lastStatusCode, Some(200))
          assertEquals(statistics.bodyBytesRead, zip.length.toLong)
        case other => fail(s"expected modified payload, received $other")
      assertEquals(requests.map(_.uri), Vector(staticFeed.endpoint))
      assertEquals(requests.map(_.method), Vector(org.http4s.Method.GET))
      assertEquals(requests.head.uri.scheme.map(_.value), Some("https"))
      assert(requestHeader(requests.head, "If-None-Match").isEmpty)
      assertEquals(
        requestHeader(requests.head, "Accept-Encoding"),
        Some("identity")
      )
  }

  test(
    "chunked and absent length are bounded by actual bytes, including boundary values"
  ) {
    val chunked = Headers(rawHeader("Transfer-Encoding", "chunked"))
    val chunkedFixture = fixture(
      _ =>
        IO.pure(
          Response[IO](status = Status.Ok, headers = chunked)
            .withBodyStream(
              Stream.chunk(Chunk.array(zip.take(4))).covary[IO] ++
                Stream.chunk(Chunk.array(zip.drop(4))).covary[IO]
            )
        ),
      smallZipLimit(zip.length.toLong)
    )
    val tooLargeFixture = fixture(
      _ => IO.pure(response(zip :+ 9.toByte, headers = chunked)),
      smallZipLimit(zip.length.toLong)
    )
    val lyingLengthFixture = fixture(
      _ =>
        IO.pure(
          response(
            zip,
            headers =
              Headers(rawHeader("Content-Length", (zip.length - 1).toString))
          )
        ),
      smallZipLimit(zip.length.toLong)
    )
    val truncatedFixture = fixture(
      _ =>
        IO.pure(
          response(
            zip.take(zip.length - 1),
            headers = Headers(rawHeader("Content-Length", zip.length.toString))
          )
        ),
      smallZipLimit(zip.length.toLong)
    )

    for
      exact <- chunkedFixture.flatMap(fetch(_))
      over <- tooLargeFixture.flatMap(fetch(_))
      lied <- lyingLengthFixture.flatMap(fetch(_))
      truncated <- truncatedFixture.flatMap(fetch(_))
    yield
      assert(exact.isInstanceOf[KrakowTransportResult.Modified])
      over match
        case KrakowTransportResult.Failed(
              _: ProviderError.InvalidPayload,
              statistics
            ) =>
          assertEquals(statistics.bodyBytesRead, zip.length.toLong + 1L)
        case other => fail(s"expected byte-limit failure, received $other")
      lied match
        case KrakowTransportResult.Failed(
              _: ProviderError.InvalidPayload,
              statistics
            ) =>
          assertEquals(statistics.bodyBytesRead, zip.length.toLong)
        case other => fail(s"expected length-mismatch failure, received $other")
      truncated match
        case KrakowTransportResult.Failed(
              _: ProviderError.InvalidPayload,
              statistics
            ) =>
          assertEquals(statistics.bodyBytesRead, zip.length.toLong - 1L)
        case other => fail(s"expected truncated-body failure, received $other")
  }

  test(
    "rejects declared oversized, malformed-length, and unsupported encodings before parsing"
  ) {
    val declaredTooLarge = fixture(
      _ =>
        IO.pure(
          response(zip, headers = Headers(rawHeader("Content-Length", "9")))
        ),
      smallZipLimit(zip.length.toLong)
    )
    val malformedLength = fixture(
      _ =>
        IO.pure(
          response(zip, headers = Headers(rawHeader("Content-Length", "nope")))
        ),
      smallZipLimit(zip.length.toLong)
    )
    val encoded = fixture(_ =>
      IO.pure(
        response(zip, headers = Headers(rawHeader("Content-Encoding", "gzip")))
      )
    )
    val unsupportedTransfer = fixture(_ =>
      IO.pure(
        response(zip, headers = Headers(rawHeader("Transfer-Encoding", "gzip")))
      )
    )

    for
      largeFixture <- declaredTooLarge
      large <- fetch(largeFixture)
      malformedFixture <- malformedLength
      malformed <- fetch(malformedFixture)
      encodedFixture <- encoded
      compressed <- fetch(encodedFixture)
      transferFixture <- unsupportedTransfer
      transferResult <- fetch(transferFixture)
      largeRequests <- largeFixture.requests.get
      malformedRequests <- malformedFixture.requests.get
    yield
      assert(large.isInstanceOf[KrakowTransportResult.Failed])
      assert(malformed.isInstanceOf[KrakowTransportResult.Failed])
      assertEquals(largeRequests.size, 1)
      assertEquals(malformedRequests.size, 1)
      compressed match
        case KrakowTransportResult.Failed(
              ProviderError.InvalidPayload(
                _,
                _,
                PayloadProblem.UnsupportedEncoding
              ),
              _
            ) =>
          ()
        case other =>
          fail(s"expected unsupported-encoding error, received $other")
      assert(transferResult match
        case KrakowTransportResult.Failed(
              ProviderError.InvalidPayload(
                _,
                _,
                PayloadProblem.UnsupportedEncoding
              ),
              _
            ) =>
          true
        case _ => false)
  }

  test("HTML error pages and empty ZIP responses are invalid payloads") {
    val html =
      "<!doctype html><html><body>error</body></html>".getBytes("UTF-8")
    val htmlStatic = fixture(_ => IO.pure(response(html)))
    val htmlRealtime = fixture(_ =>
      IO.pure(
        response(
          html,
          headers = Headers(rawHeader("Content-Type", "text/html"))
        )
      )
    )
    val emptyZip = fixture(_ => IO.pure(response(Array.emptyByteArray)))
    val emptyRealtime = fixture(_ => IO.pure(response(Array.emptyByteArray)))

    for
      staticResult <- htmlStatic.flatMap(fetch(_))
      realtimeResult <- htmlRealtime.flatMap(fetch(_, rtFeed))
      emptyResult <- emptyZip.flatMap(fetch(_))
      emptyRealtimeResult <- emptyRealtime.flatMap(fetch(_, rtFeed))
    yield
      assert(staticResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(realtimeResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(emptyResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(emptyRealtimeResult.isInstanceOf[KrakowTransportResult.Failed])
  }

  test(
    "401, 403, 404, and redirects are classified without following or retrying"
  ) {
    val statuses = Vector(
      Status.Unauthorized,
      Status.Forbidden,
      Status.NotFound,
      Status.Found
    )
    statuses
      .traverse { status =>
        fixture(_ =>
          IO.pure(
            response(
              Array.emptyByteArray,
              status,
              Headers(rawHeader("Location", "https://untrusted.invalid/"))
            )
          )
        )
          .flatMap { f =>
            for
              result <- fetch(f)
              requests <- f.requests.get
            yield (status, result, requests.size)
          }
      }
      .map { outcomes =>
        outcomes.foreach { case (status, result, count) =>
          assertEquals(
            count,
            1,
            s"status $status must not retry or follow redirects"
          )
          status match
            case Status.Unauthorized =>
              assert(result match
                case KrakowTransportResult
                      .Failed(_: ProviderError.Unauthorized, _) =>
                  true
                case _ => false)
            case Status.Forbidden =>
              assert(result match
                case KrakowTransportResult
                      .Failed(_: ProviderError.Forbidden, _) =>
                  true
                case _ => false)
            case Status.NotFound =>
              assert(result match
                case KrakowTransportResult
                      .Failed(_: ProviderError.Unavailable, _) =>
                  true
                case _ => false)
            case _ =>
              assert(result match
                case KrakowTransportResult
                      .Failed(_: ProviderError.InvalidPayload, _) =>
                  true
                case _ => false)
        }
      }
  }

  test(
    "transient errors retry once and Retry-After accepts seconds and HTTP dates"
  ) {
    def retryFixture(retryAfter: String) =
      for
        count <- Ref.of[IO, Int](0)
        f <- fixture { _ =>
          count.getAndUpdate(_ + 1).flatMap { previous =>
            if previous == 0 then
              IO.pure(
                response(
                  Array.emptyByteArray,
                  Status.ServiceUnavailable,
                  Headers(rawHeader("Retry-After", retryAfter))
                )
              )
            else IO.pure(response(zip))
          }
        }
      yield f

    for
      seconds <- retryFixture("1")
      secondsResult <- fetch(seconds)
      secondsSleep <- seconds.sleeps.get
      date <- retryFixture("Sat, 19 Dec 2026 12:00:01 GMT")
      dateResult <- fetch(date)
      dateSleep <- date.sleeps.get
      transientCount <- Ref.of[IO, Int](0)
      transient <- fixture { _ =>
        transientCount.getAndUpdate(_ + 1).flatMap { previous =>
          if previous == 0 then
            IO.pure(response(Array.emptyByteArray, Status.BadGateway))
          else IO.pure(response(zip))
        }
      }
      transientResult <- fetch(transient)
      transientRequests <- transient.requests.get
    yield
      assert(secondsResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(secondsSleep.size, 1)
      assert(secondsSleep.head <= 1.second && secondsSleep.head >= 900.millis)
      assert(dateResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(dateSleep.size, 1)
      assert(dateSleep.head <= 1.second && dateSleep.head >= 900.millis)
      assert(transientResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(transientRequests.size, 2)
  }

  test(
    "does not retry a rate limit whose Retry-After exceeds remaining budget"
  ) {
    val f = fixture(_ =>
      IO.pure(
        response(
          Array.emptyByteArray,
          Status.TooManyRequests,
          Headers(rawHeader("Retry-After", "2"))
        )
      )
    )
    for
      current <- f
      result <- current.transport
        .fetch(staticFeed, remainingSessionBudget = Some(1.second))
        .use(IO.pure)
      requests <- current.requests.get
      sleeps <- current.sleeps.get
    yield
      result match
        case KrakowTransportResult.Failed(
              ProviderError.RateLimited(_, _, retryAt),
              stats
            ) =>
          assertEquals(retryAt, Some(fixedNow.plusSeconds(2)))
          assertEquals(stats.requestCount, 1)
        case other => fail(s"expected rate-limit result, received $other")
      assertEquals(requests.size, 1)
      assertEquals(sleeps, Vector.empty)
  }

  test("Retry-After cooldown is shared across transports and feed kinds") {
    val clockNanos = new java.util.concurrent.atomic.AtomicLong(0L)
    val cooldown = KrakowOriginCooldown.controlled(() => clockNanos.get())
    for
      limited <- fixture(
        _ =>
          IO.pure(
            response(
              Array.emptyByteArray,
              Status.ServiceUnavailable,
              Headers(rawHeader("Retry-After", "1"))
            )
          ),
        originCooldown = Some(cooldown),
        sleepAction =
          delay => IO.delay(clockNanos.addAndGet(delay.toNanos)).void
      )
      limitedResult <- limited.transport
        .fetch(staticFeed, maxAttempts = 1)
        .use(IO.pure)
      observedStart <- Ref.of[IO, Option[Long]](None)
      realtime <- fixture(
        _ =>
          observedStart.set(Some(clockNanos.get())).as(response(this.realtime)),
        originCooldown = Some(cooldown),
        sleepAction =
          delay => IO.delay(clockNanos.addAndGet(delay.toNanos)).void
      )
      realtimeResult <- realtime.transport.fetch(rtFeed).use(IO.pure)
      sleeps <- realtime.sleeps.get
      startedAt <- observedStart.get
      requests <- realtime.requests.get
    yield
      assert(limitedResult match
        case KrakowTransportResult
              .Failed(_: ProviderError.RateLimited, stats) =>
          stats.requestCount == 1
        case _ => false)
      assert(realtimeResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(sleeps, Vector(1.second))
      assertEquals(startedAt, Some(1_000_000_000L))
      assertEquals(requests.size, 1)
  }

  test("a shorter Retry-After cannot shorten the shared admitted deadline") {
    val clockNanos = new java.util.concurrent.atomic.AtomicLong(0L)
    val cooldown = KrakowOriginCooldown.controlled(() => clockNanos.get())
    for
      longDelay <- fixture(
        _ =>
          IO.pure(
            response(
              Array.emptyByteArray,
              Status.ServiceUnavailable,
              Headers(rawHeader("Retry-After", "5"))
            )
          ),
        originCooldown = Some(cooldown)
      )
      longResult <- longDelay.transport
        .fetch(staticFeed, maxAttempts = 1)
        .use(IO.pure)
      shortDelay <- fixture(
        _ =>
          IO.pure(
            response(
              Array.emptyByteArray,
              Status.TooManyRequests,
              Headers(rawHeader("Retry-After", "1"))
            )
          ),
        originCooldown = Some(cooldown)
      )
      shortResult <- shortDelay.transport
        .fetch(rtFeed, maxAttempts = 1)
        .use(IO.pure)
      startedAt <- Ref.of[IO, Option[Long]](None)
      waiting <- fixture(
        _ => startedAt.set(Some(clockNanos.get())).as(response(realtime)),
        originCooldown = Some(cooldown),
        sleepAction =
          delay => IO.delay(clockNanos.addAndGet(delay.toNanos)).void
      )
      result <- waiting.transport.fetch(rtFeed).use(IO.pure)
      start <- startedAt.get
      sleeps <- waiting.sleeps.get
    yield
      assert(longResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(shortResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(result.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(sleeps, Vector(5.seconds))
      assertEquals(start, Some(5_000_000_000L))
  }

  test("large Retry-After is safe with a negative monotonic clock origin") {
    val clockNanos =
      new java.util.concurrent.atomic.AtomicLong(-8_000_000_000_000_000_000L)
    val cooldown = KrakowOriginCooldown.controlled(() => clockNanos.get())
    for
      limited <- fixture(
        _ =>
          IO.pure(
            response(
              Array.emptyByteArray,
              Status.TooManyRequests,
              Headers(rawHeader("Retry-After", s"${Long.MaxValue}0"))
            )
          ),
        originCooldown = Some(cooldown)
      )
      first <- limited.transport
        .fetch(
          staticFeed,
          maxAttempts = 1,
          remainingSessionBudget = Some(1.second)
        )
        .use(IO.pure)
      waiting <- fixture(
        _ => IO.pure(response(realtime)),
        originCooldown = Some(cooldown)
      )
      second <- waiting.transport
        .fetch(rtFeed, remainingSessionBudget = Some(1.second))
        .use(IO.pure)
      firstRequests <- limited.requests.get
      secondRequests <- waiting.requests.get
    yield
      assert(
        first match
          case KrakowTransportResult.Failed(_: ProviderError.RateLimited, _) =>
            true
          case _ => false
      )
      assert(
        second match
          case KrakowTransportResult.Failed(_: ProviderError.Timeout, _) => true
          case _ => false
      )
      assertEquals(firstRequests.size, 1)
      assertEquals(secondRequests, Vector.empty)
  }

  test(
    "an in-flight Retry-After extends a cooldown while another request waits"
  ) {
    val clockNanos = new java.util.concurrent.atomic.AtomicLong(0L)
    val cooldown = KrakowOriginCooldown.controlled(() => clockNanos.get())
    def awaitRequest(fixture: Fixture): IO[Unit] =
      def loop: IO[Unit] = fixture.requests.get.flatMap { requests =>
        if requests.nonEmpty then IO.unit else IO.cede *> loop
      }
      loop.timeout(2.seconds)
    for
      firstReply <- Deferred[IO, Response[IO]]
      secondReply <- Deferred[IO, Response[IO]]
      first <- fixture(_ => firstReply.get, originCooldown = Some(cooldown))
      second <- fixture(_ => secondReply.get, originCooldown = Some(cooldown))
      waitCount <- Ref.of[IO, Int](0)
      firstWaitStarted <- Deferred[IO, FiniteDuration]
      firstWaitRelease <- Deferred[IO, Unit]
      secondWaitStarted <- Deferred[IO, FiniteDuration]
      secondWaitRelease <- Deferred[IO, Unit]
      thirdStartedAt <- Ref.of[IO, Option[Long]](None)
      third <- fixture(
        _ => thirdStartedAt.set(Some(clockNanos.get())).as(response(realtime)),
        originCooldown = Some(cooldown),
        sleepAction = delay =>
          waitCount.getAndUpdate(_ + 1).flatMap {
            case 0 => firstWaitStarted.complete(delay) *> firstWaitRelease.get
            case 1 => secondWaitStarted.complete(delay) *> secondWaitRelease.get
            case other =>
              IO.raiseError(
                new AssertionError(s"unexpected cooldown wait $other: $delay")
              )
          } *> IO.delay(clockNanos.addAndGet(delay.toNanos)).void
      )
      firstFiber <- first.transport
        .fetch(staticFeed, maxAttempts = 1)
        .use(IO.pure)
        .start
      secondFiber <- second.transport
        .fetch(rtFeed, maxAttempts = 1)
        .use(IO.pure)
        .start
      _ <- awaitRequest(first)
      _ <- awaitRequest(second)
      _ <- firstReply.complete(
        response(
          Array.emptyByteArray,
          Status.ServiceUnavailable,
          Headers(rawHeader("Retry-After", "1"))
        )
      )
      firstResult <- firstFiber.joinWithNever
      thirdFiber <- third.transport.fetch(rtFeed).use(IO.pure).start
      firstWait <- firstWaitStarted.get.timeout(2.seconds)
      _ <- secondReply.complete(
        response(
          Array.emptyByteArray,
          Status.ServiceUnavailable,
          Headers(rawHeader("Retry-After", "5"))
        )
      )
      secondResult <- secondFiber.joinWithNever
      _ <- firstWaitRelease.complete(())
      extendedWait <- secondWaitStarted.get.timeout(2.seconds)
      requestsBeforeExtendedDeadline <- third.requests.get
      _ <- secondWaitRelease.complete(())
      thirdResult <- thirdFiber.joinWithNever
      thirdRequests <- third.requests.get
      sleeps <- third.sleeps.get
      startedAt <- thirdStartedAt.get
    yield
      assert(firstResult.isInstanceOf[KrakowTransportResult.Failed])
      assert(secondResult.isInstanceOf[KrakowTransportResult.Failed])
      assertEquals(firstWait, 1.second)
      assertEquals(extendedWait, 4.seconds)
      assertEquals(requestsBeforeExtendedDeadline, Vector.empty)
      assert(thirdResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(sleeps, Vector(1.second, 4.seconds))
      assertEquals(startedAt, Some(5_000_000_000L))
      assertEquals(thirdRequests.size, 1)
  }

  test(
    "static validators are sent only after accepted state; 304 and fallback stay explicit"
  ) {
    val staticM = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M),
        KrakowFeedKind.StaticSchedule
      )
      .get
    val acceptedResponse = Headers(
      rawHeader("ETag", "\"version-a\""),
      rawHeader("Last-Modified", "Sat, 19 Dec 2026 11:00:00 GMT")
    )
    for
      f <- fixture { request =>
        if requestHeader(request, "If-None-Match").nonEmpty then
          IO.pure(
            Response[IO](
              status = Status.NotModified,
              headers = Headers(rawHeader("ETag", "\"version-a\""))
            )
          )
        else if request.uri.path.renderString.endsWith(".pb") then
          IO.pure(response(realtime))
        else IO.pure(response(zip, headers = acceptedResponse))
      }
      store <- KrakowValidatorStore.create[IO]
      _ <- store.openContext("generation-a")
      first <- f.transport.fetch(staticFeed, Some(store)).use(IO.pure)
      _ <- first match
        case KrakowTransportResult.Modified(_, validators, _) =>
          store
            .begin(staticFeed, "generation-a", "generation-a")
            .flatMap(token =>
              store.commitAccepted(
                staticFeed,
                "generation-a",
                "generation-a",
                token,
                validators
              )
            )
        case _ =>
          IO.raiseError(new AssertionError("first fetch must be modified"))
      second <- f.transport
        .fetch(staticFeed, Some(store), "generation-a")
        .use(IO.pure)
      otherFeed <- f.transport
        .fetch(staticM, Some(store), "generation-a")
        .use(IO.pure)
      otherGeneration <- f.transport
        .fetch(staticFeed, Some(store), "generation-b")
        .use(IO.pure)
      realtimeFetch <- f.transport
        .fetch(rtFeed, Some(store), "generation-a")
        .use(IO.pure)
      requests <- f.requests.get
      _ <- store.closeContext("generation-a")
      storeCounts <- store.stateCounts
    yield
      assert(first.isInstanceOf[KrakowTransportResult.Modified])
      assert(second.isInstanceOf[KrakowTransportResult.NotModified])
      assert(otherFeed.isInstanceOf[KrakowTransportResult.Modified])
      assert(otherGeneration.isInstanceOf[KrakowTransportResult.Modified])
      assert(realtimeFetch.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(storeCounts, (0, 0, 0))
      assertEquals(requests.size, 5)
      assertEquals(requestHeader(requests(0), "If-None-Match"), None)
      assertEquals(
        requestHeader(requests(1), "If-None-Match"),
        Some("\"version-a\"")
      )
      assertEquals(
        requestHeader(requests(1), "If-Modified-Since"),
        Some("Sat, 19 Dec 2026 11:00:00 GMT")
      )
      assertEquals(requestHeader(requests(2), "If-None-Match"), None)
      assertEquals(requestHeader(requests(3), "If-None-Match"), None)
      assertEquals(requestHeader(requests(4), "If-None-Match"), None)
  }

  test("validator contexts isolate, release and reject stale acceptance") {
    val acceptedA = KrakowResponseValidators(Some("\"a\""), None)
    val acceptedB = KrakowResponseValidators(Some("\"b\""), None)
    for
      store <- KrakowValidatorStore.create[IO]
      initial <- store.stateCounts
      _ <- store.openContext("context-a")
      _ <- store.openContext("context-b")
      tokenA <- store.begin(staticFeed, "generation", "context-a")
      tokenB <- store.begin(staticFeed, "generation", "context-b")
      _ <- store.commitAccepted(
        staticFeed,
        "generation",
        "context-a",
        tokenA,
        acceptedA
      )
      _ <- store.commitAccepted(
        staticFeed,
        "generation",
        "context-b",
        tokenB,
        acceptedB
      )
      activeCounts <- store.stateCounts
      _ <- store.closeContext("context-a")
      _ <- store.commitAccepted(
        staticFeed,
        "generation",
        "context-a",
        tokenA,
        KrakowResponseValidators(Some("\"stale\""), None)
      )
      releasedValue <- store.current(staticFeed, "generation", "context-a")
      retainedValue <- store.current(staticFeed, "generation", "context-b")
      afterOneRelease <- store.stateCounts
      _ <- store.closeContext("context-b")
      afterBothReleased <- store.stateCounts
      _ <- (0 until 8).toList.traverse_ { index =>
        val contextId = s"sequential-$index"
        for
          _ <- store.openContext(contextId)
          token <- store.begin(staticFeed, "generation", contextId)
          _ <- store.commitAccepted(
            staticFeed,
            "generation",
            contextId,
            token,
            acceptedA
          )
          _ <- store.closeContext(contextId)
          counts <- store.stateCounts
          _ <- IO(assertEquals(counts, (0, 0, 0)))
        yield ()
      }
      finalCounts <- store.stateCounts
    yield
      assertEquals(initial, (0, 0, 0))
      assertEquals(activeCounts, (2, 2, 2))
      assertEquals(releasedValue, None)
      assertEquals(retainedValue, Some(acceptedB))
      assertEquals(afterOneRelease, (1, 1, 1))
      assertEquals(afterBothReleased, (0, 0, 0))
      assertEquals(finalCounts, (0, 0, 0))
  }

  test("304 without usable baseline triggers one bounded unconditional fetch") {
    for
      count <- Ref.of[IO, Int](0)
      f <- fixture { _ =>
        count.getAndUpdate(_ + 1).flatMap { previous =>
          if previous == 0 then
            IO.pure(Response[IO](status = Status.NotModified))
          else IO.pure(response(zip))
        }
      }
      result <- fetch(f)
      requests <- f.requests.get
    yield
      assert(result.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(requests.size, 2)
      assert(requests.forall(requestHeader(_, "If-None-Match").isEmpty))
  }

  test("cancellation closes the response and releases its operation permit") {
    for
      started <- Deferred[IO, Unit]
      released <- Ref.of[IO, Int](0)
      count <- Ref.of[IO, Int](0)
      f <- fixture { _ =>
        count.getAndUpdate(_ + 1).flatMap { previous =>
          if previous == 0 then
            IO.pure(
              Response[IO](status = Status.Ok).withBodyStream(
                (Stream.eval(started.complete(()).void).drain ++
                  Stream.never[IO].covaryOutput[Byte])
                  .onFinalize(released.update(_ + 1))
              )
            )
          else IO.pure(response(realtime))
        }
      }
      fiber <- f.transport.fetch(rtFeed).use(IO.pure).start
      _ <- started.get
      _ <- fiber.cancel
      finalized <- released.get
      next <- f.transport.fetch(rtFeed).use(IO.pure)
      requests <- f.requests.get
    yield
      assertEquals(finalized, 1)
      assert(next.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(requests.size, 2)
  }

  test("the global permit remains owned through downstream Resource use") {
    for
      thirdStarted <- Deferred[IO, Unit]
      requests <- Ref.of[IO, Int](0)
      transport <- KrakowHttpTransport.injected(
        Client[IO] { _ =>
          Resource.eval(
            requests.getAndUpdate(_ + 1).flatMap { previous =>
              if previous >= 2 then
                thirdStarted.complete(()).as(response(realtime))
              else IO.pure(response(realtime))
            }
          )
        },
        GtfsLimits.defaults,
        settings,
        IO.pure(fixedNow),
        _ => IO.unit,
        IO.pure
      )
      (_, releaseFirst) <- transport.fetch(rtFeed).allocated
      (_, releaseSecond) <- transport.fetch(rtFeed).allocated
      third <- transport.fetch(rtFeed).use(IO.pure).start
      beforeRelease <- IO.race(thirdStarted.get, IO.sleep(100.millis))
      _ <- releaseFirst
      _ <- thirdStarted.get
      thirdResult <- third.joinWithNever
      _ <- releaseSecond
      count <- requests.get
    yield
      assert(
        beforeRelease.isRight,
        "third request should wait while both permits are owned"
      )
      assert(thirdResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(count, 3)
  }

  test("at most one static ZIP response is buffered at a time") {
    for
      secondStarted <- Deferred[IO, Unit]
      requests <- Ref.of[IO, Int](0)
      transport <- KrakowHttpTransport.injected(
        Client[IO] { _ =>
          Resource.eval(
            requests.getAndUpdate(_ + 1).flatMap { previous =>
              if previous == 0 then IO.pure(response(zip))
              else secondStarted.complete(()).as(response(zip))
            }
          )
        },
        GtfsLimits.defaults,
        settings,
        IO.pure(fixedNow),
        _ => IO.unit,
        IO.pure
      )
      (_, releaseFirst) <- transport.fetch(staticFeed).allocated
      second <- transport.fetch(staticFeed).use(IO.pure).start
      beforeRelease <- IO.race(secondStarted.get, IO.sleep(100.millis))
      _ <- releaseFirst
      _ <- secondStarted.get
      result <- second.joinWithNever
      count <- requests.get
    yield
      assert(
        beforeRelease.isRight,
        "second static download must wait for the first body consumer"
      )
      assert(result.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(count, 2)
  }

  test("queued permit acquisition expires before any late GET") {
    val short = settings.copy(
      realtimeAttemptTimeout = 100.millis,
      realtimeOperationTimeout = 150.millis
    )
    for
      requests <- Ref.of[IO, Int](0)
      transport <- KrakowHttpTransport.injected(
        Client[IO] { _ =>
          Resource.eval(requests.update(_ + 1).as(response(realtime)))
        },
        GtfsLimits.defaults,
        short,
        IO.pure(fixedNow),
        _ => IO.unit,
        IO.pure
      )
      (_, releaseFirst) <- transport.fetch(rtFeed).allocated
      (_, releaseSecond) <- transport.fetch(rtFeed).allocated
      queued <- transport.fetch(rtFeed).use(IO.pure).start
      _ <- awaitAdmitted(transport, 3)
      expired <- queued.joinWithNever
      beforeRelease <- requests.get
      _ <- releaseFirst
      _ <- releaseSecond
      afterRelease <- requests.get
    yield
      assert(expired match
        case KrakowTransportResult.Failed(_: ProviderError.Timeout, stats) =>
          stats.requestCount == 0
        case _ => false)
      assertEquals(beforeRelease, 2)
      assertEquals(afterRelease, 2)
  }

  test("canceling a queued permit wait releases admission for later work") {
    for
      requests <- Ref.of[IO, Int](0)
      transport <- KrakowHttpTransport.injected(
        Client[IO] { _ =>
          Resource.eval(requests.update(_ + 1).as(response(realtime)))
        },
        GtfsLimits.defaults,
        settings,
        IO.pure(fixedNow),
        _ => IO.unit,
        IO.pure
      )
      (_, releaseFirst) <- transport.fetch(rtFeed).allocated
      (_, releaseSecond) <- transport.fetch(rtFeed).allocated
      queued <- transport.fetch(rtFeed).use(IO.pure).start
      _ <- awaitAdmitted(transport, 3)
      cancellation <- queued.cancel.start
      _ <- IO.race(
        cancellation.joinWithNever,
        IO.sleep(100.millis)
      )
      beforeRelease <- requests.get
      _ <- releaseFirst
      _ <- releaseSecond
      _ <- cancellation.joinWithNever
      result <- transport
        .fetch(rtFeed)
        .use(IO.pure)
        .timeoutTo(
          2.seconds,
          IO.raiseError(
            new AssertionError("semaphore remained held after cancel")
          )
        )
      count <- requests.get
      admitted <- transport.admittedOperations
    yield
      assert(result.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(beforeRelease, 2)
      assertEquals(count, 3)
      assertEquals(admitted, 0)
  }

  test(
    "pending HTTP operations are bounded and excess requests fail without network access"
  ) {
    for
      requests <- Ref.of[IO, Int](0)
      transport <- KrakowHttpTransport.injected(
        Client[IO] { _ =>
          Resource.eval(requests.update(_ + 1).as(response(realtime)))
        },
        GtfsLimits.defaults,
        settings,
        IO.pure(fixedNow),
        _ => IO.unit,
        IO.pure
      )
      (_, releaseFirst) <- transport.fetch(rtFeed).allocated
      (_, releaseSecond) <- transport.fetch(rtFeed).allocated
      third <- transport.fetch(rtFeed).use(IO.pure).start
      fourth <- transport.fetch(rtFeed).use(IO.pure).start
      _ <- awaitAdmitted(transport, 4)
      overflow <- transport.fetch(rtFeed).use(IO.pure)
      beforeRelease <- requests.get
      _ <- releaseFirst
      _ <- releaseSecond
      thirdResult <- third.joinWithNever
      fourthResult <- fourth.joinWithNever
      afterRelease <- requests.get
    yield
      assert(overflow match
        case KrakowTransportResult
              .Failed(_: ProviderError.Unavailable, stats) =>
          stats.requestCount == 0
        case _ => false)
      assertEquals(beforeRelease, 2)
      assert(thirdResult.isInstanceOf[KrakowTransportResult.Modified])
      assert(fourthResult.isInstanceOf[KrakowTransportResult.Modified])
      assertEquals(afterRelease, 4)
  }

  test("header and body hangs become typed timeouts") {
    val short = settings.copy(
      connectAndHeadersTimeout = 100.millis,
      bodyIdleTimeout = 100.millis,
      realtimeAttemptTimeout = 200.millis,
      realtimeOperationTimeout = 1.second
    )
    for
      header <- fixture(_ => IO.never[Response[IO]], transportSettings = short)
      headerResult <- fetch(header, rtFeed)
      body <- fixture(
        _ =>
          IO.pure(
            Response[IO](status = Status.Ok).withBodyStream(Stream.never[IO])
          ),
        transportSettings = short
      )
      bodyResult <- fetch(body, rtFeed)
    yield
      assert(headerResult match
        case KrakowTransportResult.Failed(_: ProviderError.Timeout, _) => true
        case _                                                         => false)
      assert(bodyResult match
        case KrakowTransportResult.Failed(_: ProviderError.Timeout, _) => true
        case _                                                         => false)
  }
