package toolycity.api

import cats.effect.IO
import cats.syntax.all.*
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.ApiGatewayConfig

class ApiRequestAdmissionSuite extends CatsEffectSuite:
  private def config(
      maxConcurrentRequests: Int = 1,
      maxRequestsPerSecond: Int = 1000,
      maxRequestsPerPeerPerSecond: Int = 1000,
      maxRateLimitPeers: Int = 16
  ) =
    ApiGatewayConfig(
      1.second,
      2.seconds,
      1,
      1,
      1,
      1,
      maxConcurrentRequests,
      maxRequestsPerSecond,
      maxRequestsPerPeerPerSecond,
      maxRateLimitPeers,
      320L * 1024L * 1024L
    )

  test(
    "concurrent request slots are released after completion and saturation"
  ) {
    ApiRequestAdmission.resource(config()).use { admission =>
      for
        (first, saturated) <- admission.request(Some("127.0.0.1")).use {
          first =>
            admission
              .request(Some("127.0.0.1"))
              .use(saturated => IO.pure(first -> saturated))
        }
        recovered <- admission.request(Some("127.0.0.1")).use(IO.pure)
      yield
        assert(first)
        assert(!saturated)
        assert(recovered)
    }
  }

  test("request slot resource releases after cancellation of route work") {
    ApiRequestAdmission.resource(config()).use { admission =>
      for
        entered <- cats.effect.Deferred[IO, Unit]
        request <- admission
          .request(Some("127.0.0.1"))
          .use { admitted =>
            IO(assert(admitted)) *> entered.complete(()) *> IO.never[Unit]
          }
          .start
        _ <- entered.get
        whileActive <- admission
          .request(Some("127.0.0.1"))
          .use(IO.pure)
        _ <- request.cancel
        afterCancellation <- admission
          .request(Some("127.0.0.1"))
          .use(IO.pure)
      yield
        assert(!whileActive)
        assert(afterCancellation)
    }
  }

  test("global and per-peer request-start ceilings reject the next request") {
    for
      global <- ApiRequestAdmission
        .resource(
          config(maxConcurrentRequests = 4, maxRequestsPerSecond = 1)
        )
        .use { admission =>
          admission.request(Some("peer-a")).use { first =>
            admission
              .request(Some("peer-b"))
              .use(second => IO.pure(first -> second))
          }
        }
      perPeer <- ApiRequestAdmission
        .resource(
          config(
            maxConcurrentRequests = 4,
            maxRequestsPerSecond = 10,
            maxRequestsPerPeerPerSecond = 1
          )
        )
        .use { admission =>
          admission.request(Some("peer-a")).use { first =>
            for
              second <- admission.request(Some("peer-a")).use(IO.pure)
              independentPeer <- admission
                .request(Some("peer-b"))
                .use(IO.pure)
            yield (first, second, independentPeer)
          }
        }
    yield
      assertEquals(global, (true, false))
      assertEquals(perPeer, (true, false, true))
  }

  test("distinct peers fall into a bounded overflow bucket") {
    ApiRequestAdmission
      .resource(
        config(
          maxConcurrentRequests = 4,
          maxRequestsPerSecond = 100,
          maxRequestsPerPeerPerSecond = 1,
          maxRateLimitPeers = 16
        )
      )
      .use { admission =>
        for
          _ <- (1 to 15).toList.traverse_ { index =>
            admission
              .request(Some(s"peer-$index"))
              .use(admitted => IO(assert(admitted)))
          }
          firstOverflowPeer <- admission
            .request(Some("peer-16"))
            .use(IO.pure)
          secondOverflowPeer <- admission
            .request(Some("peer-17"))
            .use(IO.pure)
        yield
          assert(firstOverflowPeer)
          assert(!secondOverflowPeer)
      }
  }
