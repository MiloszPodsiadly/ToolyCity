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
      1,
      1,
      1,
      maxConcurrentRequests,
      maxRequestsPerSecond,
      maxRequestsPerPeerPerSecond,
      maxRateLimitPeers
    )

  test(
    "concurrent request slots are released after completion and saturation"
  ) {
    ApiRequestAdmission.resource(config()).use { admission =>
      for
        first <- admission.acquire(Some("127.0.0.1"))
        saturated <- admission.acquire(Some("127.0.0.1"))
        _ <- admission.release
        recovered <- admission.acquire(Some("127.0.0.1"))
        _ <- admission.release
      yield
        assert(first)
        assert(!saturated)
        assert(recovered)
    }
  }

  test("global and per-peer request-start ceilings reject the next request") {
    for
      global <- ApiRequestAdmission
        .resource(
          config(maxConcurrentRequests = 4, maxRequestsPerSecond = 1)
        )
        .use { admission =>
          for
            first <- admission.acquire(Some("peer-a"))
            second <- admission.acquire(Some("peer-b"))
            _ <- admission.release
          yield (first, second)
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
          for
            first <- admission.acquire(Some("peer-a"))
            second <- admission.acquire(Some("peer-a"))
            independentPeer <- admission.acquire(Some("peer-b"))
            _ <- admission.release *> admission.release
          yield (first, second, independentPeer)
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
            admission.acquire(Some(s"peer-$index")).flatMap { admitted =>
              IO(assert(admitted)) *> admission.release
            }
          }
          firstOverflowPeer <- admission.acquire(Some("peer-16"))
          secondOverflowPeer <- admission.acquire(Some("peer-17"))
          _ <- admission.release
        yield
          assert(firstOverflowPeer)
          assert(!secondOverflowPeer)
      }
  }
