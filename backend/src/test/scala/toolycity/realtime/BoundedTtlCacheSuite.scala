package toolycity.realtime

import cats.effect.{Deferred, IO, Ref}
import munit.CatsEffectSuite
import scala.concurrent.duration.*

final class BoundedTtlCacheSuite extends CatsEffectSuite:
  test("cached values reload after their monotonic TTL expires") {
    for
      now <- Ref.of[IO, FiniteDuration](0.nanos)
      loads <- Ref.of[IO, Int](0)
      cache <- BoundedTtlCache.create[String, String](
        capacity = 4,
        ttl = 1.second,
        clock = now.get,
        loader =
          key => loads.updateAndGet(_ + 1).map(count => Some(s"$key-$count"))
      )
      first <- cache.get("provider")
      cached <- cache.get("provider")
      _ <- now.set(1.second)
      refreshed <- cache.get("provider")
      count <- loads.get
    yield
      assertEquals(first, Some("provider-1"))
      assertEquals(cached, first)
      assertEquals(refreshed, Some("provider-2"))
      assertEquals(count, 2)
  }

  test("concurrent cache misses share one metadata load") {
    for
      entered <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      loads <- Ref.of[IO, Int](0)
      cache <- BoundedTtlCache.create[String, String](
        capacity = 4,
        ttl = 1.second,
        clock = IO.pure(0.nanos),
        loader = key =>
          loads.updateAndGet(_ + 1).flatMap { count =>
            entered.complete(()).void *> release.get.as(Some(s"$key-$count"))
          }
      )
      first <- cache.get("provider").start
      _ <- entered.get
      second <- cache.get("provider").start
      _ <- release.complete(())
      firstValue <- first.joinWithNever
      secondValue <- second.joinWithNever
      count <- loads.get
    yield
      assertEquals(firstValue, Some("provider-1"))
      assertEquals(secondValue, firstValue)
      assertEquals(count, 1)
  }

  test("missing values are not cached and provider entries remain bounded") {
    for
      calls <- Ref.of[IO, Int](0)
      cache <- BoundedTtlCache.create[String, String](
        capacity = 1,
        ttl = 1.second,
        clock = IO.pure(0.nanos),
        loader = key =>
          calls.updateAndGet(_ + 1).map { count =>
            Option.when(key != "missing")(s"$key-$count")
          }
      )
      missingFirst <- cache.get("missing")
      missingSecond <- cache.get("missing")
      _ <- cache.get("first")
      _ <- cache.get("second")
      _ <- cache.get("first")
      count <- calls.get
    yield
      assertEquals(missingFirst, None)
      assertEquals(missingSecond, None)
      assertEquals(count, 5)
  }
