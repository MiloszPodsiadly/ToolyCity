package toolycity.realtime

import cats.effect.{IO, Ref}
import cats.effect.std.Mutex
import cats.syntax.all.*
import scala.concurrent.duration.*

private[realtime] final class BoundedTtlCache[K, V] private (
    capacity: Int,
    ttl: FiniteDuration,
    clock: IO[FiniteDuration],
    loader: K => IO[Option[V]],
    entries: Ref[IO, Map[K, BoundedTtlCache.Entry[V]]],
    loadMutex: Mutex[IO]
):
  def get(key: K): IO[Option[V]] =
    clock.flatMap { now =>
      entries.get.flatMap(_.get(key) match
        case Some(entry) if entry.expiresAt > now => IO.pure(Some(entry.value))
        case _                                    =>
          loadMutex.lock.surround {
            clock.flatMap { refreshedAt =>
              entries.get.flatMap(_.get(key) match
                case Some(entry) if entry.expiresAt > refreshedAt =>
                  IO.pure(Some(entry.value))
                case _ => loadAndRemember(key, refreshedAt))
            }
          })
    }

  def refresh(key: K): IO[Option[V]] =
    loadMutex.lock.surround(clock.flatMap(loadAndRemember(key, _)))

  private def loadAndRemember(
      key: K,
      now: FiniteDuration
  ): IO[Option[V]] =
    loader(key).flatTap {
      case None        => IO.unit
      case Some(value) =>
        val entry = BoundedTtlCache.Entry(value, now + ttl)
        entries.update { current =>
          val fresh = current.filter(_._2.expiresAt > now)
          val bounded =
            if fresh.contains(key) || fresh.size < capacity then fresh
            else fresh - fresh.minBy(_._2.expiresAt)._1
          bounded.updated(key, entry)
        }
    }

private[realtime] object BoundedTtlCache:
  private final case class Entry[V](value: V, expiresAt: FiniteDuration)

  def create[K, V](
      capacity: Int,
      ttl: FiniteDuration,
      clock: IO[FiniteDuration],
      loader: K => IO[Option[V]]
  ): IO[BoundedTtlCache[K, V]] =
    if capacity <= 0 || ttl <= Duration.Zero || clock == null || loader == null
    then IO.raiseError(new IllegalArgumentException("cache limits are invalid"))
    else
      (Ref.of[IO, Map[K, Entry[V]]](Map.empty), Mutex[IO]).mapN {
        (entries, loadMutex) =>
          new BoundedTtlCache(capacity, ttl, clock, loader, entries, loadMutex)
      }
