package toolycity.gtfs

import cats.effect.{Async, Resource}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Semaphore

/** A process-wide gate shared by Static and Realtime parser invocations. */
private[toolycity] object GtfsParserConcurrency:
  private val gates = new ConcurrentHashMap[Int, Semaphore]()

  def permit[F[_]: Async](maximum: Int): Resource[F, Unit] =
    val F = summon[Async[F]]
    val gate =
      gates.computeIfAbsent(maximum, count => new Semaphore(count, true))
    Resource.make(F.interruptibleMany(gate.acquire()))(_ =>
      F.delay(gate.release())
    )
