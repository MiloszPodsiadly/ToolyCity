package toolycity.gtfs

import cats.effect.{Async, Resource}
import cats.syntax.all.*
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.*

/** A process-wide gate shared by Static and Realtime parser invocations. */
private[toolycity] object GtfsParserConcurrency:
  private val capacity = new Semaphore(2, true)

  private[gtfs] def waitingCount: Int = capacity.getQueueLength

  private[toolycity] final class CapacityDeadlineExceeded
      extends RuntimeException("GTFS capacity wait exceeded its time limit")

  def permit[F[_]: Async](
      maximum: Int,
      wait: FiniteDuration = 30.minutes
  ): Resource[F, Unit] =
    val F = summon[Async[F]]
    val permits = maximum match
      case 1 => 2
      case 2 => 1
      case _ => 0
    if permits == 0 || wait <= Duration.Zero then
      Resource.eval(
        F.raiseError(
          new IllegalArgumentException("invalid GTFS capacity limit")
        )
      )
    else
      Resource.suspend(F.delay {
        val acquired = new AtomicBoolean(false)
        val releaseIfAcquired = F.delay {
          if acquired.compareAndSet(true, false) then capacity.release(permits)
        }
        val acquire = F
          .interruptibleMany {
            val obtained = capacity.tryAcquire(
              permits,
              wait.toNanos,
              TimeUnit.NANOSECONDS
            )
            if obtained then acquired.set(true)
            obtained
          }
          .flatMap {
            case true  => F.unit
            case false => F.raiseError(new CapacityDeadlineExceeded)
          }
          .handleErrorWith(error => releaseIfAcquired *> F.raiseError(error))
        Resource.makeFull[F, Unit] { poll =>
          F.onCancel(poll(acquire), releaseIfAcquired)
        }(_ => releaseIfAcquired)
      })
