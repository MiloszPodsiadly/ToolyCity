package toolycity.gtfs

import cats.effect.{Async, Ref, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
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

  /** A logical Static parser acquisition. The deadline starts before queueing
    * for the process-wide gate and stays tied to the Resource that owns it.
    */
  private[toolycity] final class Ownership private[gtfs] (
      private val acquired: AtomicBoolean,
      private val startedAt: FiniteDuration,
      private val budget: FiniteDuration
  ):
    private val streamActive = new AtomicBoolean(false)

    private[toolycity] def assertActive[F[_]: Async]: F[Unit] =
      Async[F].delay {
        if !acquired.get() then
          throw new IllegalStateException("GTFS parser ownership is closed")
      }

    private[toolycity] def remaining[F[_]: Async]: F[FiniteDuration] =
      Async[F].monotonic.map(now =>
        (budget - (now - startedAt)).max(Duration.Zero)
      )

    private[toolycity] def within[F[_]: Async, A](
        value: F[A],
        onTimeout: => F[A]
    ): F[A] =
      assertActive[F] *> remaining[F].flatMap { left =>
        if left <= Duration.Zero then onTimeout
        else value.timeoutTo(left, onTimeout)
      }

    private[toolycity] def withinStream[F[_]: Async, A](
        stream: Stream[F, A],
        timeoutValue: => A
    ): Stream[F, A] =
      Stream.eval(Async[F].delay(new AtomicBoolean(false))).flatMap { owned =>
        val release = Async[F].delay {
          if owned.compareAndSet(true, false) then streamActive.set(false)
        }
        val guarded = Stream
          .eval {
            assertActive[F] *> Async[F].delay {
              if !streamActive.compareAndSet(false, true) then
                throw new IllegalStateException(
                  "GTFS acquisition chunks are already being consumed"
                )
              owned.set(true)
            } *> remaining[F]
          }
          .flatMap { left =>
            if left <= Duration.Zero then Stream.emit(timeoutValue).covary[F]
            else
              Stream.eval(Ref.of[F, Boolean](false)).flatMap { completed =>
                val work = stream ++ Stream.eval(completed.set(true)).drain
                work.interruptAfter(left) ++
                  Stream.eval(completed.get).flatMap {
                    case true  => Stream.empty
                    case false => Stream.emit(timeoutValue).covary[F]
                  }
              }
          }
        guarded.onFinalize(release)
      }

  def permit[F[_]: Async](
      maximum: Int,
      wait: FiniteDuration = 30.minutes
  ): Resource[F, Ownership] =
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
        val acquire = F.monotonic
          .flatMap { startedAt =>
            F.interruptibleMany {
              val obtained = capacity.tryAcquire(
                permits,
                wait.toNanos,
                TimeUnit.NANOSECONDS
              )
              if obtained then acquired.set(true)
              obtained
            }.flatMap {
              case true  => F.pure(new Ownership(acquired, startedAt, wait))
              case false => F.raiseError(new CapacityDeadlineExceeded)
            }
          }
          .handleErrorWith(error => releaseIfAcquired *> F.raiseError(error))
        Resource.makeFull[F, Ownership] { poll =>
          F.onCancel(poll(acquire), releaseIfAcquired)
        }(_ => releaseIfAcquired)
      })
