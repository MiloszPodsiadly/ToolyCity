package toolycity.provider.krakow

import cats.effect.{Async, IO, Resource}
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.*

/** Process-wide ownership for buffered Krakow static schedule archives. */
private[krakow] object KrakowStaticArchiveAdmission:
  private val MaxAdmittedOperations = 4
  private val capacity = new java.util.concurrent.Semaphore(1, true)
  private val admitted = new AtomicInteger(0)

  private[krakow] final class CapacityDeadlineExceeded
      extends RuntimeException("Krakow static archive admission timed out")
  private[krakow] final class AdmissionCapacityExceeded
      extends RuntimeException("Krakow static archive admission is full")

  private[krakow] def waitingCount: Int = capacity.getQueueLength
  private[krakow] def admittedCount: Int = admitted.get()

  def permit(wait: FiniteDuration): Resource[IO, Unit] =
    if wait <= Duration.Zero then
      Resource.eval(IO.raiseError(new CapacityDeadlineExceeded))
    else
      admissionPermit.flatMap {
        case false =>
          Resource.eval(IO.raiseError(new AdmissionCapacityExceeded))
        case true => semaphorePermit(wait)
      }

  private def admissionPermit: Resource[IO, Boolean] =
    Resource.make(
      IO.delay {
        var acquired = false
        var decided = false
        while !decided do
          val current = admitted.get()
          if current >= MaxAdmittedOperations then decided = true
          else if admitted.compareAndSet(current, current + 1) then
            acquired = true
            decided = true
        acquired
      }
    )(acquired =>
      if acquired then IO.delay(admitted.decrementAndGet()).void else IO.unit
    )

  private def semaphorePermit(wait: FiniteDuration): Resource[IO, Unit] =
    Resource.suspend(IO.delay {
      val acquired = new AtomicBoolean(false)
      val releaseIfAcquired = IO.delay {
        if acquired.compareAndSet(true, false) then capacity.release()
      }
      val acquire = IO
        .interruptibleMany {
          val obtained = capacity.tryAcquire(
            wait.toNanos,
            TimeUnit.NANOSECONDS
          )
          if obtained then acquired.set(true)
          obtained
        }
        .flatMap {
          case true  => IO.unit
          case false => IO.raiseError(new CapacityDeadlineExceeded)
        }
        .handleErrorWith(error => releaseIfAcquired *> IO.raiseError(error))
      Resource.makeFull[IO, Unit] { poll =>
        Async[IO].onCancel(poll(acquire), releaseIfAcquired)
      }(_ => releaseIfAcquired)
    })
