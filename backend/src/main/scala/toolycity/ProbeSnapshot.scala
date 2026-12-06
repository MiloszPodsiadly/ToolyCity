package toolycity

import cats.effect.{IO, Ref}
import scala.concurrent.duration.*

private[toolycity] final case class ProbeSample(
    dependency: Dependency,
    up: Boolean,
    duration: FiniteDuration,
    sampledAt: FiniteDuration
)

private[toolycity] object ProbeFreshness:
  def isFresh(
      sample: ProbeSample,
      now: FiniteDuration,
      maxAge: FiniteDuration
  ): Boolean =
    val age = now - sample.sampledAt
    age >= Duration.Zero && age <= maxAge

  def ageSeconds(sample: ProbeSample, now: FiniteDuration): Double =
    val age = now - sample.sampledAt
    if age < Duration.Zero then Double.NaN
    else age.toNanos.toDouble / 1e9

private[toolycity] final class ProbeSnapshot private (
    samples: Ref[IO, Map[Dependency, ProbeSample]],
    val maxAge: FiniteDuration,
    private val clock: IO[FiniteDuration]
):
  def record(updated: List[ProbeSample]): IO[Unit] =
    samples.update(_ ++ updated.map(sample => sample.dependency -> sample))

  def current: IO[(FiniteDuration, Map[Dependency, ProbeSample])] =
    clock.flatMap(now => samples.get.map(now -> _))

  def ready: IO[Boolean] = current.map { (now, latest) =>
    Dependency.values.forall { dependency =>
      latest
        .get(dependency)
        .exists(sample =>
          sample.up && ProbeFreshness.isFresh(sample, now, maxAge)
        )
    }
  }

  def timestamp: IO[FiniteDuration] = clock

private[toolycity] object ProbeSnapshot:
  def create(
      maxAge: FiniteDuration,
      clock: IO[FiniteDuration] = IO.monotonic
  ): IO[ProbeSnapshot] =
    Ref
      .of[IO, Map[Dependency, ProbeSample]](Map.empty)
      .map(new ProbeSnapshot(_, maxAge, clock))
