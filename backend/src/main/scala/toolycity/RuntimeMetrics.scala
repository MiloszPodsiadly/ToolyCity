package toolycity

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import org.http4s.HttpRoutes
import org.http4s.dsl.io.*
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.FiniteDuration

final class RuntimeMetrics private (
    state: Ref[IO, RuntimeMetrics.State],
    logger: Logger[IO],
    snapshot: ProbeSnapshot
):
  import RuntimeMetrics.*

  def probes(samples: List[ProbeSample]): IO[Unit] =
    state
      .modify { previous =>
        val changed = samples.filter(sample =>
          previous.probes.get(sample.dependency).forall(_.up != sample.up)
        )
        val current = samples.foldLeft(previous.probes) { (probes, sample) =>
          val counters =
            probes.get(sample.dependency).fold(Timing.zero)(_.latency)
          probes.updated(
            sample.dependency,
            ProbeStatus(sample.up, counters.record(sample.duration))
          )
        }
        (previous.copy(probes = current), changed)
      }
      .flatMap(_.traverse_ { sample =>
        logger.info(s"Dependency ${sample.dependency} up=${sample.up}")
      })

  def request[A](route: String)(response: IO[A]): IO[A] =
    response.timed.flatMap { (duration, result) =>
      state
        .update { previous =>
          val timing =
            previous.requests.getOrElse(route, Timing.zero).record(duration)
          previous.copy(requests = previous.requests.updated(route, timing))
        }
        .as(result)
    }

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO] {
    case GET -> Root / "metrics" =>
      for
        (now, latest) <- snapshot.current
        metrics <- state.get
        response <- Ok(metrics.render(latest, now, snapshot.maxAge))
      yield response
  }

object RuntimeMetrics:
  private final case class Timing(count: Long, seconds: Double):
    def record(duration: FiniteDuration): Timing =
      Timing(count + 1L, seconds + duration.toNanos / 1e9)

  private object Timing:
    val zero = Timing(0L, 0.0)

  private final case class ProbeStatus(up: Boolean, latency: Timing)
  private final case class State(
      probes: Map[Dependency, ProbeStatus],
      requests: Map[String, Timing]
  ):
    def render(
        latest: Map[Dependency, ProbeSample],
        now: FiniteDuration,
        maxAge: FiniteDuration
    ): String =
      val dependencies = Dependency.values.toList.flatMap { dependency =>
        val status =
          probes.getOrElse(dependency, ProbeStatus(false, Timing.zero))
        val sample = latest.get(dependency)
        val fresh = sample.exists(ProbeFreshness.isFresh(_, now, maxAge))
        val up = sample.exists(_.up) && fresh
        val age = sample
          .map(ProbeFreshness.ageSeconds(_, now))
          .getOrElse(Double.NaN)
        val name = dependency.toString.toLowerCase(java.util.Locale.ROOT)
        val label = s"dependency=\"$name\""
        List(
          s"toolycity_dependency_up{$label} ${if up then 1 else 0}",
          s"toolycity_dependency_probe_fresh{$label} ${if fresh then 1 else 0}",
          s"toolycity_dependency_probe_age_seconds{$label} $age",
          s"toolycity_dependency_probe_duration_seconds_count{$label} ${status.latency.count}",
          s"toolycity_dependency_probe_duration_seconds_sum{$label} ${status.latency.seconds}"
        )
      }
      val http = requests.toList.sortBy(_._1).flatMap { (route, latency) =>
        val label = s"route=\"$route\""
        List(
          s"toolycity_http_request_duration_seconds_count{$label} ${latency.count}",
          s"toolycity_http_request_duration_seconds_sum{$label} ${latency.seconds}"
        )
      }
      (dependencies ++ http).mkString("", "\n", "\n")

  def create(
      logger: Logger[IO],
      snapshot: ProbeSnapshot
  ): IO[RuntimeMetrics] =
    Ref
      .of[IO, State](State(Map.empty, Map.empty))
      .map(new RuntimeMetrics(_, logger, snapshot))
