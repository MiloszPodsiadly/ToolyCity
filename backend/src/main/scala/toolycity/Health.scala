package toolycity

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.{Encoder, Json}
import org.http4s.{EntityEncoder, HttpRoutes}
import org.http4s.circe.*
import org.http4s.dsl.io.*
import scala.concurrent.duration.*

enum Dependency:
  case Postgres, Kafka, Redis

object Health:
  private enum Status(val value: String):
    case Live extends Status("up")
    case Ready extends Status("ready")
    case Unavailable extends Status("unavailable")

  private given Encoder[Status] = Encoder.instance { status =>
    Json.obj("status" -> Json.fromString(status.value))
  }

  private given EntityEncoder[IO, Status] = jsonEncoderOf[IO, Status]

  def routes(
      isReady: IO[Boolean],
      metrics: Option[RuntimeMetrics] = None
  ): HttpRoutes[IO] =
    def observed[A](name: String)(response: IO[A]): IO[A] =
      metrics.fold(response)(_.request(name)(response))

    HttpRoutes.of[IO] {
      case GET -> Root / "health" / "live" =>
        observed("live")(Ok(Status.Live: Status))
      case GET -> Root / "health" / "ready" =>
        observed("ready")(
          isReady.ifM(
            Ok(Status.Ready: Status),
            ServiceUnavailable(Status.Unavailable: Status)
          )
        )
    }

  def monitor(
      config: HealthConfig,
      checks: Map[Dependency, IO[Boolean]],
      observe: List[ProbeSample] => IO[Unit] = _ => IO.unit
  ): Resource[IO, IO[Boolean]] =
    val maxAge = config.interval + config.timeout * 2
    val refresh = Dependency.values.toList
      .parTraverse { dependency =>
        checks
          .get(dependency)
          .fold(IO.pure(false)) { check =>
            check
              .timeoutTo(config.timeout, IO.pure(false))
              .handleError(_ => false)
          }
          .timed
          .map((elapsed, up) => ProbeSample(dependency, up, elapsed))
      }

    for
      lastSuccess <- Resource.eval(Ref.of[IO, Option[FiniteDuration]](None))
      sample = refresh.flatMap { samples =>
        observe(samples) *> IO.monotonic.flatMap { now =>
          lastSuccess.set(Option.when(samples.forall(_.up))(now))
        }
      }
      _ <- Resource.eval(sample)
      _ <- Stream
        .fixedDelay[IO](config.interval)
        .evalMap(_ => sample)
        .compile
        .drain
        .background
    yield (IO.monotonic, lastSuccess.get).mapN { (now, latest) =>
      latest.exists(timestamp => now - timestamp <= maxAge)
    }
