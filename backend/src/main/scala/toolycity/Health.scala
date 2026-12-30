package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.{Encoder, Json}
import org.http4s.{EntityEncoder, HttpRoutes}
import org.http4s.circe.*
import org.http4s.dsl.io.*
import scala.concurrent.duration.*

enum Dependency:
  case Postgres,
    Kafka,
    Redis,
    RealtimeConsumer,
    RealtimeProjection,
    RealtimeTripLifecycle,
    RetentionWorker,
    WarsawStaticSchedule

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
    Resource
      .eval(ProbeSnapshot.create(config.maxSampleAge))
      .flatMap(snapshot =>
        monitorUsingSnapshot(config, checks, snapshot, observe)
      )

  private[toolycity] def monitorUsingSnapshot(
      config: HealthConfig,
      checks: Map[Dependency, IO[Boolean]],
      snapshot: ProbeSnapshot,
      observe: List[ProbeSample] => IO[Unit]
  ): Resource[IO, IO[Boolean]] =
    val refresh = Dependency.values.toList
      .parTraverse { dependency =>
        val check = checks
          .get(dependency)
          .fold(IO.pure(false)) { check =>
            check
              .timeoutTo(config.timeout, IO.pure(false))
              .handleError(_ => false)
          }
        check.timed.flatMap { (elapsed, up) =>
          snapshot.timestamp.map(now =>
            ProbeSample(dependency, up, elapsed, now)
          )
        }
      }

    val sample = refresh.flatMap { samples =>
      snapshot.record(samples) *> observe(samples)
    }

    for
      _ <- Resource.eval(sample)
      _ <- Stream
        .fixedDelay[IO](config.interval)
        .evalMap(_ => sample)
        .compile
        .drain
        .background
    yield snapshot.ready
