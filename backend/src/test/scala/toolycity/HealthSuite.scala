package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.std.Queue
import com.comcast.ip4s.*
import io.circe.Json
import munit.CatsEffectSuite
import org.http4s.{Request, Status}
import org.http4s.circe.CirceEntityDecoder.*
import org.http4s.dsl.io.*
import org.http4s.implicits.*
import org.typelevel.log4cats.slf4j.Slf4jLogger
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration as JavaDuration}
import scala.concurrent.duration.*

class HealthSuite extends CatsEffectSuite:
  private val health = HealthConfig(20.millis, 200.millis)
  private val allUp = Dependency.values.map(_ -> IO.pure(true)).toMap
  private val appConfig =
    AppConfig(HttpConfig(host"127.0.0.1", port"0", 1.second), health)

  test("liveness does not evaluate readiness") {
    val routes =
      Health.routes(IO.raiseError(new AssertionError("readiness evaluated")))
    routes.orNotFound.run(Request[IO](uri = uri"/health/live")).flatMap {
      response =>
        assertEquals(response.status, Status.Ok)
        response
          .as[Json]
          .map(body =>
            assertEquals(body, Json.obj("status" -> Json.fromString("up")))
          )
    }
  }

  test("readiness is 200 only with all registered probes passing") {
    Health.monitor(health, allUp).use { ready =>
      Health
        .routes(ready)
        .orNotFound
        .run(Request[IO](uri = uri"/health/ready"))
        .flatMap { response =>
          assertEquals(response.status, Status.Ok)
          response
            .as[Json]
            .map(body =>
              assertEquals(body, Json.obj("status" -> Json.fromString("ready")))
            )
        }
    }
  }

  test("missing, failing and timed out probes lead to a generic 503") {
    val checks = Map(
      Dependency.Postgres -> IO.raiseError[Boolean](
        new RuntimeException("sample-password")
      ),
      Dependency.Kafka -> IO.never[Boolean]
    )
    Health.monitor(health, checks).use { ready =>
      Health
        .routes(ready)
        .orNotFound
        .run(Request[IO](uri = uri"/health/ready"))
        .flatMap { response =>
          assertEquals(response.status, Status.ServiceUnavailable)
          response.as[Json].map { body =>
            assertEquals(
              body,
              Json.obj("status" -> Json.fromString("unavailable"))
            )
          }
        }
    }
  }

  test("readiness and metrics share probe status and expire stale success") {
    for
      clock <- Ref.of[IO, FiniteDuration](Duration.Zero)
      postgresUp <- Ref.of[IO, Boolean](true)
      samples <- Queue.unbounded[IO, List[ProbeSample]]
      logger <- IO.pure(
        Slf4jLogger.getLoggerFromName[IO]("toolycity-health-test")
      )
      snapshot <- ProbeSnapshot.create(health.maxSampleAge, clock.get)
      metrics <- RuntimeMetrics.create(logger, snapshot)
      checks = allUp.updated(Dependency.Postgres, postgresUp.get)
      ready <- Health
        .monitorUsingSnapshot(
          health,
          checks,
          snapshot,
          observed => metrics.probes(observed) *> samples.offer(observed)
        )
        .use { isReady =>
          def awaitPostgresStatus(up: Boolean): IO[Unit] =
            samples.take.flatMap { observed =>
              if observed.exists(sample =>
                  sample.dependency == Dependency.Postgres && sample.up == up
                )
              then IO.unit
              else awaitPostgresStatus(up)
            }

          def readyStatus: IO[Status] =
            Health
              .routes(isReady)
              .orNotFound
              .run(Request[IO](uri = uri"/health/ready"))
              .map(_.status)

          for
            _ <- samples.take
            initiallyReady <- isReady
            _ = assert(initiallyReady)
            _ <- postgresUp.set(false)
            _ <- awaitPostgresStatus(false)
            unavailable <- readyStatus
            _ = assertEquals(unavailable, Status.ServiceUnavailable)
            failedMetrics <- metrics.routes.orNotFound
              .run(Request[IO](uri = uri"/metrics"))
              .flatMap(_.bodyText.compile.string)
            _ = assert(
              failedMetrics.contains(
                "toolycity_dependency_up{dependency=\"postgres\"} 0"
              )
            )
            _ <- postgresUp.set(true)
            _ <- awaitPostgresStatus(true)
            recovered <- readyStatus
            _ = assertEquals(recovered, Status.Ok)
            result = isReady
          yield result
        }
      _ <- clock.set(health.maxSampleAge + 1.nanosecond)
      stale <- ready
      _ = assert(!stale)
      staleMetrics <- metrics.routes.orNotFound
        .run(Request[IO](uri = uri"/metrics"))
        .flatMap(_.bodyText.compile.string)
      _ = assert(
        staleMetrics.contains(
          "toolycity_dependency_up{dependency=\"postgres\"} 0"
        )
      )
      _ = assert(
        staleMetrics.contains(
          "toolycity_dependency_probe_fresh{dependency=\"postgres\"} 0"
        )
      )
    yield ()
  }

  test("closing the monitor cancels an active periodic probe") {
    for
      first <- Ref.of[IO, Boolean](true)
      entered <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      probe = first.getAndSet(false).flatMap {
        case true  => IO.pure(true)
        case false =>
          (entered.complete(()) *> IO.never[Boolean])
            .onCancel(cancelled.complete(()).void)
      }
      _ <- Health
        .monitor(
          health.copy(timeout = 10.seconds),
          allUp.updated(Dependency.Postgres, probe)
        )
        .use(_ => entered.get)
      _ <- cancelled.get
    yield ()
  }

  test("cancelling the server stops the listener and releases dependencies") {
    val client = Resource.fromAutoCloseable(
      IO(
        HttpClient
          .newBuilder()
          .connectTimeout(JavaDuration.ofSeconds(2))
          .build()
      )
    )
    client.use { http =>
      def get(port: Port) =
        val request = HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:${port.value}/health/live"))
          .timeout(JavaDuration.ofSeconds(2))
          .build()
        IO.interruptible(
          http.send(request, HttpResponse.BodyHandlers.ofString())
        )

      for
        started <- Deferred[IO, Port]
        released <- Deferred[IO, Unit]
        dependencies = Resource.make(IO.pure(allUp))(_ =>
          released.complete(()).void
        )
        _ <- Main
          .server(appConfig, dependencies)
          .use { server =>
            started.complete(
              Port.fromInt(server.address.getPort).get
            ) *> IO.never
          }
          .background
          .use { _ =>
            started.get
              .flatMap(get)
              .map(response => assertEquals(response.statusCode(), 200))
          }
        _ <- released.get
        port <- started.get
        after <- get(port).attempt
        _ = assert(after.isLeft)
      yield ()
    }
  }

  test("releases dependencies when listener startup fails") {
    for
      released <- Deferred[IO, Unit]
      _ <- Main.server(appConfig, Resource.pure(allUp)).use { active =>
        val occupied =
          appConfig.copy(http =
            appConfig.http.copy(port = Port.fromInt(active.address.getPort).get)
          )
        val dependencies =
          Resource.make(IO.pure(allUp))(_ => released.complete(()).void)
        Main
          .server(occupied, dependencies)
          .use(_ => IO.unit)
          .attempt
          .map(result => assert(result.isLeft))
      }
      _ <- released.get
    yield ()
  }
