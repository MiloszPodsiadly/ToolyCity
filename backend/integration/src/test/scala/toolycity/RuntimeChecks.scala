package toolycity

import cats.effect.{IO, Resource}
import com.comcast.ip4s.*
import fs2.Stream
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration as JavaDuration}
import org.http4s.server.Server
import scala.concurrent.duration.*

object RuntimeChecks:
  private val config = AppConfig(
    HttpConfig(host"127.0.0.1", port"0", 1.second),
    HealthConfig(200.millis, 4.seconds)
  )

  def server(
      database: DatabaseConfig,
      messaging: MessagingConfig
  ): Resource[IO, Server] =
    Main.applicationServer(
      config,
      metrics => Main.dependencies(database, messaging, metrics)
    )

  def client: Resource[IO, HttpClient] =
    Resource.fromAutoCloseable(
      IO(
        HttpClient
          .newBuilder()
          .connectTimeout(JavaDuration.ofSeconds(2))
          .build()
      )
    )

  def get(
      http: HttpClient,
      server: Server,
      path: String
  ): IO[HttpResponse[String]] =
    getAt(http, s"http://127.0.0.1:${server.address.getPort}", path)

  private def getAt(
      http: HttpClient,
      baseUrl: String,
      path: String
  ): IO[HttpResponse[String]] =
    val request = HttpRequest
      .newBuilder(URI.create(s"$baseUrl$path"))
      .timeout(JavaDuration.ofSeconds(2))
      .build()
    IO.interruptible(http.send(request, HttpResponse.BodyHandlers.ofString()))

  def compose(http: HttpClient, port: Port): IO[Unit] =
    val baseUrl = s"http://127.0.0.1:${port.value}"
    def get(path: String) = getAt(http, baseUrl, path)
    for
      liveResponse <- get("/health/live")
      _ <- IO {
        assert(liveResponse.statusCode() == 200)
        assert(liveResponse.body() == """{"status":"up"}""")
      }
      ready <- Stream
        .repeatEval(get("/health/ready"))
        .metered(150.millis)
        .find(_.statusCode() == 200)
        .compile
        .lastOrError
        .timeout(15.seconds)
      _ <- IO(assert(ready.body() == """{"status":"ready"}"""))
      apiIndex <- get("/api/v1")
      _ <- IO {
        assert(apiIndex.statusCode() == 200)
        assert(apiIndex.body().contains("\"apiVersion\":\"v1\""))
      }
      regions <- get("/api/v1/regions")
      _ <- IO {
        assert(regions.statusCode() == 200)
        assert(regions.body().contains("\"id\":\"warsaw\""))
        assert(regions.body().contains("\"id\":\"gzm\""))
      }
      openApi <- get("/api/v1/openapi.json")
      _ <- IO {
        assert(openApi.statusCode() == 200)
        assert(openApi.body().contains("/api/v1/regions/{regionId}/stream"))
        assert(openApi.body().contains("text/event-stream"))
      }
      unavailableStream <- get(
        "/api/v1/regions/warsaw/stream?bbox=20.9%2C52.1%2C21.1%2C52.3"
      )
      _ <- IO {
        assert(unavailableStream.statusCode() == 503)
        assert(unavailableStream.body().contains("evidence_unavailable"))
        assert(
          unavailableStream
            .headers()
            .firstValue("Content-Type")
            .orElse("")
            .startsWith("application/json")
        )
      }
      apiMetrics <- get("/metrics")
      _ <- IO {
        assert(apiMetrics.statusCode() == 200)
        assert(
          apiMetrics
            .body()
            .contains(
              "toolycity_api_requests_total{endpoint=\"regions\",status_class=\"2xx\"}"
            )
        )
        assert(
          apiMetrics
            .body()
            .contains(
              "toolycity_api_requests_total{endpoint=\"vehicle_stream\",status_class=\"5xx\"}"
            )
        )
      }
    yield ()

  def awaitReady(http: HttpClient, server: Server, expected: Int): IO[Unit] =
    Stream
      .repeatEval(get(http, server, "/health/ready"))
      .metered(150.millis)
      .find(_.statusCode() == expected)
      .compile
      .lastOrError
      .timeout(15.seconds)
      .map { response =>
        val expectedBody = if expected == 200 then """{"status":"ready"}"""
        else """{"status":"unavailable"}"""
        assert(response.body() == expectedBody)
      }

  def live(http: HttpClient, server: Server): IO[Unit] =
    get(http, server, "/health/live").map { response =>
      assert(response.statusCode() == 200)
      assert(response.body() == """{"status":"up"}""")
    }
