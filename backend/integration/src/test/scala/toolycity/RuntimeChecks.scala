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
    Main.server(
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
    val request = HttpRequest
      .newBuilder(
        URI.create(s"http://127.0.0.1:${server.address.getPort}$path")
      )
      .timeout(JavaDuration.ofSeconds(2))
      .build()
    IO.interruptible(http.send(request, HttpResponse.BodyHandlers.ofString()))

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
