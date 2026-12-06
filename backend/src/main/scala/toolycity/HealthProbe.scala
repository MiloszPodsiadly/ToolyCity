package toolycity

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration
import scala.util.control.NonFatal

object HealthProbe:
  def main(args: Array[String]): Unit =
    val healthy =
      try
        val port =
          Option(System.getenv("TOOLYCITY_HTTP_PORT")).getOrElse("8080")
        val path = args.headOption.getOrElse("/health/live")
        val endpoint = URI.create(s"http://127.0.0.1:$port$path")
        val client = HttpClient
          .newBuilder()
          .connectTimeout(Duration.ofSeconds(1))
          .build()
        val request = HttpRequest
          .newBuilder(endpoint)
          .timeout(Duration.ofSeconds(2))
          .GET()
          .build()
        client
          .send(request, HttpResponse.BodyHandlers.discarding())
          .statusCode() == 200
      catch case NonFatal(_) => false

    if !healthy then System.exit(1)
