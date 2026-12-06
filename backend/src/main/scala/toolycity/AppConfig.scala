package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.{ConfigDecoder, ConfigValue, Effect, env}
import com.comcast.ip4s.{Host, Port}
import scala.concurrent.duration.*

final case class HttpConfig(
    host: Host,
    port: Port,
    shutdownTimeout: FiniteDuration
)
final case class HealthConfig(
    interval: FiniteDuration,
    timeout: FiniteDuration
):
  def maxSampleAge: FiniteDuration = interval + timeout
final case class AppConfig(http: HttpConfig, health: HealthConfig)

object AppConfig:
  private[toolycity] type Source = String => ConfigValue[Effect, String]

  private given ConfigDecoder[String, Host] =
    ConfigDecoder[String].mapOption("host")(Host.fromString)

  private given ConfigDecoder[String, Port] =
    ConfigDecoder[String, Int].mapOption("port between 1 and 65535")(parsePort)

  private[toolycity] def parsePort(value: Int): Option[Port] =
    Option.when(value > 0)(value).flatMap(Port.fromInt)

  private val durationMillis =
    ConfigDecoder[String, Int].mapOption("milliseconds between 1 and 60000") {
      value =>
        Option.when(value >= 1 && value <= 60000)(value.millis)
    }

  def load: IO[AppConfig] = loadFrom(env)

  private[toolycity] def loadFrom(source: Source): IO[AppConfig] =
    def setting[A](key: String, default: String)(using
        decoder: ConfigDecoder[String, A]
    ) =
      source(s"TOOLYCITY_$key").default(default).as(using decoder.redacted)

    val http = (
      setting[Host]("HTTP_HOST", "127.0.0.1"),
      setting[Port]("HTTP_PORT", "8080"),
      setting("HTTP_SHUTDOWN_MS", "5000")(using durationMillis)
    ).parMapN(HttpConfig.apply)

    val health = (
      setting("HEALTH_INTERVAL_MS", "2000")(using durationMillis),
      setting("HEALTH_TIMEOUT_MS", "2500")(using durationMillis)
    ).parMapN(HealthConfig.apply)

    (http, health).parMapN(AppConfig.apply).load[IO]
