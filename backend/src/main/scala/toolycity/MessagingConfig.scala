package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.{ConfigDecoder, Secret, env}
import com.comcast.ip4s.{Host, Port, SocketAddress}

final case class CacheConfig(
    address: SocketAddress[Host],
    password: Secret[String]
)
final case class MessagingConfig(
    broker: SocketAddress[Host],
    cache: CacheConfig
)

object MessagingConfig:
  private val hostDecoder =
    ConfigDecoder[String].mapOption("host")(Host.fromString)
  private val portDecoder = ConfigDecoder[String, Int].mapOption(
    "port between 1 and 65535"
  )(AppConfig.parsePort)
  private val passwordDecoder =
    ConfigDecoder[String].mapOption("non-empty password") { value =>
      Option.when(value.nonEmpty)(value)
    }

  private def address(service: String) = (
    env(s"TOOLYCITY_${service}_HOST")
      .default("127.0.0.1")
      .as(using hostDecoder.redacted),
    env(s"TOOLYCITY_${service}_PORT").as(using portDecoder.redacted)
  ).parMapN(SocketAddress.apply[Host])

  def load: IO[MessagingConfig] =
    val cache = (
      address("REDIS"),
      env("TOOLYCITY_REDIS_PASSWORD").as(using passwordDecoder.redacted).secret
    ).parMapN(CacheConfig.apply)

    (address("KAFKA"), cache).parMapN(MessagingConfig.apply).load[IO]
