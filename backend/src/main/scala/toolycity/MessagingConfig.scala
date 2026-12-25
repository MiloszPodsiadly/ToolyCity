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
    cache: CacheConfig,
    realtimeProcessingEnabled: Boolean = false,
    topicReplicationFactor: Short = 1.toShort
)

final case class KafkaTopicInitializationConfig(
    broker: SocketAddress[Host],
    replicationFactor: Short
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
  private val replicationFactorDecoder =
    ConfigDecoder[String].mapOption("replication factor between 1 and 3") {
      value =>
        value.toIntOption
          .filter(factor => factor >= 1 && factor <= 3)
          .map(_.toShort)
    }
  private val booleanDecoder =
    ConfigDecoder[String].mapOption("true or false") { value =>
      value.toLowerCase(java.util.Locale.ROOT) match
        case "true"  => Some(true)
        case "false" => Some(false)
        case _       => None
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

    (
      address("KAFKA"),
      cache,
      env("TOOLYCITY_REALTIME_PROCESSING_ENABLED")
        .default("false")
        .as(using booleanDecoder.redacted),
      topicReplicationFactor
    ).parMapN(MessagingConfig.apply).load[IO]

  def loadKafkaTopicInitialization: IO[KafkaTopicInitializationConfig] =
    (
      address("KAFKA"),
      topicReplicationFactor
    ).parMapN(KafkaTopicInitializationConfig.apply).load[IO]

  private def topicReplicationFactor =
    env("TOOLYCITY_KAFKA_TOPIC_REPLICATION_FACTOR")
      .default("1")
      .as(using replicationFactorDecoder.redacted)
