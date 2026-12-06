package toolycity

import cats.effect.{IO, Resource}
import dev.profunktor.redis4cats.{Redis, RedisCommands}
import dev.profunktor.redis4cats.data.RedisCodec
import dev.profunktor.redis4cats.effect.Log.NoOp.*
import io.lettuce.core.{ClientOptions, SocketOptions, TimeoutOptions}
import io.lettuce.core.protocol.ProtocolVersion
import java.net.URI
import java.time.Duration

object Cache:
  def resource(
      config: CacheConfig
  ): Resource[IO, RedisCommands[IO, String, String]] =
    val timeout = Duration.ofNanos(RuntimeDeadlines.redis.toNanos)
    val options = ClientOptions
      .builder()
      .requestQueueSize(32)
      .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
      .protocolVersion(ProtocolVersion.RESP2)
      .socketOptions(SocketOptions.builder().connectTimeout(timeout).build())
      .timeoutOptions(TimeoutOptions.enabled(timeout))
      .build()

    Resource
      .eval(IO {
        new URI(
          "redis",
          s"default:${config.password.value}",
          config.address.host.toString,
          config.address.port.value,
          null,
          null,
          null
        ).toASCIIString
      })
      .flatMap(uri => Redis[IO].withOptions(uri, options, RedisCodec.Utf8))
      .handleErrorWith(_ =>
        Resource.eval(
          IO.raiseError(new IllegalStateException("Redis connection failed"))
        )
      )
