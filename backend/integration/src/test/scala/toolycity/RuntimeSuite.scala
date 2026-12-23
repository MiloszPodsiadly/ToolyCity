package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import ciris.Secret
import com.comcast.ip4s.{Host, Port, SocketAddress}
import munit.CatsEffectSuite
import org.testcontainers.DockerClientFactory
import scala.concurrent.duration.*

class RuntimeSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test(
    "real readiness follows initialization, dependency outages, recovery and backend restart"
  ) {
    val infrastructure = (
      IntegrationServices.postgres,
      IntegrationServices.kafka,
      IntegrationServices.redis,
      RuntimeChecks.client
    ).parTupled

    infrastructure.use { (postgres, kafka, redis, http) =>
      val (cacheContainer, cacheConfig) = redis
      val broker = SocketAddress(
        Host.fromString(kafka.getHost).get,
        Port.fromInt(kafka.getMappedPort(9092)).get
      )
      val messaging = MessagingConfig(
        broker,
        cacheConfig,
        realtimeProcessingEnabled = true
      )
      val config = postgres.database
      val app = RuntimeChecks.server(config, messaging)
      val migrate = IntegrationServices.migrate(postgres)
      val redisUnavailable = Resource.make(IO.blocking {
        DockerClientFactory
          .instance()
          .client()
          .pauseContainerCmd(cacheContainer.getContainerId)
          .exec()
      })(_ =>
        IO.blocking {
          DockerClientFactory
            .instance()
            .client()
            .unpauseContainerCmd(cacheContainer.getContainerId)
            .exec()
        }.void
      )
      val postgresUnavailable = Resource.make(IO.blocking {
        DockerClientFactory
          .instance()
          .client()
          .pauseContainerCmd(postgres.container.getContainerId)
          .exec()
      })(_ =>
        IO.blocking {
          DockerClientFactory
            .instance()
            .client()
            .unpauseContainerCmd(postgres.container.getContainerId)
            .exec()
        }.void
      )

      for
        beforeHealth <- Broker.admin(broker.toString).use(_.listTopics.names)
        _ = assertEquals(
          beforeHealth.intersect(KafkaTopicLifecycle.topicNames),
          Set.empty[String]
        )
        _ <- app.use(server =>
          RuntimeChecks
            .live(http, server) *> RuntimeChecks.awaitReady(http, server, 503)
        )
        afterHealth <- Broker.admin(broker.toString).use(_.listTopics.names)
        _ = assertEquals(
          afterHealth.intersect(KafkaTopicLifecycle.topicNames),
          KafkaTopicLifecycle.topicNames
        )
        first <- migrate
        _ = assertEquals(first, 29)
        _ <- app.use { server =>
          for
            _ <- RuntimeChecks.awaitReady(http, server, 200)
            _ <- redisUnavailable.use(_ =>
              RuntimeChecks.awaitReady(http, server, 503) *> RuntimeChecks.live(
                http,
                server
              )
            )
            _ <- RuntimeChecks.awaitReady(http, server, 200)
            _ <- postgresUnavailable.use { _ =>
              for
                _ <- RuntimeChecks.awaitReady(http, server, 503) *>
                  RuntimeChecks.live(http, server)
                unavailableMetrics <- RuntimeChecks.get(
                  http,
                  server,
                  "/metrics"
                )
                _ = assert(
                  unavailableMetrics
                    .body()
                    .contains(
                      "toolycity_dependency_up{dependency=\"postgres\"} 0"
                    )
                )
                _ = assert(
                  unavailableMetrics
                    .body()
                    .matches(
                      "(?s).*toolycity_db_transactions_total\\{outcome=\"failure\"\\} [1-9][0-9]*.*"
                    )
                )
              yield ()
            }
            _ <- RuntimeChecks.awaitReady(http, server, 200)
            metrics <- RuntimeChecks.get(http, server, "/metrics")
            _ = assertEquals(metrics.statusCode(), 200)
            _ = assert(
              metrics
                .body()
                .contains("toolycity_dependency_up{dependency=\"redis\"} 1")
            )
            _ = assert(
              metrics
                .body()
                .matches(
                  "(?s).*toolycity_db_transactions_total\\{outcome=\"success\"\\} [1-9][0-9]*.*"
                )
            )
            _ = assert(
              metrics.body().contains("toolycity_hikari_connections_maximum 4")
            )
            _ = assert(
              metrics
                .body()
                .contains(
                  "toolycity_http_request_duration_seconds_count{route=\"ready\"}"
                )
            )
            _ = assert(!metrics.body().contains(cacheConfig.password.value))
          yield ()
        }
        returned <- migrate
        _ = assertEquals(returned, 0)
        _ <- app.use(server => RuntimeChecks.awaitReady(http, server, 200))
        incorrect = messaging.copy(cache =
          cacheConfig.copy(password = Secret("invalid-test-password"))
        )
        failure <- RuntimeChecks
          .server(config, incorrect)
          .use(_ => IO.unit)
          .attempt
        _ = assertEquals(
          failure.left.toOption.map(_.getMessage),
          Some("Redis connection failed")
        )
      yield ()
    }
  }
