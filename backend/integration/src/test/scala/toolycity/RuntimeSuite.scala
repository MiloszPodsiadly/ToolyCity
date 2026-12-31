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
        _ = assertEquals(first, 41)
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
        _ <- app.use { server =>
          for
            _ <- RuntimeChecks.awaitReady(http, server, 200)
            apiIndex <- RuntimeChecks.get(http, server, "/api/v1")
            _ = assertEquals(apiIndex.statusCode(), 200)
            _ = assert(apiIndex.body().contains("\"apiVersion\":\"v1\""))
            regions <- RuntimeChecks.get(http, server, "/api/v1/regions")
            _ = assertEquals(regions.statusCode(), 200)
            _ = assert(regions.body().contains("\"id\":\"warsaw\""))
            _ = assert(regions.body().contains("\"id\":\"krakow\""))
            _ = assert(regions.body().contains("\"id\":\"gdansk\""))
            _ = assert(regions.body().contains("\"id\":\"poznan\""))
            _ = assert(regions.body().contains("\"id\":\"gzm\""))
            gzmCapabilities <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/gzm/capabilities"
            )
            _ = assertEquals(gzmCapabilities.statusCode(), 200)
            _ = assert(gzmCapabilities.body().contains("\"regionId\":\"gzm\""))
            _ = assert(
              gzmCapabilities.body().contains("\"status\":\"unsupported\"")
            )
            unknownRegion <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/not-a-supported-region/capabilities"
            )
            _ = assertEquals(unknownRegion.statusCode(), 404)
            _ = assert(unknownRegion.body().contains("\"code\":\"not_found\""))
            providerStatuses <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/status/providers"
            )
            _ = assertEquals(providerStatuses.statusCode(), 200)
            _ = assert(
              providerStatuses.body().contains("warsaw-community-gtfs")
            )
            _ = assert(providerStatuses.body().contains("warsaw-open-data"))
            _ = assert(providerStatuses.body().contains("ztp-krakow"))
            invalidVehicleViewport <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/vehicles?bbox=malformed"
            )
            _ = assertEquals(invalidVehicleViewport.statusCode(), 400)
            _ = assert(
              invalidVehicleViewport.body().contains("invalid_parameter")
            )
            unavailableVehicleViewport <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/vehicles?bbox=20.9%2C52.1%2C21.1%2C52.3"
            )
            _ = assertEquals(unavailableVehicleViewport.statusCode(), 503)
            invalidVehicleStream <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/stream?bbox=malformed"
            )
            _ = assertEquals(invalidVehicleStream.statusCode(), 400)
            unavailableVehicleStream <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/stream?bbox=20.9%2C52.1%2C21.1%2C52.3"
            )
            _ = assertEquals(unavailableVehicleStream.statusCode(), 503)
            invalidVehicleId <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/vehicles/not-a-canonical-id"
            )
            _ = assertEquals(invalidVehicleId.statusCode(), 400)
            invalidStopViewport <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/stops?bbox=20.9%2C52.1%2C20.9%2C52.3"
            )
            _ = assertEquals(invalidStopViewport.statusCode(), 400)
            unavailableStopViewport <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/stops?bbox=20.9%2C52.1%2C21.1%2C52.3"
            )
            _ = assertEquals(unavailableStopViewport.statusCode(), 503)
            unavailableNearbyStops <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/regions/warsaw/stops/nearby?lon=21.0&lat=52.0"
            )
            _ = assertEquals(unavailableNearbyStops.statusCode(), 503)
            openApi <- RuntimeChecks.get(
              http,
              server,
              "/api/v1/openapi.json"
            )
            _ = assertEquals(openApi.statusCode(), 200)
            _ = assert(openApi.body().contains("\"paths\""))
            _ = assert(openApi.body().contains("/api/v1/openapi.json"))
            _ = assert(openApi.body().contains("/api/v1/regions"))
            _ = assert(openApi.body().contains("/api/v1/status/providers"))
            _ = assert(
              openApi.body().contains("/api/v1/regions/{regionId}/vehicles")
            )
            _ = assert(
              openApi
                .body()
                .contains("/api/v1/regions/{regionId}/vehicles/{vehicleId}")
            )
            _ = assert(
              openApi.body().contains("/api/v1/regions/{regionId}/stream")
            )
            _ = assert(openApi.body().contains("text/event-stream"))
            _ = assert(
              openApi.body().contains("/api/v1/regions/{regionId}/stops")
            )
            _ = assert(
              openApi.body().contains("/api/v1/regions/{regionId}/stops/nearby")
            )
            _ = assert(openApi.body().contains("\"404\""))
            _ = assert(openApi.body().contains("\"503\""))
            _ = assert(openApi.body().contains("ApiProblem"))
            apiMetrics <- RuntimeChecks.get(http, server, "/metrics")
            _ = assertEquals(apiMetrics.statusCode(), 200)
            _ = assert(
              apiMetrics
                .body()
                .contains(
                  "toolycity_api_requests_total{endpoint=\"regions\",status_class=\"2xx\"}"
                )
            )
            _ = assert(
              apiMetrics
                .body()
                .contains(
                  "toolycity_api_requests_total{endpoint=\"vehicle_stream\",status_class=\"4xx\"}"
                )
            )
            _ = assert(!apiMetrics.body().contains("not-a-supported-region"))
            _ = assert(!apiMetrics.body().contains("20.9"))
          yield ()
        }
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
