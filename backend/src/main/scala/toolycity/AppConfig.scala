package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.{ConfigDecoder, ConfigValue, Effect, env}
import com.comcast.ip4s.{Host, Port}
import scala.concurrent.duration.*
import toolycity.api.catalog.PublicCatalogService
import toolycity.persistence.RealtimeRepository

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
final case class ApiGatewayConfig(
    viewRefreshInterval: FiniteDuration,
    viewReadDeadline: FiniteDuration,
    maxConcurrentRegionReads: Int,
    maxConcurrentScheduleReads: Int,
    maxVehicleRowsPerRegion: Int,
    maxActiveStreams: Int,
    maxConcurrentRequests: Int,
    maxRequestsPerSecond: Int,
    maxRequestsPerPeerPerSecond: Int,
    maxRateLimitPeers: Int,
    maxEstimatedViewBytes: Long
):
  def estimatedPeakViewBytes: Long =
    val maximumRows =
      maxVehicleRowsPerRegion.toLong * ApiGatewayConfig.MaximumRegions
    val residentAndBuilding =
      maximumRows * ApiGatewayConfig.EstimatedBytesPerVehicle * 2L
    val clientState =
      maxActiveStreams.toLong * ApiGatewayConfig.MaximumStreamVehicles *
        ApiGatewayConfig.EstimatedBytesPerClientVehicle
    residentAndBuilding + clientState + ApiGatewayConfig.FixedViewHeadroomBytes

  def hasValidViewBudget: Boolean =
    maxVehicleRowsPerRegion > 0 &&
      maxVehicleRowsPerRegion <= ApiGatewayConfig.MaximumRowsPerRegion &&
      maxVehicleRowsPerRegion <= RealtimeRepository.PublicReadMaxLatestPositions &&
      maxEstimatedViewBytes >= estimatedPeakViewBytes

  def hasValidEvidenceAge: Boolean =
    viewRefreshInterval + viewReadDeadline +
      PublicCatalogService.RefreshInterval <=
      PublicCatalogService.MaximumSnapshotAge

object ApiGatewayConfig:
  private val MaximumRegions = 5L
  private val MaximumRowsPerRegion = 3000
  private val EstimatedBytesPerVehicle = 8192L
  private val MaximumStreamVehicles = 100L
  private val EstimatedBytesPerClientVehicle = 256L
  private val FixedViewHeadroomBytes = 16L * 1024L * 1024L
  private val DefaultEstimatedViewBytes = 320L * 1024L * 1024L

  val defaults: ApiGatewayConfig = ApiGatewayConfig(
    1.second,
    2.seconds,
    2,
    4,
    3000,
    1200,
    64,
    1000,
    200,
    1024,
    DefaultEstimatedViewBytes
  )

final case class AppConfig(
    http: HttpConfig,
    health: HealthConfig,
    apiGateway: ApiGatewayConfig = ApiGatewayConfig.defaults
)

object AppConfig:
  private[toolycity] type Source = String => ConfigValue[Effect, String]

  private given ConfigDecoder[String, Host] =
    ConfigDecoder[String].mapOption("host")(Host.fromString)

  private given ConfigDecoder[String, Port] =
    ConfigDecoder[String, Int].mapOption("port between 1 and 65535")(parsePort)

  private[toolycity] def parsePort(value: Int): Option[Port] =
    Option.when(value > 0)(value).flatMap(Port.fromInt)

  private val durationMillis =
    durationMillisBetween(1, 60000)

  private def durationMillisBetween(minimum: Int, maximum: Int) =
    ConfigDecoder[String, Int].mapOption(
      s"milliseconds between $minimum and $maximum"
    )(value => Option.when(value >= minimum && value <= maximum)(value.millis))

  private def boundedInt(minimum: Int, maximum: Int) =
    ConfigDecoder[String, Int].mapOption(
      s"integer between $minimum and $maximum"
    )(value => Option.when(value >= minimum && value <= maximum)(value))

  private def boundedLong(minimum: Long, maximum: Long) =
    ConfigDecoder[String, Long].mapOption(
      s"integer between $minimum and $maximum"
    )(value => Option.when(value >= minimum && value <= maximum)(value))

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

    val apiGateway = (
      setting("API_VIEW_REFRESH_MS", "1000")(using
        durationMillisBetween(100, 5000)
      ),
      setting("API_VIEW_READ_DEADLINE_MS", "2000")(using
        durationMillisBetween(100, 3000)
      ),
      setting("API_VIEW_REGION_CONCURRENCY", "2")(using boundedInt(1, 4)),
      setting("API_SCHEDULE_READ_CONCURRENCY", "4")(using boundedInt(1, 8)),
      setting("API_VIEW_MAX_ROWS_PER_REGION", "3000")(using
        boundedInt(1, 3000)
      ),
      setting("API_MAX_ACTIVE_SSE", "1200")(using boundedInt(1, 1200)),
      setting("API_MAX_CONCURRENT_REQUESTS", "64")(using boundedInt(1, 256)),
      setting("API_MAX_REQUESTS_PER_SECOND", "1000")(using boundedInt(1, 5000)),
      setting("API_MAX_REQUESTS_PER_PEER_PER_SECOND", "200")(using
        boundedInt(1, 1000)
      ),
      setting("API_RATE_LIMIT_PEERS", "1024")(using boundedInt(16, 4096)),
      setting("API_VIEW_MAX_ESTIMATED_BYTES", "335544320")(using
        boundedLong(67108864L, 536870912L)
      )
    ).parMapN(ApiGatewayConfig.apply)

    (http, health, apiGateway).parMapN(AppConfig.apply).load[IO].flatMap {
      config =>
        IO.raiseUnless(config.apiGateway.hasValidViewBudget)(
          new IllegalArgumentException(
            "API vehicle read-view limits exceed the configured estimated memory budget"
          )
        ) *> IO
          .raiseUnless(config.apiGateway.hasValidEvidenceAge)(
            new IllegalArgumentException(
              "API vehicle read refresh and deadline exceed the catalog evidence age"
            )
          )
          .as(config)
    }
