package toolycity

import ciris.{ConfigKey, ConfigValue}
import munit.CatsEffectSuite
import scala.concurrent.duration.*

class AppConfigSuite extends CatsEffectSuite:
  private def config(values: (String, String)*) =
    val settings = values.toMap
    AppConfig.loadFrom { name =>
      settings.get(name.stripPrefix("TOOLYCITY_")) match
        case Some(value) => ConfigValue.loaded(ConfigKey.env(name), value)
        case None        => ConfigValue.missing(ConfigKey.env(name))
    }

  test("defaults and overrides are loaded as typed configuration") {
    config(
      "HTTP_PORT" -> "8181",
      "HEALTH_INTERVAL_MS" -> "321",
      "API_MAX_ACTIVE_SSE" -> "1000"
    ).map { actual =>
      assertEquals(actual.http.host.toString, "127.0.0.1")
      assertEquals(actual.http.port.value, 8181)
      assertEquals(actual.health.interval, 321.millis)
      assertEquals(actual.http.shutdownTimeout, 5.seconds)
      assertEquals(actual.apiGateway.maxActiveStreams, 1000)
      assertEquals(actual.apiGateway.maxVehicleRowsPerRegion, 3000)
      assertEquals(actual.apiGateway.viewRefreshInterval, 1.second)
      assertEquals(actual.apiGateway.viewReadDeadline, 2.seconds)
      assertEquals(actual.apiGateway.maxConcurrentScheduleReads, 4)
      assertEquals(
        actual.apiGateway.maxEstimatedViewBytes,
        320L * 1024L * 1024L
      )
    }
  }

  test("invalid settings identify their source and redact the supplied value") {
    val sensitive = "postgresql://user:sample-password@invalid"
    config("HTTP_PORT" -> sensitive, "HEALTH_TIMEOUT_MS" -> "0").attempt.map {
      case Left(error) =>
        assert(error.getMessage.contains("TOOLYCITY_HTTP_PORT"))
        assert(error.getMessage.contains("TOOLYCITY_HEALTH_TIMEOUT_MS"))
        assert(!error.getMessage.contains(sensitive))
        assert(!error.getMessage.contains("sample-password"))
      case Right(_) => fail("Invalid configuration was accepted")
    }
  }

  test("gateway resource limits reject values outside their hard bounds") {
    config(
      "API_MAX_ACTIVE_SSE" -> "1201",
      "API_VIEW_MAX_ROWS_PER_REGION" -> "3001"
    ).attempt
      .map {
        case Left(error) =>
          assert(error.getMessage.contains("TOOLYCITY_API_MAX_ACTIVE_SSE"))
          assert(
            error.getMessage.contains("TOOLYCITY_API_VIEW_MAX_ROWS_PER_REGION")
          )
        case Right(_) => fail("Out-of-range API gateway limits were accepted")
      }
  }

  test("read freshness budget includes catalog sampling and region read time") {
    config(
      "API_VIEW_REFRESH_MS" -> "2000",
      "API_VIEW_READ_DEADLINE_MS" -> "2000"
    ).attempt.map {
      case Left(error) =>
        assert(error.getMessage.contains("catalog evidence age"))
      case Right(_) =>
        fail("A read freshness budget above five seconds was accepted")
    }
  }

  test(
    "read-view startup rejects a regional capacity above its memory budget"
  ) {
    config(
      "API_VIEW_MAX_ESTIMATED_BYTES" -> (64L * 1024L * 1024L).toString
    ).attempt.map {
      case Left(error) =>
        assert(error.getMessage.contains("estimated memory budget"))
      case Right(_) =>
        fail("A read-view configuration above its budget was accepted")
    }
  }
