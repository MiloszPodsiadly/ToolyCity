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
    config("HTTP_PORT" -> "8181", "HEALTH_INTERVAL_MS" -> "321").map { actual =>
      assertEquals(actual.http.host.toString, "127.0.0.1")
      assertEquals(actual.http.port.value, 8181)
      assertEquals(actual.health.interval, 321.millis)
      assertEquals(actual.http.shutdownTimeout, 5.seconds)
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
