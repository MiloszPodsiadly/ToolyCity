package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.{ConfigDecoder, env}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import toolycity.provider.warsaw.{WarsawGpsApiKey, WarsawGpsFeed}

final class WarsawGpsRuntimeConfig private (
    val busEnabled: Boolean,
    val tramEnabled: Boolean,
    val termsAccepted: Boolean,
    val sourceContractVerified: Boolean,
    val pollIntervalSeconds: Int,
    private val apiKeyValue: String
):
  def enabledFeeds: Vector[WarsawGpsFeed] =
    Vector(
      Option.when(busEnabled)(WarsawGpsFeed.Bus),
      Option.when(tramEnabled)(WarsawGpsFeed.Tram)
    ).flatten

  def activeApiKey: Option[WarsawGpsApiKey] =
    WarsawGpsApiKey.from(apiKeyValue).toOption

  def activationBlockers: Vector[String] =
    Vector(
      Option.when(!termsAccepted)("terms_not_accepted"),
      Option.when(!sourceContractVerified)("source_contract_not_verified"),
      Option.when(activeApiKey.isEmpty)("api_key_missing_or_invalid")
    ).flatten

  def enabled: Boolean = enabledFeeds.nonEmpty
  def ready: Boolean = enabled && activationBlockers.isEmpty

  override def toString: String =
    s"WarsawGpsRuntimeConfig(busEnabled=$busEnabled, tramEnabled=$tramEnabled, " +
      s"termsAccepted=$termsAccepted, sourceContractVerified=$sourceContractVerified, " +
      s"pollIntervalSeconds=$pollIntervalSeconds, apiKey=[REDACTED])"

object WarsawGpsRuntimeConfig:
  val disabled: WarsawGpsRuntimeConfig =
    new WarsawGpsRuntimeConfig(
      busEnabled = false,
      tramEnabled = false,
      termsAccepted = false,
      sourceContractVerified = false,
      pollIntervalSeconds = 10,
      apiKeyValue = ""
    )

  private val booleanDecoder =
    ConfigDecoder[String].mapOption("true or false") { value =>
      value.toLowerCase(java.util.Locale.ROOT) match
        case "true"  => Some(true)
        case "false" => Some(false)
        case _       => None
    }

  private val pollIntervalDecoder =
    ConfigDecoder[String].mapOption("integer between 10 and 300 seconds") {
      _.toIntOption.filter(seconds => seconds >= 10 && seconds <= 300)
    }

  private val secretPathDecoder =
    ConfigDecoder[String].mapOption("absolute secret file path") { value =>
      Option.when(
        value.isEmpty ||
          (value.startsWith("/") && value.length <= 4096 &&
            !value.contains('\u0000'))
      )(value)
    }

  private def flag(name: String) =
    env(name).default("false").as(using booleanDecoder.redacted)

  def load: IO[WarsawGpsRuntimeConfig] =
    (
      flag("TOOLYCITY_WARSAW_GPS_BUS_ENABLED"),
      flag("TOOLYCITY_WARSAW_GPS_TRAM_ENABLED"),
      flag("TOOLYCITY_WARSAW_GPS_TERMS_ACCEPTED"),
      flag("TOOLYCITY_WARSAW_GPS_SOURCE_CONTRACT_VERIFIED"),
      env("TOOLYCITY_WARSAW_GPS_POLL_INTERVAL_SECONDS")
        .default("10")
        .as(using pollIntervalDecoder.redacted),
      env("TOOLYCITY_WARSAW_GPS_API_KEY_FILE")
        .default("")
        .as(using secretPathDecoder.redacted)
    ).mapN((bus, tram, terms, verified, interval, secretPath) =>
      (bus, tram, terms, verified, interval, secretPath)
    ).load[IO]
      .flatMap { values =>
        readSecret(values._6).map { apiKey =>
          new WarsawGpsRuntimeConfig(
            values._1,
            values._2,
            values._3,
            values._4,
            values._5,
            apiKey
          )
        }
      }

  private def readSecret(path: String): IO[String] =
    IO.blocking {
      Option(path)
        .filter(_.nonEmpty)
        .flatMap { value =>
          val secretPath = Paths.get(value)
          Option.when(Files.isRegularFile(secretPath))(secretPath)
        }
        .map(value => Files.readString(value, StandardCharsets.UTF_8).trim)
        .getOrElse("")
    }.handleError(_ => "")
