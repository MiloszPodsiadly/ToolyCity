package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.ConfigDecoder
import ciris.env
import scala.concurrent.duration.*

final class WarsawStaticScheduleRuntimeConfig private (
    val enabled: Boolean,
    val termsAccepted: Boolean,
    val sourceContractVerified: Boolean,
    val refreshInterval: FiniteDuration
):
  def authorized: Boolean = termsAccepted && sourceContractVerified

  def activationBlockers: Vector[String] =
    Vector(
      Option.when(!termsAccepted)("terms_not_accepted"),
      Option.when(!sourceContractVerified)("source_contract_not_verified")
    ).flatten

  override def toString: String =
    s"WarsawStaticScheduleRuntimeConfig(enabled=$enabled, " +
      s"termsAccepted=$termsAccepted, sourceContractVerified=$sourceContractVerified, " +
      s"refreshIntervalHours=${refreshInterval.toHours})"

object WarsawStaticScheduleRuntimeConfig:
  val disabled: WarsawStaticScheduleRuntimeConfig =
    new WarsawStaticScheduleRuntimeConfig(
      enabled = false,
      termsAccepted = false,
      sourceContractVerified = false,
      refreshInterval = 24.hours
    )

  private val booleanDecoder =
    ConfigDecoder[String].mapOption("true or false") { value =>
      value.toLowerCase(java.util.Locale.ROOT) match
        case "true"  => Some(true)
        case "false" => Some(false)
        case _       => None
    }

  private val intervalDecoder =
    ConfigDecoder[String].mapOption("integer between 24 and 168 hours") {
      _.toIntOption.filter(hours => hours >= 24 && hours <= 168)
    }

  def create(
      enabled: Boolean,
      termsAccepted: Boolean,
      sourceContractVerified: Boolean,
      refreshInterval: FiniteDuration
  ): Either[String, WarsawStaticScheduleRuntimeConfig] =
    if refreshInterval < 24.hours || refreshInterval > 168.hours then
      Left("Warsaw static schedule refresh interval must be 24–168 hours")
    else
      Right(
        new WarsawStaticScheduleRuntimeConfig(
          enabled,
          termsAccepted,
          sourceContractVerified,
          refreshInterval
        )
      )

  private def flag(name: String) =
    env(name).default("false").as(using booleanDecoder.redacted)

  def load: IO[WarsawStaticScheduleRuntimeConfig] =
    (
      flag("TOOLYCITY_WARSAW_STATIC_SCHEDULE_ENABLED"),
      flag("TOOLYCITY_WARSAW_STATIC_SCHEDULE_TERMS_ACCEPTED"),
      flag("TOOLYCITY_WARSAW_STATIC_SCHEDULE_SOURCE_CONTRACT_VERIFIED"),
      env("TOOLYCITY_WARSAW_STATIC_SCHEDULE_REFRESH_INTERVAL_HOURS")
        .default("24")
        .as(using intervalDecoder.redacted)
    ).mapN { (enabled, termsAccepted, contractVerified, intervalHours) =>
      create(enabled, termsAccepted, contractVerified, intervalHours.hours)
    }.load[IO]
      .flatMap(result =>
        IO.fromEither(result.leftMap(new IllegalArgumentException(_)))
      )
