package toolycity

import cats.effect.IO
import cats.syntax.all.*
import ciris.{ConfigDecoder, Secret, env}
import com.comcast.ip4s.{Host, Port}
import org.postgresql.ds.PGSimpleDataSource

final case class DatabaseTarget(
    host: Host,
    port: Port,
    name: String,
    timeoutSeconds: Int
):
  def dataSource(credentials: DatabaseCredentials): PGSimpleDataSource =
    val source = new PGSimpleDataSource()
    source.setServerNames(Array(host.toString))
    source.setPortNumbers(Array(port.value))
    source.setDatabaseName(name)
    source.setUser(credentials.user)
    source.setPassword(credentials.password.value)
    source.setApplicationName("toolycity")
    source.setConnectTimeout(timeoutSeconds)
    source.setLoginTimeout(timeoutSeconds)
    source.setSocketTimeout(timeoutSeconds)
    source.setOptions(s"-c statement_timeout=${timeoutSeconds * 1000}")
    source

final case class DatabaseCredentials(user: String, password: Secret[String])
final case class DatabaseConfig(
    target: DatabaseTarget,
    credentials: DatabaseCredentials,
    maxPoolSize: Int
)

object DatabaseConfig:
  private val hostDecoder =
    ConfigDecoder[String].mapOption("database host")(Host.fromString)
  private val portDecoder = ConfigDecoder[String, Int].mapOption(
    "port between 1 and 65535"
  )(AppConfig.parsePort)

  private val nameDecoder =
    ConfigDecoder[String].mapOption("lowercase database identifier") { value =>
      Option.when(value.matches("[a-z_][a-z0-9_]{0,62}"))(value)
    }

  private val passwordDecoder =
    ConfigDecoder[String].mapOption("non-empty password") { value =>
      Option.when(value.nonEmpty)(value)
    }

  private def intInRange(low: Int, high: Int) =
    ConfigDecoder[String, Int].mapOption(s"integer between $low and $high") {
      value =>
        Option.when(value >= low && value <= high)(value)
    }

  private val target = (
    env("TOOLYCITY_DB_HOST")
      .default("127.0.0.1")
      .as(using hostDecoder.redacted),
    env("TOOLYCITY_DB_PORT").as(using portDecoder.redacted),
    env("TOOLYCITY_DB_NAME")
      .default("toolycity")
      .as(using nameDecoder.redacted),
    env("TOOLYCITY_DB_TIMEOUT_SECONDS")
      .default("2")
      .as(using intInRange(1, 60).redacted)
  ).parMapN(DatabaseTarget.apply)

  private def credentials(user: String, passwordKey: String) =
    env(passwordKey)
      .as(using passwordDecoder.redacted)
      .secret
      .map(DatabaseCredentials(user, _))

  def load: IO[DatabaseConfig] =
    (
      target,
      credentials("toolycity_app", "TOOLYCITY_DB_PASSWORD"),
      env("TOOLYCITY_DB_POOL_SIZE")
        .default("16")
        .as(using intInRange(1, 32).redacted)
    ).parMapN(DatabaseConfig.apply).load[IO]

  def migration: IO[(DatabaseTarget, DatabaseCredentials)] =
    (
      target,
      credentials("toolycity_migrator", "TOOLYCITY_MIGRATION_PASSWORD")
    ).parTupled.load[IO]
