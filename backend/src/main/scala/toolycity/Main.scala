package toolycity

import cats.effect.{ExitCode, IO, IOApp, Resource}
import cats.syntax.all.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*

object Main extends IOApp:
  def server(
      config: AppConfig,
      dependencies: RuntimeMetrics => Resource[IO, Map[Dependency, IO[Boolean]]]
  ): Resource[IO, Server] =
    val logger = Slf4jLogger.getLoggerFromName[IO]("toolycity")

    for
      _ <- Resource.make(logger.info("Starting ToolyCity"))(_ =>
        logger.info("ToolyCity stopped")
      )
      probes <- Resource.eval(ProbeSnapshot.create(config.health.maxSampleAge))
      metrics <- Resource.eval(RuntimeMetrics.create(logger, probes))
      checks <- dependencies(metrics)
      ready <- Health.monitorUsingSnapshot(
        config.health,
        checks,
        probes,
        metrics.probes
      )
      server <- EmberServerBuilder
        .default[IO]
        .withLogger(logger)
        .withHost(config.http.host)
        .withPort(config.http.port)
        .withShutdownTimeout(config.http.shutdownTimeout)
        .withHttpApp(
          (Health.routes(ready, Some(metrics)) <+> metrics.routes).orNotFound
        )
        .build
    yield server

  override def run(args: List[String]): IO[ExitCode] = args match
    case Nil =>
      for
        config <- AppConfig.load
        database <- DatabaseConfig.load
        messaging <- MessagingConfig.load
        _ <- validateRuntimeDeadlines(config, database)
        code <- server(
          config,
          metrics => dependencies(database, messaging, metrics)
        ).useForever
      yield code
    case "migrate" :: Nil =>
      DatabaseConfig.migration.flatMap { (target, credentials) =>
        Database
          .migrate(target, credentials)
          .flatMap { count =>
            Slf4jLogger
              .getLoggerFromName[IO]("toolycity")
              .info(s"Applied $count database migrations")
          }
          .as(ExitCode.Success)
      }
    case "storage-status" :: Nil =>
      IO.blocking(scala.io.Source.stdin.mkString).flatMap { input =>
        StorageMeasurement.parse(input) match
          case Left(error) =>
            IO.println(s"invalid: $error").as(ExitCode.Error)
          case Right(measurement) =>
            val assessment = StorageBudget.initial.assess(measurement)
            IO.println(describeStorageAssessment(assessment))
              .as(ExitCode.Success)
      }
    case _ =>
      IO.println(
        "Usage: run | run migrate | run storage-status (JSON on stdin)"
      ).as(ExitCode.Error)

  private def describeStorageAssessment(
      assessment: StorageAssessment
  ): String =
    assessment match
      case StorageAssessment.Complete(status, bytes) =>
        s"complete: ${statusName(status)} ($bytes bytes)"
      case StorageAssessment.LowerBound(None, bytes) =>
        s"partial: at least $bytes bytes observed; the total is unavailable"
      case StorageAssessment.LowerBound(Some(StorageStatus.Ceiling), bytes) =>
        s"partial: 50 GB ceiling reached at minimum ($bytes bytes observed)"
      case StorageAssessment.LowerBound(Some(status), bytes) =>
        s"partial: at least ${statusName(status)} severity at $bytes bytes; the total is unavailable"
      case StorageAssessment.Unavailable =>
        "unavailable: no physical sources were measured"
      case StorageAssessment.Invalid => "invalid: measurement data is invalid"

  private def statusName(status: StorageStatus): String =
    status.toString.toLowerCase(java.util.Locale.ROOT)

  private[toolycity] def dependencies(
      database: DatabaseConfig,
      messaging: MessagingConfig,
      metrics: RuntimeMetrics
  ): Resource[IO, Map[Dependency, IO[Boolean]]] =
    for
      pool <- Database.resource(database, metrics, metrics)
      kafka <- Broker.admin(messaging.broker.toString)
      redis <- Cache.resource(messaging.cache)
    yield Map(
      Dependency.Postgres -> pool.ready,
      Dependency.Kafka -> kafka.describeCluster.nodes.map(_.nonEmpty),
      Dependency.Redis -> redis.ping.map(_ == "PONG")
    )

  private def validateRuntimeDeadlines(
      config: AppConfig,
      database: DatabaseConfig
  ): IO[Unit] =
    val minimum = RuntimeDeadlines.minimumHealthTimeout(
      database.target.timeoutSeconds
    )
    IO.raiseUnless(config.health.timeout >= minimum)(
      new IllegalArgumentException(
        s"TOOLYCITY_HEALTH_TIMEOUT_MS must be at least ${minimum.toMillis} " +
          "to cover the configured database and messaging client deadlines"
      )
    )
