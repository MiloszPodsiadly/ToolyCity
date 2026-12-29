package toolycity

import cats.effect.{ExitCode, IO, IOApp, Resource}
import cats.syntax.all.*
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.provider.krakow.{
  KrakowCompatibilityCounts,
  KrakowValidationOutcome,
  KrakowValidationSession,
  KrakowValidationSessionConfig,
  KrakowValidationSessionReport
}
import toolycity.realtime.{
  RealtimeEventConsumer,
  RealtimeEventPublisher,
  RealtimeProjectionWorker,
  ProviderIngestionRuntime,
  RealtimeKafkaStorageAdmission,
  RealtimeSnapshotAdmission,
  RetentionWorker,
  TripLifecycleWorker
}
import toolycity.provider.warsaw.WarsawGpsProvider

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
        warsawGps <- WarsawGpsRuntimeConfig.load
        warsawStaticSchedule <- WarsawStaticScheduleRuntimeConfig.load
        _ <- validateRuntimeDeadlines(config, database)
        code <- server(
          config,
          metrics =>
            dependencies(
              database,
              messaging,
              metrics,
              warsawGps,
              warsawStaticSchedule
            )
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
    case "kafka-init" :: Nil =>
      for
        topicConfig <- MessagingConfig.loadKafkaTopicInitialization
        _ <- KafkaTopicLifecycle.initializeTopics(
          topicConfig.broker.toString,
          topicConfig.replicationFactor
        )
        _ <- Slf4jLogger
          .getLoggerFromName[IO]("toolycity")
          .info("Kafka realtime topics initialized and verified")
      yield ExitCode.Success
    case "krakow-validate" :: validationArgs =>
      KrakowValidationSessionConfig.parse(validationArgs) match
        case Left(error) =>
          IO.println(s"invalid: $error\n${KrakowValidationSessionConfig.usage}")
            .as(ExitCode.Error)
        case Right(sessionConfig) =>
          for
            logger = Slf4jLogger.getLoggerFromName[IO](
              "toolycity.krakow-validation"
            )
            _ <- logger.info(
              s"Krakow validation session started datasets=${sessionConfig.datasets.toVector.map(_.value).sorted.mkString(",")} certification=proposed"
            )
            probeSnapshot <- ProbeSnapshot.create(1.minute)
            metrics <- RuntimeMetrics.create(logger, probeSnapshot)
            report <- KrakowValidationSession
              .resource(sessionConfig)
              .use(_.run)
            _ = metrics.recordKrakowValidation(report)
            _ <- report.feeds.traverse_ { result =>
              logger.info(
                s"Krakow feed checked dataset=${result.dataset} kind=${result.feedKind} " +
                  s"status=${result.httpStatus.fold("none")(_.toString)} attempts=${result.attempts} " +
                  s"bytes=${result.bytes} outcome=${result.outcome}"
              )
            }
            _ <- logger.info(
              s"Krakow validation session stopped reason=${report.stopReason} " +
                s"elapsed_ms=${report.elapsed.toMillis} attempts=${report.attempts} bytes=${report.bytes}"
            )
            _ <- IO.println(
              describeKrakowSession(report) +
                "\nProvider metrics (existing RuntimeMetrics format):\n" +
                metrics.renderKrakowProviderMetrics
            )
          yield validationExitCode(report.outcome)
    case _ =>
      IO.println(
        "Usage: run | run migrate | run storage-status (JSON on stdin) | " +
          "run kafka-init | " +
          KrakowValidationSessionConfig.usage.stripPrefix("Usage: run ")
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

  private[toolycity] def validationExitCode(
      outcome: KrakowValidationOutcome
  ): ExitCode =
    outcome match
      case KrakowValidationOutcome.Accepted => ExitCode.Success
      case KrakowValidationOutcome.Partial  => ExitCode(2)
      case KrakowValidationOutcome.Failed   => ExitCode.Error

  private[toolycity] def describeKrakowSession(
      report: KrakowValidationSessionReport
  ): String =
    val header =
      s"Krakow validation ${report.outcome.key}; stopped: ${report.stopReason}; " +
        s"elapsed=${report.elapsed.toSeconds}s attempts=${report.attempts} " +
        s"bytes=${report.bytes} maxConcurrency=${report.maxConcurrency}"
    def compatibilityCounts(value: KrakowCompatibilityCounts): String =
      s"${value.matched}/${value.mismatched}/${value.missing}/${value.ambiguous}/${value.insufficient}"
    val feeds = report.feeds.map { result =>
      val status = result.httpStatus.fold("-")(_.toString)
      val entities =
        result.normalizedEntities.fold("")(value => s" entities=$value")
      val compatibility = result.compatibility.fold("") { value =>
        val trip = compatibilityCounts(value.tripIds)
        val relation = compatibilityCounts(value.tripRelationships)
        val route = compatibilityCounts(value.routeIds)
        val direction = compatibilityCounts(value.directionIds)
        val stop = compatibilityCounts(value.stopIds)
        val dateRange = compatibilityCounts(value.serviceDateRange)
        val serviceCalendar = compatibilityCounts(value.serviceCalendar)
        val version = compatibilityCounts(value.scheduleVersion)
        s" compatibility=${value.status}" +
          s" trip=$trip relationship=$relation route=$route direction=$direction" +
          s" stop=$stop dateRange=$dateRange calendar=$serviceCalendar version=$version"
      }
      s"${result.dataset}/${result.feedKind} status=$status " +
        s"attempts=${result.attempts} bytes=${result.bytes} " +
        s"elapsed=${result.elapsed.toMillis}ms outcome=${result.outcome}$entities$compatibility"
    }
    val states = report.operationalStates.map { state =>
      val age = state.freshnessAge.fold("unknown")(_.toSeconds.toString + "s")
      val policy = state.freshnessPolicy
        .fold("n/a")(_.toSeconds.toString + "s (policy)")
      val range = (state.staticServiceStart, state.staticServiceEnd) match
        case (Some(start), Some(end)) =>
          s" serviceRange=$start..$end timezone=${state.staticTimeZone.getOrElse("unknown")}" +
            s" dateCoverage=${state.staticDateCoverage.toString.toLowerCase}"
        case _ => ""
      s"${state.dataset}/${state.feedKind} freshness=${state.freshness.toString.toLowerCase} " +
        s"age=$age threshold=$policy timestamp=${state.timestampQuality.toString.toLowerCase} " +
        s"entities=${state.entityCount} refs=${state.resolvedReferenceCount}/${state.unresolvedReferenceCount} " +
        s"optional=${state.knownOptionalFieldCount}/${state.unknownOptionalFieldCount} " +
        s"outcome=${state.lastOutcome}$range"
    }
    (Vector(header, "Feed attempts:") ++ feeds ++ Vector(
      "Feed state:"
    ) ++ states)
      .mkString("\n")

  private[toolycity] def dependencies(
      database: DatabaseConfig,
      messaging: MessagingConfig,
      metrics: RuntimeMetrics,
      warsawGps: WarsawGpsRuntimeConfig = WarsawGpsRuntimeConfig.disabled,
      warsawStaticSchedule: WarsawStaticScheduleRuntimeConfig =
        WarsawStaticScheduleRuntimeConfig.disabled
  ): Resource[IO, Map[Dependency, IO[Boolean]]] =
    for
      pool <- Database.resource(database, metrics, metrics)
      kafka <- Broker.admin(messaging.broker.toString)
      redis <- Cache.resource(messaging.cache)
      _ <- Resource.eval(
        if messaging.realtimeProcessingEnabled then
          KafkaTopicLifecycle.initializeTopics(
            messaging.broker.toString,
            messaging.topicReplicationFactor
          )
        else IO.unit
      )
      projector <-
        if messaging.realtimeProcessingEnabled then
          RealtimeProjectionWorker
            .resource(
              pool,
              redis,
              Slf4jLogger.getLoggerFromName[IO]("toolycity.realtime-projector"),
              Some(metrics)
            )
            .map(Some(_))
        else Resource.pure[IO, Option[RealtimeProjectionWorker]](None)
      realtime <-
        if messaging.realtimeProcessingEnabled then
          RealtimeEventConsumer
            .resource(
              messaging.broker.toString,
              pool,
              Slf4jLogger.getLoggerFromName[IO]("toolycity.realtime-consumer"),
              Some(metrics)
            )
            .map(Some(_))
        else Resource.pure[IO, Option[RealtimeEventConsumer]](None)
      tripLifecycle <-
        if messaging.realtimeProcessingEnabled then
          TripLifecycleWorker
            .resource(
              pool,
              Slf4jLogger.getLoggerFromName[IO]("toolycity.trip-lifecycle"),
              Some(metrics)
            )
            .map(Some(_))
        else Resource.pure[IO, Option[TripLifecycleWorker]](None)
      retention <- RetentionWorker.resource(
        pool,
        Slf4jLogger.getLoggerFromName[IO]("toolycity.retention"),
        Some(metrics)
      )
      staticSchedule <- WarsawStaticScheduleRefreshService.resource(
        pool,
        warsawStaticSchedule,
        metrics,
        Slf4jLogger.getLoggerFromName[IO](
          "toolycity.provider.warsaw-static-schedule"
        )
      )
      _ <- warsawGpsRuntime(
        pool,
        messaging,
        metrics,
        warsawGps,
        realtime.fold(IO.pure(false))(_.healthy),
        projector.fold(IO.pure(false))(_.healthy)
      )
    yield Map(
      Dependency.Postgres -> pool.ready,
      Dependency.Kafka -> kafka.describeCluster.nodes.map(_.nonEmpty),
      Dependency.Redis -> redis.ping.map(_ == "PONG"),
      Dependency.RealtimeConsumer -> realtime.fold(IO.pure(false))(_.healthy),
      Dependency.RealtimeProjection -> projector.fold(IO.pure(false))(
        _.healthy
      ),
      Dependency.RealtimeTripLifecycle -> tripLifecycle
        .fold(IO.pure(false))(_.healthy),
      Dependency.RetentionWorker -> retention.healthy,
      Dependency.WarsawStaticSchedule -> staticSchedule.healthy
    )

  private def warsawGpsRuntime(
      database: Database,
      messaging: MessagingConfig,
      metrics: RuntimeMetrics,
      config: WarsawGpsRuntimeConfig,
      consumerReady: IO[Boolean],
      projectionReady: IO[Boolean]
  ): Resource[IO, Unit] =
    val logger = Slf4jLogger.getLoggerFromName[IO]("toolycity.provider.warsaw")
    def awaitPipelineReadiness: IO[Unit] =
      (consumerReady, projectionReady).mapN(_ && _).flatMap {
        case true  => IO.unit
        case false => IO.sleep(1.second) *> awaitPipelineReadiness
      }
    if !config.enabled then
      Resource.eval(
        IO.delay(metrics.warsawProviderOperationalState("disabled")) *>
          logger.info("Warsaw GPS provider status=disabled")
      )
    else if !config.ready then
      Resource.eval(
        IO.delay(
          metrics.warsawProviderOperationalState("awaiting_authorization")
        ) *>
          logger.warn(
            s"Warsaw GPS provider status=awaiting_authorization blockers=${config.activationBlockers.mkString(",")}"
          )
      )
    else if !messaging.realtimeProcessingEnabled then
      Resource.eval(
        IO.delay(metrics.warsawProviderOperationalState("pipeline_disabled")) *>
          logger.warn(
            "Warsaw GPS provider status=blocked reason=realtime_pipeline_disabled"
          )
      )
    else
      config.activeApiKey match
        case None =>
          Resource.eval(
            IO.delay(
              metrics.warsawProviderOperationalState("awaiting_authorization")
            ) *>
              logger.warn(
                "Warsaw GPS provider status=awaiting_authorization blockers=api_key_missing_or_invalid"
              )
          )
        case Some(apiKey) =>
          database.providerIngestionOwnership.flatMap {
            case false =>
              Resource.eval(
                IO.delay(
                  metrics.warsawProviderOperationalState("owned_elsewhere")
                ) *>
                  logger.warn(
                    "Warsaw GPS provider status=owned_by_another_runtime"
                  )
              )
            case true =>
              for
                _ <- Resource.eval(
                  IO.delay(metrics.warsawProviderOperationalState("starting"))
                )
                provider <- WarsawGpsProvider.resource(
                  apiKey,
                  sourceApproved = true
                )
                _ <- Resource.eval(
                  WarsawProviderBootstrap.registerIfMissing(
                    database,
                    provider.metadata
                  )
                )
                publisher <- RealtimeEventPublisher.resource(
                  messaging.broker.toString,
                  RealtimeSnapshotAdmission.fromCatalog(database.catalog),
                  RealtimeKafkaStorageAdmission.fromStorageController(
                    database.storageAdmission,
                    messaging.topicReplicationFactor
                  ),
                  Some(metrics)
                )
                feeds <- Resource.eval(
                  IO.fromEither(
                    WarsawGpsIngestionFeeds
                      .create(
                        provider,
                        config.enabledFeeds,
                        config.pollIntervalSeconds.seconds
                      )
                      .leftMap(new IllegalArgumentException(_))
                  )
                )
                _ <- Resource.eval(
                  logger.info(
                    s"Warsaw GPS provider status=configured mode=positions_only " +
                      s"trip_matching=unresolved feeds=${config.enabledFeeds.map(_.suffix).sorted.mkString(",")}"
                  )
                )
                _ <- ProviderIngestionRuntime.resourceWithStatus(
                  feeds,
                  publisher.publish,
                  logger,
                  config.pollIntervalSeconds.seconds,
                  database.storageAdmission.verifyRealtimeEvidence,
                  awaitPipelineReadiness,
                  (feedId, status) =>
                    IO.delay(metrics.warsawFeedStatus(feedId, status))
                )
                _ <- Resource.eval(
                  IO.delay(metrics.warsawProviderOperationalState("running"))
                )
              yield ()
          }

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
