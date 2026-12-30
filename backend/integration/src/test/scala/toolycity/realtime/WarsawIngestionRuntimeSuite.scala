package toolycity.realtime

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import java.nio.charset.StandardCharsets
import java.sql.Connection
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.time.format.DateTimeFormatter
import munit.CatsEffectSuite
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.*
import toolycity.domain.*
import toolycity.provider.VehicleObservationsRequest
import toolycity.provider.warsaw.{
  WarsawGpsFeed,
  WarsawGpsPayloadDecoder,
  WarsawGpsProviderCatalog
}

final class WarsawIngestionRuntimeSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private def fixtureSnapshot: FeedSnapshot[VehicleObservation] =
    val feed = WarsawGpsFeed.Bus
    val scope = right(
      WarsawGpsProviderCatalog.scope(
        feed,
        AdmissionPurpose.Production,
        sourceApproved = true
      )
    )
    val receivedAt = Instant.now().truncatedTo(ChronoUnit.MICROS)
    val signalTime = receivedAt
      .atZone(WarsawGpsProviderCatalog.timeZone)
      .format(DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss"))
    val payload =
      s"""[{"Lines":"N25","Brigade":"014","VehicleNumber":"009921","Lat":52.2297,"Lon":21.0122,"Time":"$signalTime"}]"""
        .getBytes(StandardCharsets.UTF_8)
    val request = right(VehicleObservationsRequest.from(scope, receivedAt))
    right(WarsawGpsPayloadDecoder.decode(request, payload, 2500))

  private def right[E, A](value: Either[E, A]): A =
    value.fold(error => fail(error.toString), identity)

  private def counts(database: Database): IO[(Long, Long, Long, Long)] =
    database.transaction { connection =>
      (
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
            "WHERE provider_id = 'warsaw-open-data'"
        ),
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_event_receipt " +
            "WHERE provider_id = 'warsaw-open-data'"
        ),
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_projection_intent " +
            "WHERE provider_id = 'warsaw-open-data'"
        ),
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_latest_vehicle_state " +
            "WHERE provider_id = 'warsaw-open-data'"
        )
      )
    }

  private def scalar(connection: Connection, sql: String): Long =
    Using.resource(connection.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql)) { result =>
        if !result.next() then
          throw new IllegalStateException("Warsaw integration count is missing")
        result.getLong(1)
      }
    }

  private def terminalRejections(database: Database): IO[String] =
    database.transaction { connection =>
      Using.resource(connection.createStatement()) { statement =>
        Using.resource(
          statement.executeQuery(
            "SELECT coalesce(string_agg(category, ',' ORDER BY category), 'none') " +
              "FROM toolycity.realtime_terminal_rejection " +
              "WHERE topic = 'toolycity.vehicle.observed.v1'"
          )
        ) { result =>
          if !result.next() then "missing"
          else result.getString(1)
        }
      }
    }

  private def awaitProjected(
      database: Database,
      attempts: Int = 400
  ): IO[(Long, Long, Long, Long)] =
    counts(database).flatMap { actual =>
      if actual._1 == 1L && actual._2 == 1L && actual._3 == 0L && actual._4 == 1L
      then IO.pure(actual)
      else if attempts <= 0 then
        terminalRejections(database).flatMap { rejections =>
          IO.raiseError(
            new java.util.concurrent.TimeoutException(
              s"Warsaw event did not reach durable current state: $actual; " +
                s"terminal_rejections=$rejections"
            )
          )
        }
      else IO.sleep(25.millis) *> awaitProjected(database, attempts - 1)
    }

  test("automatic Warsaw GPS poll reaches the real publisher and projection") {
    IntegrationServices.postgres.use { postgres =>
      IntegrationServices.kafka.use { kafka =>
        IntegrationServices.redis.use { case (_, cacheConfig) =>
          for
            _ <- IntegrationServices.migrate(postgres).void
            bootstrap = kafka.getBootstrapServers
            _ <- KafkaTopicLifecycle.initializeTopics(bootstrap)
            metrics <- IntegrationServices.runtimeMetrics
            _ <- Database
              .resource(postgres.database, metrics, metrics)
              .use { database =>
                val logger = Slf4jLogger.getLoggerFromName[IO](
                  "toolycity.warsaw-ingestion-integration"
                )
                for
                  _ <- WarsawProviderBootstrap.registerIfMissing(
                    database,
                    WarsawGpsProviderCatalog.metadataFor(sourceApproved = true)
                  )
                  _ <- database.storageAdmission.verifyRealtimeEvidence
                  snapshot <- IO(fixtureSnapshot)
                  polled <- Deferred[IO, Unit]
                  published <- Deferred[
                    IO,
                    Either[Throwable, RealtimePublicationOutcome]
                  ]
                  feed = ProviderIngestionFeed(
                    "warsaw-bus",
                    Duration.Zero,
                    polled.complete(()).as(Right(snapshot))
                  )
                  resources =
                    for
                      redis <- Cache.resource(cacheConfig)
                      _ <- RealtimeProjectionWorker.resource(
                        database,
                        redis,
                        logger,
                        Some(metrics)
                      )
                      _ <- RealtimeEventConsumer.resource(
                        bootstrap,
                        database,
                        logger,
                        Some(metrics)
                      )
                      publisher <- RealtimeEventPublisher.resource(
                        bootstrap,
                        RealtimeSnapshotAdmission.fromCatalog(database.catalog),
                        RealtimeKafkaStorageAdmission.fromStorageController(
                          database.storageAdmission
                        ),
                        Some(metrics)
                      )
                      _ <- ProviderIngestionRuntime.resource(
                        Vector(feed),
                        snapshot =>
                          publisher
                            .publish(snapshot)
                            .attempt
                            .flatTap(result => published.complete(result).void)
                            .flatMap(_.liftTo[IO]),
                        logger,
                        10.seconds,
                        database.storageAdmission.verifyRealtimeEvidence
                      )
                    yield ()
                  (publication, current) <- resources.use { _ =>
                    for
                      _ <- polled.get.timeout(30.seconds)
                      publication <- published.get
                        .timeout(30.seconds)
                        .flatMap(_.liftTo[IO])
                      current <- awaitProjected(database)
                    yield (publication, current)
                  }
                yield
                  assertEquals(
                    publication.state,
                    RealtimePublicationState.PublishedPartial
                  )
                  assertEquals(publication.events.size, 1)
                  assertEquals(current, (1L, 1L, 0L, 1L))
              }
          yield ()
        }
      }
    }
  }
