package toolycity.realtime

import cats.effect.{ExitCode, IO, IOApp, Ref}
import cats.syntax.all.*
import fs2.Stream
import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.concurrent.TimeUnit
import org.testcontainers.containers.GenericContainer
import org.testcontainers.DockerClientFactory
import org.testcontainers.kafka.KafkaContainer
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using
import toolycity.*
import toolycity.domain.*
import toolycity.persistence.RealtimeProjectionTarget

/** Explicit disposable-container performance profile.
  *
  * Invoke with integration/Test/runMain
  * toolycity.realtime.RealtimePipelinePerformanceProfile normal. It is not
  * registered as an automatically running test.
  */
object RealtimePipelinePerformanceProfile extends IOApp:
  private val MiB = 1024L * 1024L
  private val GiB = 1024L * MiB
  private val DatabasePoolSize = 16

  private final case class Profile(
      name: String,
      warmupEvents: Int,
      measuredEvents: Int,
      vehicles: Int,
      interval: FiniteDuration,
      timeout: FiniteDuration,
      minimumFreeBytes: Long
  )

  private final case class Attempt(
      index: Int,
      vehicle: Int,
      receivedAt: Instant,
      startedAt: FiniteDuration,
      eventId: Option[String],
      acknowledgeNanos: Option[Long],
      failure: Option[String]
  )

  private final case class ProjectionResult(
      visible: Int,
      latencyNanos: Vector[Long],
      sourceAgeNanos: Vector[Long],
      missingVehicleIds: Vector[Int]
  )

  private final case class Result(
      profile: Profile,
      warmupAccepted: Int,
      warmupElapsed: FiniteDuration,
      measuredElapsed: FiniteDuration,
      measured: Vector[Attempt],
      durableCounts: (Long, Long, Long),
      projection: ProjectionResult,
      lagSamples: Vector[Long],
      databaseBytesBefore: Long,
      databaseBytesAfter: Long,
      postgresVolumeBytesBefore: Long,
      postgresVolumeBytesAfter: Long,
      kafkaVolumeBytesBefore: Long,
      kafkaVolumeBytesAfter: Long,
      redisUsedMemoryBytes: Long,
      redisKeys: Long,
      availableBytesBefore: Long,
      availableBytesAfter: Long,
      gcMillisBefore: Long,
      gcMillisAfter: Long,
      peakHeapBytes: Long,
      dockerMemoryBytes: Long,
      dockerProcessors: Int,
      renderedMetrics: String
  )

  def run(args: List[String]): IO[ExitCode] =
    args match
      case List("normal") => runProfile(normal).flatMap(finish)
      case List("scale")  => runProfile(scale).flatMap(finish)
      case _              =>
        IO.println("Choose exactly one explicit profile: normal or scale")
          .as(ExitCode.Error)

  private def normal: Profile =
    Profile(
      "normal",
      warmupEvents = 1000,
      measuredEvents = 6000,
      vehicles = 1000,
      interval = 5.millis,
      timeout = 3.minutes,
      minimumFreeBytes = 512L * MiB
    )

  private def scale: Profile =
    Profile(
      "scale",
      warmupEvents = 5000,
      measuredEvents = 60000,
      vehicles = 5000,
      interval = 1.millis,
      timeout = 5.minutes,
      minimumFreeBytes = 2L * GiB
    )

  private def finish(result: Result): IO[ExitCode] =
    val accepted = result.measured.count(_.eventId.nonEmpty)
    val failures = result.measured.count(_.failure.nonEmpty)
    val expectedDurable =
      (result.profile.warmupEvents + result.profile.measuredEvents).toLong
    val allEventsDurable =
      result.durableCounts == (
        expectedDurable,
        expectedDurable,
        expectedDurable
      )
    val projectionTargetMet =
      result.projection.visible == result.profile.vehicles &&
        result.projection.missingVehicleIds.isEmpty
    val latencyTargetMet =
      percentile(result.projection.latencyNanos, 0.95) <= 3.seconds.toNanos &&
        percentile(result.projection.latencyNanos, 0.99) <= 4.seconds.toNanos
    val passed =
      accepted == result.profile.measuredEvents && failures == 0 &&
        allEventsDurable && projectionTargetMet && latencyTargetMet
    IO.println(render(result, passed))
      .as(
        if passed then ExitCode.Success else ExitCode.Error
      )

  private def runProfile(profile: Profile): IO[Result] =
    IntegrationServices.postgres
      .use { postgres =>
        IntegrationServices.kafka.use { kafka =>
          IntegrationServices.redis.use { case (redisContainer, cacheConfig) =>
            for
              availableBefore <- hostAvailableBytes
              _ <- requireSpace(profile, availableBefore)
              _ <- IntegrationServices.migrate(postgres)
              metrics <- IntegrationServices.runtimeMetrics
              result <- Database
                .resource(
                  postgres.database.copy(maxPoolSize = DatabasePoolSize),
                  metrics,
                  metrics
                )
                .use { database =>
                  Cache.resource(cacheConfig).use { redis =>
                    val bootstrap = kafka.getBootstrapServers
                    val logger =
                      Slf4jLogger.getLoggerFromName[IO](
                        "toolycity-realtime-performance"
                      )
                    for
                      _ <- database.catalog.registerProviderMetadata(
                        RealtimePublisherFixtures.metadata
                      )
                      _ <- KafkaTopicLifecycle.initializeTopics(bootstrap)
                      postgresBefore <- allocatedBytes(
                        postgres.container,
                        "/var/lib/postgresql"
                      )
                      kafkaBefore <- kafkaAllocatedBytes(kafka)
                      _ <- IntegrationServices.refreshStorageEvidence(
                        postgres.storageMeasurementPath,
                        postgresBefore + kafkaBefore,
                        postgresBefore,
                        coveredGrowthWatermark = 0L,
                        availableBytes = availableBefore
                      )
                      databaseBefore <- databaseBytes(database)
                      gcBefore <- gcCollectionMillis
                      heapPeak <- Ref.of[IO, Long](heapUsedBytes)
                      lagSamples <- Ref.of[IO, Vector[Long]](Vector.empty)
                      result <- RealtimeEventConsumer
                        .resource(bootstrap, database, logger, Some(metrics))
                        .use { consumer =>
                          RealtimeProjectionWorker
                            .resource(database, redis, logger, Some(metrics))
                            .use { worker =>
                              RealtimeEventPublisher
                                .resource(
                                  bootstrap,
                                  RealtimeSnapshotAdmission.fromCatalog(
                                    database.catalog
                                  ),
                                  RealtimeKafkaStorageAdmission
                                    .fromStorageController(
                                      database.storageAdmission
                                    ),
                                  Some(metrics)
                                )
                                .use { publisher =>
                                  for
                                    sampler <- startSampler(
                                      metrics,
                                      lagSamples,
                                      heapPeak
                                    )
                                    _ <- IO.println(
                                      profile.name + ": starting warmup offered=" +
                                        profile.warmupEvents
                                    )
                                    warmupStart <- IO.monotonic
                                    warmup <- publishPhase(
                                      publisher,
                                      profile,
                                      firstIndex = 0,
                                      count = profile.warmupEvents
                                    )
                                    _ <- IO.println(
                                      profile.name + ": warmup finished accepted=" +
                                        warmup.count(_.eventId.nonEmpty) +
                                        " failures=" +
                                        warmup.count(_.failure.nonEmpty)
                                    )
                                    warmupDurable <- database.transaction {
                                      connection =>
                                        (
                                          scalar(
                                            connection,
                                            "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
                                              "WHERE provider_id = 'publisher-fixture'"
                                          ),
                                          scalar(
                                            connection,
                                            "SELECT count(*) FROM toolycity.realtime_event_receipt " +
                                              "WHERE provider_id = 'publisher-fixture'"
                                          )
                                        )
                                    }
                                    warmupMetrics <- metrics.renderedMetrics
                                    consumerReady <- consumer.healthy
                                    _ <- IO.println(
                                      profile.name + ": warmup checkpoint durable=" +
                                        warmupDurable._1 +
                                        " receipts=" + warmupDurable._2 +
                                        " consumer_healthy=" + consumerReady +
                                        " metrics=" +
                                        warmupMetrics.linesIterator
                                          .filter(line =>
                                            line.startsWith(
                                              "toolycity_realtime_events_total"
                                            ) || line.startsWith(
                                              "toolycity_kafka_consumer_lag_records "
                                            )
                                          )
                                          .mkString(" | ")
                                    )
                                    _ <- awaitMetricCount(
                                      metrics,
                                      "vehicle",
                                      "consumed",
                                      profile.warmupEvents.toLong,
                                      profile.timeout
                                    )
                                    _ <- awaitProjectionDrain(
                                      database,
                                      profile.timeout
                                    )
                                    warmupEnd <- IO.monotonic
                                    drainedMetrics <- metrics.renderedMetrics
                                    _ <- IO.println(
                                      profile.name + ": warmup drained seconds=" +
                                        (warmupEnd - warmupStart).toNanos / 1e9 +
                                        " stage_metrics=" +
                                        drainedMetrics.linesIterator
                                          .filter(line =>
                                            line.startsWith(
                                              "toolycity_realtime_stage_duration_seconds"
                                            ) && (
                                              line.contains(
                                                "stage=\"consumer_processing\""
                                              ) || line.contains(
                                                "stage=\"consumer_offset_commit\""
                                              ) || line.contains(
                                                "stage=\"publisher_operation\""
                                              ) || line.contains(
                                                "stage=\"producer_to_broker_ack\""
                                              ) || line.contains(
                                                "stage=\"redis_projection\""
                                              )
                                            )
                                          )
                                          .mkString(" | ")
                                    )
                                    _ <- IO.println(
                                      profile.name + ": starting measured offered=" +
                                        profile.measuredEvents
                                    )
                                    measuredStart <- IO.monotonic
                                    measured <- publishPhase(
                                      publisher,
                                      profile,
                                      firstIndex = profile.warmupEvents,
                                      count = profile.measuredEvents
                                    )
                                    measuredEnd <- IO.monotonic
                                    _ <- awaitMetricCount(
                                      metrics,
                                      "vehicle",
                                      "consumed",
                                      (
                                        profile.warmupEvents + profile.measuredEvents
                                      ).toLong,
                                      profile.timeout
                                    )
                                    _ <- IO.println(
                                      profile.name + ": all broker offsets committed"
                                    )
                                    _ <- awaitProjectionDrain(
                                      database,
                                      profile.timeout
                                    )
                                    _ <- IO.println(
                                      profile.name + ": projection backlog drained"
                                    )
                                    _ <- IO.println(
                                      profile.name + ": checking latest Redis projections"
                                    )
                                    projection <- awaitLatestProjections(
                                      redis,
                                      profile,
                                      measured,
                                      profile.timeout
                                    )
                                    rendered <- metrics.renderedMetrics
                                    counts <- database.transaction {
                                      connection =>
                                        val observations = scalar(
                                          connection,
                                          "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
                                            "WHERE provider_id = 'publisher-fixture'"
                                        )
                                        val receipts = scalar(
                                          connection,
                                          "SELECT count(*) FROM toolycity.realtime_event_receipt " +
                                            "WHERE provider_id = 'publisher-fixture'"
                                        )
                                        val identities = scalar(
                                          connection,
                                          "SELECT count(*) FROM toolycity.realtime_measurement_identity " +
                                            "WHERE provider_id = 'publisher-fixture'"
                                        )
                                        (observations, receipts, identities)
                                    }
                                    healthy <- worker.healthy
                                    _ <-
                                      if healthy then IO.unit
                                      else
                                        IO.raiseError(
                                          new IllegalStateException(
                                            "projection worker was degraded at profile completion"
                                          )
                                        )
                                    _ <- sampler._1.cancel
                                    samples <- sampler._2.get
                                    databaseAfter <- databaseBytes(database)
                                    postgresAfter <- allocatedBytes(
                                      postgres.container,
                                      "/var/lib/postgresql"
                                    )
                                    kafkaAfter <- kafkaAllocatedBytes(kafka)
                                    redisStats <- redisContainerStats(
                                      redisContainer,
                                      cacheConfig.password.value
                                    )
                                    availableAfter <- hostAvailableBytes
                                    gcAfter <- gcCollectionMillis
                                    peak <- heapPeak.get
                                    dockerInfo <- IO.blocking(
                                      DockerClientFactory
                                        .instance()
                                        .client()
                                        .infoCmd()
                                        .exec()
                                    )
                                  yield Result(
                                    profile,
                                    warmup.count(_.eventId.nonEmpty),
                                    warmupEnd - warmupStart,
                                    measuredEnd - measuredStart,
                                    measured,
                                    counts,
                                    projection,
                                    samples,
                                    databaseBefore,
                                    databaseAfter,
                                    postgresBefore,
                                    postgresAfter,
                                    kafkaBefore,
                                    kafkaAfter,
                                    redisStats._1,
                                    redisStats._2,
                                    availableBefore,
                                    availableAfter,
                                    gcBefore,
                                    gcAfter,
                                    peak,
                                    dockerInfo.getMemTotal,
                                    dockerInfo.getNCPU,
                                    rendered
                                  )
                                }
                            }
                        }
                    yield result
                  }
                }
            yield result
          }
        }
      }
      .timeoutTo(
        profile.timeout,
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            profile.name + " realtime profile exceeded its whole-run limit"
          )
        )
      )

  private def publishPhase(
      publisher: RealtimeEventPublisher,
      profile: Profile,
      firstIndex: Int,
      count: Int
  ): IO[Vector[Attempt]] =
    Stream
      .range(0, count)
      .covary[IO]
      .metered(profile.interval)
      .parEvalMapUnordered(16) { localIndex =>
        val index = firstIndex + localIndex
        val vehicle = localIndex % profile.vehicles
        val vehicleId = f"perf-vehicle-${vehicle + 1}%05d"
        val receivedAt = Instant.now().truncatedTo(ChronoUnit.MICROS)
        val snapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
          receivedAt,
          receivedAt,
          vehicleValue = vehicleId,
          entityValue = "perf-entity-" + vehicleId
        )
        IO.monotonic
          .flatMap { started =>
            publisher.publish(snapshot).attempt.flatMap { result =>
              IO.monotonic.map { finished =>
                result match
                  case Right(outcome) =>
                    Attempt(
                      index,
                      vehicle,
                      receivedAt,
                      started,
                      outcome.events.headOption.map(_.eventId),
                      Some((finished - started).toNanos),
                      None
                    )
                  case Left(error) =>
                    Attempt(
                      index,
                      vehicle,
                      receivedAt,
                      started,
                      None,
                      None,
                      Some(error.getClass.getSimpleName)
                    )
              }
            }
          }
          .flatTap { attempt =>
            val completed = localIndex + 1
            if completed % 100 == 0 || completed == count then
              IO.println(
                profile.name + ": attempt index=" + (attempt.index + 1) +
                  " accepted=" + attempt.eventId.nonEmpty +
                  " latency_ms=" +
                  attempt.acknowledgeNanos.fold(-1.0)(_ / 1e6) +
                  " latest_failure=" + attempt.failure.getOrElse("none")
              )
            else IO.unit
          }
      }
      .compile
      .toVector
      .timeout(profile.timeout)

  private def startSampler(
      metrics: RuntimeMetrics,
      lagSamples: Ref[IO, Vector[Long]],
      heapPeak: Ref[IO, Long]
  ): IO[(cats.effect.FiberIO[Unit], Ref[IO, Vector[Long]])] =
    Stream
      .awakeEvery[IO](1.second)
      .evalMap { _ =>
        metrics.renderedMetrics.flatMap { rendered =>
          val lag =
            metricValue(rendered, "toolycity_kafka_consumer_lag_records")
          lagSamples.update { previous =>
            if previous.size < 360 then previous :+ lag else previous
          }
        } *> IO(heapUsedBytes).flatMap { used =>
          heapPeak.update(math.max(_, used))
        }
      }
      .compile
      .drain
      .start
      .map(_ -> lagSamples)

  private def awaitMetricCount(
      metrics: RuntimeMetrics,
      family: String,
      outcome: String,
      expected: Long,
      timeout: FiniteDuration
  ): IO[Unit] =
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def loop: IO[Unit] =
        metrics.renderedMetrics.flatMap { rendered =>
          val observed = eventMetricValue(rendered, family, outcome)
          if observed >= expected then IO.unit
          else
            polls.updateAndGet(_ + 1).flatMap { count =>
              val consumed = eventMetricValue(rendered, family, "consumed")
              val retried = eventMetricValue(rendered, family, "retried")
              val lag = metricValue(
                rendered,
                "toolycity_kafka_consumer_lag_records"
              )
              val progress =
                if count % 100 == 0 then
                  IO.println(
                    "realtime profile wait: family=" + family +
                      " outcome=" + outcome + " observed=" + observed +
                      " expected=" + expected + " consumed=" + consumed +
                      " retried=" + retried + " lag=" + lag
                  )
                else IO.unit
              progress *> IO.monotonic.flatMap { now =>
                if now - started >= timeout then
                  IO.raiseError(
                    new java.util.concurrent.TimeoutException(
                      "profile did not observe expected metric: family=" +
                        family + " outcome=" + outcome + " expected=" +
                        expected + " observed=" + observed + " consumed=" +
                        consumed + " retried=" + retried + " lag=" + lag
                    )
                  )
                else IO.sleep(50.millis) *> loop
              }
            }
        }
      loop
    }

  private def eventMetricValue(
      rendered: String,
      family: String,
      outcome: String
  ): Long =
    val prefix =
      "toolycity_realtime_events_total{family=\"" + family +
        "\",outcome=\"" + outcome + "\"} "
    rendered.linesIterator
      .find(_.startsWith(prefix))
      .flatMap(_.drop(prefix.length).trim.toLongOption)
      .getOrElse(0L)

  private def awaitLine(
      metrics: RuntimeMetrics,
      expected: String,
      timeout: FiniteDuration
  ): IO[Unit] =
    IO.monotonic.flatMap { started =>
      def loop: IO[Unit] =
        metrics.renderedMetrics.flatMap { rendered =>
          if rendered.linesIterator.contains(expected) then IO.unit
          else
            IO.monotonic.flatMap { now =>
              if now - started >= timeout then
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    "profile did not observe expected metric: " + expected
                  )
                )
              else IO.sleep(50.millis) *> loop
            }
        }
      loop
    }

  private def awaitProjectionDrain(
      database: Database,
      timeout: FiniteDuration
  ): IO[Unit] =
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def loop: IO[Unit] =
        database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
          if backlog.pendingKeys == 0L then IO.unit
          else
            polls.updateAndGet(_ + 1).flatMap { count =>
              val progress =
                if count % 100 == 0 then
                  IO.println(
                    "realtime profile projection wait: pending=" +
                      backlog.pendingKeys + " oldest=" +
                      backlog.oldestRequestedAt
                        .map(_.toString)
                        .getOrElse("none")
                  )
                else IO.unit
              progress *> IO.monotonic.flatMap { now =>
                if now - started >= timeout then
                  IO.raiseError(
                    new java.util.concurrent.TimeoutException(
                      "projection backlog did not drain; pending=" +
                        backlog.pendingKeys
                    )
                  )
                else IO.sleep(50.millis) *> loop
              }
            }
        }
      loop
    }

  private def awaitLatestProjections(
      redis: dev.profunktor.redis4cats.RedisCommands[IO, String, String],
      profile: Profile,
      attempts: Vector[Attempt],
      timeout: FiniteDuration
  ): IO[ProjectionResult] =
    val latest = attempts
      .filter(_.eventId.nonEmpty)
      .groupBy(_.vehicle)
      .view
      .mapValues(_.maxBy(_.index))
      .toMap
    (IO.monotonic, Ref.of[IO, Int](0)).tupled.flatMap { (started, polls) =>
      def inspect(
          remaining: Map[Int, Attempt],
          latencies: Vector[Long],
          sourceAges: Vector[Long]
      ): IO[ProjectionResult] =
        if remaining.isEmpty then
          IO.pure(
            ProjectionResult(
              latencies.size,
              latencies,
              sourceAges,
              Vector.empty
            )
          )
        else
          Stream
            .emits(remaining.toVector)
            .covary[IO]
            .parEvalMapUnordered(16) { case (vehicle, attempt) =>
              val vehicleId = f"perf-vehicle-${vehicle + 1}%05d"
              val target = RealtimeProjectionTarget.Vehicle(
                RealtimePublisherFixtures.providerId.value,
                "dataset",
                RealtimePublisherFixtures.namespace.value,
                vehicleId
              )
              val (_, valueKey) = RealtimeProjectionWorker.redisKeys(target)
              redis.get(valueKey).flatMap { payload =>
                val received = payload
                  .flatMap(value =>
                    "\"(?:positionReceivedAt|sourceReceivedAt)\"\\s*:\\s*\"([^\"]+)\"".r
                      .findFirstMatchIn(value)
                      .map(_.group(1))
                  )
                  .flatMap(value =>
                    scala.util.Try(Instant.parse(value)).toOption
                  )
                if received.contains(attempt.receivedAt) then
                  IO.monotonic.map { completedAt =>
                    Some(
                      (
                        vehicle,
                        (completedAt - attempt.startedAt).toNanos,
                        math.max(
                          0L,
                          java.time.Duration
                            .between(attempt.receivedAt, Instant.now())
                            .toNanos
                        )
                      )
                    )
                  }
                else IO.pure(None)
              }
            }
            .compile
            .toVector
            .flatMap { visible =>
              val completed = visible.flatten
              val completedVehicles = completed.map(_._1).toSet
              val next = remaining -- completedVehicles
              val nextLatencies = latencies ++ completed.map(_._2)
              val nextSourceAges = sourceAges ++ completed.map(_._3)
              if next.isEmpty then
                IO.pure(
                  ProjectionResult(
                    nextLatencies.size,
                    nextLatencies,
                    nextSourceAges,
                    Vector.empty
                  )
                )
              else
                polls.updateAndGet(_ + 1).flatMap { poll =>
                  val progress =
                    if poll % 100 == 0 then
                      IO.println(
                        "realtime profile Redis wait: visible=" +
                          nextLatencies.size + " expected=" + profile.vehicles +
                          " remaining=" + next.size + " first_vehicle=" +
                          next.keys.minOption.getOrElse(-1)
                      )
                    else IO.unit
                  progress *> IO.monotonic.flatMap { now =>
                    if now - started >= timeout then
                      IO.pure(
                        ProjectionResult(
                          nextLatencies.size,
                          nextLatencies,
                          nextSourceAges,
                          next.keys.toVector.sorted
                        )
                      )
                    else
                      IO.sleep(50.millis) *>
                        inspect(next, nextLatencies, nextSourceAges)
                  }
                }
            }
      inspect(latest, Vector.empty, Vector.empty)
    }

  private def databaseBytes(database: Database): IO[Long] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT pg_database_size(current_database())"
        )
      ) { statement =>
        val result = statement.executeQuery()
        try
          if result.next() then result.getLong(1)
          else throw new IllegalStateException("database size was unavailable")
        finally result.close()
      }
    }

  private def scalar(connection: java.sql.Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      val result = statement.executeQuery()
      try
        if result.next() then result.getLong(1)
        else
          throw new IllegalStateException("profile count query returned no row")
      finally result.close()
    }

  private def allocatedBytes(
      container: GenericContainer[?],
      path: String
  ): IO[Long] =
    IO.blocking {
      val result =
        container.execInContainer("du", "-sx", "--block-size=1", path)
      if result.getExitCode != 0 then
        throw new IllegalStateException(
          "container volume measurement failed: exit=" + result.getExitCode +
            " stdout=" + result.getStdout.trim +
            " stderr=" + result.getStderr.trim
        )
      result.getStdout.trim.takeWhile(_.isDigit).toLong
    }

  private def kafkaAllocatedBytes(container: KafkaContainer): IO[Long] =
    IO.blocking {
      val result = container.execInContainer(
        "du",
        "-sx",
        "--block-size=1",
        "/var/lib/kafka/data"
      )
      if result.getExitCode != 0 then
        throw new IllegalStateException(
          "Kafka volume measurement failed: exit=" + result.getExitCode +
            " stdout=" + result.getStdout.trim +
            " stderr=" + result.getStderr.trim
        )
      result.getStdout.trim.takeWhile(_.isDigit).toLong
    }

  private def redisContainerStats(
      container: IntegrationServices.RedisContainer,
      password: String
  ): IO[(Long, Long)] =
    IO.blocking {
      def command(args: String*): String =
        val result = container.execInContainer(args*)
        if result.getExitCode != 0 then
          throw new IllegalStateException("Redis statistics query failed")
        result.getStdout.trim
      val memory = command(
        "redis-cli",
        "--no-auth-warning",
        "-a",
        password,
        "INFO",
        "memory"
      )
      val keys = command(
        "redis-cli",
        "--no-auth-warning",
        "-a",
        password,
        "DBSIZE"
      ).toLong
      val used = "(?m)^used_memory:(\\d+)".r
        .findFirstMatchIn(memory)
        .map(_.group(1).toLong)
        .getOrElse(0L)
      used -> keys
    }

  private def hostAvailableBytes: IO[Long] =
    IO.blocking {
      Files
        .getFileStore(Paths.get(System.getProperty("user.dir")))
        .getUsableSpace
    }

  private def requireSpace(profile: Profile, availableBytes: Long): IO[Unit] =
    if availableBytes < profile.minimumFreeBytes then
      IO.raiseError(
        new IllegalStateException(
          profile.name + " profile needs " + profile.minimumFreeBytes +
            " free disposable bytes; found " + availableBytes
        )
      )
    else IO.unit

  private def gcCollectionMillis: IO[Long] =
    IO(
      ManagementFactory.getGarbageCollectorMXBeans.asScala
        .map(bean => math.max(0L, bean.getCollectionTime))
        .sum
    )

  private def heapUsedBytes: Long =
    val runtime = Runtime.getRuntime
    runtime.totalMemory() - runtime.freeMemory()

  private def metricValue(rendered: String, name: String): Long =
    rendered.linesIterator
      .find(_.startsWith(name + " "))
      .flatMap(_.drop(name.length).trim.toLongOption)
      .getOrElse(-1L)

  private def percentile(values: Vector[Long], quantile: Double): Long =
    if values.isEmpty then Long.MaxValue
    else
      val sorted = values.sorted
      val rank = math.ceil(quantile * sorted.size.toDouble).toInt.max(1)
      sorted(math.min(sorted.size - 1, rank - 1))

  private def summary(name: String, values: Vector[Long]): String =
    val overFiveSeconds = values.count(_ > 5.seconds.toNanos)
    val overFivePercent =
      if values.isEmpty then Double.NaN
      else overFiveSeconds.toDouble * 100.0 / values.size.toDouble
    name + " count=" + values.size +
      " p50_ms=" + percentile(values, 0.50) / 1e6 +
      " p95_ms=" + percentile(values, 0.95) / 1e6 +
      " p99_ms=" + percentile(values, 0.99) / 1e6 +
      " max_ms=" + values.maxOption.getOrElse(-1L) / 1e6 +
      " over_5s_percent=" + overFivePercent

  private def render(result: Result, passed: Boolean): String =
    val accepted = result.measured.count(_.eventId.nonEmpty)
    val failures = result.measured.count(_.failure.nonEmpty)
    val ackLatencies = result.measured.flatMap(_.acknowledgeNanos)
    val samples = result.lagSamples.filter(_ >= 0L)
    val metricLines = result.renderedMetrics.linesIterator
      .filter(line =>
        line.startsWith("toolycity_db_transactions_total") ||
          line.startsWith("toolycity_db_transaction_duration_seconds") ||
          line.startsWith("toolycity_hikari_connections_") ||
          line.startsWith("toolycity_session_lock_connections_") ||
          (line.startsWith("toolycity_realtime_stage_duration_seconds") &&
            (line.contains("_count{") || line.contains("_sum{")))
      )
      .mkString("\n")
    val rate =
      result.profile.measuredEvents.toDouble /
        math.max(result.measuredElapsed.toNanos.toDouble / 1e9, 0.001)
    val sourceAge = summary(
      "synthetic_source_age_at_projection",
      result.projection.sourceAgeNanos
    )
    val targetPartitions = KafkaTopicLifecycle.specs
      .filter(spec => RealtimeEventConsumer.Topics.contains(spec.name))
      .map(_.partitions)
      .sum
    val gcMillis = result.gcMillisAfter - result.gcMillisBefore
    """TC-006 realtime performance profile: """ + result.profile.name + "\n" +
      "status=" + (if passed then "PASS" else "MISS") + "\n" +
      "environment java=" + System.getProperty("java.runtime.version") +
      " scala=" + scala.util.Properties.versionNumberString +
      " processors=" + Runtime.getRuntime.availableProcessors() +
      " docker_memory_bytes=" + result.dockerMemoryBytes +
      " docker_processors=" + result.dockerProcessors +
      " jvm_max_heap_bytes=" + Runtime.getRuntime.maxMemory() +
      " peak_heap_bytes=" + result.peakHeapBytes +
      " gc_collection_ms_delta=" + gcMillis + "\n" +
      "containers postgres=" + ContainerImages.image("POSTGIS_IMAGE") +
      " kafka=" + ContainerImages.image("KAFKA_IMAGE") +
      " redis=" + ContainerImages.image("REDIS_IMAGE") + "\n" +
      "profile warmup_offered=" + result.profile.warmupEvents +
      " warmup_accepted=" + result.warmupAccepted +
      " warmup_elapsed_seconds=" + result.warmupElapsed.toNanos / 1e9 +
      " measured_offered=" + result.profile.measuredEvents +
      " target_rate_per_second=" +
      (1.second.toNanos.toDouble / result.profile.interval.toNanos) +
      " actual_offer_rate_per_second=" + rate +
      " measured_elapsed_seconds=" + result.measuredElapsed.toNanos / 1e9 +
      " accepted=" + accepted + " publish_failures=" + failures + "\n" +
      "durable_observations=" + result.durableCounts._1 +
      " receipts=" + result.durableCounts._2 +
      " logical_identities=" + result.durableCounts._3 +
      " projected_latest_vehicle_keys=" + result.projection.visible +
      " projection_keys_required=" + result.profile.vehicles +
      " non_latest_revisions=" +
      math.max(0, accepted - result.projection.visible) +
      " missing_latest_keys=" + result.projection.missingVehicleIds.size + "\n" +
      summary("producer_ack_latency", ackLatencies) + "\n" +
      summary(
        "accepted_to_readable_latest_projection",
        result.projection.latencyNanos
      ) + "\n" +
      sourceAge + "\n" +
      "consumer_lag_records_start=" + samples.headOption.getOrElse(-1L) +
      " peak=" + samples.maxOption.getOrElse(-1L) +
      " end=" + samples.lastOption.getOrElse(-1L) +
      " samples=" + samples.size + "\n" +
      "postgres_database_bytes_before=" + result.databaseBytesBefore +
      " after=" + result.databaseBytesAfter +
      " delta=" + (result.databaseBytesAfter - result.databaseBytesBefore) + "\n" +
      "postgres_volume_bytes_before=" + result.postgresVolumeBytesBefore +
      " after=" + result.postgresVolumeBytesAfter +
      " kafka_volume_bytes_before=" + result.kafkaVolumeBytesBefore +
      " after=" + result.kafkaVolumeBytesAfter + "\n" +
      "redis_used_memory_bytes=" + result.redisUsedMemoryBytes +
      " redis_keys=" + result.redisKeys +
      " host_available_bytes_before=" + result.availableBytesBefore +
      " after=" + result.availableBytesAfter + "\n" +
      "bounded_settings max_message_bytes=" +
      RealtimeEventV1.MaxSerializedMessageBytes +
      " producer_buffer_bytes=4194304 producer_batch_bytes=16384 producer_linger_ms=5 " +
      "publisher_max_in_flight=16 consumer_partitions=" + targetPartitions +
      " consumer_max_commit_batch=128 consumer_offset_commit_interval_ms=500" +
      " consumer_max_poll_records=32 consumer_prefetch_batches=2 " +
      "consumer_fetch_max_bytes=6291456 consumer_max_partition_fetch_bytes=2097152 database_max_pool_size=16\n" +
      "metrics:\n" + metricLines + "\n" +
      "scale_profile=available_only_when_explicitly_selected_and_space_check_passes"
