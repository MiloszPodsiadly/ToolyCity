package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.std.Queue
import com.comcast.ip4s.*
import io.circe.Json
import munit.CatsEffectSuite
import org.http4s.{Request, Status}
import org.http4s.circe.CirceEntityDecoder.*
import org.http4s.dsl.io.*
import org.http4s.implicits.*
import org.typelevel.log4cats.slf4j.Slf4jLogger
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.{Duration as JavaDuration}
import scala.concurrent.duration.*
import toolycity.persistence.TelemetryOutcome

class HealthSuite extends CatsEffectSuite:
  private val health = HealthConfig(20.millis, 200.millis)
  private val allUp = Dependency.values.map(_ -> IO.pure(true)).toMap
  private val appConfig =
    AppConfig(HttpConfig(host"127.0.0.1", port"0", 1.second), health)

  test("liveness does not evaluate readiness") {
    val routes =
      Health.routes(IO.raiseError(new AssertionError("readiness evaluated")))
    routes.orNotFound.run(Request[IO](uri = uri"/health/live")).flatMap {
      response =>
        assertEquals(response.status, Status.Ok)
        response
          .as[Json]
          .map(body =>
            assertEquals(body, Json.obj("status" -> Json.fromString("up")))
          )
    }
  }

  test("readiness is 200 only with all registered probes passing") {
    Health.monitor(health, allUp).use { ready =>
      Health
        .routes(ready)
        .orNotFound
        .run(Request[IO](uri = uri"/health/ready"))
        .flatMap { response =>
          assertEquals(response.status, Status.Ok)
          response
            .as[Json]
            .map(body =>
              assertEquals(body, Json.obj("status" -> Json.fromString("ready")))
            )
        }
    }
  }

  test("missing, failing and timed out probes lead to a generic 503") {
    val checks = Map(
      Dependency.Postgres -> IO.raiseError[Boolean](
        new RuntimeException("sample-password")
      ),
      Dependency.Kafka -> IO.never[Boolean]
    )
    Health.monitor(health, checks).use { ready =>
      Health
        .routes(ready)
        .orNotFound
        .run(Request[IO](uri = uri"/health/ready"))
        .flatMap { response =>
          assertEquals(response.status, Status.ServiceUnavailable)
          response.as[Json].map { body =>
            assertEquals(
              body,
              Json.obj("status" -> Json.fromString("unavailable"))
            )
          }
        }
    }
  }

  test("readiness and metrics share probe status and expire stale success") {
    for
      clock <- Ref.of[IO, FiniteDuration](Duration.Zero)
      postgresUp <- Ref.of[IO, Boolean](true)
      samples <- Queue.unbounded[IO, List[ProbeSample]]
      logger <- IO.pure(
        Slf4jLogger.getLoggerFromName[IO]("toolycity-health-test")
      )
      snapshot <- ProbeSnapshot.create(health.maxSampleAge, clock.get)
      metrics <- RuntimeMetrics.create(logger, snapshot)
      checks = allUp.updated(Dependency.Postgres, postgresUp.get)
      ready <- Health
        .monitorUsingSnapshot(
          health,
          checks,
          snapshot,
          observed => metrics.probes(observed) *> samples.offer(observed)
        )
        .use { isReady =>
          def awaitPostgresStatus(up: Boolean): IO[Unit] =
            samples.take.flatMap { observed =>
              if observed.exists(sample =>
                  sample.dependency == Dependency.Postgres && sample.up == up
                )
              then IO.unit
              else awaitPostgresStatus(up)
            }

          def readyStatus: IO[Status] =
            Health
              .routes(isReady)
              .orNotFound
              .run(Request[IO](uri = uri"/health/ready"))
              .map(_.status)

          for
            _ <- samples.take
            initiallyReady <- isReady
            _ = assert(initiallyReady)
            _ <- postgresUp.set(false)
            _ <- awaitPostgresStatus(false)
            unavailable <- readyStatus
            _ = assertEquals(unavailable, Status.ServiceUnavailable)
            failedMetrics <- metrics.routes.orNotFound
              .run(Request[IO](uri = uri"/metrics"))
              .flatMap(_.bodyText.compile.string)
            _ = assert(
              failedMetrics.contains(
                "toolycity_dependency_up{dependency=\"postgres\"} 0"
              )
            )
            _ <- postgresUp.set(true)
            _ <- awaitPostgresStatus(true)
            recovered <- readyStatus
            _ = assertEquals(recovered, Status.Ok)
            result = isReady
          yield result
        }
      _ <- clock.set(health.maxSampleAge + 1.nanosecond)
      stale <- ready
      _ = assert(!stale)
      staleMetrics <- metrics.routes.orNotFound
        .run(Request[IO](uri = uri"/metrics"))
        .flatMap(_.bodyText.compile.string)
      _ = assert(
        staleMetrics.contains(
          "toolycity_dependency_up{dependency=\"postgres\"} 0"
        )
      )
      _ = assert(
        staleMetrics.contains(
          "toolycity_dependency_probe_fresh{dependency=\"postgres\"} 0"
        )
      )
    yield ()
  }

  test("operational metrics expose bounded persistence and storage state") {
    val logger = Slf4jLogger.getLoggerFromName[IO]("toolycity-metrics-test")
    val sampledAt = java.time.Instant.now().minusSeconds(600)
    val measurement = StorageMeasurement(
      completeness = MeasurementCompleteness.Complete,
      observedAllocatedBytes = Some(1234L),
      allocatedBytes = Map("postgres_volume" -> 1234L),
      unavailableSources = Map.empty,
      invalidSources = Map.empty,
      sampledAt = sampledAt,
      projectName = "toolycity",
      storageIdentity = "a" * 64,
      expectedSources = Set("postgres_volume"),
      allocatedBytesByService = Map("postgres" -> 1234L),
      coverageStatus = "complete",
      inventoryStatus = "complete",
      spaceAvailability = StorageSpaceAvailability(
        "available",
        Some(5000L),
        1,
        1,
        Map.empty
      ),
      hostStorage = HostStorageMeasurement(
        "unavailable",
        None,
        "outside test scope"
      ),
      coveredGrowthWatermark = Some(0L)
    )

    for
      snapshot <- ProbeSnapshot.create(health.maxSampleAge)
      metrics <- RuntimeMetrics.create(logger, snapshot)
      _ = metrics.transactionCompleted(TelemetryOutcome.Success, 1_000_000_000L)
      _ = metrics.transactionCompleted(TelemetryOutcome.Failure, 500_000_000L)
      _ = metrics.poolSnapshot(2, 1, 1, 4)
      _ = metrics.sessionLockSnapshot(1, 2)
      _ = metrics.retentionCompleted(TelemetryOutcome.Success, 5L, 2_000_000L)
      _ = metrics.retentionCompleted(TelemetryOutcome.Failure, 0L, 1_000_000L)
      _ = metrics.retentionWorkerCycleCompleted(
        true,
        3_000_000L,
        0,
        2,
        1,
        1,
        Some(45L)
      )
      _ = metrics.importCompleted(TelemetryOutcome.Success, 3_000_000_000L)
      _ = metrics.importCompleted(TelemetryOutcome.Failure, 1_000_000L)
      _ = metrics.importPhase(ScheduleImportMetricPhase.Begun)
      _ = metrics.importPhase(ScheduleImportMetricPhase.Staging)
      _ = metrics.importPhase(ScheduleImportMetricPhase.Materializing)
      _ = metrics.importPhase(ScheduleImportMetricPhase.Ready)
      _ = metrics.importPhase(ScheduleImportMetricPhase.Failed)
      _ = metrics.importBatchCompleted()
      _ = metrics.measurementAccepted(
        StorageGrowthKind.RealtimeHistory,
        measurement,
        StorageReservationMetrics(300L, 100L, 25L)
      )
      _ = metrics.admissionDenied(
        StorageGrowthKind.RealtimeHistory,
        StorageAdmissionDenial.MeasurementStale
      )
      _ = metrics.admissionDenied(
        StorageGrowthKind.ScheduleImport,
        StorageAdmissionDenial.MeasurementIncomplete
      )
      _ = metrics.admissionDenied(
        StorageGrowthKind.ScheduleImport,
        StorageAdmissionDenial.MeasurementUnavailable
      )
      _ <- metrics.request("private-provider-42")(IO.unit)
      response <- metrics.routes.orNotFound
        .run(Request[IO](uri = uri"/metrics"))
      body <- response.bodyText.compile.string
      _ = assert(
        body.contains("toolycity_db_transactions_total{outcome=\"success\"} 1")
      )
      _ = assert(
        body.contains("toolycity_db_transactions_total{outcome=\"failure\"} 1")
      )
      _ = assert(
        body.contains("toolycity_db_transaction_duration_seconds_count 2")
      )
      _ = assert(body.contains("toolycity_hikari_connections_active 2"))
      _ = assert(body.contains("toolycity_hikari_connections_pending 1"))
      _ = assert(body.contains("toolycity_session_lock_connections_maximum 2"))
      _ = assert(
        body.contains(
          "toolycity_retention_operations_total{outcome=\"success\"} 1"
        )
      )
      _ = assert(body.contains("toolycity_retention_deleted_rows_total 5"))
      _ = assert(
        body.contains(
          "toolycity_trip_lifecycle_retention_details_deleted_total 2"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_trip_lifecycle_retention_summaries_deleted_total 1"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_trip_lifecycle_retention_markers_deleted_total 1"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_trip_lifecycle_retention_oldest_due_age_seconds 45"
        )
      )
      _ = assert(
        body.contains("toolycity_schedule_imports_total{outcome=\"success\"} 1")
      )
      _ = assert(
        body.contains("toolycity_schedule_imports_total{outcome=\"failure\"} 1")
      )
      _ = assert(body.contains("toolycity_schedule_import_batches_total 1"))
      _ = assert(
        body.contains("toolycity_retention_worker_storage_blocked 0")
      )
      _ = assert(
        body.contains(
          "toolycity_storage_admissions_total{growth=\"realtime_history\",outcome=\"accepted\"} 1"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_storage_admission_denials_total{growth=\"schedule_import\",reason=\"measurement_incomplete\"} 1"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_storage_admission_denials_total{growth=\"realtime_history\",reason=\"measurement_stale\"} 1"
        )
      )
      _ = assert(
        body.contains(
          "toolycity_storage_last_accepted_measurement_state{state=\"complete\"} 1"
        )
      )
      _ = assert(
        body.contains("toolycity_storage_last_accepted_measurement_fresh 0")
      )
      _ = assert(
        body.contains("toolycity_storage_observed_allocated_bytes 1234")
      )
      _ = assert(body.contains("toolycity_storage_active_reserved_bytes 300"))
      _ = assert(body.contains("toolycity_storage_active_consumed_bytes 100"))
      _ = assert(body.contains("toolycity_storage_uncovered_growth_bytes 25"))
      _ = assert(
        body.contains("toolycity_storage_evidence_state{state=\"missing\"} 1")
      )
      _ = assert(
        body.contains(
          "toolycity_http_request_duration_seconds_count{route=\"other\"} 1"
        )
      )
      _ = assert(!body.contains("private-provider-42"))
    yield ()
  }

  test("closing the monitor cancels an active periodic probe") {
    for
      first <- Ref.of[IO, Boolean](true)
      entered <- Deferred[IO, Unit]
      cancelled <- Deferred[IO, Unit]
      probe = first.getAndSet(false).flatMap {
        case true  => IO.pure(true)
        case false =>
          (entered.complete(()) *> IO.never[Boolean])
            .onCancel(cancelled.complete(()).void)
      }
      _ <- Health
        .monitor(
          health.copy(timeout = 10.seconds),
          allUp.updated(Dependency.Postgres, probe)
        )
        .use(_ => entered.get)
      _ <- cancelled.get
    yield ()
  }

  test("cancelling the server stops the listener and releases dependencies") {
    val client = Resource.fromAutoCloseable(
      IO(
        HttpClient
          .newBuilder()
          .connectTimeout(JavaDuration.ofSeconds(2))
          .build()
      )
    )
    client.use { http =>
      def get(port: Port) =
        val request = HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:${port.value}/health/live"))
          .timeout(JavaDuration.ofSeconds(2))
          .build()
        IO.interruptible(
          http.send(request, HttpResponse.BodyHandlers.ofString())
        )

      for
        started <- Deferred[IO, Port]
        released <- Deferred[IO, Unit]
        dependencies = Resource.make(IO.pure(allUp))(_ =>
          released.complete(()).void
        )
        _ <- Main
          .server(appConfig, _ => dependencies)
          .use { server =>
            started.complete(
              Port.fromInt(server.address.getPort).get
            ) *> IO.never
          }
          .background
          .use { _ =>
            started.get
              .flatMap(get)
              .map(response => assertEquals(response.statusCode(), 200))
          }
        _ <- released.get
        port <- started.get
        after <- get(port).attempt
        _ = assert(after.isLeft)
      yield ()
    }
  }

  test("releases dependencies when listener startup fails") {
    for
      released <- Deferred[IO, Unit]
      _ <- Main.server(appConfig, _ => Resource.pure(allUp)).use { active =>
        val occupied =
          appConfig.copy(http =
            appConfig.http.copy(port = Port.fromInt(active.address.getPort).get)
          )
        val dependencies =
          Resource.make(IO.pure(allUp))(_ => released.complete(()).void)
        Main
          .server(occupied, _ => dependencies)
          .use(_ => IO.unit)
          .attempt
          .map(result => assert(result.isLeft))
      }
      _ <- released.get
    yield ()
  }
