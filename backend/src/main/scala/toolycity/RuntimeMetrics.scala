package toolycity

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import org.http4s.HttpRoutes
import org.http4s.dsl.io.*
import org.typelevel.log4cats.Logger
import java.time.Instant
import java.util.Locale
import java.util.concurrent.atomic.{
  AtomicInteger,
  AtomicReference,
  DoubleAdder,
  LongAdder
}
import scala.concurrent.duration.FiniteDuration
import toolycity.persistence.*

final class RuntimeMetrics private (
    state: Ref[IO, RuntimeMetrics.State],
    logger: Logger[IO],
    snapshot: ProbeSnapshot
) extends PersistenceTelemetry
    with StorageAdmissionTelemetry
    with ScheduleImportTelemetry:
  import RuntimeMetrics.*

  private val transactionCounts = outcomeCounters()
  private val transactionDuration = new DurationCounter
  private val poolActive = new AtomicInteger(0)
  private val poolIdle = new AtomicInteger(0)
  private val poolPending = new AtomicInteger(0)
  private val poolMaximum = new AtomicInteger(0)
  private val lockActive = new AtomicInteger(0)
  private val lockMaximum = new AtomicInteger(0)

  private val retentionCounts = outcomeCounters()
  private val retentionDuration = new DurationCounter
  private val retentionDeletedRows = new LongAdder

  private val importCounts = outcomeCounters()
  private val importDuration = new DurationCounter
  private val importPhases = phaseCounters()
  private val importBatches = new LongAdder

  private val admissionCounts = Map.from(
    for
      growth <- StorageGrowthKind.values.toList
      outcome <- List("accepted", "denied")
    yield (growth -> outcome) -> new LongAdder
  )
  private val denialCounts = Map.from(
    for
      growth <- StorageGrowthKind.values.toList
      reason <- StorageAdmissionDenial.values.toList
    yield (growth -> reason) -> new LongAdder
  )
  private val storage = new AtomicReference[StorageGauge](StorageGauge.empty)

  def probes(samples: List[ProbeSample]): IO[Unit] =
    state
      .modify { previous =>
        val changed = samples.filter(sample =>
          previous.probes.get(sample.dependency).forall(_.up != sample.up)
        )
        val current = samples.foldLeft(previous.probes) { (probes, sample) =>
          val counters =
            probes.get(sample.dependency).fold(Timing.zero)(_.latency)
          probes.updated(
            sample.dependency,
            ProbeStatus(sample.up, counters.record(sample.duration))
          )
        }
        (previous.copy(probes = current), changed)
      }
      .flatMap(_.traverse_ { sample =>
        logger.info(s"Dependency ${sample.dependency} up=${sample.up}")
      })

  def request[A](route: String)(response: IO[A]): IO[A] =
    val boundedRoute = route match
      case "live" | "ready" => route
      case _                => "other"
    response.timed.flatMap { (duration, result) =>
      state
        .update { previous =>
          val timing = previous.requests
            .getOrElse(boundedRoute, Timing.zero)
            .record(duration)
          previous.copy(
            requests = previous.requests.updated(boundedRoute, timing)
          )
        }
        .as(result)
    }

  def transactionCompleted(
      outcome: TelemetryOutcome,
      elapsedNanos: Long
  ): Unit =
    transactionCounts(outcome).increment()
    transactionDuration.record(elapsedNanos)

  def poolSnapshot(active: Int, idle: Int, pending: Int, maximum: Int): Unit =
    poolActive.set(nonNegative(active))
    poolIdle.set(nonNegative(idle))
    poolPending.set(nonNegative(pending))
    poolMaximum.set(nonNegative(maximum))

  def sessionLockSnapshot(active: Int, maximum: Int): Unit =
    lockActive.set(nonNegative(active))
    lockMaximum.set(nonNegative(maximum))

  def retentionCompleted(
      outcome: TelemetryOutcome,
      deletedRows: Long,
      elapsedNanos: Long
  ): Unit =
    retentionCounts(outcome).increment()
    retentionDuration.record(elapsedNanos)
    if outcome == TelemetryOutcome.Success then
      retentionDeletedRows.add(nonNegative(deletedRows))

  def importCompleted(
      outcome: TelemetryOutcome,
      elapsedNanos: Long
  ): Unit =
    importCounts(outcome).increment()
    importDuration.record(elapsedNanos)

  def importPhase(phase: ScheduleImportMetricPhase): Unit =
    importPhases(phase).increment()

  def importBatchCompleted(): Unit = importBatches.increment()

  def measurementAccepted(
      growth: StorageGrowthKind,
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit =
    admissionCounts(growth -> "accepted").increment()
    measurementRefreshed(measurement, reservations)

  def measurementRefreshed(
      measurement: StorageMeasurement,
      reservations: StorageReservationMetrics
  ): Unit =
    val status = measurement.completeness.toString.toLowerCase(Locale.ROOT)
    storage.set(
      StorageGauge(
        Some(measurement.sampledAt),
        measurement.observedAllocatedBytes.getOrElse(0L),
        measurement.observedAllocatedBytes.isDefined,
        status,
        "accepted",
        nonNegative(reservations.activeReservedBytes),
        nonNegative(reservations.activeConsumedBytes),
        nonNegative(reservations.uncoveredGrowthBytes)
      )
    )

  def reservationSnapshot(reservations: StorageReservationMetrics): Unit =
    storage.updateAndGet(
      _.copy(
        activeReservedBytes = nonNegative(reservations.activeReservedBytes),
        activeConsumedBytes = nonNegative(reservations.activeConsumedBytes),
        uncoveredGrowthBytes = nonNegative(reservations.uncoveredGrowthBytes)
      )
    )
    ()

  def admissionDenied(
      growth: StorageGrowthKind,
      reason: StorageAdmissionDenial
  ): Unit =
    admissionCounts(growth -> "denied").increment()
    denialCounts(growth -> reason).increment()
    val evidence = reason match
      case StorageAdmissionDenial.MeasurementUnavailable => "missing"
      case StorageAdmissionDenial.MeasurementInvalid     => "invalid"
      case StorageAdmissionDenial.MeasurementStale       => "stale"
      case StorageAdmissionDenial.MeasurementIncomplete  => "incomplete"
      case StorageAdmissionDenial.IdentityMismatch       => "identity_mismatch"
      case StorageAdmissionDenial.DatabaseUnavailable => "database_unavailable"
      case StorageAdmissionDenial.CapacityLimit       => "capacity_limited"
      case StorageAdmissionDenial.InvalidRequest      => "invalid_request"
      case StorageAdmissionDenial.Other               => "other"
    storage.updateAndGet(_.copy(evidenceState = evidence))
    ()

  val routes: HttpRoutes[IO] = HttpRoutes.of[IO] {
    case GET -> Root / "metrics" =>
      for
        (now, latest) <- snapshot.current
        metrics <- state.get
        body = render(metrics, latest, now, snapshot.maxAge)
        response <- Ok(body)
      yield response
  }

  private def render(
      metrics: State,
      latest: Map[Dependency, ProbeSample],
      now: FiniteDuration,
      maxAge: FiniteDuration
  ): String =
    val dependencyMetrics = Dependency.values.toList.flatMap { dependency =>
      val status = metrics.probes.getOrElse(
        dependency,
        ProbeStatus(false, Timing.zero)
      )
      val sample = latest.get(dependency)
      val fresh = sample.exists(ProbeFreshness.isFresh(_, now, maxAge))
      val up = sample.exists(_.up) && fresh
      val age = sample
        .map(ProbeFreshness.ageSeconds(_, now))
        .getOrElse(Double.NaN)
      val name = dependency.toString.toLowerCase(Locale.ROOT)
      val label = s"dependency=\"$name\""
      List(
        s"toolycity_dependency_up{$label} ${if up then 1 else 0}",
        s"toolycity_dependency_probe_fresh{$label} ${if fresh then 1 else 0}",
        s"toolycity_dependency_probe_age_seconds{$label} $age",
        s"toolycity_dependency_probe_duration_seconds_count{$label} ${status.latency.count}",
        s"toolycity_dependency_probe_duration_seconds_sum{$label} ${status.latency.seconds}"
      )
    }
    val http = metrics.requests.toList.sortBy(_._1).flatMap { (route, timing) =>
      val label = s"route=\"$route\""
      List(
        s"toolycity_http_request_duration_seconds_count{$label} ${timing.count}",
        s"toolycity_http_request_duration_seconds_sum{$label} ${timing.seconds}"
      )
    }
    val transaction = outcomeMetrics(
      "toolycity_db_transactions_total",
      transactionCounts
    ) ++ durationMetrics(
      "toolycity_db_transaction_duration_seconds",
      transactionDuration
    )
    val pool = List(
      s"toolycity_hikari_connections_active ${poolActive.get()}",
      s"toolycity_hikari_connections_idle ${poolIdle.get()}",
      s"toolycity_hikari_connections_pending ${poolPending.get()}",
      s"toolycity_hikari_connections_maximum ${poolMaximum.get()}",
      s"toolycity_session_lock_connections_active ${lockActive.get()}",
      s"toolycity_session_lock_connections_maximum ${lockMaximum.get()}"
    )
    val retention = outcomeMetrics(
      "toolycity_retention_operations_total",
      retentionCounts
    ) ++ durationMetrics(
      "toolycity_retention_duration_seconds",
      retentionDuration
    ) ++ List(
      s"toolycity_retention_deleted_rows_total ${retentionDeletedRows.sum()}"
    )
    val imports = outcomeMetrics(
      "toolycity_schedule_imports_total",
      importCounts
    ) ++ durationMetrics(
      "toolycity_schedule_import_duration_seconds",
      importDuration
    ) ++ ScheduleImportMetricPhase.values.toList.map { phase =>
      val label = phase.toString.toLowerCase(Locale.ROOT)
      s"toolycity_schedule_import_phase_total{phase=\"$label\"} ${importPhases(phase).sum()}"
    } ++ List(s"toolycity_schedule_import_batches_total ${importBatches.sum()}")
    val admissions = StorageGrowthKind.values.toList.flatMap { growth =>
      val growthLabel = growthLabelName(growth)
      val outcomes = List("accepted", "denied").map { outcome =>
        s"toolycity_storage_admissions_total{growth=\"$growthLabel\",outcome=\"$outcome\"} ${admissionCounts(growth -> outcome).sum()}"
      }
      val reasons = StorageAdmissionDenial.values.toList.map { reason =>
        val label = denialLabelName(reason)
        s"toolycity_storage_admission_denials_total{growth=\"$growthLabel\",reason=\"$label\"} ${denialCounts(growth -> reason).sum()}"
      }
      outcomes ++ reasons
    }
    val storageMetrics = storage.get().render(Instant.now())
    (dependencyMetrics ++ http ++ transaction ++ pool ++ retention ++ imports ++ admissions ++ storageMetrics)
      .mkString("", "\n", "\n")

  private def outcomeMetrics(
      name: String,
      values: Map[TelemetryOutcome, LongAdder]
  ): List[String] = TelemetryOutcome.values.toList.map { outcome =>
    val label = outcome.toString.toLowerCase(Locale.ROOT)
    s"$name{outcome=\"$label\"} ${values(outcome).sum()}"
  }

  private def durationMetrics(
      name: String,
      counter: DurationCounter
  ): List[String] =
    List(
      s"${name}_count ${counter.count.sum()}",
      s"${name}_sum ${counter.seconds.sum()}"
    )

  private def growthLabelName(growth: StorageGrowthKind): String = growth match
    case StorageGrowthKind.ScheduleImport  => "schedule_import"
    case StorageGrowthKind.RealtimeHistory => "realtime_history"

  private def denialLabelName(reason: StorageAdmissionDenial): String =
    reason match
      case StorageAdmissionDenial.InvalidRequest         => "invalid_request"
      case StorageAdmissionDenial.MeasurementUnavailable =>
        "measurement_unavailable"
      case StorageAdmissionDenial.MeasurementInvalid    => "measurement_invalid"
      case StorageAdmissionDenial.MeasurementStale      => "measurement_stale"
      case StorageAdmissionDenial.MeasurementIncomplete =>
        "measurement_incomplete"
      case StorageAdmissionDenial.IdentityMismatch    => "identity_mismatch"
      case StorageAdmissionDenial.CapacityLimit       => "capacity_limit"
      case StorageAdmissionDenial.DatabaseUnavailable => "database_unavailable"
      case StorageAdmissionDenial.Other               => "other"

  private def nonNegative(value: Long): Long = math.max(0L, value)
  private def nonNegative(value: Int): Int = math.max(0, value)

object RuntimeMetrics:
  private def outcomeCounters(): Map[TelemetryOutcome, LongAdder] =
    TelemetryOutcome.values.map(_ -> new LongAdder).toMap

  private def phaseCounters(): Map[ScheduleImportMetricPhase, LongAdder] =
    ScheduleImportMetricPhase.values.map(_ -> new LongAdder).toMap

  private final case class Timing(count: Long, seconds: Double):
    def record(duration: FiniteDuration): Timing =
      Timing(count + 1L, seconds + duration.toNanos / 1e9)

  private object Timing:
    val zero = Timing(0L, 0.0)

  private final case class ProbeStatus(up: Boolean, latency: Timing)
  private final case class State(
      probes: Map[Dependency, ProbeStatus],
      requests: Map[String, Timing]
  )

  private final class DurationCounter:
    val count = new LongAdder
    val seconds = new DoubleAdder
    def record(nanos: Long): Unit =
      count.increment()
      seconds.add(math.max(0L, nanos).toDouble / 1e9)

  private final case class StorageGauge(
      sampledAt: Option[Instant],
      allocatedBytes: Long,
      allocatedAvailable: Boolean,
      acceptedState: String,
      evidenceState: String,
      activeReservedBytes: Long,
      activeConsumedBytes: Long,
      uncoveredGrowthBytes: Long
  ):
    def render(now: Instant): List[String] =
      val age = sampledAt
        .map(sample =>
          math
            .max(0L, java.time.Duration.between(sample, now).toSeconds)
            .toDouble
        )
        .getOrElse(Double.NaN)
      val fresh = sampledAt.exists(sample =>
        !sample.isAfter(now) &&
          java.time.Duration.between(sample, now).toSeconds < 300L
      )
      val states = List(
        "missing",
        "complete",
        "partial",
        "unavailable",
        "invalid"
      )
        .map { value =>
          s"toolycity_storage_last_accepted_measurement_state{state=\"$value\"} ${
              if acceptedState == value then 1 else 0
            }"
        }
      val evidence = List(
        "accepted",
        "missing",
        "invalid",
        "stale",
        "incomplete",
        "identity_mismatch",
        "database_unavailable",
        "capacity_limited",
        "invalid_request",
        "other"
      ).map { value =>
        s"toolycity_storage_evidence_state{state=\"$value\"} ${
            if evidenceState == value then 1 else 0
          }"
      }
      states ++ evidence ++ List(
        s"toolycity_storage_last_accepted_measurement_age_seconds $age",
        s"toolycity_storage_last_accepted_measurement_fresh ${
            if fresh then 1 else 0
          }",
        s"toolycity_storage_observed_allocated_bytes ${
            if allocatedAvailable then allocatedBytes else 0L
          }",
        s"toolycity_storage_observed_allocated_bytes_available ${
            if allocatedAvailable then 1 else 0
          }",
        s"toolycity_storage_active_reserved_bytes $activeReservedBytes",
        s"toolycity_storage_active_consumed_bytes $activeConsumedBytes",
        s"toolycity_storage_uncovered_growth_bytes $uncoveredGrowthBytes"
      )

  private object StorageGauge:
    val empty = StorageGauge(
      None,
      0L,
      false,
      "missing",
      "missing",
      0L,
      0L,
      0L
    )

  def create(
      logger: Logger[IO],
      snapshot: ProbeSnapshot
  ): IO[RuntimeMetrics] =
    Ref
      .of[IO, State](State(Map.empty, Map.empty))
      .map(new RuntimeMetrics(_, logger, snapshot))
