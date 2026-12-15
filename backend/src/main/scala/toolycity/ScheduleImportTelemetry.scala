package toolycity

import toolycity.persistence.TelemetryOutcome

enum ScheduleImportMetricPhase:
  case Begun, Staging, Materializing, Ready, Failed

trait ScheduleImportTelemetry:
  def importCompleted(outcome: TelemetryOutcome, elapsedNanos: Long): Unit
  def importPhase(phase: ScheduleImportMetricPhase): Unit
  def importBatchCompleted(): Unit

object ScheduleImportTelemetry:
  val noop: ScheduleImportTelemetry = new ScheduleImportTelemetry:
    def importCompleted(outcome: TelemetryOutcome, elapsedNanos: Long): Unit =
      ()
    def importPhase(phase: ScheduleImportMetricPhase): Unit = ()
    def importBatchCompleted(): Unit = ()
