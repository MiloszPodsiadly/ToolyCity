package toolycity.persistence

enum TelemetryOutcome:
  case Success, Failure, Canceled

/** A bounded instrumentation boundary for persistence operations. */
trait PersistenceTelemetry:
  def transactionCompleted(outcome: TelemetryOutcome, elapsedNanos: Long): Unit
  def poolSnapshot(active: Int, idle: Int, pending: Int, maximum: Int): Unit
  def sessionLockSnapshot(active: Int, maximum: Int): Unit
  def stageCompleted(stage: String, elapsedNanos: Long): Unit = ()
  def retentionCompleted(
      outcome: TelemetryOutcome,
      deletedRows: Long,
      elapsedNanos: Long
  ): Unit

object PersistenceTelemetry:
  val noop: PersistenceTelemetry = new PersistenceTelemetry:
    def transactionCompleted(
        outcome: TelemetryOutcome,
        elapsedNanos: Long
    ): Unit = ()
    def poolSnapshot(active: Int, idle: Int, pending: Int, maximum: Int): Unit =
      ()
    def sessionLockSnapshot(active: Int, maximum: Int): Unit = ()
    def retentionCompleted(
        outcome: TelemetryOutcome,
        deletedRows: Long,
        elapsedNanos: Long
    ): Unit = ()
