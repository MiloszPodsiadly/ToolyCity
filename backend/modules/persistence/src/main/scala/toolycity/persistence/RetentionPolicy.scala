package toolycity.persistence

import scala.concurrent.duration.*

final case class RetentionPolicy(
    unmatchedObservationAge: FiniteDuration = 15.minutes,
    abandonedAttemptAge: FiniteDuration = 2.hours,
    failedAttemptAge: FiniteDuration = 7.days,
    maxRetainedFailedAttempts: Int = 10000,
    retiredScheduleAge: FiniteDuration = 30.days,
    failedScheduleAge: FiniteDuration = 7.days,
    completedStagingAge: FiniteDuration = 1.day,
    batchRows: Int = 500
):
  def validate: Either[String, Unit] =
    val ages = List(
      unmatchedObservationAge,
      abandonedAttemptAge,
      failedAttemptAge,
      retiredScheduleAge,
      failedScheduleAge,
      completedStagingAge
    )
    val maxAge = 3650.days
    if ages.exists(age => age <= Duration.Zero || age > maxAge) then
      Left("retention ages must be between zero and ten years")
    else if maxRetainedFailedAttempts <= 0 || maxRetainedFailedAttempts > 100000
    then Left("failed attempt retention count is outside its supported range")
    else if batchRows <= 0 || batchRows > 10000 then
      Left("retention batch size is outside its supported range")
    else Right(())

final case class RetentionRunResult(
    unmatchedObservationsDeleted: Int,
    attemptRowsDeleted: Int,
    attemptsDeleted: Int,
    abandonedAttemptsMarkedFailed: Int,
    scheduleRowsDeleted: Int,
    attemptsDeletedWithSchedules: Int,
    scheduleVersionsMarkedDeleting: Int,
    scheduleVersionsDeleted: Int,
    completedStagingRowsDeleted: Int,
    realtimePartitionsDeleted: Int,
    workRemains: Boolean
)
