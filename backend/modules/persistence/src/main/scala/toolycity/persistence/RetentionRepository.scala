package toolycity.persistence

import cats.effect.IO
import java.sql.Connection
import java.time.{Instant, ZoneOffset}
import scala.util.Using

final class RetentionRejected(message: String)
    extends IllegalArgumentException(message)

final class RetentionRepository private (
    transactions: JdbcTransactionRunner,
    telemetry: PersistenceTelemetry
):
  def cleanup(
      policy: RetentionPolicy,
      now: Instant
  ): IO[RetentionRunResult] =
    IO.monotonic.flatMap { started =>
      cleanupOnce(policy, now)
        .flatTap { result =>
          IO.monotonic.flatMap { finished =>
            IO.delay(
              telemetry.retentionCompleted(
                TelemetryOutcome.Success,
                result.unmatchedObservationsDeleted.toLong +
                  result.attemptRowsDeleted.toLong +
                  result.scheduleRowsDeleted.toLong +
                  result.completedStagingRowsDeleted.toLong,
                math.max(0L, (finished - started).toNanos)
              )
            )
          }
        }
        .handleErrorWith { error =>
          IO.monotonic.flatMap { finished =>
            IO.delay(
              telemetry.retentionCompleted(
                TelemetryOutcome.Failure,
                0L,
                math.max(0L, (finished - started).toNanos)
              )
            ) *> IO.raiseError(error)
          }
        }
        .onCancel {
          IO.monotonic.flatMap { finished =>
            IO.delay(
              telemetry.retentionCompleted(
                TelemetryOutcome.Canceled,
                0L,
                math.max(0L, (finished - started).toNanos)
              )
            )
          }
        }
    }

  private def cleanupOnce(
      policy: RetentionPolicy,
      now: Instant
  ): IO[RetentionRunResult] =
    if policy == null || now == null then
      IO.raiseError(new RetentionRejected("retention request is incomplete"))
    else if now.getNano % 1000 != 0 then
      IO.raiseError(
        new RetentionRejected("retention clock must have microsecond precision")
      )
    else
      policy.validate match
        case Left(_) =>
          IO.raiseError(new RetentionRejected("retention policy is invalid"))
        case Right(_) =>
          transactions.transaction { connection =>
            val unmatchedCutoff = now.minusMillis(
              policy.unmatchedObservationAge.toMillis
            )
            val unmatched = scalarInt(
              connection,
              "SELECT toolycity.cleanup_unmatched_vehicle_observations(?, ?)"
            ) { statement =>
              statement.setObject(
                1,
                unmatchedCutoff.atOffset(ZoneOffset.UTC)
              )
              statement.setInt(2, policy.batchRows)
            }
            val unmatchedRemains = scalarBoolean(
              connection,
              """SELECT EXISTS (
                |  SELECT 1
                |  FROM toolycity.realtime_vehicle_observations AS observation
                |  WHERE observation.received_at < ?
                |    AND observation.trip_instance_id IS NULL
                |    AND NOT EXISTS (
                |      SELECT 1
                |      FROM toolycity.realtime_latest_vehicle_state AS latest
                |      WHERE (latest.position_received_at, latest.position_observation_id) =
                |            (observation.received_at, observation.observation_id)
                |         OR (latest.status_received_at, latest.status_observation_id) =
                |            (observation.received_at, observation.observation_id)
                |    )
                |)""".stripMargin
            )(_.setObject(1, unmatchedCutoff.atOffset(ZoneOffset.UTC)))
            val attempts = queryOne(
              connection,
              """SELECT rows_deleted, attempts_deleted, abandoned_marked, work_remains
                |FROM toolycity.cleanup_failed_schedule_attempt_batch(?, ?, ?, ?, ?)""".stripMargin
            ) { statement =>
              statement.setObject(1, now.atOffset(ZoneOffset.UTC))
              statement.setObject(
                2,
                now
                  .minusMillis(policy.abandonedAttemptAge.toMillis)
                  .atOffset(ZoneOffset.UTC)
              )
              statement.setObject(
                3,
                now
                  .minusMillis(policy.failedAttemptAge.toMillis)
                  .atOffset(ZoneOffset.UTC)
              )
              statement.setInt(4, policy.maxRetainedFailedAttempts)
              statement.setInt(5, policy.batchRows)
            } { result =>
              (
                result.getInt(1),
                result.getInt(2),
                result.getInt(3),
                result.getBoolean(4)
              )
            }.getOrElse(
              throw new IllegalStateException(
                "schedule attempt cleanup returned no result"
              )
            )
            val completedStaging = queryOne(
              connection,
              """SELECT rows_deleted, work_remains
                |FROM toolycity.cleanup_completed_schedule_staging_batch(?, ?, ?)""".stripMargin
            ) { statement =>
              statement.setObject(1, now.atOffset(ZoneOffset.UTC))
              statement.setObject(
                2,
                now
                  .minusMillis(policy.completedStagingAge.toMillis)
                  .atOffset(ZoneOffset.UTC)
              )
              statement.setInt(3, policy.batchRows)
            } { result => (result.getInt(1), result.getBoolean(2)) }
              .getOrElse(
                throw new IllegalStateException(
                  "completed staging cleanup returned no result"
                )
              )
            val emptyPartitions = queryOne(
              connection,
              """SELECT partitions_deleted, work_remains
                |FROM toolycity.cleanup_empty_realtime_partition_batch(?, ?)""".stripMargin
            ) { statement =>
              statement.setObject(1, now.atOffset(ZoneOffset.UTC))
              statement.setInt(2, math.min(policy.batchRows, 100))
            } { result => (result.getInt(1), result.getBoolean(2)) }
              .getOrElse(
                throw new IllegalStateException(
                  "realtime partition cleanup returned no result"
                )
              )
            val versions = queryOne(
              connection,
              """SELECT schedule_rows_deleted, attempt_rows_deleted,
                |  attempts_deleted, versions_marked_deleting, versions_deleted,
                |  work_remains
                |FROM toolycity.cleanup_schedule_version_batch(?, ?, ?, ?)""".stripMargin
            ) { statement =>
              statement.setObject(1, now.atOffset(ZoneOffset.UTC))
              statement.setObject(
                2,
                now
                  .minusMillis(policy.retiredScheduleAge.toMillis)
                  .atOffset(ZoneOffset.UTC)
              )
              statement.setObject(
                3,
                now
                  .minusMillis(policy.failedScheduleAge.toMillis)
                  .atOffset(ZoneOffset.UTC)
              )
              statement.setInt(4, policy.batchRows)
            } { result =>
              (
                result.getInt(1),
                result.getInt(2),
                result.getInt(3),
                result.getInt(4),
                result.getInt(5),
                result.getBoolean(6)
              )
            }.getOrElse(
              throw new IllegalStateException(
                "schedule version cleanup returned no result"
              )
            )

            RetentionRunResult(
              unmatchedObservationsDeleted = unmatched,
              attemptRowsDeleted = attempts._1 + versions._2,
              attemptsDeleted = attempts._2 + versions._3,
              abandonedAttemptsMarkedFailed = attempts._3,
              scheduleRowsDeleted = versions._1,
              attemptsDeletedWithSchedules = versions._3,
              scheduleVersionsMarkedDeleting = versions._4,
              scheduleVersionsDeleted = versions._5,
              completedStagingRowsDeleted = completedStaging._1,
              realtimePartitionsDeleted = emptyPartitions._1,
              workRemains = unmatchedRemains || attempts._4 ||
                completedStaging._2 || emptyPartitions._2 || versions._6
            )
          }

  private def scalarInt(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Int =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      if result.next() then result.getInt(1)
      else
        throw new IllegalStateException(
          "retention operation returned no result"
        )
    }.get

  private def scalarBoolean(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Boolean =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      if result.next() then result.getBoolean(1)
      else
        throw new IllegalStateException(
          "retention work check returned no result"
        )
    }.get

  private def queryOne[A](
      connection: Connection,
      sql: String
  )(
      bind: java.sql.PreparedStatement => Unit
  )(read: java.sql.ResultSet => A): Option[A] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      Option.when(result.next())(read(result))
    }.get

object RetentionRepository:
  def apply(
      transactions: JdbcTransactionRunner,
      telemetry: PersistenceTelemetry = PersistenceTelemetry.noop
  ): RetentionRepository = new RetentionRepository(transactions, telemetry)
