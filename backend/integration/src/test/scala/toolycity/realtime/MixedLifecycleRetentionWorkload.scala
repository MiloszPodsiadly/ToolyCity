package toolycity.realtime

import cats.effect.IO
import java.sql.{Connection, Types}
import java.util.UUID
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.Database

private[realtime] object MixedLifecycleRetentionWorkload:
  final case class Fixture(
      runId: String,
      dueLifecycleCount: Int,
      retentionLifecycleCount: Int
  )

  final case class Check(
      dueLifecycleRemaining: Long,
      dueSummaryCount: Long,
      retentionLifecycleRemaining: Long,
      retentionSummaryRemaining: Long,
      protectedOvernightCount: Long,
      protectedReplayCount: Long,
      protectedReplaySummaryCount: Long
  ):
    def passed(fixture: Fixture): Boolean =
      dueLifecycleRemaining == 0L &&
        dueSummaryCount == fixture.dueLifecycleCount.toLong &&
        retentionLifecycleRemaining == 0L &&
        retentionSummaryRemaining == 0L &&
        protectedOvernightCount == 1L && protectedReplayCount == 1L &&
        protectedReplaySummaryCount == 1L

  private final case class Counts(
      dueLifecycleRemaining: Long,
      dueSummaryCount: Long,
      retentionLifecycleRemaining: Long,
      retentionSummaryRemaining: Long,
      protectedOvernightCount: Long,
      protectedReplayCount: Long,
      protectedReplaySummaryCount: Long
  ):
    def complete(fixture: Fixture): Boolean =
      dueLifecycleRemaining == 0L &&
        dueSummaryCount == fixture.dueLifecycleCount.toLong &&
        retentionLifecycleRemaining == 0L &&
        retentionSummaryRemaining == 0L &&
        protectedOvernightCount == 1L && protectedReplayCount == 1L &&
        protectedReplaySummaryCount == 1L

    def toCheck: Check =
      Check(
        dueLifecycleRemaining,
        dueSummaryCount,
        retentionLifecycleRemaining,
        retentionSummaryRemaining,
        protectedOvernightCount,
        protectedReplayCount,
        protectedReplaySummaryCount
      )

  private val InsertDueLifecycle =
    """INSERT INTO toolycity.realtime_trip_lifecycle
      |  (provider_id, dataset_id, version_id, trip_id, service_date,
      |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
      |   tracking_started_at, first_actual_at, last_actual_at,
      |   accepted_observation_count, last_event_id, last_source_dataset_id,
      |   last_source_feed_id, last_source_scope_id,
      |   last_source_namespace_kind, last_source_namespace_value,
      |   last_stop_sequence, last_stop_id, last_stop_observed_at,
      |   terminal_outcome, terminal_reason, terminal_at, terminal_event_id,
      |   terminal_accepted_at, terminal_cutoff_at, terminal_source_dataset_id,
      |   terminal_source_feed_id, terminal_source_scope_id,
      |   terminal_source_namespace_kind, terminal_source_namespace_value)
      |VALUES (?, ?, ?, ?, CURRENT_DATE, 'scheduled', NULL, 'terminal',
      |  transaction_timestamp(), NULL, NULL, 0, ?, ?, ?, 1, 'dataset', ?,
      |  NULL, NULL, NULL, ?, ?,
      |  transaction_timestamp() - interval '31 minutes', ?,
      |  transaction_timestamp() - interval '31 minutes',
      |  transaction_timestamp() - interval '1 minute', ?, ?, ?, ?, ?)""".stripMargin

  private val InsertRetentionLifecycle =
    """INSERT INTO toolycity.realtime_trip_lifecycle
      |  (provider_id, dataset_id, version_id, trip_id, service_date,
      |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
      |   tracking_started_at, first_actual_at, last_actual_at,
      |   accepted_observation_count, last_event_id, last_source_dataset_id,
      |   last_source_feed_id, last_source_scope_id,
      |   last_source_namespace_kind, last_source_namespace_value,
      |   last_stop_sequence, last_stop_id, last_stop_observed_at,
      |   terminal_outcome, terminal_reason, terminal_at, terminal_event_id,
      |   terminal_accepted_at, terminal_cutoff_at, terminal_source_dataset_id,
      |   terminal_source_feed_id, terminal_source_scope_id,
      |   terminal_source_namespace_kind, terminal_source_namespace_value,
      |   finalized_at, details_eligible_at, replay_protection_until)
      |VALUES (?, ?, ?, ?, CURRENT_DATE, 'scheduled', NULL, 'finalized',
      |  transaction_timestamp() - interval '10 days', NULL, NULL, 0, ?, ?, ?,
      |  1, 'dataset', ?, NULL, NULL, NULL, 'completed',
      |  'authoritative_source_completion',
      |  transaction_timestamp() - interval '10 days', ?,
      |  transaction_timestamp() - interval '10 days',
      |  transaction_timestamp() - interval '10 days' + interval '30 minutes',
      |  ?, ?, 1, 'dataset', ?,
      |  transaction_timestamp() - interval '9 days',
      |  transaction_timestamp() - interval '9 days' + interval '30 minutes',
      |  CASE WHEN ? THEN transaction_timestamp() + interval '8 days'
      |    ELSE transaction_timestamp() - interval '8 days' END)""".stripMargin

  private val InsertRetentionSummary =
    """INSERT INTO toolycity.realtime_trip_summary
      |  (provider_id, dataset_id, version_id, trip_id, service_date,
      |   occurrence_kind, occurrence_start_seconds, terminal_outcome,
      |   terminal_reason, planned_start_at, planned_end_at, first_actual_at,
      |   last_actual_at, accepted_observation_count, actual_span_microseconds,
      |   terminal_at, terminal_event_id, terminal_accepted_at,
      |   terminal_source_dataset_id, terminal_source_feed_id,
      |   terminal_source_scope_id, terminal_source_namespace_kind,
      |   terminal_source_namespace_value, finalized_at, expires_at)
      |VALUES (?, ?, ?, ?, CURRENT_DATE, 'scheduled', NULL, 'completed',
      |  'authoritative_source_completion', NULL, NULL, NULL, NULL, 0, NULL,
      |  transaction_timestamp() - interval '10 days', ?,
      |  transaction_timestamp() - interval '10 days', ?, ?, 1, 'dataset', ?,
      |  transaction_timestamp() - interval '9 days',
      |  CASE WHEN ? THEN transaction_timestamp() + interval '7 days'
      |    ELSE transaction_timestamp() - interval '1 day' END)""".stripMargin

  private val InsertOvernightLifecycle =
    """INSERT INTO toolycity.realtime_trip_lifecycle
      |  (provider_id, dataset_id, version_id, trip_id, service_date,
      |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
      |   tracking_started_at, accepted_observation_count, last_event_id,
      |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
      |   last_source_namespace_kind, last_source_namespace_value, planned_end_at)
      |VALUES (?, ?, ?, 'protected-overnight', CURRENT_DATE, 'scheduled', NULL,
      |  'active', transaction_timestamp(), 0, ?, ?, ?, 1, 'dataset', ?,
      |  transaction_timestamp() + interval '1 day')""".stripMargin

  def seed(database: Database): IO[Fixture] =
    val fixture = Fixture(UUID.randomUUID().toString.replace("-", ""), 12, 6)
    database
      .transaction { connection =>
        Using.Manager { use =>
          val due = use(connection.prepareStatement(InsertDueLifecycle))
          val retention = use(
            connection.prepareStatement(InsertRetentionLifecycle)
          )
          val summary = use(connection.prepareStatement(InsertRetentionSummary))
          val overnight = use(
            connection.prepareStatement(InsertOvernightLifecycle)
          )

          (0 until fixture.dueLifecycleCount).foreach { index =>
            val region = index % 2
            val provider = s"${fixture.runId}-region-$region"
            val dataset = s"${fixture.runId}-dataset-$region"
            val feed = s"${fixture.runId}-feed-$region"
            val (outcome, reason) = index % 3 match
              case 0 => "completed" -> "authoritative_source_completion"
              case 1 => "cancelled" -> "authoritative_cancellation"
              case _ => "expired" -> "inactive_expiry"
            val eventId = eventIdFor(index + 1)
            due.setString(1, provider)
            due.setString(2, dataset)
            due.setString(3, "mixed-v1")
            due.setString(4, s"due-$index")
            due.setString(5, eventId)
            due.setString(6, dataset)
            due.setString(7, feed)
            due.setString(8, dataset)
            due.setString(9, outcome)
            due.setString(10, reason)
            if outcome == "expired" then due.setNull(11, Types.VARCHAR)
            else due.setString(11, eventId)
            if outcome == "expired" then
              due.setNull(12, Types.VARCHAR)
              due.setNull(13, Types.VARCHAR)
              due.setNull(14, Types.INTEGER)
              due.setNull(15, Types.VARCHAR)
              due.setNull(16, Types.VARCHAR)
            else
              due.setString(12, dataset)
              due.setString(13, feed)
              due.setInt(14, 1)
              due.setString(15, "dataset")
              due.setString(16, dataset)
            assert(due.executeUpdate() == 1)
          }

          (0 until fixture.retentionLifecycleCount).foreach { index =>
            val region = index % 2
            val provider = s"${fixture.runId}-region-$region"
            val dataset = s"${fixture.runId}-dataset-$region"
            val feed = s"${fixture.runId}-feed-$region"
            val tripId = s"retention-$index"
            val eventId = eventIdFor(100 + index)
            val protectedReplay = index == 0
            retention.setString(1, provider)
            retention.setString(2, dataset)
            retention.setString(3, "mixed-v1")
            retention.setString(4, tripId)
            retention.setString(5, eventId)
            retention.setString(6, dataset)
            retention.setString(7, feed)
            retention.setString(8, dataset)
            retention.setString(9, eventId)
            retention.setString(10, dataset)
            retention.setString(11, feed)
            retention.setString(12, dataset)
            retention.setBoolean(13, protectedReplay)
            assert(retention.executeUpdate() == 1)

            summary.setString(1, provider)
            summary.setString(2, dataset)
            summary.setString(3, "mixed-v1")
            summary.setString(4, tripId)
            summary.setString(5, eventId)
            summary.setString(6, dataset)
            summary.setString(7, feed)
            summary.setString(8, dataset)
            summary.setBoolean(9, protectedReplay)
            assert(summary.executeUpdate() == 1)
          }

          val overnightProvider = s"${fixture.runId}-region-overnight"
          val overnightDataset = s"${fixture.runId}-dataset-overnight"
          val overnightFeed = s"${fixture.runId}-feed-overnight"
          overnight.setString(1, overnightProvider)
          overnight.setString(2, overnightDataset)
          overnight.setString(3, "mixed-v1")
          overnight.setString(4, eventIdFor(200))
          overnight.setString(5, overnightDataset)
          overnight.setString(6, overnightFeed)
          overnight.setString(7, overnightDataset)
          assert(overnight.executeUpdate() == 1)
        }.get
      }
      .as(fixture)

  def awaitAndVerify(
      database: Database,
      fixture: Fixture,
      timeout: FiniteDuration
  ): IO[Check] =
    def readCounts: IO[Counts] = database.transaction { connection =>
      val dueProviderPattern = fixture.runId + "-region-%"
      Counts(
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state = 'terminal'""".stripMargin,
          dueProviderPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'""".stripMargin,
          dueProviderPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'retention-%'
            |  AND trip_id <> 'retention-0'""".stripMargin,
          dueProviderPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary
            |WHERE provider_id LIKE ? AND trip_id LIKE 'retention-%'
            |  AND trip_id <> 'retention-0'""".stripMargin,
          dueProviderPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id = ? AND trip_id = 'protected-overnight'
            |  AND lifecycle_state = 'active'""".stripMargin,
          fixture.runId + "-region-overnight"
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id = 'retention-0'
            |  AND lifecycle_state = 'purged'""".stripMargin,
          dueProviderPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary
            |WHERE provider_id LIKE ? AND trip_id = 'retention-0'""".stripMargin,
          dueProviderPattern
        )
      )
    }

    def poll: IO[Counts] =
      readCounts.flatMap { counts =>
        if counts.complete(fixture) then IO.pure(counts)
        else IO.sleep(100.millis) *> poll
      }

    poll.timeout(timeout).map(_.toCheck)

  private def count(
      connection: Connection,
      sql: String,
      parameter: String
  ): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      statement.setString(1, parameter)
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException(
            "mixed workload count query returned no row"
          )
        result.getLong(1)
      }
    }

  private def eventIdFor(value: Int): String = f"$value%064x"
