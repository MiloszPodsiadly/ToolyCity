package toolycity

import cats.effect.IO
import java.time.{LocalDate, ZoneOffset}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using

final class TripLifecycleRetentionRegressionSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test("retention reports and resumes a locked zero-detail lifecycle marker") {
    IntegrationServices.postgres.use { fixture =>
      val serviceDate = LocalDate.now(ZoneOffset.UTC)
      val providerId = "retention-regression-provider"
      val datasetId = "retention-regression-dataset"
      val versionId = "retention-regression-version"
      val tripId = "zero-detail-finalized"

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """WITH clocks AS (
                      |  SELECT transaction_timestamp() AS now
                      |)
                      |INSERT INTO toolycity.realtime_trip_lifecycle
                      |  (provider_id, dataset_id, version_id, trip_id, service_date,
                      |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
                      |   tracking_started_at, accepted_observation_count, last_event_id,
                      |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
                      |   last_source_namespace_kind, last_source_namespace_value,
                      |   terminal_outcome, terminal_reason, terminal_at, terminal_accepted_at,
                      |   terminal_cutoff_at, finalized_at, details_eligible_at,
                      |   replay_protection_until)
                      |SELECT ?, ?, ?, ?, ?, 'scheduled', NULL, 'finalized',
                      |  clocks.now - interval '90 minutes', 0, repeat('b', 64),
                      |  ?, 'retention-regression-feed', 1, 'dataset', ?, 'expired',
                      |  'inactive_expiry', clocks.now - interval '2 hours',
                      |  clocks.now - interval '2 hours', clocks.now - interval '90 minutes',
                      |  clocks.now - interval '90 minutes', clocks.now - interval '60 minutes',
                      |  clocks.now + interval '7 days'
                      |FROM clocks""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, providerId)
                  statement.setString(2, datasetId)
                  statement.setString(3, versionId)
                  statement.setString(4, tripId)
                  statement.setObject(5, serviceDate)
                  statement.setString(6, datasetId)
                  statement.setString(7, datasetId)
                  assert(statement.executeUpdate() == 1)
                }
                Using.resource(
                  connection.prepareStatement(
                    """WITH clocks AS (
                      |  SELECT transaction_timestamp() AS now
                      |)
                      |INSERT INTO toolycity.realtime_trip_summary
                      |  (provider_id, dataset_id, version_id, trip_id, service_date,
                      |   occurrence_kind, occurrence_start_seconds, terminal_outcome,
                      |   terminal_reason, accepted_observation_count, terminal_at,
                      |   terminal_accepted_at, finalized_at, expires_at)
                      |SELECT ?, ?, ?, ?, ?, 'scheduled', NULL, 'expired',
                      |  'inactive_expiry', 0, clocks.now - interval '2 hours',
                      |  clocks.now - interval '2 hours', clocks.now - interval '90 minutes',
                      |  clocks.now + interval '6 days'
                      |FROM clocks""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, providerId)
                  statement.setString(2, datasetId)
                  statement.setString(3, versionId)
                  statement.setString(4, tripId)
                  statement.setObject(5, serviceDate)
                  assert(statement.executeUpdate() == 1)
                }
              }
            }
            lockedLifecycle <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              val connection = admin.getConnection()
              connection.setAutoCommit(false)
              Using.resource(
                connection.prepareStatement(
                  """SELECT lifecycle_id
                    |FROM toolycity.realtime_trip_lifecycle
                    |WHERE provider_id = ? AND dataset_id = ? AND trip_id = ?
                    |  AND service_date = ? AND lifecycle_state = 'finalized'
                    |FOR UPDATE""".stripMargin
                )
              ) { statement =>
                statement.setString(1, providerId)
                statement.setString(2, datasetId)
                statement.setString(3, tripId)
                statement.setObject(4, serviceDate)
                Using.resource(statement.executeQuery()) { result =>
                  assert(result.next())
                }
              }
              connection
            }
            blocked <- db.realtime
              .cleanupTripLifecycleRetention(1)
              .guarantee(IO.blocking {
                try lockedLifecycle.rollback()
                finally lockedLifecycle.close()
              })
            _ = assert(blocked.workRemains)
            _ = assert(blocked.oldestDueAgeSeconds.exists(_ > 0L))
            resumed <- db.realtime.cleanupTripLifecycleRetention(1)
            lifecycleState <- db.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  """SELECT lifecycle_state
                    |FROM toolycity.realtime_trip_lifecycle
                    |WHERE provider_id = ? AND dataset_id = ? AND trip_id = ?
                    |  AND service_date = ?""".stripMargin
                )
              ) { statement =>
                statement.setString(1, providerId)
                statement.setString(2, datasetId)
                statement.setString(3, tripId)
                statement.setObject(4, serviceDate)
                Using.resource(statement.executeQuery()) { result =>
                  assert(result.next())
                  result.getString(1)
                }
              }
            }
            _ = assertEquals(lifecycleState, "purged")
            _ = assertEquals(resumed.workRemains, false)
          yield ()
        }
      yield ()
    }
  }
