package toolycity

import cats.effect.IO
import java.time.Instant
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.persistence.*

final class TripLifecycleFinalizationReservationRegressionSuite
    extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test("finalization cannot claim a lifecycle that became due after reserve") {
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        Database
          .resource(fixture.database)
          .use { db =>
            for
              _ <- insertTerminalLifecycles(db)
              _ <- installReservationTrigger(fixture)
              first <- db.realtime.finalizeDueTripLifecycles(10)
              afterFirst <- lifecycleCounts(db)
              second <- db.realtime.finalizeDueTripLifecycles(10)
              afterSecond <- lifecycleCounts(db)
              repeated <- db.realtime.finalizeDueTripLifecycles(10)
            yield
              assertEquals(first.finalized, 1)
              assert(first.workRemains)
              assertEquals(afterFirst, (1L, 1L, 1L))
              assertEquals(second.finalized, 1)
              assertEquals(second.workRemains, false)
              assertEquals(afterSecond, (2L, 0L, 2L))
              assertEquals(repeated.finalized, 0)
              assertEquals(repeated.workRemains, false)
          }
          .guarantee(removeReservationTrigger(fixture))
    }
  }

  test("due finalization uses protected capacity at PostgreSQL limit") {
    IntegrationServices.postgres.use { fixture =>
      IntegrationServices.migrate(fixture) *>
        IntegrationServices.refreshStorageEvidence(
          fixture.storageMeasurementPath,
          15_990_000_000L,
          15_990_000_000L
        ) *>
        Database
          .resource(fixture.database)
          .use { db =>
            for
              _ <- insertTerminalLifecycles(db)
              ordinary <- db.storageAdmission
                .reserve(java.util.UUID.randomUUID(), 2L, 16_384L)
                .use(_ => IO.unit)
                .attempt
              finalized <- db.realtime.finalizeDueTripLifecycles(10)
              counts <- lifecycleCounts(db)
              reservation <- db.transaction { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """SELECT operation_kind, reserved_rows, reserved_bytes,
                      |       consumed_rows, consumed_bytes, state
                      |FROM toolycity.storage_reservation
                      |WHERE operation_kind = 'realtime_retention'
                      |ORDER BY created_at DESC LIMIT 1""".stripMargin
                  )
                ) { statement =>
                  Using.resource(statement.executeQuery()) { rows =>
                    if !rows.next() then
                      throw new IllegalStateException(
                        "finalization recovery reservation is missing"
                      )
                    (
                      rows.getString(1),
                      rows.getLong(2),
                      rows.getLong(3),
                      rows.getLong(4),
                      rows.getLong(5),
                      rows.getString(6)
                    )
                  }
                }
              }
            yield
              assert(ordinary.isLeft)
              assertEquals(finalized.finalized, 1)
              assertEquals(finalized.workRemains, false)
              assertEquals(counts, (1L, 0L, 1L))
              assertEquals(
                reservation,
                ("realtime_retention", 2L, 16_384L, 2L, 16_384L, "committed")
              )
          }
    }
  }

  private def insertTerminalLifecycles(db: Database): IO[Unit] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """WITH base AS (SELECT transaction_timestamp() AS now)
            |INSERT INTO toolycity.realtime_trip_lifecycle
            |  (provider_id, dataset_id, version_id, trip_id, service_date,
            |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
            |   tracking_started_at, accepted_observation_count, last_event_id,
            |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
            |   last_source_namespace_kind, last_source_namespace_value,
            |   terminal_outcome, terminal_reason, terminal_at,
            |   terminal_accepted_at, terminal_cutoff_at)
            |SELECT 'tc007-finalization-reservation', 'schedule', 'version',
            |       trip.trip_id, current_date, 'scheduled', NULL, 'terminal',
            |       base.now - interval '80 hours', 0, repeat('a', 64),
            |       'schedule', 'trip-updates', 1, 'dataset', 'schedule',
            |       'expired', 'inactive_expiry', base.now - interval '80 hours',
            |       base.now - CASE WHEN trip.becomes_due
            |         THEN interval '25 minutes' ELSE interval '31 minutes' END,
            |       base.now + CASE WHEN trip.becomes_due
            |         THEN interval '5 minutes' ELSE interval '-1 minute' END
            |FROM base
            |CROSS JOIN (VALUES ('initially-due', false),
            |                  ('becomes-due', true)) AS trip(trip_id, becomes_due)""".stripMargin
        )
      ) { statement =>
        assertEquals(statement.executeUpdate(), 2)
      }
    }

  private def installReservationTrigger(
      fixture: IntegrationServices.Postgres
  ): IO[Unit] =
    IO.blocking {
      val admin = fixture.database.target.dataSource(fixture.admin)
      Using.resource(admin.getConnection()) { connection =>
        Using.resource(connection.createStatement()) { statement =>
          statement.execute(
            """CREATE FUNCTION toolycity.test_due_after_reservation()
              |RETURNS trigger LANGUAGE plpgsql
              |SET search_path = pg_catalog, toolycity
              |AS $function$
              |BEGIN
              |  IF NEW.operation_kind = 'realtime_history' THEN
              |    WITH cutoff AS (
              |      SELECT clock_timestamp() - interval '1 minute' AS cutoff_at
              |    )
              |    UPDATE toolycity.realtime_trip_lifecycle AS lifecycle
              |    SET terminal_accepted_at = cutoff.cutoff_at - interval '30 minutes',
              |        terminal_cutoff_at = cutoff.cutoff_at,
              |        updated_at = clock_timestamp()
              |    FROM cutoff
              |    WHERE lifecycle.provider_id = 'tc007-finalization-reservation'
              |      AND lifecycle.trip_id = 'becomes-due'
              |      AND lifecycle.lifecycle_state = 'terminal'
              |      AND lifecycle.terminal_cutoff_at > clock_timestamp();
              |  END IF;
              |  RETURN NEW;
              |END
              |$function$""".stripMargin
          )
          statement.execute(
            """CREATE TRIGGER test_due_after_reservation
              |AFTER INSERT ON toolycity.storage_reservation
              |FOR EACH ROW EXECUTE FUNCTION toolycity.test_due_after_reservation()""".stripMargin
          )
        }
      }
    }

  private def removeReservationTrigger(
      fixture: IntegrationServices.Postgres
  ): IO[Unit] =
    IO.blocking {
      val admin = fixture.database.target.dataSource(fixture.admin)
      Using.resource(admin.getConnection()) { connection =>
        Using.resource(connection.createStatement()) { statement =>
          statement.execute(
            "DROP TRIGGER IF EXISTS test_due_after_reservation ON toolycity.storage_reservation"
          )
          statement.execute(
            "DROP FUNCTION IF EXISTS toolycity.test_due_after_reservation()"
          )
        }
      }
    }

  private def lifecycleCounts(db: Database): IO[(Long, Long, Long)] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT
            |  count(*) FILTER (WHERE lifecycle_state = 'finalized'),
            |  count(*) FILTER (WHERE lifecycle_state = 'terminal'
            |    AND terminal_cutoff_at <= clock_timestamp()),
            |  (SELECT count(*) FROM toolycity.realtime_trip_summary
            |    WHERE provider_id = 'tc007-finalization-reservation')
            |FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id = 'tc007-finalization-reservation'""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { rows =>
          assert(rows.next())
          (rows.getLong(1), rows.getLong(2), rows.getLong(3))
        }
      }
    }
