package toolycity

import cats.effect.IO
import cats.syntax.all.*
import java.sql.Connection
import java.time.Instant
import java.util.UUID
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.StorageReservationGate

class StorageAdmissionPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test(
    "storage reservations serialize, fence stale writers and reconcile consumed growth"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val provider = right(ProviderId.from("storage-admission-provider"))
      val dataset = right(DatasetId.from(provider, "city-data"))
      val firstId = UUID.randomUUID()
      val secondId = UUID.randomUUID()

      for
        _ <- Database.migrate(fixture.database.target, fixture.migrator)
        _ <- Database.resource(fixture.database).use { firstDatabase =>
          Database.resource(fixture.database).use { secondDatabase =>
            val concurrent =
              Vector(
                firstDatabase.storageAdmission
                  .reserve(firstId, dataset, 100000001L, 10_000_000_000L)
                  .attempt,
                secondDatabase.storageAdmission
                  .reserve(secondId, dataset, 100000001L, 10_000_000_000L)
                  .attempt
              ).parSequence
            for
              concurrentResults <- concurrent
              accepted = concurrentResults.collect { case Right(value) =>
                value
              }
              _ = assertEquals(accepted.size, 1)
              _ <- accepted.traverse_(_.release)
            yield ()
          }
        }
        _ <- Database.resource(fixture.database).use { db =>
          val restartId = UUID.randomUUID()
          for
            initial <- db.storageAdmission.reserve(
              restartId,
              dataset,
              100L,
              100_000L
            )
            _ <- db.transaction(connection =>
              StorageReservationGate.consume(
                connection,
                initial.reservationId,
                "schedule_import",
                restartId.toString,
                initial.fenceEpoch,
                1L,
                1000L
              )
            )
            _ <- db.transaction(connection =>
              execute(
                connection,
                """UPDATE toolycity.storage_reservation
                  |SET heartbeat_at = clock_timestamp() - interval '46 minutes',
                  |expires_at = clock_timestamp() - interval '1 second'
                  |WHERE reservation_id = ?""".stripMargin
              )(_.setObject(1, restartId))
            )
            resumed <- db.storageAdmission.reserve(
              restartId,
              dataset,
              100L,
              100_000L
            )
            _ = assert(resumed.fenceEpoch > initial.fenceEpoch)
            staleWriter <- db
              .transaction(connection =>
                StorageReservationGate.consume(
                  connection,
                  initial.reservationId,
                  "schedule_import",
                  restartId.toString,
                  initial.fenceEpoch,
                  1L,
                  1000L
                )
              )
              .attempt
            _ = assert(staleWriter.isLeft)
            _ <- db.transaction(connection =>
              StorageReservationGate.consume(
                connection,
                resumed.reservationId,
                "schedule_import",
                restartId.toString,
                resumed.fenceEpoch,
                1L,
                1000L
              )
            )
            _ <- resumed.commit(1L, 2000L)
            consumedBeforeSample <- scalarLong(
              db,
              "SELECT consumed_since_sample_bytes FROM toolycity.storage_budget_state WHERE singleton"
            )
            _ = assertEquals(consumedBeforeSample, 2000L)
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L
            )
            afterSampleId = UUID.randomUUID()
            afterSample <- db.storageAdmission.reserve(
              afterSampleId,
              dataset,
              100L,
              10000L
            )
            consumedAfterSample <- scalarLong(
              db,
              "SELECT consumed_since_sample_bytes FROM toolycity.storage_budget_state WHERE singleton"
            )
            _ = assertEquals(consumedAfterSample, 0L)
            _ <- afterSample.release
            releasedState <- reservationState(db, afterSampleId)
            _ = assertEquals(releasedState, "released")

            pressureId = UUID.randomUUID()
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              34_999_999_000L,
              1_002_000L
            )
            pressureReservation <- db.storageAdmission.reserve(
              pressureId,
              dataset,
              100L,
              1000L
            )
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              35_000_000_001L,
              1_002_000L
            )
            pressureChange <- pressureReservation.beforeBatch(1L, 10L).attempt
            _ = assert(pressureChange.isLeft)
            _ <- pressureReservation.release

            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L
            )
            cleanupRows <- insertTerminalReservations(db, 1002)
            _ = assertEquals(cleanupRows, 1002L)
            cleanupId = UUID.randomUUID()
            cleanupReservation <- db.storageAdmission.reserve(
              cleanupId,
              dataset,
              10L,
              10_000L
            )
            staleCount <- scalarLong(
              db,
              "SELECT count(*) FROM toolycity.storage_reservation WHERE owner_id LIKE 'cleanup-%'"
            )
            _ = assertEquals(staleCount, 2L)
            _ <- cleanupReservation.release

            missingPath = fixture.storageMeasurementPath
            _ <- IO.blocking(java.nio.file.Files.deleteIfExists(missingPath))
            missingEvidence <- db.storageAdmission
              .reserve(UUID.randomUUID(), dataset, 10L, 10_000L)
              .attempt
            _ = assert(missingEvidence.isLeft)
            _ <- IntegrationServices.refreshStorageEvidence(
              fixture.storageMeasurementPath,
              1_002_000L,
              1_002_000L
            )
          yield ()
        }
      yield ()
    }
  }

  private def insertTerminalReservations(db: Database, count: Int): IO[Long] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """INSERT INTO toolycity.storage_reservation
            |(reservation_id, operation_kind, owner_id, project_name,
            |storage_identity, sampled_at, reserved_rows, reserved_bytes,
            |state, heartbeat_at, expires_at)
            |SELECT gen_random_uuid(), 'realtime_history', 'cleanup-' || value,
            |'toolycity', ?, clock_timestamp(), 1, 1, 'released',
            |clock_timestamp() - interval '2 days',
            |clock_timestamp() - interval '2 days'
            |FROM generate_series(1, ?) AS value""".stripMargin
        )
      ) { statement =>
        statement.setString(1, "0" * 64)
        statement.setInt(2, count)
        statement.executeUpdate().toLong
      }
    }

  private def reservationState(db: Database, id: UUID): IO[String] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT state FROM toolycity.storage_reservation WHERE reservation_id = ?"
        )
      ) { statement =>
        statement.setObject(1, id)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getString(1)
          else throw new IllegalStateException("reservation disappeared")
        }
      }
    }

  private def scalarLong(db: Database, sql: String): IO[Long] =
    db.transaction { connection =>
      Using.resource(connection.prepareStatement(sql)) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getLong(1)
          else throw new IllegalStateException("storage counter is unavailable")
        }
      }
    }

  private def execute(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Int =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)
