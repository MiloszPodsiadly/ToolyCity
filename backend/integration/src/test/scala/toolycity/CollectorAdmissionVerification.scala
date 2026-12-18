package toolycity

import cats.effect.{IO, IOApp}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.util.Using
import toolycity.persistence.StorageReservationGate

object CollectorAdmissionVerification extends IOApp.Simple:
  override def run: IO[Unit] =
    for
      path <- IO.fromEither(measurementPath)
      _ <- runProductionCollector(reconcileLegacyIdentity = true)
      input <- IO.blocking(Files.readString(path, StandardCharsets.UTF_8))
      measurement <- IO.fromEither(
        StorageMeasurement.parse(input).left.map(IllegalStateException(_))
      )
      _ <- IO.raiseUnless(
        measurement.completeness == MeasurementCompleteness.Complete &&
          measurement.coveredGrowthWatermark.nonEmpty &&
          measurement.databaseIncarnationId.nonEmpty &&
          measurement.persistentInventoryIdentity.nonEmpty
      )(
        new IllegalStateException("production collector evidence is incomplete")
      )
      config <- DatabaseConfig.load
      migration <- DatabaseConfig.migration
      metrics <- IntegrationServices.runtimeMetrics
      _ <- Database.migrate(migration._1, migration._2)
      _ <- Database.resource(config, metrics, metrics).use { database =>
        val baseline = measurement.coveredGrowthWatermark.get
        val firstReservationId = UUID.randomUUID()
        val secondReservationId = UUID.randomUUID()
        for
          _ <- verifyLegacyIdentityReconciliation(
            database,
            measurement,
            input,
            path
          )
          _ <- database.storageAdmission
            .reserve(firstReservationId, 1L, 1L)
            .use { reservation =>
              for
                beforeWrite <- database
                  .transaction(connection => storageIdentityState(connection))
                _ =
                  if beforeWrite._1 != baseline ||
                    beforeWrite._2 != measurement.databaseIncarnationId.get ||
                    beforeWrite._3 != measurement.persistentInventoryIdentity.get
                  then
                    throw new IllegalStateException(
                      "durable admission did not reconcile production evidence"
                    )
                _ <- reservation.beforeWrite
                _ <- database.transaction(connection =>
                  StorageReservationGate.consume(
                    connection,
                    reservation.reservationId,
                    "realtime_history",
                    reservation.ownerId,
                    reservation.fenceEpoch,
                    1L,
                    1L,
                    "realtime"
                  )
                )
                _ <- reservation.commit(1L, 1L)
                afterWrite <- database
                  .transaction(connection => watermarkState(connection))
                _ =
                  if afterWrite != (baseline, baseline + 1L) then
                    throw new IllegalStateException(
                      "growth committed after the baseline was incorrectly covered"
                    )
              yield ()
            }
          _ <- runProductionCollector()
          nextInput <- IO.blocking(
            Files.readString(path, StandardCharsets.UTF_8)
          )
          nextMeasurement <- IO.fromEither(
            StorageMeasurement
              .parse(nextInput)
              .left
              .map(IllegalStateException(_))
          )
          _ =
            if nextMeasurement.coveredGrowthWatermark != Some(baseline + 1L)
            then
              throw new IllegalStateException(
                "the next collector scan did not include the committed growth baseline"
              )
          _ <- database.storageAdmission
            .reserve(secondReservationId, 1L, 1L)
            .use { _ =>
              database.transaction { connection =>
                val state = storageIdentityState(connection)
                val watermarks = watermarkState(connection)
                if state._2 != nextMeasurement.databaseIncarnationId.get ||
                  state._3 != nextMeasurement.persistentInventoryIdentity.get ||
                  watermarks != (baseline + 1L, baseline + 1L)
                then
                  throw new IllegalStateException(
                    "durable admission did not reconcile the next collector scan"
                  )
              }
            }
        yield ()
      }
      _ <- IO.println("Production storage collector and durable admission PASS")
    yield ()

  private def verifyLegacyIdentityReconciliation(
      database: Database,
      measurement: StorageMeasurement,
      input: String,
      path: Path
  ): IO[Unit] =
    val legacyStorageIdentity = "a" * 64
    val incompleteAuthorization = input.replace(
      "\"legacy_identity_reconciliation\":true",
      "\"legacy_identity_reconciliation\":false"
    )
    val mismatchedDatabase = input.replace(
      s"\"database_incarnation_id\":\"${measurement.databaseIncarnationId.get}\"",
      "\"database_incarnation_id\":\"00000000-0000-4000-8000-000000000002\""
    )
    for
      _ <- IO.raiseWhen(incompleteAuthorization == input)(
        new IllegalStateException(
          "collector did not publish the explicit reconciliation evidence"
        )
      )
      _ <- database.transaction { connection =>
        Using.resource(
          connection.prepareStatement(
            """UPDATE toolycity.storage_budget_state
              |SET project_name = ?, storage_identity = ?, sampled_at = ?,
              |database_incarnation_id = ?, persistent_inventory_identity = NULL,
              |covered_growth_watermark = ?
              |WHERE singleton""".stripMargin
          )
        ) { statement =>
          statement.setString(1, measurement.projectName)
          statement.setString(2, legacyStorageIdentity)
          statement.setTimestamp(
            3,
            java.sql.Timestamp.from(measurement.sampledAt.minusSeconds(1))
          )
          statement.setObject(
            4,
            UUID.fromString(measurement.databaseIncarnationId.get)
          )
          statement.setLong(5, measurement.coveredGrowthWatermark.get)
          if statement.executeUpdate() != 1 then
            throw new IllegalStateException(
              "historical storage identity could not be seeded"
            )
        }
      }
      _ <- IO.blocking(
        Files.writeString(
          path,
          incompleteAuthorization,
          StandardCharsets.UTF_8
        )
      )
      missingAuthorization <- database.storageAdmission
        .reserve(UUID.randomUUID(), 1L, 1L)
        .use(_ => IO.unit)
        .attempt
      _ = if missingAuthorization.isRight then
        throw new IllegalStateException(
          "historical storage identity was reconciled without explicit evidence"
        )
      afterMissingAuthorization <- storageBindingState(database)
      _ = if afterMissingAuthorization != (Some(legacyStorageIdentity), None)
      then
        throw new IllegalStateException(
          "rejected reconciliation changed the stored identity"
        )
      _ <- IO.blocking(
        Files.writeString(
          path,
          mismatchedDatabase,
          StandardCharsets.UTF_8
        )
      )
      foreignDatabase <- database.storageAdmission
        .reserve(UUID.randomUUID(), 1L, 1L)
        .use(_ => IO.unit)
        .attempt
      _ = if foreignDatabase.isRight then
        throw new IllegalStateException(
          "reconciliation evidence overrode a database-incarnation mismatch"
        )
      afterForeignDatabase <- storageBindingState(database)
      _ = if afterForeignDatabase != (Some(legacyStorageIdentity), None)
      then
        throw new IllegalStateException(
          "foreign reconciliation evidence changed the stored identity"
        )
      _ <- IO.blocking(Files.writeString(path, input, StandardCharsets.UTF_8))
      reconciled <- database.storageAdmission
        .reserve(UUID.randomUUID(), 1L, 1L)
        .use(_ => IO.unit)
        .attempt
      _ = if reconciled.isLeft then
        throw new IllegalStateException(
          "complete same-database reconciliation evidence was rejected"
        )
      afterReconciliation <- storageBindingState(database)
      _ = if afterReconciliation != (
          Some(measurement.storageIdentity),
          measurement.persistentInventoryIdentity
        )
      then
        throw new IllegalStateException(
          "complete reconciliation evidence was not persisted"
        )
    yield ()

  private def storageBindingState(
      database: Database
  ): IO[(Option[String], Option[String])] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT storage_identity, persistent_inventory_identity
            |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException(
              "storage budget state is unavailable"
            )
          (Option(result.getString(1)), Option(result.getString(2)))
        }
      }
    }

  private def measurementPath: Either[Throwable, Path] =
    sys.env
      .get("TOOLYCITY_STORAGE_MEASUREMENT_PATH")
      .map(Paths.get(_))
      .filter(_.isAbsolute)
      .toRight(
        new IllegalStateException(
          "absolute storage measurement path is not configured"
        )
      )

  private def storageIdentityState(
      connection: Connection
  ): (Long, String, String) =
    Using.resource(
      connection.prepareStatement(
        """SELECT covered_growth_watermark, database_incarnation_id::text,
          |persistent_inventory_identity
          |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
      )
    ) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("storage budget state is unavailable")
        (
          result.getLong(1),
          result.getString(2),
          result.getString(3)
        )
      }
    }

  private def watermarkState(connection: Connection): (Long, Long) =
    Using.resource(
      connection.prepareStatement(
        """SELECT covered_growth_watermark, committed_growth_watermark
          |FROM toolycity.storage_budget_state WHERE singleton""".stripMargin
      )
    ) { statement =>
      Using.resource(statement.executeQuery()) { result =>
        if !result.next() then
          throw new IllegalStateException("storage budget state is unavailable")
        (result.getLong(1), result.getLong(2))
      }
    }

  private def runProductionCollector(
      reconcileLegacyIdentity: Boolean = false
  ): IO[Unit] = IO.blocking {
    val root = Paths.get(requiredEnvironment("TOOLYCITY_REPOSITORY_ROOT"))
    if !root.isAbsolute then
      throw new IllegalStateException("repository root must be absolute")
    val project = requiredEnvironment("TOOLYCITY_STORAGE_PROJECT_NAME")
    val envFile = requiredEnvironment("TOOLYCITY_STORAGE_ENV_FILE")
    val output = requiredEnvironment("TOOLYCITY_STORAGE_MEASUREMENT_PATH")
    val overrideFile =
      root.resolve("backend/integration/compose.storage-test.yaml")
    val script = root.resolve("scripts/storage-usage.py")
    if !Paths.get(envFile).isAbsolute || !Paths.get(output).isAbsolute then
      throw new IllegalStateException("collector paths must be absolute")
    val python = sys.env.getOrElse(
      "TOOLYCITY_STORAGE_PYTHON",
      if System.getProperty("os.name").toLowerCase.contains("win") then "python"
      else "python3"
    )
    val command = List(
      python,
      script.toString,
      "--project-name",
      project,
      "--env-file",
      envFile,
      "--compose-override",
      overrideFile.toString,
      "--output",
      output
    ) ++ (if reconcileLegacyIdentity then List("--reconcile-legacy-identity")
          else Nil)
    val process = new ProcessBuilder(command*)
      .directory(root.toFile)
      .redirectOutput(ProcessBuilder.Redirect.DISCARD)
      .redirectError(ProcessBuilder.Redirect.INHERIT)
      .start()
    if !process.waitFor(130, TimeUnit.SECONDS) then
      process.destroyForcibly()
      throw new IllegalStateException("production storage collector timed out")
    if process.exitValue() != 0 then
      throw new IllegalStateException("production storage collector failed")
  }

  private def requiredEnvironment(name: String): String =
    sys.env
      .get(name)
      .filter(_.nonEmpty)
      .getOrElse(
        throw new IllegalStateException(s"$name is not configured")
      )
