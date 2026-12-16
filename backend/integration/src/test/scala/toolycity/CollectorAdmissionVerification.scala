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
          _ <- runProductionCollector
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

  private def runProductionCollector: IO[Unit] = IO.blocking {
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
    )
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
