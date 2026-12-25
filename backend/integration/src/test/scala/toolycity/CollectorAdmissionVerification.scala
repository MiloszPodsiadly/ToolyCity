package toolycity

import cats.effect.{IO, IOApp, Resource}
import io.circe.{Json, Printer}
import io.circe.jawn.{parse as parseJson}
import java.nio.charset.StandardCharsets
import java.nio.file.{
  AtomicMoveNotSupportedException,
  Files,
  Path,
  Paths,
  StandardCopyOption
}
import java.nio.file.attribute.PosixFilePermission
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.TimeUnit
import scala.util.Using
import toolycity.persistence.StorageReservationGate

private[toolycity] object CollectorReconciliationSnapshot:
  final case class NegativeSnapshots(
      incompleteAuthorization: String,
      mismatchedDatabase: String
  )

  private val replacementDatabaseIds = Vector(
    "00000000-0000-4000-8000-000000000002",
    "00000000-0000-4000-8000-000000000003"
  )

  def create(
      input: String,
      decodedDatabaseIncarnationId: Option[String]
  ): Either[String, NegativeSnapshots] =
    for
      original <- parseJson(input).left.map(_ =>
        "collector published invalid JSON during the explicit reconciliation scan"
      )
      _ <- Either.cond(
        original.isObject,
        (),
        "collector reconciliation snapshot must be a top-level JSON object"
      )
      explicitReconciliation <- original.hcursor
        .get[Boolean]("legacy_identity_reconciliation")
        .left
        .map(_ =>
          "explicit complete collector scan is missing boolean legacy_identity_reconciliation evidence"
        )
      _ <- Either.cond(
        explicitReconciliation,
        (),
        "explicit complete collector scan must publish legacy_identity_reconciliation=true"
      )
      originalDatabaseId <- original.hcursor
        .get[String]("database_incarnation_id")
        .left
        .map(_ =>
          "explicit complete collector scan is missing database_incarnation_id evidence"
        )
      decodedDatabaseId <- decodedDatabaseIncarnationId
        .toRight(
          "decoded complete collector measurement has no database incarnation"
        )
      _ <- Either.cond(
        originalDatabaseId == decodedDatabaseId,
        (),
        "published database_incarnation_id does not match the decoded measurement"
      )
      replacementDatabaseId <- replacementDatabaseIds
        .find(_ != originalDatabaseId)
        .toRight("no distinct valid database incarnation fixture is available")
      authorizationJson <- replaceTopLevelField(
        original,
        "legacy_identity_reconciliation",
        Json.fromBoolean(false)
      )
      foreignDatabaseJson <- replaceTopLevelField(
        original,
        "database_incarnation_id",
        Json.fromString(replacementDatabaseId)
      )
      authorizationSnapshot = Printer.spaces2.print(authorizationJson)
      foreignDatabaseSnapshot = Printer.spaces2.print(foreignDatabaseJson)
      serializedAuthorization <- parseJson(authorizationSnapshot).left.map(_ =>
        "serialized negative authorization snapshot is invalid JSON"
      )
      serializedForeignDatabase <- parseJson(foreignDatabaseSnapshot).left.map(
        _ => "serialized negative database snapshot is invalid JSON"
      )
      _ <- verifySingleFieldChange(
        original,
        serializedAuthorization,
        "legacy_identity_reconciliation"
      )
      _ <- verifySingleFieldChange(
        original,
        serializedForeignDatabase,
        "database_incarnation_id"
      )
      _ <- Either.cond(
        serializedAuthorization.hcursor
          .get[Boolean]("legacy_identity_reconciliation")
          .contains(false) &&
          serializedAuthorization.hcursor
            .get[String]("database_incarnation_id")
            .contains(originalDatabaseId),
        (),
        "negative authorization snapshot did not preserve the intended evidence"
      )
      _ <- Either.cond(
        serializedForeignDatabase.hcursor
          .get[String]("database_incarnation_id")
          .contains(replacementDatabaseId) &&
          serializedForeignDatabase.hcursor
            .get[Boolean]("legacy_identity_reconciliation")
            .contains(true),
        (),
        "negative database snapshot did not preserve the intended evidence"
      )
    yield NegativeSnapshots(authorizationSnapshot, foreignDatabaseSnapshot)

  private def replaceTopLevelField(
      original: Json,
      field: String,
      replacement: Json
  ): Either[String, Json] =
    original.asObject
      .toRight("collector reconciliation snapshot must be a JSON object")
      .flatMap { fields =>
        Either
          .cond(
            fields.contains(field),
            (),
            s"collector snapshot is missing $field"
          )
          .map(_ => Json.fromJsonObject(fields.add(field, replacement)))
      }

  private def verifySingleFieldChange(
      original: Json,
      changed: Json,
      changedField: String
  ): Either[String, Unit] =
    for
      originalFields <- original.asObject.toRight(
        "collector reconciliation snapshot must be a JSON object"
      )
      changedFields <- changed.asObject.toRight(
        "mutated collector reconciliation snapshot must be a JSON object"
      )
      _ <- Either.cond(
        originalFields.remove(changedField) == changedFields.remove(
          changedField
        ),
        (),
        s"negative collector snapshot changed unrelated fields beside $changedField"
      )
    yield ()

private[toolycity] object CollectorSnapshotFile:
  def posixPermissions(
      path: Path
  ): Option[java.util.Set[PosixFilePermission]] =
    if !Files.exists(path) then None
    else
      try Some(Files.getPosixFilePermissions(path))
      catch case _: UnsupportedOperationException => None

  def writeAtomically(path: Path, contents: String): Unit =
    writeAtomically(path, contents, posixPermissions(path))

  private def writeAtomically(
      path: Path,
      contents: String,
      permissions: Option[java.util.Set[PosixFilePermission]]
  ): Unit =
    val parent = Option(path.getParent).getOrElse(
      throw new IllegalArgumentException(
        "measurement snapshot must be absolute"
      )
    )
    val temporary = Files.createTempFile(
      parent,
      path.getFileName.toString,
      ".replacement"
    )
    try
      Files.writeString(temporary, contents, StandardCharsets.UTF_8)
      permissions.foreach(p => Files.setPosixFilePermissions(temporary, p))
      try
        Files.move(
          temporary,
          path,
          StandardCopyOption.ATOMIC_MOVE,
          StandardCopyOption.REPLACE_EXISTING
        )
      catch
        case _: AtomicMoveNotSupportedException =>
          Files.move(
            temporary,
            path,
            StandardCopyOption.REPLACE_EXISTING
          )
    finally Files.deleteIfExists(temporary)

  def withMeasurementSnapshot[A](
      path: Path,
      original: String,
      replacement: String
  )(effect: IO[A]): IO[A] =
    Resource
      .make(
        IO.blocking {
          val originalPermissions = posixPermissions(path)
          writeAtomically(path, replacement, originalPermissions)
          originalPermissions
        }
      )(originalPermissions =>
        IO.blocking(writeAtomically(path, original, originalPermissions))
      )
      .use(_ => effect)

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
      negativeSnapshots <- IO.fromEither(
        CollectorReconciliationSnapshot
          .create(input, measurement.databaseIncarnationId)
          .left
          .map(IllegalStateException(_))
      )
      config <- DatabaseConfig.load
      metrics <- IntegrationServices.runtimeMetrics
      // Compose has already migrated this database before starting the live backend.
      // Keep that backend's projection lock intact while verifying admission.
      _ <- Database.resource(config, metrics, metrics).use { database =>
        val baseline = measurement.coveredGrowthWatermark.get
        val firstReservationId = UUID.randomUUID()
        val secondReservationId = UUID.randomUUID()
        for
          _ <- verifyLegacyIdentityReconciliation(
            database,
            measurement,
            input,
            negativeSnapshots,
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
      negativeSnapshots: CollectorReconciliationSnapshot.NegativeSnapshots,
      path: Path
  ): IO[Unit] =
    val legacyStorageIdentity = "a" * 64
    val observedBytes = measurement.observedAllocatedBytes.getOrElse(
      throw new IllegalStateException(
        "complete collector measurement has no observed allocation"
      )
    )
    val postgresBytes = measurement.allocatedBytesByService.getOrElse(
      "postgres",
      throw new IllegalStateException(
        "complete collector measurement has no PostgreSQL allocation"
      )
    )
    val availableBytes = measurement.spaceAvailability.availableBytes.getOrElse(
      throw new IllegalStateException(
        "complete collector measurement has no available-space value"
      )
    )
    val historicalSampledAt = measurement.sampledAt.minusSeconds(1)
    val operation =
      for
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.storage_budget_state
                |SET project_name = ?, storage_identity = ?, sampled_at = ?,
                |observed_bytes = ?, postgres_bytes = ?, available_bytes = ?,
                |database_incarnation_id = ?, persistent_inventory_identity = NULL,
                |covered_growth_watermark = ?
                |WHERE singleton""".stripMargin
            )
          ) { statement =>
            statement.setString(1, measurement.projectName)
            statement.setString(2, legacyStorageIdentity)
            statement.setTimestamp(
              3,
              java.sql.Timestamp.from(historicalSampledAt)
            )
            statement.setLong(4, observedBytes)
            statement.setLong(5, postgresBytes)
            statement.setLong(6, availableBytes)
            statement.setObject(
              7,
              UUID.fromString(measurement.databaseIncarnationId.get)
            )
            statement.setLong(8, measurement.coveredGrowthWatermark.get)
            if statement.executeUpdate() != 1 then
              throw new IllegalStateException(
                "historical storage identity could not be seeded"
              )
          }
        }
        missingAuthorization <- CollectorSnapshotFile.withMeasurementSnapshot(
          path,
          input,
          negativeSnapshots.incompleteAuthorization
        ) {
          database.storageAdmission
            .reserve(UUID.randomUUID(), 1L, 1L)
            .use(_ => IO.unit)
            .attempt
        }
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
        foreignDatabase <- CollectorSnapshotFile.withMeasurementSnapshot(
          path,
          input,
          negativeSnapshots.mismatchedDatabase
        ) {
          database.storageAdmission
            .reserve(UUID.randomUUID(), 1L, 1L)
            .use(_ => IO.unit)
            .attempt
        }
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
    operation.guarantee(
      IO.blocking(CollectorSnapshotFile.writeAtomically(path, input))
    )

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
