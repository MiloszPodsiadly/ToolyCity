package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import io.circe.{Json, JsonObject, Printer}
import io.circe.jawn.{parse as parseJson}
import ciris.Secret
import com.comcast.ip4s.{Host, Port, SocketAddress}
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{Duration, Instant}
import java.util.UUID
import java.util.concurrent.Semaphore
import org.testcontainers.containers.GenericContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import org.testcontainers.utility.MountableFile
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.domain.{ScheduleVersion, ScheduleVersionId}
import toolycity.provider.{
  ProviderError,
  ScheduleAcquisition,
  ScheduleChunk,
  ScheduleRecord,
  ScheduleRequest
}

object IntegrationServices:
  enum StorageEvidenceGap:
    case PartialPhysicalWithoutIdentity
    case PartialPhysicalWithoutIdentityChangedComposite
    case UnavailableFilesystem
    case PartialFilesystem
    case MissingPostgresAllocation
    case PartialWithConflictingDatabaseIdentity
    case ExplicitInvalidInventory

  private val postgresGate = new Semaphore(1)
  private val KafkaStartupReadinessTimeout = 60.seconds
  private val KafkaStartupReadinessPollInterval = 100.millis

  def runtimeMetrics: IO[RuntimeMetrics] =
    for
      logger <- IO.pure(
        Slf4jLogger.getLoggerFromName[IO]("toolycity-integration-metrics")
      )
      snapshot <- ProbeSnapshot.create(5.minutes)
      metrics <- RuntimeMetrics.create(logger, snapshot)
    yield metrics

  final case class Postgres(
      container: PostgreSQLContainer,
      database: DatabaseConfig,
      migrator: DatabaseCredentials,
      admin: DatabaseCredentials,
      storageMeasurementPath: Path
  )

  def importSchedule(
      db: Database,
      request: ScheduleRequest,
      version: ScheduleVersion,
      records: Vector[ScheduleRecord],
      allowEmpty: Boolean = false
  ): IO[ScheduleVersionId] =
    val chunks = records
      .grouped(ScheduleChunk.MaxRecords)
      .map(values =>
        ScheduleChunk
          .from(values.toVector)
          .fold(
            error => throw new IllegalArgumentException(error.message),
            identity
          )
      )
      .toVector
    val stream = Stream
      .emits(
        chunks.map(chunk => Right(chunk): Either[ProviderError, ScheduleChunk])
      )
      .covary[IO]
    val acquisition = ScheduleAcquisition
      .from[IO](request, version, stream)
      .fold(
        error => throw new IllegalArgumentException(error.message),
        identity
      )
    val service = ScheduleImportService(
      db.scheduleImports,
      db.storageAdmission,
      ScheduleImportLimits(
        maxTotalRecords = 10000L,
        maxTotalSqlRows = 10000L,
        maxTotalBytes = 16L * 1024L * 1024L,
        allowEmptySource = allowEmpty
      )
    )
    service.importSchedule(
      UUID.randomUUID(),
      request,
      version,
      Resource.pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
        Right(acquisition)
      )
    )

  def postgres: Resource[IO, Postgres] =
    Resource
      .make(IO.blocking(postgresGate.acquire()))(_ =>
        IO.blocking(postgresGate.release())
      ) *>
      storageEvidence.flatMap { _ =>
        Resource
          .make(IO.blocking {
            val app = DatabaseCredentials(
              "toolycity_app",
              Secret(UUID.randomUUID().toString)
            )
            val migrator = DatabaseCredentials(
              "toolycity_migrator",
              Secret(UUID.randomUUID().toString)
            )
            val image = ContainerImages
              .image("POSTGIS_IMAGE")
              .asCompatibleSubstituteFor("postgres")
            val container = new PostgreSQLContainer(image)
            container.withDatabaseName("toolycity")
            container.withStartupTimeout(Duration.ofSeconds(60))
            container.withEnv("TOOLYCITY_DB_PASSWORD", app.password.value)
            container
              .withEnv("TOOLYCITY_MIGRATION_PASSWORD", migrator.password.value)
            container.withCopyFileToContainer(
              MountableFile.forHostPath(ContainerImages.postgresBootstrap, 493),
              "/docker-entrypoint-initdb.d/20-toolycity-roles.sh"
            )
            (container, app, migrator)
          }) { (container, _, _) =>
            IO.blocking(container.close())
          }
          .evalMap { (container, app, migrator) =>
            IO.blocking {
              container.start()
              val target = DatabaseTarget(
                Host.fromString(container.getHost).get,
                Port.fromInt(container.getMappedPort(5432)).get,
                container.getDatabaseName,
                3
              )
              val admin = DatabaseCredentials(
                container.getUsername,
                Secret(container.getPassword)
              )
              Postgres(
                container,
                DatabaseConfig(target, app, 4),
                migrator,
                admin,
                Paths.get(
                  System.getProperty("toolycity.storage.measurement.path")
                )
              )
            }
          }
      }

  def migrate(fixture: Postgres): IO[Int] =
    Database
      .migrate(fixture.database.target, fixture.migrator)
      .flatTap(_ =>
        refreshMeasurementIdentity(
          fixture.storageMeasurementPath,
          fixture.database
        )
      )

  def restoreStorageMeasurementIdentity(fixture: Postgres): IO[Unit] =
    refreshMeasurementIdentity(
      fixture.storageMeasurementPath,
      fixture.database
    )

  def writeStorageEvidenceGap(
      path: Path,
      gap: StorageEvidenceGap
  ): IO[Unit] = IO.blocking {
    val source = Files.readString(path, StandardCharsets.UTF_8)
    val original = parseJson(source).fold(
      error =>
        throw new IllegalStateException(
          s"storage test measurement is invalid JSON: ${error.getMessage}"
        ),
      identity
    )
    val fields = original.asObject.getOrElse(
      throw new IllegalStateException(
        "storage test measurement is not a JSON object"
      )
    )
    def nested(name: String): JsonObject =
      fields(name)
        .flatMap(_.asObject)
        .getOrElse(
          throw new IllegalStateException(
            s"storage test measurement has no $name object"
          )
        )

    def updateNested(
        current: JsonObject,
        name: String,
        update: JsonObject => JsonObject
    ): JsonObject =
      current.add(
        name,
        Json.fromJsonObject(update(nested(name)))
      )

    def partialPhysical(current: JsonObject): JsonObject =
      val coverage = nested("coverage")
        .add("status", Json.fromString("partial"))
        .add("measured_sources", Json.fromInt(6))
        .add("inventory_status", Json.fromString("partial"))
      val allocated = nested("allocated_bytes").remove("kafka_logs")
      current
        .add("completeness", Json.fromString("partial"))
        .add("coverage", Json.fromJsonObject(coverage))
        .add("allocated_bytes", Json.fromJsonObject(allocated))
        .add(
          "unavailable_sources",
          Json.obj("kafka_logs" -> Json.fromString("test source unavailable"))
        )
        .remove("database_incarnation_id")
        .remove("persistent_inventory_identity")

    val changed = gap match
      case StorageEvidenceGap.PartialPhysicalWithoutIdentity =>
        Json.fromJsonObject(partialPhysical(fields))
      case StorageEvidenceGap.PartialPhysicalWithoutIdentityChangedComposite =>
        Json.fromJsonObject(
          partialPhysical(fields).add(
            "storage_identity",
            Json.fromString("f" * 64)
          )
        )
      case StorageEvidenceGap.UnavailableFilesystem =>
        val unavailable = nested("available_space")
          .add("status", Json.fromString("unavailable"))
          .add("bytes", Json.Null)
          .add("covered_volumes", Json.fromInt(0))
          .add("expected_volumes", Json.fromInt(1))
          .add(
            "unavailable_sources",
            Json.obj(
              "postgres_volume" -> Json
                .fromString("test filesystem unavailable")
            )
          )
        Json.fromJsonObject(
          fields.add("available_space", Json.fromJsonObject(unavailable))
        )
      case StorageEvidenceGap.PartialFilesystem =>
        val partial = nested("available_space")
          .add("status", Json.fromString("partial"))
          .add("covered_volumes", Json.fromInt(1))
          .add("expected_volumes", Json.fromInt(2))
          .add(
            "unavailable_sources",
            Json.obj(
              "postgres_volume" -> Json.fromString("test volume unavailable")
            )
          )
        Json.fromJsonObject(
          fields.add("available_space", Json.fromJsonObject(partial))
        )
      case StorageEvidenceGap.MissingPostgresAllocation =>
        Json.fromJsonObject(
          updateNested(
            fields,
            "allocated_bytes_by_service",
            _.remove("postgres")
          )
        )
      case StorageEvidenceGap.PartialWithConflictingDatabaseIdentity =>
        Json.fromJsonObject(
          partialPhysical(fields).add(
            "database_incarnation_id",
            Json.fromString(UUID.randomUUID().toString)
          )
        )
      case StorageEvidenceGap.ExplicitInvalidInventory =>
        val coverage = nested("coverage")
          .add("status", Json.fromString("invalid"))
          .add("inventory_status", Json.fromString("partial"))
        Json.fromJsonObject(
          fields
            .add("completeness", Json.fromString("invalid"))
            .add("coverage", Json.fromJsonObject(coverage))
            .add(
              "invalid_sources",
              Json.obj(
                "compose_inventory" -> Json.fromString(
                  "persistent inventory changed during scan"
                )
              )
            )
            .remove("covered_growth_watermark")
            .remove("legacy_identity_reconciliation")
        )

    val serialized = Printer.noSpaces.print(changed)
    StorageMeasurement.parseDetailed(serialized).left.foreach { failure =>
      throw new IllegalStateException(
        s"storage test evidence gap is not parser-valid: ${failure.message}"
      )
    }
    Files.writeString(path, serialized, StandardCharsets.UTF_8)
  }

  private def refreshMeasurementIdentity(
      path: Path,
      database: DatabaseConfig
  ): IO[Unit] =
    IO.blocking {
      val source = database.target.dataSource(database.credentials)
      val incarnation = scala.util.Using.resource(source.getConnection()) {
        connection =>
          scala.util.Using.resource(
            connection.prepareStatement(
              "SELECT database_incarnation_id::text FROM toolycity.storage_budget_state WHERE singleton"
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException(
                  "storage test identity is unavailable"
                )
              result.getString(1)
            finally result.close()
          }
      }
      Files.writeString(
        path,
        measurementJson(
          Instant.now(),
          1_000_000L,
          1_000_000L,
          0L,
          incarnation,
          "1" * 64
        ),
        StandardCharsets.UTF_8
      )
    }.void

  private def storageEvidence: Resource[IO, Unit] =
    Resource
      .make(IO.blocking {
        val path = Files.createTempFile("toolycity-storage-test-", ".json")
        Files.writeString(
          path,
          measurementJson(
            Instant.now(),
            1_000_000L,
            1_000_000L,
            0L,
            "00000000-0000-4000-8000-000000000001",
            "1" * 64
          ),
          StandardCharsets.UTF_8
        )
        val oldPath =
          Option(System.getProperty("toolycity.storage.measurement.path"))
        val oldProject =
          Option(System.getProperty("toolycity.storage.project.name"))
        System.setProperty("toolycity.storage.measurement.path", path.toString)
        System.setProperty("toolycity.storage.project.name", "toolycity")
        (path, oldPath, oldProject)
      }) { case (path, oldPath, oldProject) =>
        IO.blocking {
          oldPath.fold(
            System.clearProperty("toolycity.storage.measurement.path")
          )(
            System.setProperty("toolycity.storage.measurement.path", _)
          )
          oldProject.fold(
            System.clearProperty("toolycity.storage.project.name")
          )(
            System.setProperty("toolycity.storage.project.name", _)
          )
          Files.deleteIfExists(path)
        }.void
      }
      .void

  def refreshStorageEvidence(
      path: Path,
      totalBytes: Long,
      postgresBytes: Long,
      coveredGrowthWatermark: Long = 0L,
      availableBytes: Long = 100_000_000_000L
  ): IO[Unit] =
    IO.blocking {
      val content = Files.readString(path, StandardCharsets.UTF_8)
      val databaseIncarnation =
        """"database_incarnation_id":"([^"]+)""".r
          .findFirstMatchIn(content)
          .map(_.group(1))
          .getOrElse(
            throw new IllegalStateException(
              "storage test database identity is unavailable"
            )
          )
      val inventoryIdentity =
        """"persistent_inventory_identity":"([^"]+)""".r
          .findFirstMatchIn(content)
          .map(_.group(1))
          .getOrElse(
            throw new IllegalStateException(
              "storage test inventory identity is unavailable"
            )
          )
      Files.writeString(
        path,
        measurementJson(
          Instant.now(),
          totalBytes,
          postgresBytes,
          coveredGrowthWatermark,
          databaseIncarnation,
          inventoryIdentity,
          availableBytes
        ),
        StandardCharsets.UTF_8
      )
    }.void

  private def measurementJson(
      now: Instant,
      totalBytes: Long,
      postgresBytes: Long,
      coveredGrowthWatermark: Long,
      databaseIncarnationId: String,
      persistentInventoryIdentity: String,
      availableBytes: Long = 100_000_000_000L
  ): String =
    val kafkaBytes = totalBytes - postgresBytes
    s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,
       |"sampled_at_utc":"$now","project_name":"toolycity",
       |"covered_growth_watermark":$coveredGrowthWatermark,
       |"storage_identity":"${"0" * 64}",
       |"database_incarnation_id":"$databaseIncarnationId",
       |"persistent_inventory_identity":"$persistentInventoryIdentity",
       |"legacy_identity_reconciliation":true,
       |"host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"test scope"},
       |"completeness":"complete",
       |"expected_sources":["postgres_volume","kafka_volume","postgres_logs","kafka_logs","redis_logs","backend_logs","migrate_logs"],
       |"coverage":{"status":"complete","measured_sources":7,"expected_sources":7,"inventory_status":"complete"},
       |"observed_allocated_bytes":$totalBytes,
       |"allocated_bytes":{"postgres_volume":$postgresBytes,"kafka_volume":$kafkaBytes,"postgres_logs":0,"kafka_logs":0,"redis_logs":0,"backend_logs":0,"migrate_logs":0},
       |"allocated_bytes_by_service":{"postgres":$postgresBytes,"kafka":$kafkaBytes,"redis":0,"logs":0},
       |"unavailable_sources":{},"invalid_sources":{},
       |"available_space":{"status":"available","bytes":$availableBytes,"covered_volumes":1,"expected_volumes":1,"unavailable_sources":{}}}""".stripMargin
  def kafka: Resource[IO, KafkaContainer] =
    Resource
      .fromAutoCloseable(IO.blocking {
        val image = ContainerImages
          .image("KAFKA_IMAGE")
          .asCompatibleSubstituteFor("apache/kafka")
        val container = new KafkaContainer(image)
        container.withStartupTimeout(Duration.ofSeconds(60))
        container.withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        container
      })
      .evalTap(container =>
        IO.blocking(container.start()) *>
          IO.blocking(container.getBootstrapServers)
            .flatMap(awaitKafkaReadiness)
      )

  private def awaitKafkaReadiness(bootstrap: String): IO[Unit] =
    Broker.admin(bootstrap).use { admin =>
      def poll: IO[Unit] =
        admin.listTopics.names.attempt.flatMap {
          case Right(_) => IO.unit
          case Left(_)  =>
            IO.sleep(KafkaStartupReadinessPollInterval) *> IO.defer(poll)
        }
      poll.timeoutTo(
        KafkaStartupReadinessTimeout,
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            "Kafka container started without protocol readiness"
          )
        )
      )
    }

  final class RedisContainer(image: DockerImageName)
      extends GenericContainer[RedisContainer](image):
    addExposedPort(6379)

  def redis: Resource[IO, (RedisContainer, CacheConfig)] =
    Resource.eval(IO(Secret(UUID.randomUUID().toString))).flatMap { password =>
      Resource
        .fromAutoCloseable(IO.blocking {
          val container =
            new RedisContainer(ContainerImages.image("REDIS_IMAGE"))
          container.setCommand(
            "redis-server",
            "--save",
            "",
            "--appendonly",
            "no",
            "--requirepass",
            password.value
          )
          container.withStartupTimeout(Duration.ofSeconds(60))
          container
        })
        .evalTap(container => IO.blocking(container.start()))
        .map { container =>
          val config = CacheConfig(
            SocketAddress(
              Host.fromString(container.getHost).get,
              Port.fromInt(container.getMappedPort(6379)).get
            ),
            password
          )
          (container, config)
        }
    }
