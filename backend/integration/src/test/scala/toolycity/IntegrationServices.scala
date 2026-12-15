package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import ciris.Secret
import com.comcast.ip4s.{Host, Port, SocketAddress}
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.{Duration, Instant}
import java.util.UUID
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

  private def storageEvidence: Resource[IO, Unit] =
    Resource
      .make(IO.blocking {
        val path = Files.createTempFile("toolycity-storage-test-", ".json")
        Files.writeString(
          path,
          measurementJson(Instant.now(), 1_000_000L, 1_000_000L, 0L),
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
      coveredGrowthWatermark: Long = 0L
  ): IO[Unit] =
    IO.blocking {
      Files.writeString(
        path,
        measurementJson(
          Instant.now(),
          totalBytes,
          postgresBytes,
          coveredGrowthWatermark
        ),
        StandardCharsets.UTF_8
      )
    }.void

  private def measurementJson(
      now: Instant,
      totalBytes: Long,
      postgresBytes: Long,
      coveredGrowthWatermark: Long
  ): String =
    val kafkaBytes = totalBytes - postgresBytes
    s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,
       |"sampled_at_utc":"$now","project_name":"toolycity",
       |"covered_growth_watermark":$coveredGrowthWatermark,
       |"storage_identity":"${"0" * 64}",
       |"host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"test scope"},
       |"completeness":"complete",
       |"expected_sources":["postgres_volume","kafka_volume","postgres_logs","kafka_logs","redis_logs","backend_logs","migrate_logs"],
       |"coverage":{"status":"complete","measured_sources":7,"expected_sources":7,"inventory_status":"complete"},
       |"observed_allocated_bytes":$totalBytes,
       |"allocated_bytes":{"postgres_volume":$postgresBytes,"kafka_volume":$kafkaBytes,"postgres_logs":0,"kafka_logs":0,"redis_logs":0,"backend_logs":0,"migrate_logs":0},
       |"allocated_bytes_by_service":{"postgres":$postgresBytes,"kafka":$kafkaBytes,"redis":0,"logs":0},
       |"unavailable_sources":{},"invalid_sources":{},
       |"available_space":{"status":"available","bytes":100000000000,"covered_volumes":1,"expected_volumes":1,"unavailable_sources":{}}}""".stripMargin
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
      .evalTap(container => IO.blocking(container.start()))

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
