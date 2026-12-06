package toolycity

import cats.effect.{IO, Resource}
import ciris.Secret
import com.comcast.ip4s.{Host, Port, SocketAddress}
import java.time.Duration
import java.util.UUID
import org.testcontainers.containers.GenericContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.postgresql.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import org.testcontainers.utility.MountableFile

object IntegrationServices:
  final case class Postgres(
      container: PostgreSQLContainer,
      database: DatabaseConfig,
      migrator: DatabaseCredentials,
      admin: DatabaseCredentials
  )

  def postgres: Resource[IO, Postgres] =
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
          Postgres(container, DatabaseConfig(target, app, 2), migrator, admin)
        }
      }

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
