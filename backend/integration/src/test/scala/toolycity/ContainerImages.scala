package toolycity

import java.nio.file.{Files, Path}
import java.util.Properties
import org.testcontainers.utility.DockerImageName
import scala.util.Using

object ContainerImages:
  private val infrastructure =
    Path.of("..", "infrastructure", "docker").toAbsolutePath.normalize()

  def postgresBootstrap: Path =
    infrastructure.resolve("postgres/20-toolycity-roles.sh")

  def image(key: String): DockerImageName =
    val images = new Properties()
    Using.resource(Files.newInputStream(infrastructure.resolve("images.env")))(
      images.load
    )
    DockerImageName.parse(Option(images.getProperty(key)).getOrElse {
      throw new IllegalArgumentException(s"Unknown container image $key")
    })
