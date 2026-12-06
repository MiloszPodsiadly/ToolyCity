package toolycity

import cats.effect.{IO, Resource}
import fs2.kafka.{AdminClientSettings, KafkaAdminClient}
import scala.concurrent.duration.*

object Broker:
  def admin(bootstrap: String): Resource[IO, KafkaAdminClient[IO]] =
    KafkaAdminClient.resource[IO](
      AdminClientSettings(bootstrap)
        .withProperty("request.timeout.ms", "1500")
        .withProperty("default.api.timeout.ms", "2000")
        .withCloseTimeout(2.seconds)
    )
