package toolycity

import cats.effect.{IO, Resource}
import fs2.kafka.{AdminClientSettings, KafkaAdminClient}
import scala.concurrent.duration.*

object Broker:
  def admin(bootstrap: String): Resource[IO, KafkaAdminClient[IO]] =
    KafkaAdminClient.resource[IO](
      AdminClientSettings(bootstrap)
        .withProperty(
          "request.timeout.ms",
          RuntimeDeadlines.kafkaRequest.toMillis.toString
        )
        .withProperty(
          "default.api.timeout.ms",
          RuntimeDeadlines.kafkaApi.toMillis.toString
        )
        .withCloseTimeout(RuntimeDeadlines.kafkaClose)
    )
