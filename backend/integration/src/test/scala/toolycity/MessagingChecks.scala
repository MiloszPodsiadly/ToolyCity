package toolycity

import cats.effect.{IO, Resource}
import fs2.Stream
import fs2.kafka.*
import java.net.URI
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.clients.admin.NewTopic
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using

object MessagingChecks:
  def kafka(bootstrap: String): IO[Unit] =
    IO.blocking(verifyAdvertisedMetadata(bootstrap)) *>
      IO(UUID.randomUUID().toString)
        .flatMap { id =>
          val topic = s"toolycity-integration-$id"
          val group = s"toolycity-integration-$id"
          val settings = new NewTopic(topic, 1, 1.toShort).configs(
            Map(
              "retention.ms" -> "60000",
              "retention.bytes" -> "1048576",
              "segment.bytes" -> "1048576",
              "max.message.bytes" -> "16384"
            ).asJava
          )
          val producer = ProducerSettings[IO, String, String]
            .withBootstrapServers(bootstrap)
            .withAcks(Acks.All)
            .withCloseTimeout(2.seconds)
            .withProperty("delivery.timeout.ms", "15000")
            .withProperty("request.timeout.ms", "10000")
            .withProperty("max.block.ms", "10000")
          val consumer = ConsumerSettings[IO, String, String]
            .withBootstrapServers(bootstrap)
            .withGroupId(group)
            .withAutoOffsetReset(AutoOffsetReset.Earliest)
            .withEnableAutoCommit(false)
            .withCloseTimeout(2.seconds)

          Broker.admin(bootstrap).use { admin =>
            Resource
              .make(admin.createTopic(settings))(_ => admin.deleteTopic(topic))
              .use { _ =>
                val key = s"integration-key-$id"
                val value = s"integration-value-$id"
                for
                  _ <- KafkaProducer.resource(producer).use { client =>
                    client
                      .produce(
                        ProducerRecords.one(ProducerRecord(topic, key, value))
                      )
                      .flatten
                  }
                  received <- KafkaConsumer
                    .stream(consumer)
                    .subscribeTo(topic)
                    .records
                    .take(1)
                    .compile
                    .lastOrError
                  _ <- IO {
                    assert(received.record.key == key)
                    assert(received.record.value == value)
                    assert(received.record.partition == 0)
                  }
                yield ()
              }
          }
        }
        .timeout(35.seconds)

  private def verifyAdvertisedMetadata(bootstrap: String): Unit =
    val endpoint = new URI(s"kafka://$bootstrap")
    val expectedHost = Option(endpoint.getHost).getOrElse(
      throw new IllegalArgumentException("Kafka verifier endpoint is invalid")
    )
    val expectedPort = endpoint.getPort
    if expectedPort <= 0 then
      throw new IllegalArgumentException("Kafka verifier port is invalid")

    val properties = new Properties()
    properties.put("bootstrap.servers", bootstrap)
    properties.put("request.timeout.ms", "10000")
    properties.put("default.api.timeout.ms", "15000")
    Using.resource(AdminClient.create(properties)) { admin =>
      val nodes = admin
        .describeCluster()
        .nodes()
        .get(15L, TimeUnit.SECONDS)
        .asScala
      if !nodes.exists(node =>
          node.host() == expectedHost && node.port() == expectedPort
        )
      then
        throw new IllegalStateException(
          "Kafka broker metadata does not advertise the verifier endpoint"
        )
    }

  def redis(config: CacheConfig): IO[Unit] =
    Cache
      .resource(config)
      .use { commands =>
        IO(UUID.randomUUID().toString).flatMap { id =>
          val key = s"toolycity:integration:$id"
          val value = s"integration-value-$id"
          Resource.make(IO.unit)(_ => commands.del(key).void).use { _ =>
            for
              pong <- commands.ping
              _ <- commands.setEx(key, value, 2.seconds)
              read <- commands.get(key)
              remaining <- commands.ttl(key)
              _ <- IO {
                assert(pong == "PONG")
                assert(read.contains(value))
                assert(remaining.exists(_ > Duration.Zero))
              }
              _ <- Stream
                .repeatEval(commands.get(key))
                .metered(50.millis)
                .find(_.isEmpty)
                .compile
                .lastOrError
                .timeout(8.seconds)
            yield ()
          }
        }
      }
      .timeout(15.seconds)
