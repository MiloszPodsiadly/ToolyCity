package toolycity

import cats.syntax.all.*
import cats.effect.IO
import fs2.kafka.*
import munit.CatsEffectSuite
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.common.IsolationLevel
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.config.ConfigResource
import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.*

class MessagingSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test("Kafka KRaft round-trip on the pinned image") {
    IntegrationServices.kafka.use(container =>
      MessagingChecks.kafka(container.getBootstrapServers)
    )
  }

  test("realtime topics initialize concurrently and verify actual metadata") {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val expected = KafkaTopicLifecycle.topicNames
      for
        initial <- Broker.admin(bootstrap).use(_.listTopics.names)
        _ = assertEquals(initial.intersect(expected), Set.empty[String])
        _ <- List
          .fill(2)(KafkaTopicLifecycle.initializeTopics(bootstrap))
          .parSequence_
        _ <- KafkaTopicLifecycle.initializeTopics(bootstrap)
        (names, descriptions, configs) <- Broker.admin(bootstrap).use { admin =>
          val resources = KafkaTopicLifecycle.specs.map(spec =>
            new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
          )
          for
            names <- admin.listTopics.names
            descriptions <- admin.describeTopics(
              KafkaTopicLifecycle.specs.map(_.name)
            )
            configs <- admin.describeConfigs(resources)
          yield (names, descriptions, configs)
        }
        _ = assertEquals(names.intersect(expected), expected)
        _ = KafkaTopicLifecycle.specs.foreach { spec =>
          val description = descriptions(spec.name)
          assertEquals(description.partitions().size(), spec.partitions)
          assert(
            description
              .partitions()
              .asScala
              .forall(
                _.replicas().size() == spec.replicationFactor
              )
          )
          val resource =
            new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
          val actual = configs(resource)
            .map(entry => entry.name() -> entry.value())
            .toMap
          assert(spec.configs.forall { case (key, value) =>
            actual.get(key).contains(value)
          })
        }
      yield ()
    }
  }

  test(
    "topic initialization reports structural drift without changing existing topics"
  ) {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val vehicle = KafkaTopicLifecycle.specs.head.copy(partitions = 2)
      val trip = KafkaTopicLifecycle.specs(1).copy(retentionMs = 3_600_000L)
      val resources = Vector(vehicle, trip).map(spec =>
        new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
      )
      for
        _ <- Broker
          .admin(bootstrap)
          .use(_.createTopics(Vector(vehicle.newTopic, trip.newTopic)))
        result <- KafkaTopicLifecycle.initializeTopics(bootstrap).attempt
        _ = assert(
          result.left.toOption.exists(
            _.isInstanceOf[KafkaTopicLifecycleFailure]
          ),
          s"expected typed topic drift failure, received $result"
        )
        (descriptions, configs) <- Broker.admin(bootstrap).use { admin =>
          for
            descriptions <- admin.describeTopics(
              Vector(vehicle.name, trip.name)
            )
            configs <- admin.describeConfigs(resources)
          yield (descriptions, configs)
        }
        _ = assertEquals(descriptions(vehicle.name).partitions().size(), 2)
        _ = assertEquals(
          configs(resources(1))
            .find(_.name() == "retention.ms")
            .map(_.value()),
          Some("3600000")
        )
      yield ()
    }
  }

  test(
    "topic initialization increases retention without resetting existing offsets or records"
  ) {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val expected = KafkaTopicLifecycle.specs.head
      val drifted = expected.copy(retentionMs = 30L * 60L * 1000L)
      val topic = expected.name
      val partitions = (0 until expected.partitions).map(partition =>
        new TopicPartition(topic, partition)
      )
      val beforeRequest = partitions.map { partition =>
        partition -> OffsetSpec.earliest()
      }.toMap
      val endRequest = partitions.map { partition =>
        partition -> OffsetSpec.latest()
      }.toMap
      val producerSettings = ProducerSettings[IO, String, String]
        .withBootstrapServers(bootstrap)
        .withAcks(Acks.All)
        .withCloseTimeout(2.seconds)
      val consumerSettings = ConsumerSettings[IO, String, String]
        .withBootstrapServers(bootstrap)
        .withGroupId("topic-retention-reconciliation-readback")
        .withAutoOffsetReset(AutoOffsetReset.Earliest)
        .withEnableAutoCommit(false)
        .withCloseTimeout(2.seconds)

      for
        _ <- Broker.admin(bootstrap).use(_.createTopic(drifted.newTopic))
        _ <- KafkaProducer.resource(producerSettings).use { producer =>
          producer
            .produce(
              ProducerRecords.one(
                ProducerRecord(topic, "retained-key", "retained-value")
              )
            )
            .flatten
        }
        before <- Broker.admin(bootstrap).use { admin =>
          for
            earliest <- admin.listOffsets(
              beforeRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            latest <- admin.listOffsets(
              endRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
          yield partitions.map { partition =>
            partition -> (
              earliest(partition).offset(),
              latest(partition).offset()
            )
          }.toMap
        }
        _ <- KafkaTopicLifecycle.initializeTopics(bootstrap)
        after <- Broker.admin(bootstrap).use { admin =>
          for
            earliest <- admin.listOffsets(
              beforeRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            latest <- admin.listOffsets(
              endRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            configs <- admin.describeConfigs(
              Vector(new ConfigResource(ConfigResource.Type.TOPIC, topic))
            )
          yield (
            partitions.map { partition =>
              partition -> (
                earliest(partition).offset(),
                latest(partition).offset()
              )
            }.toMap,
            configs(new ConfigResource(ConfigResource.Type.TOPIC, topic))
              .find(_.name() == "retention.ms")
              .map(_.value())
          )
        }
        record <- KafkaConsumer
          .stream(consumerSettings)
          .subscribeTo(topic)
          .records
          .take(1)
          .compile
          .lastOrError
          .timeout(10.seconds)
        _ = assertEquals(after._1, before)
        _ = assertEquals(after._2, Some(expected.retentionMs.toString))
        _ = assertEquals(record.record.key, "retained-key")
        _ = assertEquals(record.record.value, "retained-value")
      yield ()
    }
  }

  test("topic initialization rejects retention shrink and preserves log data") {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val expected = KafkaTopicLifecycle.specs.head
      val drifted = expected.copy(retentionMs = 24L * 60L * 60L * 1000L)
      val topic = expected.name
      val partitions = (0 until expected.partitions).map(partition =>
        new TopicPartition(topic, partition)
      )
      val resources = Vector(
        new ConfigResource(ConfigResource.Type.TOPIC, topic)
      )
      val beforeRequest = partitions.map { partition =>
        partition -> OffsetSpec.earliest()
      }.toMap
      val endRequest = partitions.map { partition =>
        partition -> OffsetSpec.latest()
      }.toMap
      val producerSettings = ProducerSettings[IO, String, String]
        .withBootstrapServers(bootstrap)
        .withAcks(Acks.All)
        .withCloseTimeout(2.seconds)
      val consumerSettings = ConsumerSettings[IO, String, String]
        .withBootstrapServers(bootstrap)
        .withGroupId("topic-retention-shrink-rejection-readback")
        .withAutoOffsetReset(AutoOffsetReset.Earliest)
        .withEnableAutoCommit(false)
        .withCloseTimeout(2.seconds)

      for
        _ <- Broker.admin(bootstrap).use(_.createTopic(drifted.newTopic))
        _ <- KafkaProducer.resource(producerSettings).use { producer =>
          producer
            .produce(
              ProducerRecords.one(
                ProducerRecord(topic, "retention-shrink-key", "retained-value")
              )
            )
            .flatten
        }
        before <- Broker.admin(bootstrap).use { admin =>
          for
            earliest <- admin.listOffsets(
              beforeRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            latest <- admin.listOffsets(
              endRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
          yield partitions.map { partition =>
            partition -> (
              earliest(partition).offset(),
              latest(partition).offset()
            )
          }.toMap
        }
        result <- KafkaTopicLifecycle.initializeTopics(bootstrap).attempt
        _ = assert(
          result.left.toOption.exists(
            _.isInstanceOf[KafkaTopicLifecycleFailure]
          ),
          s"expected retention shrink rejection, received $result"
        )
        after <- Broker.admin(bootstrap).use { admin =>
          for
            earliest <- admin.listOffsets(
              beforeRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            latest <- admin.listOffsets(
              endRequest,
              IsolationLevel.READ_UNCOMMITTED
            )
            configs <- admin.describeConfigs(resources)
          yield (
            partitions.map { partition =>
              partition -> (
                earliest(partition).offset(),
                latest(partition).offset()
              )
            }.toMap,
            configs(resources.head)
              .find(_.name() == "retention.ms")
              .map(_.value())
          )
        }
        record <- KafkaConsumer
          .stream(consumerSettings)
          .subscribeTo(topic)
          .records
          .take(1)
          .compile
          .lastOrError
          .timeout(10.seconds)
        _ = assertEquals(after._1, before)
        _ = assertEquals(after._2, Some(drifted.retentionMs.toString))
        _ = assertEquals(record.record.key, "retention-shrink-key")
        _ = assertEquals(record.record.value, "retained-value")
      yield ()
    }
  }

  test("unknown producer topic remains absent when broker auto-create is off") {
    IntegrationServices.kafka.use { container =>
      val bootstrap = container.getBootstrapServers
      val topic = "toolycity.unconfigured-no-auto-create"
      val producer = ProducerSettings[IO, String, String]
        .withBootstrapServers(bootstrap)
        .withCloseTimeout(2.seconds)
        .withProperty("delivery.timeout.ms", "5000")
        .withProperty("request.timeout.ms", "1000")
        .withProperty("max.block.ms", "1000")
      for
        result <- KafkaProducer.resource(producer).use { client =>
          client
            .produce(ProducerRecords.one(ProducerRecord(topic, "key", "value")))
            .flatten
            .attempt
        }
        _ = assert(result.isLeft)
        names <- Broker.admin(bootstrap).use(_.listTopics.names)
        _ = assert(!names.contains(topic))
      yield ()
    }
  }

  test("Redis authenticates, reads and expires the integration key") {
    IntegrationServices.redis.use((_, config) => MessagingChecks.redis(config))
  }
