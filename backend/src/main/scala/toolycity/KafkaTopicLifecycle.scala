package toolycity

import cats.effect.IO
import cats.syntax.all.*
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.admin.{
  AlterConfigOp,
  ConfigEntry,
  NewTopic,
  TopicDescription
}
import org.apache.kafka.common.config.ConfigResource
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

private[toolycity] final case class KafkaTopicSpec(
    name: String,
    partitions: Int,
    replicationFactor: Short,
    retentionMs: Long,
    retentionBytes: Long,
    segmentBytes: Long,
    segmentMs: Long,
    maxMessageBytes: Int
):
  def configs: Map[String, String] =
    Map(
      "cleanup.policy" -> "delete",
      "retention.ms" -> retentionMs.toString,
      "retention.bytes" -> retentionBytes.toString,
      "segment.bytes" -> segmentBytes.toString,
      "segment.ms" -> segmentMs.toString,
      "message.timestamp.type" -> "LogAppendTime",
      "max.message.bytes" -> maxMessageBytes.toString
    )

  def newTopic: NewTopic =
    new NewTopic(name, partitions, replicationFactor)
      .configs(configs.asJava)

final class KafkaTopicLifecycleFailure(message: String, cause: Throwable = null)
    extends RuntimeException(message, cause)

private[toolycity] object KafkaTopicLifecycle:
  private final class TopicMetadataNotReady(message: String)
      extends RuntimeException(message)

  private val MiB = 1024L * 1024L
  private val OneHourMs = TimeUnit.HOURS.toMillis(1L)
  private val OneDayMs = TimeUnit.DAYS.toMillis(1L)
  private val SegmentBytes = 8L * MiB
  private val RetentionBytesPerPartition = 64L * MiB
  private val TopicMessageLimitBytes = 1024 * 1024
  private val BrokerMessageLimitBytes = 1024 * 1024
  private val MaxTopicCount = 8
  private val MaxPartitionCount = 16
  private val ReconciliableConfigKeys = Set(
    "retention.ms",
    "retention.bytes",
    "segment.bytes",
    "segment.ms",
    "compression.type"
  )
  private val RetentionLimits = Vector(
    "retention.ms" -> ((spec: KafkaTopicSpec) => spec.retentionMs),
    "retention.bytes" -> ((spec: KafkaTopicSpec) => spec.retentionBytes)
  )

  private val baseSpecs: Vector[KafkaTopicSpec] = Vector(
    KafkaTopicSpec(
      "toolycity.vehicle.observed.v1",
      13,
      1.toShort,
      OneHourMs,
      RetentionBytesPerPartition,
      SegmentBytes,
      300_000L,
      TopicMessageLimitBytes
    ),
    KafkaTopicSpec(
      "toolycity.trip.updated.v1",
      1,
      1.toShort,
      OneDayMs,
      RetentionBytesPerPartition,
      SegmentBytes,
      300_000L,
      TopicMessageLimitBytes
    ),
    KafkaTopicSpec(
      "toolycity.service.alerts.v1",
      1,
      1.toShort,
      OneDayMs,
      RetentionBytesPerPartition,
      SegmentBytes,
      300_000L,
      TopicMessageLimitBytes
    ),
    KafkaTopicSpec(
      "toolycity.processing.dlq.v1",
      1,
      1.toShort,
      OneDayMs,
      RetentionBytesPerPartition,
      SegmentBytes,
      300_000L,
      TopicMessageLimitBytes
    )
  )

  def specsFor(replicationFactor: Short): Vector[KafkaTopicSpec] =
    baseSpecs.map(_.copy(replicationFactor = replicationFactor))

  val specs: Vector[KafkaTopicSpec] = specsFor(1.toShort)
  val topicNames: Set[String] = specs.map(_.name).toSet

  private[toolycity] def retentionShrinkFailure(
      spec: KafkaTopicSpec,
      current: Map[String, String]
  ): Option[String] =
    RetentionLimits.iterator
      .flatMap { case (key, expected) =>
        current
          .get(key)
          .filter(_ != null)
          .flatMap(value => Try(value.toLong).toOption) match
          case None =>
            Some(s"Kafka topic ${spec.name} has unverifiable $key")
          case Some(actual) if actual < 0L || actual > expected(spec) =>
            Some(
              s"Kafka topic ${spec.name} $key decrease requires explicit administration"
            )
          case Some(_) => None
      }
      .take(1)
      .toVector
      .headOption

  def estimatedFootprintBytes(
      values: Vector[KafkaTopicSpec]
  ): Either[String, Long] =
    if values == null || values.isEmpty then Left("Kafka topic plan is empty")
    else if values.size > MaxTopicCount then
      Left(s"Kafka topic plan exceeds $MaxTopicCount topics")
    else if values.map(_.name).distinct.size != values.size then
      Left("Kafka topic names must be unique")
    else if values.exists(spec =>
        spec == null || spec.name == null ||
          !spec.name.matches("[a-z0-9.-]{1,249}") ||
          spec.partitions < 1 || spec.partitions > MaxPartitionCount ||
          spec.replicationFactor < 1 || spec.replicationFactor > 3 ||
          spec.retentionMs < 1L || spec.retentionMs > OneDayMs ||
          spec.retentionBytes < 1L || spec.segmentBytes < 1L ||
          spec.segmentBytes > spec.retentionBytes || spec.segmentMs < 1L ||
          spec.maxMessageBytes < 1 ||
          spec.maxMessageBytes > BrokerMessageLimitBytes
      )
    then Left("Kafka topic plan contains invalid or unbounded limits")
    else if values.map(_.partitions.toLong).sum > MaxPartitionCount then
      Left(s"Kafka topic plan exceeds $MaxPartitionCount total partitions")
    else
      Try(
        values.foldLeft(0L) { (total, spec) =>
          val perPartition =
            Math.addExact(spec.retentionBytes, spec.segmentBytes)
          val perTopic = Math.multiplyExact(
            perPartition,
            Math.multiplyExact(
              spec.partitions.toLong,
              spec.replicationFactor.toLong
            )
          )
          Math.addExact(total, perTopic)
        }
      ).toEither.left.map(_ => "Kafka topic footprint overflows a byte count")

  def validateBudget(
      values: Vector[KafkaTopicSpec],
      kafkaAllocationBytes: Long
  ): Either[String, Long] =
    if kafkaAllocationBytes < 1L then
      Left("Kafka storage allocation must be positive")
    else
      estimatedFootprintBytes(values).flatMap { estimated =>
        Either.cond(
          estimated <= kafkaAllocationBytes,
          estimated,
          s"Kafka topic plan requires $estimated bytes, above its allocation"
        )
      }

  def initializeTopics(
      bootstrap: String,
      replicationFactor: Short = 1.toShort
  ): IO[Unit] =
    val plan = specsFor(replicationFactor)
    validateBudget(plan, StorageBudget.initial.allocation.kafka) match
      case Left(message) =>
        IO.raiseError(new KafkaTopicLifecycleFailure(message))
      case Right(_) =>
        Broker.admin(bootstrap).use(admin => initializeWith(admin, plan))

  private def initializeWith(
      admin: fs2.kafka.KafkaAdminClient[IO],
      plan: Vector[KafkaTopicSpec]
  ): IO[Unit] =
    val initialization =
      admin.createTopics(plan.map(_.newTopic)).attempt.void *>
        verify(admin, plan)
    initialization.timeoutTo(
      RuntimeDeadlines.kafkaTopicInitialization,
      IO.raiseError(
        new KafkaTopicLifecycleFailure(
          s"Kafka topic initialization exceeded ${RuntimeDeadlines.kafkaTopicInitialization.toSeconds}s"
        )
      )
    )

  private def verify(
      admin: fs2.kafka.KafkaAdminClient[IO],
      plan: Vector[KafkaTopicSpec]
  ): IO[Unit] =
    def loop(attempt: Int): IO[Unit] =
      verifyOnce(admin, plan).handleErrorWith { error =>
        val metadataNotReady = error.isInstanceOf[TopicMetadataNotReady] ||
          error.isInstanceOf[UnknownTopicOrPartitionException]
        if metadataNotReady && attempt < 6 then
          IO.sleep(200.millis * (attempt + 1)) *> loop(attempt + 1)
        else if error.isInstanceOf[KafkaTopicLifecycleFailure] then
          IO.raiseError(error)
        else
          IO.raiseError(
            new KafkaTopicLifecycleFailure(
              "Kafka topic metadata/configuration verification failed",
              error
            )
          )
      }
    loop(0)

  private def verifyOnce(
      admin: fs2.kafka.KafkaAdminClient[IO],
      plan: Vector[KafkaTopicSpec],
      allowReconciliation: Boolean = true
  ): IO[Unit] =
    val resources =
      plan.map(spec => new ConfigResource(ConfigResource.Type.TOPIC, spec.name))
    for
      descriptions <- admin.describeTopics(plan.map(_.name))
      configs <- admin.describeConfigs(resources)
      _ <-
        if plan.exists(spec =>
            !descriptions.contains(spec.name) ||
              !configs.contains(
                new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
              )
          )
        then
          IO.raiseError(
            new TopicMetadataNotReady(
              "Kafka topic metadata is not visible yet"
            )
          )
        else IO.unit
      failures = plan.flatMap { spec =>
        val resource = new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
        val validationKeys =
          if allowReconciliation then
            spec.configs.keySet -- ReconciliableConfigKeys
          else spec.configs.keySet
        incompatibility(
          spec,
          descriptions.get(spec.name),
          configs.get(resource),
          validationKeys
        )
      }
      retentionShrink = plan.flatMap { spec =>
        val resource = new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
        val current = configs
          .get(resource)
          .toVector
          .flatten
          .map(entry => entry.name() -> entry.value())
          .toMap
        retentionShrinkFailure(spec, current)
      }
      _ <- failures.headOption.traverse_ { failure =>
        IO.raiseError(new KafkaTopicLifecycleFailure(failure))
      }
      _ <- retentionShrink.headOption.traverse_ { failure =>
        IO.raiseError(new KafkaTopicLifecycleFailure(failure))
      }
      updates = plan.flatMap { spec =>
        val resource = new ConfigResource(ConfigResource.Type.TOPIC, spec.name)
        val current = configs
          .get(resource)
          .toVector
          .flatten
          .map(entry => entry.name() -> entry.value())
          .toMap
        // Reconcile only mutable settings represented in the bounded plan.
        val operations = ReconciliableConfigKeys.toVector.sorted.flatMap {
          key =>
            spec.configs
              .get(key)
              .filter(value => current.get(key).forall(_ != value))
              .map(value =>
                new AlterConfigOp(
                  new ConfigEntry(key, value),
                  AlterConfigOp.OpType.SET
                )
              )
        }
        Option.when(operations.nonEmpty)(resource -> operations)
      }.toMap
      _ <-
        if updates.isEmpty then IO.unit
        else if allowReconciliation then
          admin.alterConfigs(updates) *>
            verifyOnce(admin, plan, allowReconciliation = false)
        else
          IO.raiseError(
            new KafkaTopicLifecycleFailure(
              "Kafka topic retention or segment configuration did not converge"
            )
          )
    yield ()

  private def incompatibility(
      spec: KafkaTopicSpec,
      description: Option[TopicDescription],
      config: Option[List[ConfigEntry]],
      validationKeys: Set[String]
  ): Option[String] =
    if description.isEmpty then
      Some(s"Kafka topic ${spec.name} is missing after initialization")
    else if description.exists(_.partitions().size() != spec.partitions) then
      Some(s"Kafka topic ${spec.name} has an incompatible partition count")
    else if description.exists(
        _.partitions().asScala.exists(partition =>
          partition.replicas().size() != spec.replicationFactor
        )
      )
    then
      Some(s"Kafka topic ${spec.name} has an incompatible replication factor")
    else
      val actual = config.toVector.flatten
        .map(entry => entry.name() -> entry.value())
        .toMap
      validationKeys.toVector.sorted
        .find(key => actual.get(key) != spec.configs.get(key))
        .map(key =>
          s"Kafka topic ${spec.name} has incompatible $key configuration"
        )
