package toolycity

import munit.FunSuite

final class KafkaTopicLifecycleSuite extends FunSuite:
  test("topic retention plus one active segment fits the Kafka allocation") {
    val specs = KafkaTopicLifecycle.specs
    val estimate = KafkaTopicLifecycle
      .validateBudget(specs, StorageBudget.initial.allocation.kafka)
      .toOption
      .get

    assertEquals(specs.map(_.partitions).sum, 16)
    assertEquals(estimate, 1152L * 1024L * 1024L)
    assert(estimate < StorageBudget.initial.allocation.kafka)
    assertEquals(
      specs.map(_.retentionMs),
      Vector(3_600_000L, 86_400_000L, 86_400_000L, 86_400_000L)
    )
    assert(
      specs.forall(spec =>
        spec.retentionBytes == 64L * 1024L * 1024L &&
          spec.segmentBytes == 8L * 1024L * 1024L &&
          spec.segmentMs == 300_000L &&
          spec.maxMessageBytes == 1_048_576 &&
          spec.configs.get("cleanup.policy").contains("delete")
      )
    )
    assertEquals(
      specs.map(_.name).toSet,
      Set(
        "toolycity.vehicle.observed.v1",
        "toolycity.trip.updated.v1",
        "toolycity.service.alerts.v1",
        "toolycity.processing.dlq.v1"
      )
    )
  }

  test("topic plan rejects duplicate names and allocation overflow") {
    val duplicate = KafkaTopicLifecycle.specs.updated(
      1,
      KafkaTopicLifecycle.specs.head
    )
    assert(
      KafkaTopicLifecycle
        .validateBudget(duplicate, StorageBudget.initial.allocation.kafka)
        .isLeft
    )

    val unbounded = KafkaTopicLifecycle.specs.updated(
      0,
      KafkaTopicLifecycle.specs.head.copy(retentionBytes = Long.MaxValue)
    )
    assert(
      KafkaTopicLifecycle
        .validateBudget(unbounded, StorageBudget.initial.allocation.kafka)
        .isLeft
    )
  }

  test("topic startup allows retention increases but refuses decreases") {
    val vehicle = KafkaTopicLifecycle.specs.head
    val lowerExisting = Map(
      "retention.ms" -> "1800000",
      "retention.bytes" -> (32L * 1024L * 1024L).toString
    )
    val longerExisting = lowerExisting.updated("retention.ms", "86400000")
    val unlimitedExisting = lowerExisting.updated("retention.bytes", "-1")

    assertEquals(
      KafkaTopicLifecycle.retentionShrinkFailure(vehicle, lowerExisting),
      None
    )
    assert(
      KafkaTopicLifecycle
        .retentionShrinkFailure(vehicle, longerExisting)
        .exists(_.contains("retention.ms"))
    )
    assert(
      KafkaTopicLifecycle
        .retentionShrinkFailure(vehicle, unlimitedExisting)
        .exists(_.contains("retention.bytes"))
    )
    assert(
      KafkaTopicLifecycle
        .retentionShrinkFailure(vehicle, Map.empty)
        .exists(_.contains("unverifiable"))
    )
  }

  test("topic replication factor is an explicit bounded deployment choice") {
    val tripled = KafkaTopicLifecycle.specsFor(3.toShort)
    assert(tripled.forall(_.replicationFactor == 3.toShort))
    assertEquals(
      KafkaTopicLifecycle
        .validateBudget(tripled, StorageBudget.initial.allocation.kafka)
        .toOption,
      Some(3456L * 1024L * 1024L)
    )
    assert(
      KafkaTopicLifecycle
        .validateBudget(
          KafkaTopicLifecycle.specsFor(4.toShort),
          StorageBudget.initial.allocation.kafka
        )
        .isLeft
    )
  }
