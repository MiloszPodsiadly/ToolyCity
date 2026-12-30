package toolycity

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import java.time.Instant

class StorageBudgetSuite extends ScalaCheckSuite:
  test("thresholds use exact decimal-byte boundaries") {
    val statuses = Map(
      None -> StorageStatus.Unknown,
      Some(-1L) -> StorageStatus.Invalid,
      Some(0L) -> StorageStatus.Normal,
      Some(30_000_000_000L) -> StorageStatus.Normal,
      Some(30_000_000_001L) -> StorageStatus.Warning,
      Some(35_000_000_000L) -> StorageStatus.Warning,
      Some(35_000_000_001L) -> StorageStatus.Elevated,
      Some(40_000_000_000L) -> StorageStatus.Elevated,
      Some(40_000_000_001L) -> StorageStatus.Critical,
      Some(45_000_000_000L) -> StorageStatus.Critical,
      Some(45_000_000_001L) -> StorageStatus.Emergency,
      Some(49_999_999_999L) -> StorageStatus.Emergency,
      Some(50_000_000_000L) -> StorageStatus.Ceiling,
      Some(Long.MaxValue) -> StorageStatus.Ceiling
    )
    statuses.foreach { (measurement, expected) =>
      assertEquals(StorageBudget.initial.status(measurement), expected)
    }
  }

  test("complete, partial and unavailable measurements keep their meaning") {
    val complete = StorageMeasurement
      .parse(
        completeMeasurement(30_000_000_001L)
      )
      .toOption
      .get
    val partial = StorageMeasurement
      .parse(
        partialMeasurementJson(30_000_000_001L)
      )
      .toOption
      .get
    val unavailable = StorageMeasurement
      .parse(
        unavailableMeasurementJson
      )
      .toOption
      .get
    val invalid = StorageMeasurement
      .parse(invalidMeasurementJson)
      .toOption
      .get

    assertEquals(
      StorageBudget.initial.assess(complete),
      StorageAssessment.Complete(StorageStatus.Warning, 30_000_000_001L)
    )
    assertEquals(
      StorageBudget.initial.assess(partial),
      StorageAssessment.LowerBound(
        Some(StorageStatus.Warning),
        30_000_000_001L
      )
    )
    assertEquals(
      StorageBudget.initial.assess(unavailable),
      StorageAssessment.Unavailable
    )
    assertEquals(
      StorageBudget.initial.assess(invalid),
      StorageAssessment.Invalid
    )
  }

  test(
    "partial measurements report only thresholds reached by the lower bound"
  ) {
    val below = partialMeasurement(30_000_000_000L)
    val ceiling = partialMeasurement(50_000_000_000L)

    assertEquals(
      StorageBudget.initial.assess(below),
      StorageAssessment.LowerBound(None, 30_000_000_000L)
    )
    assertEquals(
      StorageBudget.initial.assess(ceiling),
      StorageAssessment.LowerBound(
        Some(StorageStatus.Ceiling),
        50_000_000_000L
      )
    )
  }

  test(
    "measurement input rejects malformed, contradictory and out-of-range data"
  ) {
    val malformed = "not-json"
    val negative = completeMeasurement(-1L)
    val contradictory = completeMeasurement(
      1L,
      unavailable = "{\"kafka_logs\":\"inaccessible\"}"
    )
    val overflow = completeMeasurement(Long.MaxValue).replace(
      s"${Long.MaxValue}",
      "9223372036854775808"
    )

    assert(StorageMeasurement.parse(malformed).isLeft)
    assert(StorageMeasurement.parse(negative).isLeft)
    assert(StorageMeasurement.parse(contradictory).isLeft)
    assert(StorageMeasurement.parse(overflow).isLeft)
  }

  test("measurement freshness and storage identity are validated") {
    val now = Instant.parse("2026-12-10T12:00:00Z")
    val fresh = completeMeasurement(10L)
    val stale = withTimestamp(
      fresh,
      now.minusSeconds(5 * 60L + 1L)
    )
    val future = withTimestamp(fresh, now.plusSeconds(1L))
    val malformed = withTimestamp(fresh, "not-a-timestamp")
    val wrongIdentity = fresh.replace("0" * 64, "not-a-storage-identity")
    val oldSchema = fresh.replace("storage-usage.v2", "storage-usage.v1")

    assert(StorageMeasurement.parse(withTimestamp(fresh, now), now).isRight)
    assert(StorageMeasurement.parse(stale, now).isLeft)
    assert(StorageMeasurement.parse(future, now).isLeft)
    assert(StorageMeasurement.parse(malformed, now).isLeft)
    assert(StorageMeasurement.parse(wrongIdentity, now).isLeft)
    assert(StorageMeasurement.parse(oldSchema, now).isLeft)
    assertEquals(
      StorageMeasurement.parseDetailed(stale, now).left.toOption.map(_.kind),
      Some(StorageMeasurementParseKind.Stale)
    )
    assertEquals(
      StorageMeasurement.parseDetailed(future, now).left.toOption.map(_.kind),
      Some(StorageMeasurementParseKind.Future)
    )
    assertEquals(
      StorageMeasurement
        .parseDetailed(malformed, now)
        .left
        .toOption
        .map(_.kind),
      Some(StorageMeasurementParseKind.Invalid)
    )
  }

  test("measurement timestamps match PostgreSQL microsecond precision") {
    val timestamp = Instant.parse("2026-12-10T12:00:00.123456789Z")
    val parsed = StorageMeasurement
      .parse(withTimestamp(completeMeasurement(10L), timestamp), timestamp)
      .toOption
      .get

    assertEquals(
      parsed.sampledAt,
      Instant.parse("2026-12-10T12:00:00.123456Z")
    )
  }

  test(
    "source coverage and available-space counts must match their inventory"
  ) {
    val measurement = completeMeasurement(10L)
    val wrongCoverage =
      measurement.replace("\"measured_sources\":7", "\"measured_sources\":6")
    val wrongAvailability = measurement.replace(
      "\"covered_volumes\":2",
      "\"covered_volumes\":1"
    )

    assert(StorageMeasurement.parse(wrongCoverage).isLeft)
    assert(StorageMeasurement.parse(wrongAvailability).isLeft)
  }

  test("host-wide Docker storage remains separate from project allocation") {
    val projectMeasurement = completeMeasurement(10L).replace(
      "\"host_wide_vhdx\":{\"status\":\"unavailable\",\"bytes\":null,\"reason\":\"outside test scope\"}",
      "\"host_wide_vhdx\":{\"status\":\"available\",\"bytes\":90000000000,\"reason\":\"separate host diagnostic\"}"
    )

    assertEquals(
      StorageMeasurement
        .parse(projectMeasurement)
        .toOption
        .flatMap(_.observedAllocatedBytes),
      Some(10L)
    )
  }

  test("version 2 accepts bounded per-project source identifiers") {
    val now = Instant.now()
    val measurement =
      s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,"sampled_at_utc":"$now","project_name":"custom-project","storage_identity":"${"a" * 64}","database_incarnation_id":"00000000-0000-4000-8000-000000000001","persistent_inventory_identity":"${"b" * 64}","covered_growth_watermark":0,"host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"outside project scope"},"completeness":"complete","expected_sources":["volume_0123456789abcdef","writable_backend"],"coverage":{"status":"complete","measured_sources":2,"expected_sources":2,"inventory_status":"complete"},"observed_allocated_bytes":13,"allocated_bytes":{"volume_0123456789abcdef":6,"writable_backend":7},"unavailable_sources":{},"invalid_sources":{},"available_space":{"status":"available","bytes":100000,"covered_volumes":1,"expected_volumes":1,"unavailable_sources":{}}}"""

    assert(StorageMeasurement.parse(measurement, now).isRight)
  }

  test("explicit storage identity reconciliation is opt-in evidence") {
    val now = Instant.now()
    val ordinary = StorageMeasurement
      .parse(withTimestamp(completeMeasurement(10L), now), now)
      .toOption
      .get
    val explicit = completeMeasurement(10L).replace(
      "\"covered_growth_watermark\":0,",
      "\"covered_growth_watermark\":0,\"legacy_identity_reconciliation\":true,"
    )
    val reconciled = StorageMeasurement
      .parse(withTimestamp(explicit, now), now)
      .toOption
      .get

    assert(!ordinary.legacyIdentityReconciliation)
    assert(reconciled.legacyIdentityReconciliation)
    val withoutDatabaseIdentity = explicit.replace(
      "\"database_incarnation_id\":",
      "\"unknown_database_incarnation_id\":"
    )
    assert(
      StorageMeasurement
        .parse(withTimestamp(withoutDatabaseIdentity, now), now)
        .isLeft
    )
  }

  property("partial classifications never claim a complete severity") {
    forAll(Gen.chooseNum(0L, Long.MaxValue)) { bytes =>
      val assessment = StorageBudget.initial.assess(partialMeasurement(bytes))
      assert(assessment match
        case StorageAssessment.LowerBound(_, observed) => observed == bytes
        case _                                         => false)
    }
  }

  test(
    "allocation validation rejects negative, missing and overflowing bytes"
  ) {
    val original = StorageBudget.initial.allocation
    assert(StorageBudget.validate(original.copy(redis = -1)).isLeft)
    assert(StorageBudget.validate(original.copy(redis = 0)).isLeft)
    assert(StorageBudget.validate(original.copy(redis = Long.MaxValue)).isLeft)
  }

  test("growth admission uses projected severity at exact boundaries") {
    val schedule = StorageGrowthRequest(
      StorageGrowthKind.ScheduleImport,
      10L,
      1000L,
      100L,
      10000L
    )
    val realtime = schedule.copy(kind = StorageGrowthKind.RealtimeHistory)
    val retentionRecovery = schedule.copy(
      kind = StorageGrowthKind.RetentionRecovery
    )
    def admitted(total: Long, request: StorageGrowthRequest): Boolean =
      StorageBudget.initial
        .projectGrowth(
          admissionMeasurement(total),
          "toolycity",
          request,
          0L,
          0L
        )
        .isRight

    assert(admitted(34_999_999_000L, schedule))
    assert(!admitted(34_999_999_001L, schedule))
    assert(admitted(39_999_999_000L, realtime))
    assert(!admitted(39_999_999_001L, realtime))
    assert(admitted(40_000_000_000L, retentionRecovery))
    assert(admitted(49_999_998_000L, retentionRecovery))
    assert(!admitted(49_999_999_001L, retentionRecovery))
  }

  test("retention recovery uses protected PostgreSQL headroom only") {
    val budget = StorageBudget.initial
    val request = StorageGrowthRequest(
      StorageGrowthKind.RealtimeHistory,
      1L,
      5_000_000L,
      1000L,
      5_000_000L
    )
    val protectedLimit =
      budget.allocation.postgres - StorageBudget.RetentionRecoveryReserveMaximumBytes
    def at(postgresBytes: Long) =
      admissionMeasurement(postgresBytes).copy(
        allocatedBytesByService = Map("postgres" -> postgresBytes)
      )

    assert(
      budget
        .projectGrowth(
          at(protectedLimit - request.estimatedBytes),
          "toolycity",
          request,
          0L,
          0L
        )
        .isRight
    )
    assertEquals(
      budget
        .projectGrowth(
          at(protectedLimit - request.estimatedBytes + 1L),
          "toolycity",
          request,
          0L,
          0L
        )
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.CapacityLimited)
    )

    val recovery = request.copy(kind = StorageGrowthKind.RetentionRecovery)
    assert(
      budget
        .projectGrowth(
          at(budget.allocation.postgres - recovery.estimatedBytes),
          "toolycity",
          recovery,
          0L,
          0L
        )
        .isRight
    )
    assertEquals(
      budget
        .projectGrowth(
          at(budget.allocation.postgres - recovery.estimatedBytes + 1L),
          "toolycity",
          recovery,
          0L,
          0L
        )
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.CapacityLimited)
    )
    assertEquals(
      budget
        .projectGrowth(
          at(budget.allocation.postgres - recovery.estimatedBytes),
          "toolycity",
          recovery,
          0L,
          1L
        )
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.CapacityLimited)
    )
  }

  test("growth admission rejects weak evidence, low free space and overflow") {
    val request = StorageGrowthRequest(
      StorageGrowthKind.RealtimeHistory,
      1L,
      1024L,
      1000L,
      5_000_000L
    )
    val good = admissionMeasurement(1_000_000L)
    val partial = good.copy(completeness = MeasurementCompleteness.Partial)
    val invalid = good.copy(completeness = MeasurementCompleteness.Invalid)
    val recovery = request.copy(kind = StorageGrowthKind.RetentionRecovery)
    val noSpace = good.copy(
      spaceAvailability = good.spaceAvailability.copy(
        availableBytes = Some(20_000_001_023L)
      )
    )

    assert(
      StorageBudget.initial
        .projectGrowth(partial, "toolycity", request, 0L, 0L)
        .isLeft
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(partial, "toolycity", request, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.EvidenceIncomplete)
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(invalid, "toolycity", request, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.EvidenceInvalid)
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(partial, "toolycity", recovery, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.EvidenceIncomplete)
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(invalid, "toolycity", recovery, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.EvidenceInvalid)
    )
    assert(
      StorageBudget.initial
        .projectGrowth(good, "wrong-project", request, 0L, 0L)
        .isLeft
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(good, "wrong-project", request, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.IdentityMismatch)
    )
    assert(
      StorageBudget.initial
        .projectGrowth(noSpace, "toolycity", request, 0L, 0L)
        .isLeft
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(noSpace, "toolycity", request, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.CapacityLimited)
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(noSpace, "toolycity", recovery, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.CapacityLimited)
    )
    assert(
      StorageBudget.initial
        .projectGrowth(good, "toolycity", request, Long.MaxValue, 1L)
        .isLeft
    )
    assertEquals(
      StorageBudget.initial
        .projectGrowth(
          good,
          "toolycity",
          request.copy(estimatedBytes = -1L),
          0L,
          0L
        )
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.InvalidRequest)
    )
    assert(
      StorageBudget.initial
        .projectGrowth(
          good,
          "toolycity",
          request.copy(estimatedBytes = -1L),
          0L,
          0L
        )
        .isLeft
    )
  }

  test("Kafka retention admission checks measured Kafka and shared headroom") {
    val footprint = 432L * 1024L * 1024L
    val good = admissionMeasurement(1_000_000L).copy(
      allocatedBytesByService = Map(
        "postgres" -> 1_000_000L,
        "kafka" -> 1_000_000L
      )
    )
    val admitted = StorageBudget.initial
      .projectKafkaRetention(good, "toolycity", footprint, 0L, 0L)
      .toOption
      .get
    val exhaustedKafka = good.copy(
      allocatedBytesByService = Map("kafka" -> 8_000_000_000L)
    )
    val insufficientFreeSpace = good.copy(
      spaceAvailability = good.spaceAvailability.copy(
        availableBytes = Some(20_000_000_000L + footprint - 1L)
      )
    )
    val invalid = good.copy(completeness = MeasurementCompleteness.Invalid)

    assertEquals(admitted.kafkaBytes, 1_000_000L + footprint)
    assertEquals(
      StorageBudget.initial
        .projectKafkaRetention(invalid, "toolycity", footprint, 0L, 0L)
        .left
        .toOption
        .map(_.kind),
      Some(StorageGrowthRejectionKind.EvidenceInvalid)
    )
    assert(
      StorageBudget.initial
        .projectKafkaRetention(
          exhaustedKafka,
          "toolycity",
          footprint,
          0L,
          0L
        )
        .isLeft
    )
    assert(
      StorageBudget.initial
        .projectKafkaRetention(
          insufficientFreeSpace,
          "toolycity",
          footprint,
          0L,
          0L
        )
        .isLeft
    )
    assert(
      StorageBudget.initial
        .projectKafkaRetention(
          good.copy(completeness = MeasurementCompleteness.Partial),
          "toolycity",
          footprint,
          0L,
          0L
        )
        .isLeft
    )
  }

  test("reduced budgets use proportional pressure boundaries") {
    val reduced = StorageBudget
      .configured(
        StorageAllocation(300L, 200L, 100L, 100L, 300L),
        1000L
      )
      .toOption
      .get
    assertEquals(reduced.status(Some(600L)), StorageStatus.Normal)
    assertEquals(reduced.status(Some(601L)), StorageStatus.Warning)
    assertEquals(reduced.status(Some(700L)), StorageStatus.Warning)
    assertEquals(reduced.status(Some(701L)), StorageStatus.Elevated)
    assertEquals(reduced.status(Some(800L)), StorageStatus.Elevated)
    assertEquals(reduced.status(Some(801L)), StorageStatus.Critical)
    assertEquals(reduced.status(Some(900L)), StorageStatus.Critical)
    assertEquals(reduced.status(Some(901L)), StorageStatus.Emergency)
    assertEquals(reduced.status(Some(1000L)), StorageStatus.Ceiling)
  }

  property("decimal GB conversion agrees with unbounded arithmetic") {
    forAll(
      Gen.chooseNum(
        Long.MinValue,
        Long.MaxValue,
        0L,
        1L,
        50L,
        Long.MaxValue / 1_000_000_000L
      )
    ) { units =>
      val exact = BigInt(units) * 1_000_000_000
      assertEquals(
        StorageBudget.decimalGb(units),
        Option.when(units >= 0 && exact.isValidLong)(exact.longValue)
      )
    }
  }

  private def partialMeasurement(bytes: Long): StorageMeasurement =
    StorageMeasurement(
      MeasurementCompleteness.Partial,
      Some(bytes),
      Map("postgres_volume" -> bytes),
      Map("backend_logs" -> "inaccessible"),
      Map.empty,
      Instant.now(),
      "toolycity",
      "0" * 64,
      sourceNames.toSet,
      Map.empty,
      "partial",
      "complete",
      StorageSpaceAvailability("available", Some(10_000L), 2, 2, Map.empty),
      HostStorageMeasurement("unavailable", None, "outside test scope")
    )

  private def completeMeasurement(
      bytes: Long,
      unavailable: String = "{}"
  ): String =
    val values =
      sourceNames.map(_ -> 0L).toMap.updated("postgres_volume", bytes)
    val sources = sourceJson(values)
    val measuredCount = sourceNames.size
    val completeness = "complete"
    val json = s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,"sampled_at_utc":"${Instant
        .now()}","project_name":"toolycity","storage_identity":"${"0" * 64}","host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"outside test scope"},"completeness":"$completeness","expected_sources":${sourceNames
        .map(name => s"\"$name\"")
        .mkString(
          "[",
          ",",
          "]"
        )},"coverage":{"status":"$completeness","measured_sources":$measuredCount,"expected_sources":${sourceNames.size},"inventory_status":"complete"},"observed_allocated_bytes":$bytes,"allocated_bytes":$sources,"allocated_bytes_by_service":{"postgres":$bytes,"kafka":0,"redis":0,"logs":0},"unavailable_sources":$unavailable,"invalid_sources":{},"available_space":{"status":"available","bytes":100000000000,"covered_volumes":2,"expected_volumes":2,"unavailable_sources":{}}}"""
    json.replace(
      "\"host_wide_vhdx\":",
      "\"database_incarnation_id\":\"00000000-0000-4000-8000-000000000001\",\"persistent_inventory_identity\":\"1111111111111111111111111111111111111111111111111111111111111111\",\"covered_growth_watermark\":0,\"host_wide_vhdx\":"
    )

  private def partialMeasurementJson(bytes: Long): String =
    val measured = sourceJson(Map("postgres_volume" -> bytes))
    val unavailable =
      sourceNames
        .filterNot(_ == "postgres_volume")
        .map(name => s"\"$name\":\"not accessible\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,"sampled_at_utc":"${Instant
        .now()}","project_name":"toolycity","storage_identity":"${"0" * 64}","host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"outside test scope"},"completeness":"partial","expected_sources":${sourceNames
        .map(name => s"\"$name\"")
        .mkString(
          "[",
          ",",
          "]"
        )},"coverage":{"status":"partial","measured_sources":1,"expected_sources":${sourceNames.size},"inventory_status":"complete"},"observed_allocated_bytes":$bytes,"allocated_bytes":$measured,"unavailable_sources":$unavailable,"invalid_sources":{},"available_space":{"status":"partial","bytes":1000,"covered_volumes":1,"expected_volumes":2,"unavailable_sources":{"volume_1":"not available"}}}"""

  private val sourceNames = List(
    "postgres_volume",
    "kafka_volume",
    "postgres_logs",
    "kafka_logs",
    "redis_logs",
    "backend_logs",
    "migrate_logs"
  )

  private def sourceJson(values: Map[String, Long]): String =
    sourceNames
      .filter(values.contains)
      .map(name => s"\"$name\":${values(name)}")
      .mkString("{", ",", "}")

  private def admissionMeasurement(total: Long): StorageMeasurement =
    StorageMeasurement
      .parse(completeMeasurement(total))
      .toOption
      .get
      .copy(
        coveredGrowthWatermark = Some(0L),
        allocatedBytesByService = Map(
          "postgres" -> math.min(total, 4_000_000_000L)
        ),
        spaceAvailability = StorageSpaceAvailability(
          "available",
          Some(100_000_000_000L),
          2,
          2,
          Map.empty
        )
      )

  private def withTimestamp(json: String, timestamp: Instant): String =
    withTimestamp(json, timestamp.toString)

  private def withTimestamp(json: String, timestamp: String): String =
    json.replaceAll(
      "\\\"sampled_at_utc\\\":\\\"[^\\\"]+\\\"",
      s"\\\"sampled_at_utc\\\":\\\"$timestamp\\\""
    )

  private def unavailableMeasurementJson: String =
    val unavailable =
      sourceNames
        .map(name => s"\"$name\":\"not accessible\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,"sampled_at_utc":"${Instant
        .now()}","project_name":"toolycity","storage_identity":"${"0" * 64}","host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"outside test scope"},"completeness":"unavailable","expected_sources":${sourceNames
        .map(name => s"\"$name\"")
        .mkString(
          "[",
          ",",
          "]"
        )},"coverage":{"status":"unavailable","measured_sources":0,"expected_sources":${sourceNames.size},"inventory_status":"complete"},"observed_allocated_bytes":null,"allocated_bytes":{},"unavailable_sources":$unavailable,"invalid_sources":{},"available_space":{"status":"unavailable","bytes":null,"covered_volumes":0,"expected_volumes":2,"unavailable_sources":{"volume_1":"not available","volume_2":"not available"}}}"""

  private def invalidMeasurementJson: String =
    val invalid =
      sourceNames
        .map(name => s"\"$name\":\"invalid size\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v2","schema_version":2,"sampled_at_utc":"${Instant
        .now()}","project_name":"toolycity","storage_identity":"${"0" * 64}","host_wide_vhdx":{"status":"unavailable","bytes":null,"reason":"outside test scope"},"completeness":"invalid","expected_sources":${sourceNames
        .map(name => s"\"$name\"")
        .mkString(
          "[",
          ",",
          "]"
        )},"coverage":{"status":"invalid","measured_sources":0,"expected_sources":${sourceNames.size},"inventory_status":"complete"},"observed_allocated_bytes":null,"allocated_bytes":{},"unavailable_sources":{},"invalid_sources":$invalid,"available_space":{"status":"unavailable","bytes":null,"covered_volumes":0,"expected_volumes":2,"unavailable_sources":{"volume_1":"not available","volume_2":"not available"}}}"""
