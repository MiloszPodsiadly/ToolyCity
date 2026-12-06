package toolycity

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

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
      Map.empty
    )

  private def completeMeasurement(
      bytes: Long,
      unavailable: String = "{}"
  ): String =
    val values =
      sourceNames.map(_ -> 0L).toMap.updated("postgres_volume", bytes)
    val sources = sourceJson(values)
    s"""{"schema":"toolycity.storage-usage.v1","completeness":"complete","observed_allocated_bytes":$bytes,"allocated_bytes":$sources,"unavailable_sources":$unavailable,"invalid_sources":{}}"""

  private def partialMeasurementJson(bytes: Long): String =
    val measured = sourceJson(Map("postgres_volume" -> bytes))
    val unavailable =
      sourceNames
        .filterNot(_ == "postgres_volume")
        .map(name => s"\"$name\":\"not accessible\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v1","completeness":"partial","observed_allocated_bytes":$bytes,"allocated_bytes":$measured,"unavailable_sources":$unavailable,"invalid_sources":{}}"""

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

  private def unavailableMeasurementJson: String =
    val unavailable =
      sourceNames
        .map(name => s"\"$name\":\"not accessible\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v1","completeness":"unavailable","observed_allocated_bytes":null,"allocated_bytes":{},"unavailable_sources":$unavailable,"invalid_sources":{}}"""

  private def invalidMeasurementJson: String =
    val invalid =
      sourceNames
        .map(name => s"\"$name\":\"invalid size\"")
        .mkString("{", ",", "}")
    s"""{"schema":"toolycity.storage-usage.v1","completeness":"invalid","observed_allocated_bytes":null,"allocated_bytes":{},"unavailable_sources":{},"invalid_sources":$invalid}"""
