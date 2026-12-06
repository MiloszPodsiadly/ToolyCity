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
