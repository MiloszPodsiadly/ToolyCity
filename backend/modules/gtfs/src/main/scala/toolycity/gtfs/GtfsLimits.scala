package toolycity.gtfs

import scala.concurrent.duration.*

final case class GtfsLimitValues(
    maxCompressedZipBytes: Long,
    maxZipEntries: Int,
    maxZipEntryInflatedBytes: Long,
    maxTotalInflatedBytes: Long,
    maxCsvBytes: Long,
    maxCsvFieldBytes: Int,
    maxCsvRecordBytes: Long,
    maxCsvColumns: Int,
    maxLogicalRows: Long,
    maxChildrenPerAggregate: Int,
    maxGroupingBytes: Long,
    maxIdentityStateBytes: Long,
    maxReplayPasses: Int,
    maxTotalReplayBytes: Long,
    maxTotalReplayRows: Long,
    maxElapsed: FiniteDuration,
    maxConcurrentAcquisitions: Int,
    maxRealtimeBytes: Long,
    maxRealtimeWireItems: Int,
    maxRealtimeEntities: Int,
    maxRealtimeNestingDepth: Int,
    maxRepeatedValues: Int,
    maxStringBytes: Int,
    maxScheduleEvidenceReads: Int
)

enum GtfsLimitError:
  case InvalidConfiguration

final class GtfsLimits private (val values: GtfsLimitValues):
  def maxCompressedZipBytes: Long = values.maxCompressedZipBytes
  def maxZipEntries: Int = values.maxZipEntries
  def maxZipEntryInflatedBytes: Long = values.maxZipEntryInflatedBytes
  def maxTotalInflatedBytes: Long = values.maxTotalInflatedBytes
  def maxCsvBytes: Long = values.maxCsvBytes
  def maxCsvFieldBytes: Int = values.maxCsvFieldBytes
  def maxCsvRecordBytes: Long = values.maxCsvRecordBytes
  def maxCsvColumns: Int = values.maxCsvColumns
  def maxLogicalRows: Long = values.maxLogicalRows
  def maxChildrenPerAggregate: Int = values.maxChildrenPerAggregate
  def maxGroupingBytes: Long = values.maxGroupingBytes
  def maxIdentityStateBytes: Long = values.maxIdentityStateBytes
  def maxReplayPasses: Int = values.maxReplayPasses
  def maxTotalReplayBytes: Long = values.maxTotalReplayBytes
  def maxTotalReplayRows: Long = values.maxTotalReplayRows
  def maxElapsed: FiniteDuration = values.maxElapsed
  def maxConcurrentAcquisitions: Int = values.maxConcurrentAcquisitions
  def maxRealtimeBytes: Long = values.maxRealtimeBytes
  def maxRealtimeWireItems: Int = values.maxRealtimeWireItems
  def maxRealtimeEntities: Int = values.maxRealtimeEntities
  def maxRealtimeNestingDepth: Int = values.maxRealtimeNestingDepth
  def maxRepeatedValues: Int = values.maxRepeatedValues
  def maxStringBytes: Int = values.maxStringBytes
  def maxScheduleEvidenceReads: Int = values.maxScheduleEvidenceReads

object GtfsLimits:
  private val GiB = 1024L * 1024L * 1024L
  private val MiB = 1024L * 1024L

  val DefaultValues: GtfsLimitValues = GtfsLimitValues(
    maxCompressedZipBytes = 64L * MiB,
    maxZipEntries = 128,
    maxZipEntryInflatedBytes = 32L * MiB,
    maxTotalInflatedBytes = 256L * MiB,
    maxCsvBytes = 32L * MiB,
    maxCsvFieldBytes = 64 * 1024,
    maxCsvRecordBytes = 1024L * 1024L,
    maxCsvColumns = 256,
    maxLogicalRows = 500_000L,
    maxChildrenPerAggregate = 10_000,
    maxGroupingBytes = 64L * MiB,
    maxIdentityStateBytes = 64L * MiB,
    maxReplayPasses = 16,
    maxTotalReplayBytes = 4L * GiB,
    maxTotalReplayRows = 6_000_000L,
    maxElapsed = 20.minutes,
    maxConcurrentAcquisitions = 2,
    maxRealtimeBytes = 16L * MiB,
    maxRealtimeWireItems = 1_000_000,
    maxRealtimeEntities = 50_000,
    maxRealtimeNestingDepth = 32,
    maxRepeatedValues = 10_000,
    maxStringBytes = 16 * 1024,
    maxScheduleEvidenceReads = 2048
  )

  val defaults: GtfsLimits = create(DefaultValues).toOption.get

  def create(values: GtfsLimitValues): Either[GtfsLimitError, GtfsLimits] =
    if values == null || !isValid(values) then
      Left(GtfsLimitError.InvalidConfiguration)
    else Right(new GtfsLimits(values))

  private def isValid(values: GtfsLimitValues): Boolean =
    values.maxCompressedZipBytes > 0 && values.maxCompressedZipBytes <= 128L * MiB &&
      values.maxZipEntries > 0 && values.maxZipEntries <= 1000 &&
      values.maxZipEntryInflatedBytes > 0 &&
      values.maxZipEntryInflatedBytes <= 128L * MiB &&
      values.maxTotalInflatedBytes > 0 &&
      values.maxTotalInflatedBytes <= 512L * MiB &&
      values.maxZipEntryInflatedBytes <= values.maxTotalInflatedBytes &&
      values.maxCsvBytes > 0 && values.maxCsvBytes <= values.maxZipEntryInflatedBytes &&
      values.maxCsvBytes <= 128L * MiB &&
      values.maxCsvFieldBytes > 0 && values.maxCsvFieldBytes <= 1024 * 1024 &&
      values.maxCsvRecordBytes > 0 &&
      values.maxCsvRecordBytes <= values.maxCsvBytes &&
      values.maxCsvFieldBytes.toLong <= values.maxCsvRecordBytes &&
      values.maxCsvColumns > 0 && values.maxCsvColumns <= 1024 &&
      values.maxLogicalRows > 0 && values.maxLogicalRows <= 10_000_000L &&
      values.maxChildrenPerAggregate > 0 &&
      values.maxChildrenPerAggregate <= 10_000 &&
      values.maxGroupingBytes > 0 && values.maxGroupingBytes <= 128L * MiB &&
      values.maxIdentityStateBytes > 0 && values.maxIdentityStateBytes <= 128L * MiB &&
      values.maxReplayPasses > 0 && values.maxReplayPasses <= 64 &&
      values.maxTotalReplayBytes > 0 && values.maxTotalReplayBytes <= 4L * GiB &&
      values.maxTotalReplayRows > 0 && values.maxTotalReplayRows <= 60_000_000L &&
      values.maxElapsed > Duration.Zero && values.maxElapsed <= 30.minutes &&
      values.maxConcurrentAcquisitions > 0 &&
      values.maxConcurrentAcquisitions <= 2 &&
      values.maxRealtimeBytes > 0 && values.maxRealtimeBytes <= 64L * MiB &&
      values.maxRealtimeWireItems > 0 &&
      values.maxRealtimeWireItems <= 4_000_000 &&
      values.maxRealtimeEntities > 0 && values.maxRealtimeEntities <= 100_000 &&
      values.maxRealtimeNestingDepth > 0 && values.maxRealtimeNestingDepth <= 64 &&
      values.maxRepeatedValues > 0 && values.maxRepeatedValues <= 100_000 &&
      values.maxStringBytes > 0 && values.maxStringBytes <= 1024 * 1024 &&
      values.maxScheduleEvidenceReads > 0 &&
      values.maxScheduleEvidenceReads <= 20_000 &&
      BigInt(values.maxCompressedZipBytes) + BigInt(values.maxCsvBytes) * 2 +
      BigInt(values.maxGroupingBytes) + BigInt(values.maxIdentityStateBytes) <=
      BigInt(512L * MiB)
