package toolycity.gtfs

private[toolycity] final case class GtfsReplayStats(
    passes: Int,
    replayBytes: Long,
    logicalRows: Long
)

/** Shared accounting for every bounded pass over one immutable ZIP snapshot. */
private[toolycity] final class GtfsReplayBudget private[toolycity] (
    limits: GtfsLimits
):
  private var passCount = 0
  private var replayByteCount = 0L
  private var logicalRowCount = 0L

  private[gtfs] def beginPass(compressedBytes: Long): Boolean = synchronized {
    if compressedBytes < 0L || passCount >= limits.maxReplayPasses then false
    else
      try
        val nextBytes = Math.addExact(replayByteCount, compressedBytes)
        if nextBytes > limits.maxTotalReplayBytes then false
        else
          replayByteCount = nextBytes
          passCount += 1
          true
      catch case _: ArithmeticException => false
  }

  private[gtfs] def addInflatedBytes(bytes: Long): Boolean = synchronized {
    if bytes < 0L then false
    else
      try
        val nextBytes = Math.addExact(replayByteCount, bytes)
        if nextBytes > limits.maxTotalReplayBytes then false
        else
          replayByteCount = nextBytes
          true
      catch case _: ArithmeticException => false
  }

  private[gtfs] def addLogicalRow(): Boolean = synchronized {
    if logicalRowCount >= limits.maxTotalReplayRows then false
    else
      logicalRowCount += 1L
      true
  }

  private[toolycity] def stats: GtfsReplayStats = synchronized {
    GtfsReplayStats(passCount, replayByteCount, logicalRowCount)
  }
