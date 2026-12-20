package toolycity.provider.krakow

import java.time.Instant
import java.time.LocalDate
import scala.concurrent.duration.FiniteDuration
import toolycity.domain.{FeedId, SnapshotCompleteness}

enum KrakowFeedFreshness:
  case Fresh
  case Stale
  case Unavailable
  case Unknown
  case ValidEmpty
  case Partial

enum KrakowTimestampQuality:
  case Valid
  case Missing
  case Future
  case OutOfOrder

enum KrakowStaticDateCoverage:
  case NotApplicable
  case Unknown
  case WithinServiceDateRange
  case OutsideServiceDateRange

/** Bounded in-memory evidence for one of the catalog's twelve feeds. Entity
  * timestamps are aggregated; this type never retains vehicle or trip history.
  */
final case class KrakowFeedOperationalState(
    feedId: FeedId,
    dataset: String,
    feedKind: String,
    lastAttemptAt: Option[Instant],
    lastSuccessfulTransportAt: Option[Instant],
    lastTransportSucceeded: Boolean,
    lastHttpStatus: Option[Int],
    lastAcceptedParseAt: Option[Instant],
    lastNewAcceptedSnapshotAt: Option[Instant],
    sourceFeedTimestamp: Option[Instant],
    sourceTimestampAge: Option[FiniteDuration],
    staticServiceStart: Option[LocalDate],
    staticServiceEnd: Option[LocalDate],
    staticTimeZone: Option[String],
    staticDateCoverage: KrakowStaticDateCoverage,
    oldestEntityObservedAt: Option[Instant],
    newestEntityObservedAt: Option[Instant],
    entityCount: Long,
    freshnessAge: Option[FiniteDuration],
    freshnessPolicy: Option[FiniteDuration],
    freshness: KrakowFeedFreshness,
    lastGoodFreshness: Option[KrakowFeedFreshness],
    timestampQuality: KrakowTimestampQuality,
    completeness: Option[SnapshotCompleteness],
    resolvedReferenceCount: Long,
    unresolvedReferenceCount: Long,
    knownOptionalFieldCount: Long,
    unknownOptionalFieldCount: Long,
    rejectedEntityCount: Option[Long],
    omittedEntityCount: Option[Long],
    bytes: Long,
    fetchDuration: FiniteDuration,
    parseDuration: FiniteDuration,
    resolutionDuration: Option[FiniteDuration],
    lastOutcome: String,
    possibleDuplicateScopeEvidence: Boolean
)
