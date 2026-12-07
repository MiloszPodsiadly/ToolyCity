package toolycity.provider

import java.time.Instant
import toolycity.domain.*

enum PayloadProblem:
  case Malformed
  case UnsupportedEncoding
  case InvalidReference

enum ProviderError:
  case UnsupportedCapability(
      providerId: ProviderId,
      capability: TransitCapability,
      feedId: Option[FeedId]
  )
  case CapabilityUnverified(
      providerId: ProviderId,
      capability: TransitCapability,
      feedId: Option[FeedId]
  )
  case InvalidPayload(
      providerId: ProviderId,
      feedId: FeedId,
      problem: PayloadProblem
  )
  case Unavailable(providerId: ProviderId, feedId: FeedId)
  case RateLimited(
      providerId: ProviderId,
      feedId: FeedId,
      retryAfter: Option[Instant]
  )
  case Timeout(providerId: ProviderId, feedId: FeedId)
  case Unauthorized(providerId: ProviderId, feedId: FeedId)
  case Forbidden(providerId: ProviderId, feedId: FeedId)
  case UnsupportedFeedSemantics(providerId: ProviderId, feedId: FeedId)
