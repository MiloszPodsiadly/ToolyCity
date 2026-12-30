package toolycity.api

import cats.effect.{IO, Resource, Ref}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import scala.concurrent.duration.*
import toolycity.ApiGatewayConfig

private[api] final class ApiRequestAdmission private (
    slots: Semaphore[IO],
    rate: Ref[IO, ApiRequestAdmission.RateState],
    config: ApiGatewayConfig
):
  import ApiRequestAdmission.*

  def acquire(remoteAddress: Option[String]): IO[Boolean] =
    slots.tryAcquire.flatMap {
      case false => IO.pure(false)
      case true  =>
        IO.monotonic.flatMap { now =>
          rate
            .modify { previous =>
              val nowNanos = now.toNanos
              val global = nextBucket(
                previous.global,
                nowNanos,
                config.maxRequestsPerSecond
              )
              val cleanedPeers = previous.peers.filter { case (_, bucket) =>
                nowNanos - bucket.windowStartNanos < PeerBucketLifetime.toNanos
              }
              val peerKey = remoteAddress
                .filter(address => address.nonEmpty && address.length <= 64)
                .getOrElse("unknown")
              val trackedPeer =
                if cleanedPeers.contains(peerKey) then peerKey
                else if cleanedPeers.size < config.maxRateLimitPeers - 1 then
                  peerKey
                else OverflowPeerKey
              val peerPrevious = cleanedPeers.getOrElse(
                trackedPeer,
                RateBucket(nowNanos, 0)
              )
              val peer = nextBucket(
                peerPrevious,
                nowNanos,
                config.maxRequestsPerPeerPerSecond
              )
              val allowed = global._2 && peer._2
              if allowed then
                previous.copy(
                  global = global._1,
                  peers = cleanedPeers.updated(trackedPeer, peer._1)
                ) -> true
              else previous.copy(peers = cleanedPeers) -> false
            }
            .flatMap {
              case true  => IO.pure(true)
              case false => slots.release.as(false)
            }
        }
    }

  def release: IO[Unit] = slots.release

private[api] object ApiRequestAdmission:
  private val PeerBucketLifetime = 60.seconds
  private val OverflowPeerKey = "__bounded_overflow_peer_bucket__"

  private final case class RateBucket(windowStartNanos: Long, requests: Int)
  private final case class RateState(
      global: RateBucket,
      peers: Map[String, RateBucket]
  )

  private def nextBucket(
      bucket: RateBucket,
      nowNanos: Long,
      maximumRequests: Int
  ): (RateBucket, Boolean) =
    if nowNanos - bucket.windowStartNanos >= 1.second.toNanos then
      RateBucket(nowNanos, 1) -> true
    else if bucket.requests < maximumRequests then
      bucket.copy(requests = bucket.requests + 1) -> true
    else bucket -> false

  def resource(config: ApiGatewayConfig): Resource[IO, ApiRequestAdmission] =
    for
      slots <- Resource.eval(Semaphore[IO](config.maxConcurrentRequests.toLong))
      rate <- Resource.eval(
        Ref.of[IO, RateState](RateState(RateBucket(0L, 0), Map.empty))
      )
    yield new ApiRequestAdmission(slots, rate, config)
