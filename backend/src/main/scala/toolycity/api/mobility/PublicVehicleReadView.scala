package toolycity.api.mobility

import cats.effect.{IO, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.Database
import toolycity.ApiGatewayConfig
import toolycity.RuntimeMetrics
import toolycity.api.ApiProblemKind
import toolycity.api.catalog.{
  ProductRegionCatalog,
  PublicCatalogService,
  PublicReadScopeEvidence
}
import toolycity.domain.*
import toolycity.persistence.LatestVehiclePosition

private[toolycity] enum PublicVehicleRegionStatus:
  case Starting, Available, Unsupported, Unavailable

private[toolycity] final case class PublicVehicleRegionGeneration(
    epoch: String,
    revision: Long,
    capturedAt: Instant,
    scopes: Vector[PublicReadScopeEvidence],
    positions: Vector[LatestVehiclePosition]
):
  def expiredAt(now: Instant): Boolean =
    positions.exists(position =>
      !now.isBefore(position.receivedAt.plusSeconds(300L))
    )

private[toolycity] final case class PublicVehicleRegionState(
    status: PublicVehicleRegionStatus,
    revision: Long,
    generation: Option[PublicVehicleRegionGeneration]
)

/** A single bounded PostgreSQL-backed current vehicle view shared by all public
  * readers. Redis remains a per-identity projection and is not used as proof of
  * complete region membership.
  */
private[toolycity] final class PublicVehicleReadView private (
    state: SignallingRef[IO, Map[String, PublicVehicleRegionState]],
    catalog: PublicCatalogService,
    streamSlots: Semaphore[IO],
    metrics: Option[RuntimeMetrics]
):
  def region(
      regionId: RegionId
  ): IO[Either[ApiProblemKind, PublicVehicleRegionGeneration]] =
    catalog
      .capabilityScopes(regionId, TransitCapability.VehiclePositions)
      .flatMap {
        case Left(_)     => IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
        case Right(None) => IO.pure(Left(ApiProblemKind.NotFound))
        case Right(Some(evidence))
            if evidence.status.availability == "unsupported" && evidence.scopes.isEmpty =>
          IO.pure(Left(ApiProblemKind.UnsupportedRequest))
        case Right(Some(evidence))
            if evidence.status.availability != "available" =>
          IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
        case Right(Some(evidence)) =>
          (state.get, IO.realTimeInstant).mapN { (regions, now) =>
            regions.get(regionId.value).flatMap(_.generation) match
              case Some(generation)
                  if generation.scopes
                    .map(PublicVehicleReadView.scopeKey)
                    .sorted ==
                    evidence.scopes
                      .map(PublicVehicleReadView.scopeKey)
                      .sorted &&
                    !generation.expiredAt(now) =>
                Right(generation)
              case _ => Left(ApiProblemKind.EvidenceUnavailable)
          }
      }

  def changes(
      regionId: RegionId
  ): Stream[IO, PublicVehicleRegionState] =
    state.discrete.map(
      _.getOrElse(
        regionId.value,
        PublicVehicleRegionState(PublicVehicleRegionStatus.Starting, 0L, None)
      )
    )

  def tryAcquireStream: IO[Boolean] =
    streamSlots.tryAcquire.flatTap { acquired =>
      IO(metrics.foreach { value =>
        if acquired then value.apiStreamAccepted()
        else value.apiStreamRejected()
      })
    }

  def releaseStream: IO[Unit] =
    streamSlots.release *> IO(metrics.foreach(_.apiStreamClosed()))

  def recordStreamEvent(event: String, bytes: Int): Unit =
    metrics.foreach(_.apiStreamEvent(event, bytes))

private[toolycity] object PublicVehicleReadView:
  private val MaximumRegions = 5
  private val EstimatedBytesPerPosition = 4096L
  private val MaximumGenerationBytes = 16L * 1024L * 1024L

  private[toolycity] def scopeKey(value: PublicReadScopeEvidence): String =
    s"${value.scope.key}|${value.attribution.getOrElse("")}"

  private final case class ReadResult(
      status: PublicVehicleRegionStatus,
      capturedAt: Option[Instant],
      scopes: Vector[PublicReadScopeEvidence],
      positions: Vector[LatestVehiclePosition]
  )

  def resource(
      database: Database,
      catalog: PublicCatalogService,
      config: ApiGatewayConfig,
      metrics: Option[RuntimeMetrics]
  ): Resource[IO, PublicVehicleReadView] =
    if database == null || catalog == null || config == null || metrics == null
    then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("public vehicle view inputs are missing")
        )
      )
    else if ProductRegionCatalog.all.size > MaximumRegions then
      Resource.eval(
        IO.raiseError(
          new IllegalStateException(
            "public vehicle region capacity is exceeded"
          )
        )
      )
    else
      for
        epoch <- Resource.eval(IO(UUID.randomUUID().toString))
        state <- Resource.eval(
          SignallingRef[IO, Map[String, PublicVehicleRegionState]](
            ProductRegionCatalog.all
              .map(region =>
                region.id.value -> PublicVehicleRegionState(
                  PublicVehicleRegionStatus.Starting,
                  0L,
                  None
                )
              )
              .toMap
          )
        )
        streamSlots <- Resource.eval(
          Semaphore[IO](config.maxActiveStreams.toLong)
        )
        concurrency <- Resource.eval(
          Semaphore[IO](config.maxConcurrentRegionReads.toLong)
        )
        service = new PublicVehicleReadView(
          state,
          catalog,
          streamSlots,
          metrics
        )
        refreshCycle =
          ProductRegionCatalog.all
            .parTraverse(region =>
              concurrency.permit
                .use(_ =>
                  readRegion(
                    database,
                    catalog,
                    region.id,
                    config.maxVehicleRowsPerRegion
                  )
                )
                .handleError(_ => unavailable)
            )
            .flatMap { results =>
              val bytesPerRegion = MaximumGenerationBytes / MaximumRegions
              val boundedResults = results.map(result =>
                if result.positions.size.toLong * EstimatedBytesPerPosition <= bytesPerRegion
                then result
                else unavailable
              )
              state.update { previous =>
                ProductRegionCatalog.all
                  .zip(boundedResults)
                  .foldLeft(previous) { case (current, (region, result)) =>
                    val prior = current.getOrElse(
                      region.id.value,
                      PublicVehicleRegionState(
                        PublicVehicleRegionStatus.Starting,
                        0L,
                        None
                      )
                    )
                    val next = result.status match
                      case PublicVehicleRegionStatus.Available =>
                        val samePopulation =
                          prior.generation.exists(generation =>
                            generation.scopes.map(scopeKey).sorted ==
                              result.scopes.map(scopeKey).sorted &&
                              generation.positions == result.positions
                          )
                        if samePopulation then prior
                        else if prior.revision == Long.MaxValue then
                          PublicVehicleRegionState(
                            PublicVehicleRegionStatus.Unavailable,
                            prior.revision,
                            None
                          )
                        else
                          val revision = prior.revision + 1L
                          PublicVehicleRegionState(
                            PublicVehicleRegionStatus.Available,
                            revision,
                            Some(
                              PublicVehicleRegionGeneration(
                                epoch,
                                revision,
                                result.capturedAt.get,
                                result.scopes,
                                result.positions
                              )
                            )
                          )
                      case status =>
                        PublicVehicleRegionState(status, prior.revision, None)
                    current.updated(region.id.value, next)
                  }
              }
            }
        refresh = IO.monotonic.flatMap { started =>
          refreshCycle *> IO.monotonic.flatMap { ended =>
            state.get.flatMap { current =>
              val availableRegions = current.values.count(
                _.status == PublicVehicleRegionStatus.Available
              )
              val rows = current.valuesIterator
                .flatMap(_.generation.iterator)
                .map(_.positions.size)
                .sum
              IO(
                metrics.foreach(
                  _.apiReadViewRefresh(
                    availableRegions,
                    MaximumRegions - availableRegions,
                    rows,
                    (ended - started).toNanos
                  )
                )
              )
            }
          }
        }
        _ <- (Stream.eval(refresh) ++ Stream
          .fixedDelay[IO](config.viewRefreshInterval)
          .evalMap(_ => refresh)).compile.drain.background
      yield service

  private def readRegion(
      database: Database,
      catalog: PublicCatalogService,
      regionId: RegionId,
      maximumRows: Int
  ): IO[ReadResult] =
    catalog
      .capabilityScopes(regionId, TransitCapability.VehiclePositions)
      .flatMap {
        case Left(_)     => IO.pure(unavailable)
        case Right(None) => IO.pure(unavailable)
        case Right(Some(value))
            if value.status.availability == "unsupported" && value.scopes.isEmpty =>
          IO.pure(unsupported)
        case Right(Some(value)) if value.status.availability != "available" =>
          IO.pure(unavailable)
        case Right(Some(value))
            if value.scopes.isEmpty ||
              value.scopes.size > 16 =>
          IO.pure(unavailable)
        case Right(Some(value)) =>
          toFeedScopes(value.scopes) match
            case Left(_)       => IO.pure(unavailable)
            case Right(scopes) =>
              database.realtime
                .latestPositionsForScopesSnapshot(scopes, maximumRows)
                .attempt
                .map {
                  case Right(snapshot) if !snapshot.hasMore =>
                    ReadResult(
                      PublicVehicleRegionStatus.Available,
                      Some(snapshot.capturedAt),
                      value.scopes,
                      snapshot.positions
                    )
                  case _ => unavailable
                }
      }

  private def toFeedScopes(
      evidence: Vector[PublicReadScopeEvidence]
  ): Either[String, Vector[FeedSnapshotScope]] =
    evidence.traverse { value =>
      value.metadata
        .admitSourceScope(
          value.scope.feedId,
          value.scope.datasetId,
          value.scope.namespace,
          value.scope.capability,
          Some(value.scope.regionId),
          Some(value.scope.networkId),
          value.scope.mode,
          AdmissionPurpose.Production
        )
        .left
        .map(_.message)
        .flatMap(FeedSnapshotScope.from(_).left.map(_.message))
    }

  private def unavailable: ReadResult =
    ReadResult(
      PublicVehicleRegionStatus.Unavailable,
      None,
      Vector.empty,
      Vector.empty
    )

  private def unsupported: ReadResult =
    ReadResult(
      PublicVehicleRegionStatus.Unsupported,
      None,
      Vector.empty,
      Vector.empty
    )
