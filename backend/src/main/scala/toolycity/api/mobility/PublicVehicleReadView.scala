package toolycity.api.mobility

import cats.effect.{IO, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Stream
import fs2.concurrent.SignallingRef
import io.circe.syntax.*
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.{ApiGatewayConfig, Database, RuntimeMetrics}
import toolycity.api.ApiProblemKind
import toolycity.api.catalog.{
  ProductRegionCatalog,
  PublicCatalogService,
  PublicReadScopeEvidence
}
import toolycity.domain.*
import toolycity.persistence.LatestVehiclePosition

private[mobility] enum PublicVehicleRegionStatus:
  case Starting, Available, Unsupported, Unavailable, CapacityExceeded

private[mobility] final case class PublicVehicleReadEntry(
    vehicle: ApiVehicle,
    receivedAt: Instant,
    fingerprint: String
)

private[mobility] final case class PublicVehicleCell(
    longitude: Int,
    latitude: Int
)

private[mobility] final case class PublicVehicleRegionGeneration(
    epoch: String,
    revision: Long,
    scopeGeneration: Long,
    capturedAt: Instant,
    scopes: Vector[PublicReadScopeEvidence],
    entries: Vector[PublicVehicleReadEntry],
    byPublicId: Map[String, PublicVehicleReadEntry],
    byCell: Map[PublicVehicleCell, Vector[PublicVehicleReadEntry]],
    sourcePositions: Vector[LatestVehiclePosition] = Vector.empty,
    earliestExpiryAt: Option[Instant] = None
):

  def inViewport(
      west: Double,
      south: Double,
      east: Double,
      north: Double,
      limit: Int
  ): Either[Unit, Vector[PublicVehicleReadEntry]] =
    if entries.isEmpty then Right(Vector.empty)
    else
      val first = PublicVehicleReadView.cell(west, south)
      val last = PublicVehicleReadView.cell(east, north)
      val columns = last.longitude.toLong - first.longitude.toLong + 1L
      val rows = last.latitude.toLong - first.latitude.toLong + 1L
      val cellsToVisit = columns * rows
      val candidates =
        if cellsToVisit <= 0L || cellsToVisit >= entries.size.toLong then
          entries
        else
          (first.longitude to last.longitude).iterator.flatMap { longitude =>
            (first.latitude to last.latitude).iterator.flatMap { latitude =>
              byCell.getOrElse(
                PublicVehicleCell(longitude, latitude),
                Vector.empty
              )
            }
          }.toVector
      val selected = Vector.newBuilder[PublicVehicleReadEntry]
      var selectedCount = 0
      val iterator = candidates.iterator
      while iterator.hasNext && selectedCount <= limit do
        val entry = iterator.next()
        val matches =
          entry.vehicle.position.longitude >= west &&
            entry.vehicle.position.longitude <= east &&
            entry.vehicle.position.latitude >= south &&
            entry.vehicle.position.latitude <= north
        if matches then
          if selectedCount == limit then return Left(())
          selected += entry
          selectedCount += 1
      Right(selected.result().sortBy(_.vehicle.id))

private[mobility] final case class PublicVehicleRegionState(
    status: PublicVehicleRegionStatus,
    revision: Long,
    generation: Option[PublicVehicleRegionGeneration],
    validatedAt: Option[FiniteDuration] = None
)

private final case class PublicVehicleReadResult(
    status: PublicVehicleRegionStatus,
    capturedAt: Option[Instant],
    scopeGeneration: Long,
    scopes: Vector[PublicReadScopeEvidence],
    entries: Vector[PublicVehicleReadEntry],
    sourcePositions: Vector[LatestVehiclePosition] = Vector.empty,
    preparedRows: Int = 0
)

private final case class PublicVehicleRefreshResult(
    outcome: String,
    successful: Boolean,
    generationChanged: Boolean,
    rows: Int,
    estimatedBytes: Long,
    validationAgeNanos: Long,
    preparedRows: Int = 0,
    reusedRows: Int = 0,
    removedRows: Int = 0
)

/** A bounded PostgreSQL-backed public vehicle view shared by all readers. Redis
  * remains a per-identity projection and is not used as proof of complete
  * region membership.
  */
private[toolycity] final class PublicVehicleReadView private (
    regionStates: Map[String, SignallingRef[IO, PublicVehicleRegionState]],
    refreshLocks: Map[String, Semaphore[IO]],
    database: Database,
    catalog: PublicCatalogService,
    config: ApiGatewayConfig,
    epoch: String,
    readConcurrency: Semaphore[IO],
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
        case Right(Some(evidence)) if !evidence.hasCompleteCoverage =>
          IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
        case Right(Some(evidence))
            if evidence.status.availability != "available" =>
          IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
        case Right(Some(evidence)) =>
          (IO.monotonic, IO.realTimeInstant).tupled.flatMap { (now, wallNow) =>
            regionState(regionId).modify { current =>
              current.validatedAt match
                case Some(validatedAt)
                    if PublicVehicleReadView.validationIsFresh(
                      validatedAt,
                      now
                    ) =>
                  current.status match
                    case PublicVehicleRegionStatus.Unsupported =>
                      current -> Left(ApiProblemKind.UnsupportedRequest)
                    case PublicVehicleRegionStatus.CapacityExceeded =>
                      current -> Left(ApiProblemKind.CapacityExceeded)
                    case PublicVehicleRegionStatus.Available =>
                      current.generation match
                        case Some(generation)
                            if generation.scopeGeneration == evidence.scopeGeneration &&
                              generation.scopes
                                .map(PublicVehicleReadView.scopeKey)
                                .sorted ==
                              evidence.scopes
                                .map(PublicVehicleReadView.scopeKey)
                                .sorted =>
                          val expired = PublicVehicleReadView
                            .withoutExpiredEntries(generation, wallNow)
                          val currentGeneration = expired.getOrElse(generation)
                          val updated = expired.fold(current) { value =>
                            current.copy(
                              revision = value.revision,
                              generation = Some(value)
                            )
                          }
                          updated -> Right(currentGeneration)
                        case _ =>
                          current -> Left(ApiProblemKind.EvidenceUnavailable)
                    case _ =>
                      current -> Left(ApiProblemKind.EvidenceUnavailable)
                case _ => current -> Left(ApiProblemKind.EvidenceUnavailable)
            }
          }
      }

  def changes(
      regionId: RegionId
  ): Stream[IO, PublicVehicleRegionState] =
    PublicVehicleReadView.regionChanges(regionStates, regionId)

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

  def recordStreamFirstFrameEmitted(elapsedNanos: Long): Unit =
    metrics.foreach(_.apiStreamFirstFrameEmitted(elapsedNanos))

  private[toolycity] def refreshRegion(regionId: RegionId): IO[Boolean] =
    refreshLocks
      .getOrElse(
        regionId.value,
        throw new IllegalArgumentException(
          "public vehicle region is not configured"
        )
      )
      .permit
      .use(_ => refreshRegionUnlocked(regionId))

  private def refreshRegionUnlocked(regionId: RegionId): IO[Boolean] =
    for
      started <- IO.monotonic
      previous <- regionState(regionId).get.map(_.generation)
      read <- readConcurrency.permit
        .use(_ =>
          PublicVehicleReadView
            .readRegion(
              database,
              catalog,
              regionId,
              config.maxVehicleRowsPerRegion,
              previous
            )
            .timeoutTo(
              config.viewReadDeadline,
              IO.pure(PublicVehicleReadView.unavailable)
            )
        )
        .attempt
      ended <- IO.monotonic
      refreshed <- read match
        case Right(value) => publish(regionId, value, ended)
        case Left(_)      =>
          publish(regionId, PublicVehicleReadView.unavailable, ended)
      current <- regionStates.toVector
        .traverse { case (id, value) =>
          value.get.map(id -> _)
        }
        .map(_.toMap)
      available = current.values.count(
        _.status == PublicVehicleRegionStatus.Available
      )
      unavailable = current.values.count(value =>
        value.status == PublicVehicleRegionStatus.Unavailable ||
          value.status == PublicVehicleRegionStatus.Starting ||
          value.status == PublicVehicleRegionStatus.CapacityExceeded
      )
      rows = current.valuesIterator
        .flatMap(_.generation.iterator)
        .map(_.entries.size)
        .sum
      regionRows = current
        .get(regionId.value)
        .flatMap(_.generation)
        .fold(0)(_.entries.size)
      totalEstimatedBytes = PublicVehicleReadView.estimatedBytes(rows)
      _ = metrics.foreach { value =>
        value.apiReadViewRefresh(
          available,
          unavailable,
          rows,
          (ended - started).toNanos
        )
        value.apiReadViewRegionRefresh(
          regionId.value,
          refreshed.outcome,
          (ended - started).toNanos,
          regionRows,
          PublicVehicleReadView.estimatedBytes(regionRows),
          totalEstimatedBytes,
          refreshed.validationAgeNanos,
          refreshed.preparedRows,
          refreshed.reusedRows,
          refreshed.removedRows,
          refreshed.generationChanged
        )
      }
    yield refreshed.successful

  private def publish(
      regionId: RegionId,
      result: PublicVehicleReadResult,
      now: FiniteDuration
  ): IO[PublicVehicleRefreshResult] =
    result.status match
      case PublicVehicleRegionStatus.Available =>
        val capturedAt = result.capturedAt.getOrElse(Instant.EPOCH)
        regionState(regionId).modify { prior =>
          val samePopulation = prior.generation.exists(generation =>
            generation.scopeGeneration == result.scopeGeneration &&
              generation.scopes.map(PublicVehicleReadView.scopeKey).sorted ==
              result.scopes.map(PublicVehicleReadView.scopeKey).sorted &&
              generation.entries == result.entries
          )
          if samePopulation then
            prior.copy(validatedAt = Some(now)) -> PublicVehicleRefreshResult(
              "unchanged",
              successful = true,
              generationChanged = false,
              result.entries.size,
              PublicVehicleReadView.estimatedBytes(result.entries.size),
              0L,
              0,
              result.entries.size,
              0
            )
          else if prior.revision == Long.MaxValue then
            PublicVehicleRegionState(
              PublicVehicleRegionStatus.Unavailable,
              prior.revision,
              None
            ) -> PublicVehicleRefreshResult(
              "unavailable",
              successful = false,
              generationChanged = false,
              0,
              0L,
              -1L,
              0
            )
          else
            val revision = prior.revision + 1L
            val generation = PublicVehicleReadView.generation(
              epoch,
              revision,
              result.scopeGeneration,
              capturedAt,
              result.scopes,
              result.entries,
              result.sourcePositions
            )
            val currentIds = result.entries.iterator
              .map(_.vehicle.id)
              .toSet
            val removedRows = prior.generation.fold(0)(previous =>
              previous.entries.count(entry =>
                !currentIds.contains(entry.vehicle.id)
              )
            )
            PublicVehicleRegionState(
              PublicVehicleRegionStatus.Available,
              revision,
              Some(generation),
              Some(now)
            ) -> PublicVehicleRefreshResult(
              "available",
              successful = true,
              generationChanged = true,
              result.entries.size,
              PublicVehicleReadView.estimatedBytes(result.entries.size),
              0L,
              result.preparedRows,
              result.entries.size - result.preparedRows,
              removedRows
            )
        }
      case PublicVehicleRegionStatus.Unsupported =>
        invalidate(regionId, PublicVehicleRegionStatus.Unsupported).as(
          PublicVehicleRefreshResult(
            "unsupported",
            successful = false,
            generationChanged = false,
            0,
            0L,
            -1L,
            0
          )
        )
      case PublicVehicleRegionStatus.CapacityExceeded =>
        invalidate(regionId, PublicVehicleRegionStatus.CapacityExceeded).as(
          PublicVehicleRefreshResult(
            "capacity_exceeded",
            successful = false,
            generationChanged = false,
            0,
            0L,
            -1L,
            0
          )
        )
      case _ =>
        expireIfNecessary(regionId, now).map { expired =>
          PublicVehicleRefreshResult(
            "unavailable",
            successful = false,
            generationChanged = expired,
            0,
            0L,
            -1L,
            0
          )
        }

  private def expireIfNecessary(
      regionId: RegionId,
      now: FiniteDuration
  ): IO[Boolean] =
    regionState(regionId).get.flatMap { current =>
      val stale = current.validatedAt.forall(validatedAt =>
        !PublicVehicleReadView.validationIsFresh(validatedAt, now)
      )
      if stale then
        invalidate(regionId, PublicVehicleRegionStatus.Unavailable).as(true)
      else IO.pure(false)
    }

  private def invalidate(
      regionId: RegionId,
      status: PublicVehicleRegionStatus
  ): IO[Unit] =
    regionState(regionId).update { prior =>
      if prior.status == status && prior.generation.isEmpty then prior
      else PublicVehicleRegionState(status, prior.revision, None)
    }

  private def regionState(
      regionId: RegionId
  ): SignallingRef[IO, PublicVehicleRegionState] =
    regionStates.getOrElse(
      regionId.value,
      throw new IllegalArgumentException(
        "public vehicle region is not configured"
      )
    )

private[toolycity] object PublicVehicleReadView:
  private val MaximumRegions = 5
  private val MaximumValidationAge = PublicCatalogService.MaximumSnapshotAge
  private val GridCellDegrees = 0.1
  private val EstimatedBytesPerPosition = 8192L

  private[mobility] def scopeKey(value: PublicReadScopeEvidence): String =
    s"${value.scope.key}|${value.attribution.getOrElse("")}"

  private[mobility] def reusableEntries(
      previous: Option[PublicVehicleRegionGeneration],
      scopeGeneration: Long,
      scopes: Vector[PublicReadScopeEvidence],
      sourcePositions: Vector[LatestVehiclePosition]
  ): Map[String, PublicVehicleReadEntry] =
    previous
      .filter(generation =>
        generation.scopeGeneration == scopeGeneration &&
          generation.scopes
            .map(scopeKey)
            .sorted == scopes.map(scopeKey).sorted &&
          generation.sourcePositions.nonEmpty
      )
      .toVector
      .flatMap { generation =>
        val priorPositions = generation.sourcePositions.iterator
          .map(position => position.vehicleId -> position)
          .toMap
        val priorEntries = generation.entries.iterator
          .map(entry => entry.vehicle.id -> entry)
          .toMap
        sourcePositions.flatMap { position =>
          Option
            .when(
              priorPositions.get(position.vehicleId).contains(position)
            ) {
              PublicVehicleId
                .encode(position.vehicleId)
                .toOption
                .flatMap(id => priorEntries.get(id).map(id -> _))
            }
            .flatten
        }
      }
      .toMap

  private[mobility] def validationIsFresh(
      validatedAt: FiniteDuration,
      now: FiniteDuration
  ): Boolean = now - validatedAt <= MaximumValidationAge

  private[mobility] def withoutExpiredEntries(
      current: PublicVehicleRegionGeneration,
      now: Instant
  ): Option[PublicVehicleRegionGeneration] =
    if current.earliestExpiryAt.exists(now.isBefore) then None
    else
      val activeEntries = current.entries.filter(entry =>
        now.isBefore(entry.receivedAt.plusSeconds(300L))
      )
      Option.when(activeEntries.size != current.entries.size) {
        val activeVehicleIds = activeEntries.iterator.map(_.vehicle.id).toSet
        val activePositions = current.sourcePositions.filter(position =>
          PublicVehicleId
            .encode(position.vehicleId)
            .toOption
            .exists(activeVehicleIds.contains)
        )
        generation(
          current.epoch,
          current.revision + 1L,
          current.scopeGeneration,
          current.capturedAt,
          current.scopes,
          activeEntries,
          activePositions
        )
      }

  private[mobility] def regionChanges(
      regionStates: Map[String, SignallingRef[IO, PublicVehicleRegionState]],
      regionId: RegionId
  ): Stream[IO, PublicVehicleRegionState] =
    regionStates
      .get(regionId.value)
      .fold(
        Stream
          .emit(
            PublicVehicleRegionState(
              PublicVehicleRegionStatus.Starting,
              0L,
              None
            )
          )
          .covary[IO]
      )(_.discrete)

  private[mobility] def cell(
      longitude: Double,
      latitude: Double
  ): PublicVehicleCell =
    PublicVehicleCell(
      math.floor((longitude + 180.0) / GridCellDegrees).toInt,
      math.floor((latitude + 90.0) / GridCellDegrees).toInt
    )

  private def estimatedBytes(rows: Int): Long =
    rows.toLong * EstimatedBytesPerPosition

  private def generation(
      epoch: String,
      revision: Long,
      scopeGeneration: Long,
      capturedAt: Instant,
      scopes: Vector[PublicReadScopeEvidence],
      entries: Vector[PublicVehicleReadEntry],
      sourcePositions: Vector[LatestVehiclePosition]
  ): PublicVehicleRegionGeneration =
    val byCell = entries.groupBy(entry =>
      cell(entry.vehicle.position.longitude, entry.vehicle.position.latitude)
    )
    PublicVehicleRegionGeneration(
      epoch,
      revision,
      scopeGeneration,
      capturedAt,
      scopes,
      entries,
      entries.map(entry => entry.vehicle.id -> entry).toMap,
      byCell,
      sourcePositions,
      entries.map(_.receivedAt.plusSeconds(300L)).minOption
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
    else if !config.hasValidViewBudget then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "public vehicle read-view capacity exceeds its estimated memory budget"
          )
        )
      )
    else
      for
        epoch <- Resource.eval(IO(UUID.randomUUID().toString))
        regionStates <- Resource.eval(
          ProductRegionCatalog.all
            .traverse { region =>
              SignallingRef[IO, PublicVehicleRegionState](
                PublicVehicleRegionState(
                  PublicVehicleRegionStatus.Starting,
                  0L,
                  None
                )
              ).map(region.id.value -> _)
            }
            .map(_.toMap)
        )
        refreshLocks <- Resource.eval(
          ProductRegionCatalog.all
            .traverse(region => Semaphore[IO](1L).map(region.id.value -> _))
            .map(_.toMap)
        )
        streamSlots <- Resource.eval(
          Semaphore[IO](config.maxActiveStreams.toLong)
        )
        readConcurrency <- Resource.eval(
          Semaphore[IO](config.maxConcurrentRegionReads.toLong)
        )
        service = new PublicVehicleReadView(
          regionStates,
          refreshLocks,
          database,
          catalog,
          config,
          epoch,
          readConcurrency,
          streamSlots,
          metrics
        )
        workers = Stream
          .emits(ProductRegionCatalog.all)
          .covary[IO]
          .parEvalMapUnordered(MaximumRegions) { region =>
            def loop(failures: Int): IO[Unit] =
              service.refreshRegion(region.id).flatMap { succeeded =>
                val nextFailures =
                  if succeeded then 0 else (failures + 1).min(3)
                val delay =
                  if succeeded then config.viewRefreshInterval
                  else
                    (config.viewRefreshInterval * (1L << nextFailures)).min(
                      2.seconds
                    )
                IO.sleep(delay) *> loop(nextFailures)
              }
            loop(0)
          }
          .compile
          .drain
        _ <- workers.background
      yield service

  private def readRegion(
      database: Database,
      catalog: PublicCatalogService,
      regionId: RegionId,
      maximumRows: Int,
      previous: Option[PublicVehicleRegionGeneration]
  ): IO[PublicVehicleReadResult] =
    catalog
      .capabilityScopes(regionId, TransitCapability.VehiclePositions)
      .flatMap {
        case Left(_)     => IO.pure(unavailable)
        case Right(None) => IO.pure(unavailable)
        case Right(Some(value))
            if value.status.availability == "unsupported" && value.scopes.isEmpty =>
          IO.pure(unsupported(value.scopeGeneration))
        case Right(Some(value)) if !value.hasCompleteCoverage =>
          IO.pure(unavailable)
        case Right(Some(value)) if value.status.availability != "available" =>
          IO.pure(unavailable)
        case Right(Some(value))
            if value.scopes.isEmpty || value.scopes.size > 16 =>
          IO.pure(unavailable)
        case Right(Some(value)) =>
          toFeedScopes(value.scopes) match
            case Left(_)       => IO.pure(unavailable)
            case Right(scopes) =>
              database.realtime
                .latestPositionsForScopesSnapshot(scopes, maximumRows)
                .attempt
                .map {
                  case Right(snapshot) if snapshot.hasMore =>
                    capacityExceeded(value.scopeGeneration)
                  case Right(snapshot) =>
                    val positions = snapshot.positions.sortBy(_.vehicleId.value)
                    val reused = reusableEntries(
                      previous,
                      value.scopeGeneration,
                      value.scopes,
                      positions
                    )
                    prepareEntries(
                      positions,
                      value.scopes,
                      regionId,
                      reused
                    ) match
                      case Right(entries) =>
                        PublicVehicleReadResult(
                          PublicVehicleRegionStatus.Available,
                          Some(snapshot.capturedAt),
                          value.scopeGeneration,
                          value.scopes,
                          entries,
                          positions,
                          positions.size - reused.size
                        )
                      case Left(_) => unavailable
                  case Left(_) => unavailable
                }
      }

  private def prepareEntries(
      positions: Vector[LatestVehiclePosition],
      evidence: Vector[PublicReadScopeEvidence],
      regionId: RegionId,
      reusable: Map[String, PublicVehicleReadEntry]
  ): Either[String, Vector[PublicVehicleReadEntry]] =
    positions
      .traverse { position =>
        PublicVehicleId
          .encode(position.vehicleId)
          .left
          .map(_ => "vehicle identity cannot be represented publicly")
          .flatMap { publicId =>
            reusable.get(publicId) match
              case Some(entry) => Right(entry)
              case None        => toApiVehicle(position, evidence, regionId)
          }
      }
      .flatMap { entries =>
        val ordered = entries.sortBy(_.vehicle.id)
        Either.cond(
          ordered.map(_.vehicle.id).distinct.size == ordered.size,
          ordered,
          "public vehicle identity is duplicated"
        )
      }

  private def toApiVehicle(
      position: LatestVehiclePosition,
      evidence: Vector[PublicReadScopeEvidence],
      regionId: RegionId
  ): Either[String, PublicVehicleReadEntry] =
    for
      positionRegion <- Option(position.regionId).flatten
        .toRight("vehicle region evidence is missing")
      _ <- Either.cond(
        positionRegion == regionId,
        (),
        "vehicle region evidence conflicts with its catalog scope"
      )
      networkId <- Option(position.networkId).flatten
        .toRight("vehicle network evidence is missing")
      source <- evidence
        .find(value =>
          value.scope.providerId == position.datasetId.providerId &&
            value.scope.datasetId == position.datasetId &&
            value.scope.feedId == position.feedId &&
            value.scope.namespace == position.vehicleId.namespace &&
            value.scope.regionId == regionId &&
            value.scope.networkId == networkId &&
            value.availability == "available"
        )
        .toRight("vehicle scope evidence is unavailable")
      namespaceKind = position.vehicleId.namespace match
        case _: DatasetId           => "dataset"
        case _: IdentityAuthorityId => "authority"
      publicId <- PublicVehicleId
        .encode(position.vehicleId)
        .left
        .map(_ => "vehicle identity cannot be represented publicly")
      vehicle = ApiVehicle(
        publicId,
        regionId.value,
        networkId.value,
        position.vehicleId.value,
        ApiMobilitySource(
          source.scope.providerId.value,
          source.scope.datasetId.value,
          source.scope.feedId.value,
          namespaceKind,
          position.vehicleId.namespace.value,
          source.attribution
        ),
        ApiCoordinate(
          position.position.longitude.value,
          position.position.latitude.value
        ),
        position.observedAt.toString,
        position.receivedAt.toString,
        position.publishedAt.map(_.toString),
        position.evidence.toString.toLowerCase(java.util.Locale.ROOT)
      )
      fingerprint = MessageDigest
        .getInstance("SHA-256")
        .digest(vehicle.asJson.noSpaces.getBytes(StandardCharsets.UTF_8))
        .map(byte => f"${byte & 0xff}%02x")
        .mkString
    yield PublicVehicleReadEntry(vehicle, position.receivedAt, fingerprint)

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

  private def unavailable: PublicVehicleReadResult =
    PublicVehicleReadResult(
      PublicVehicleRegionStatus.Unavailable,
      None,
      0L,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      0
    )

  private def unsupported(scopeGeneration: Long): PublicVehicleReadResult =
    PublicVehicleReadResult(
      PublicVehicleRegionStatus.Unsupported,
      None,
      scopeGeneration,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      0
    )

  private def capacityExceeded(scopeGeneration: Long): PublicVehicleReadResult =
    PublicVehicleReadResult(
      PublicVehicleRegionStatus.CapacityExceeded,
      None,
      scopeGeneration,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      0
    )
