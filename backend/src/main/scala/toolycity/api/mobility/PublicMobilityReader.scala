package toolycity.api.mobility

import cats.effect.{IO, Ref}
import cats.syntax.all.*
import fs2.Stream
import io.circe.{Decoder, Encoder, Json, parser}
import io.circe.syntax.*
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Instant, LocalDate, ZoneId}
import java.util.Base64
import scala.concurrent.duration.*
import toolycity.Database
import toolycity.api.ApiProblemKind
import toolycity.api.catalog.{
  ApiCapabilityStatus,
  PublicCapabilityScopeSnapshot,
  PublicCatalogService,
  PublicReadScopeEvidence
}
import toolycity.domain.*
import toolycity.persistence.{
  LatestVehiclePosition,
  DepartureServiceWindow,
  RoutePageKey,
  StopPageKey,
  PublicScheduleDeparture,
  VersionedScheduleRoute
}

final case class ApiCoordinate(longitude: Double, latitude: Double)
    derives sttp.tapir.Schema

object ApiCoordinate:
  given Encoder[ApiCoordinate] = Encoder.forProduct2("longitude", "latitude")(
    value => (value.longitude, value.latitude)
  )
  given Decoder[ApiCoordinate] = Decoder.forProduct2("longitude", "latitude")(
    ApiCoordinate.apply
  )

final case class ApiMobilitySource(
    providerId: String,
    datasetId: String,
    feedId: String,
    namespaceKind: String,
    namespace: String,
    attribution: Option[String]
) derives sttp.tapir.Schema

object ApiMobilitySource:
  given Encoder[ApiMobilitySource] = Encoder.forProduct6(
    "providerId",
    "datasetId",
    "feedId",
    "namespaceKind",
    "namespace",
    "attribution"
  )(value =>
    (
      value.providerId,
      value.datasetId,
      value.feedId,
      value.namespaceKind,
      value.namespace,
      value.attribution
    )
  )
  given Decoder[ApiMobilitySource] = Decoder.forProduct6(
    "providerId",
    "datasetId",
    "feedId",
    "namespaceKind",
    "namespace",
    "attribution"
  )(ApiMobilitySource.apply)

final case class ApiVehicle(
    id: String,
    regionId: String,
    networkId: String,
    nativeId: String,
    source: ApiMobilitySource,
    position: ApiCoordinate,
    observedAt: String,
    receivedAt: String,
    publishedAt: Option[String],
    evidence: String
) derives sttp.tapir.Schema

object ApiVehicle:
  given Encoder[ApiVehicle] = Encoder.forProduct10(
    "id",
    "regionId",
    "networkId",
    "nativeId",
    "source",
    "position",
    "observedAt",
    "receivedAt",
    "publishedAt",
    "evidence"
  )(value =>
    (
      value.id,
      value.regionId,
      value.networkId,
      value.nativeId,
      value.source,
      value.position,
      value.observedAt,
      value.receivedAt,
      value.publishedAt,
      value.evidence
    )
  )
  given Decoder[ApiVehicle] = Decoder.forProduct10(
    "id",
    "regionId",
    "networkId",
    "nativeId",
    "source",
    "position",
    "observedAt",
    "receivedAt",
    "publishedAt",
    "evidence"
  )(ApiVehicle.apply)

final case class ApiVehicleSnapshot(
    schemaVersion: Int,
    regionId: String,
    filter: String,
    snapshotCursor: String,
    asOf: String,
    complete: Boolean,
    status: String,
    vehicles: Vector[ApiVehicle]
) derives sttp.tapir.Schema

object ApiVehicleSnapshot:
  given Encoder[ApiVehicleSnapshot] = Encoder.forProduct8(
    "schemaVersion",
    "regionId",
    "filter",
    "snapshotCursor",
    "asOf",
    "complete",
    "status",
    "vehicles"
  )(value =>
    (
      value.schemaVersion,
      value.regionId,
      value.filter,
      value.snapshotCursor,
      value.asOf,
      value.complete,
      value.status,
      value.vehicles
    )
  )
  given Decoder[ApiVehicleSnapshot] = Decoder.forProduct8(
    "schemaVersion",
    "regionId",
    "filter",
    "snapshotCursor",
    "asOf",
    "complete",
    "status",
    "vehicles"
  )(ApiVehicleSnapshot.apply)

final case class ApiVehicleDelta(
    schemaVersion: Int,
    regionId: String,
    filter: String,
    fromCursor: String,
    toCursor: String,
    asOf: String,
    upserts: Vector[ApiVehicle],
    removedVehicleIds: Vector[String]
) derives sttp.tapir.Schema

object ApiVehicleDelta:
  given Encoder[ApiVehicleDelta] = Encoder.forProduct8(
    "schemaVersion",
    "regionId",
    "filter",
    "fromCursor",
    "toCursor",
    "asOf",
    "upserts",
    "removedVehicleIds"
  )(value =>
    (
      value.schemaVersion,
      value.regionId,
      value.filter,
      value.fromCursor,
      value.toCursor,
      value.asOf,
      value.upserts,
      value.removedVehicleIds
    )
  )
  given Decoder[ApiVehicleDelta] = Decoder.forProduct8(
    "schemaVersion",
    "regionId",
    "filter",
    "fromCursor",
    "toCursor",
    "asOf",
    "upserts",
    "removedVehicleIds"
  )(ApiVehicleDelta.apply)

final case class ApiVehicleStreamControl(
    schemaVersion: Int,
    regionId: String,
    filter: String,
    reason: String
) derives sttp.tapir.Schema

object ApiVehicleStreamControl:
  given Encoder[ApiVehicleStreamControl] = Encoder.forProduct4(
    "schemaVersion",
    "regionId",
    "filter",
    "reason"
  )(value => (value.schemaVersion, value.regionId, value.filter, value.reason))
  given Decoder[ApiVehicleStreamControl] = Decoder.forProduct4(
    "schemaVersion",
    "regionId",
    "filter",
    "reason"
  )(ApiVehicleStreamControl.apply)

final case class ApiVehicleClientView private[mobility] (
    regionId: String,
    filter: String,
    cursor: String,
    vehicles: Vector[ApiVehicle],
    lastDelta: Option[ApiVehicleDelta]
)

enum ApiVehicleReductionError:
  case IncompleteSnapshot, InvalidFrame, ScopeMismatch, CursorGap

object ApiVehicleSnapshotReducer:
  def snapshot(
      value: ApiVehicleSnapshot
  ): Either[ApiVehicleReductionError, ApiVehicleClientView] =
    if value == null || value.schemaVersion != 1 || !value.complete ||
      value.status != "available" || value.regionId == null ||
      value.filter == null || value.snapshotCursor == null ||
      value.vehicles == null
    then Left(ApiVehicleReductionError.IncompleteSnapshot)
    else if value.vehicles.exists(vehicle =>
        vehicle == null || vehicle.id == null || vehicle.regionId != value.regionId
      ) || value.vehicles.map(_.id).distinct.size != value.vehicles.size
    then Left(ApiVehicleReductionError.InvalidFrame)
    else
      Right(
        ApiVehicleClientView(
          value.regionId,
          value.filter,
          value.snapshotCursor,
          value.vehicles.sortBy(_.id),
          None
        )
      )

  def delta(
      current: ApiVehicleClientView,
      value: ApiVehicleDelta
  ): Either[ApiVehicleReductionError, ApiVehicleClientView] =
    if current == null || value == null || value.schemaVersion != 1 ||
      value.fromCursor == null || value.fromCursor.isEmpty ||
      value.toCursor == null || value.toCursor.isEmpty ||
      value.asOf == null || value.asOf.isEmpty || value.upserts == null ||
      value.removedVehicleIds == null
    then Left(ApiVehicleReductionError.InvalidFrame)
    else if value.regionId != current.regionId || value.filter != current.filter
    then Left(ApiVehicleReductionError.ScopeMismatch)
    else if value.toCursor == current.cursor then
      Either.cond(
        current.lastDelta.contains(value),
        current,
        ApiVehicleReductionError.InvalidFrame
      )
    else if value.toCursor == value.fromCursor then
      Left(ApiVehicleReductionError.InvalidFrame)
    else if value.fromCursor != current.cursor then
      Left(ApiVehicleReductionError.CursorGap)
    else if value.upserts.exists(_ == null) then
      Left(ApiVehicleReductionError.InvalidFrame)
    else
      val upsertIds = value.upserts.map(_.id)
      val removedIds = value.removedVehicleIds
      if value.upserts.exists(vehicle =>
          vehicle.id == null || vehicle.regionId != current.regionId
        ) || upsertIds.distinct.size != upsertIds.size ||
        removedIds.exists(id => id == null || id.isEmpty) ||
        removedIds.distinct.size != removedIds.size ||
        upsertIds.toSet.intersect(removedIds.toSet).nonEmpty
      then Left(ApiVehicleReductionError.InvalidFrame)
      else
        val next = (current.vehicles
          .map(vehicle => vehicle.id -> vehicle)
          .toMap -- removedIds) ++
          value.upserts.map(vehicle => vehicle.id -> vehicle)
        Right(
          current.copy(
            cursor = value.toCursor,
            vehicles = next.values.toVector.sortBy(_.id),
            lastDelta = Some(value)
          )
        )

object ApiVehicleSseFrame:
  def event(id: String, name: String, json: String): Either[String, String] =
    if !validField(id, 512) || !validField(name, 32) || json == null ||
      json.exists(character => character == '\r' || character == '\n')
    then Left("SSE event fields are invalid")
    else Right(s"id: $id\nevent: $name\ndata: $json\n\n")

  def comment(value: String): Either[String, String] =
    if value == null || value.isEmpty || value.length > 64 ||
      value.exists(character => character == '\r' || character == '\n')
    then Left("SSE comment is invalid")
    else Right(s": $value\n\n")

  private def validField(value: String, maximum: Int): Boolean =
    value != null && value.nonEmpty && value.length <= maximum &&
      value.forall(character =>
        character.isLetterOrDigit || "._-".contains(character)
      )

final case class ApiStop(
    id: String,
    regionId: String,
    nativeId: String,
    source: ApiMobilitySource,
    name: Option[String],
    position: ApiCoordinate,
    parentAreaId: Option[String],
    accessibility: String,
    scheduleVersionId: String
) derives sttp.tapir.Schema

object ApiStop:
  given Encoder[ApiStop] = Encoder.forProduct9(
    "id",
    "regionId",
    "nativeId",
    "source",
    "name",
    "position",
    "parentAreaId",
    "accessibility",
    "scheduleVersionId"
  )(value =>
    (
      value.id,
      value.regionId,
      value.nativeId,
      value.source,
      value.name,
      value.position,
      value.parentAreaId,
      value.accessibility,
      value.scheduleVersionId
    )
  )
  given Decoder[ApiStop] = Decoder.forProduct9(
    "id",
    "regionId",
    "nativeId",
    "source",
    "name",
    "position",
    "parentAreaId",
    "accessibility",
    "scheduleVersionId"
  )(ApiStop.apply)

final case class ApiStopPage(
    asOf: String,
    regionId: String,
    scheduleVersions: Vector[String],
    stops: Vector[ApiStop],
    nextCursor: Option[String],
    nearbyOrdering: Option[String]
) derives sttp.tapir.Schema

object ApiStopPage:
  given Encoder[ApiStopPage] = Encoder.forProduct6(
    "asOf",
    "regionId",
    "scheduleVersions",
    "stops",
    "nextCursor",
    "nearbyOrdering"
  )(value =>
    (
      value.asOf,
      value.regionId,
      value.scheduleVersions,
      value.stops,
      value.nextCursor,
      value.nearbyOrdering
    )
  )
  given Decoder[ApiStopPage] = Decoder.forProduct6(
    "asOf",
    "regionId",
    "scheduleVersions",
    "stops",
    "nextCursor",
    "nearbyOrdering"
  )(ApiStopPage.apply)

final class PublicMobilityReader private[toolycity] (
    database: Database,
    catalog: PublicCatalogService,
    vehicleReadView: PublicVehicleReadView
):
  private final case class SentVehicleSnapshot(
      cursor: String,
      fingerprints: Map[String, String]
  )

  private val PolandZone = ZoneId.of("Europe/Warsaw")
  private val MaximumScopes = 16
  private val MaximumPublicResponseBytes = 8L * 1024L * 1024L

  def vehiclesInViewport(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int
  ): IO[Either[ApiProblemKind, ApiVehicleSnapshot]] =
    if limit <= 0 || limit > PublicSpatialRequest.MaximumLimit then
      IO.pure(Left(ApiProblemKind.InvalidParameter))
    else
      vehicleReadView.region(regionId).map {
        case Left(problem)     => Left(problem)
        case Right(generation) =>
          vehicleSnapshot(regionId, bounds, limit, generation)
      }

  def vehicle(
      regionId: RegionId,
      rawVehicleId: String
  ): IO[Either[ApiProblemKind, ApiVehicle]] =
    PublicVehicleId.parse(rawVehicleId) match
      case Left(_)          => IO.pure(Left(ApiProblemKind.InvalidParameter))
      case Right(vehicleId) =>
        vehicleReadView.region(regionId).map {
          case Left(problem)     => Left(problem)
          case Right(generation) =>
            generation.positions.find(_.vehicleId == vehicleId) match
              case None           => Left(ApiProblemKind.NotFound)
              case Some(position) =>
                toApiVehicle(position, generation.scopes, regionId).flatMap {
                  value =>
                    Either.cond(
                      vehicleResponseWithinBudget(Vector(value)),
                      value,
                      ApiProblemKind.ResponseTooLarge
                    )
                }
        }

  def stopsInViewport(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int,
      cursor: Option[String]
  ): IO[Either[ApiProblemKind, ApiStopPage]] =
    val normalizedFilter = PublicSpatialRequest.viewportKey(bounds)
    IO.realTimeInstant.flatMap(now =>
      stopPage(
        regionId,
        normalizedFilter,
        limit,
        cursor,
        None,
        Some(bounds),
        now
      )
    )

  def nearbyStops(
      regionId: RegionId,
      center: GeoPosition,
      radius: NearbyRadius,
      limit: Int,
      cursor: Option[String]
  ): IO[Either[ApiProblemKind, ApiStopPage]] =
    val normalizedFilter = PublicSpatialRequest.nearbyKey(center, radius)
    IO.realTimeInstant.flatMap(now =>
      stopPage(
        regionId,
        normalizedFilter,
        limit,
        cursor,
        Some(center -> radius),
        None,
        now
      )
    )

  def routes(
      regionId: RegionId,
      limit: Int,
      cursor: Option[String]
  ): IO[Either[ApiProblemKind, ApiRoutePage]] =
    IO.realTimeInstant.flatMap { now =>
      capabilityScopes(regionId, TransitCapability.StaticSchedule).flatMap {
        case Left(problem)   => IO.pure(Left(problem))
        case Right(resolved) =>
          val scopes = resolved.scopes
          val byDataset = scopes.groupBy(_.scope.datasetId)
          val unsafeCoverage = scopes.exists(_.scope.mode.nonEmpty) ||
            byDataset.values.exists(_.map(_.scope.networkId).distinct.size != 1)
          val datasets = byDataset.keys.toVector.sortBy(dataset =>
            dataset.providerId.value + "|" + dataset.value
          )
          val serviceDates = byDataset.toVector.flatMap {
            (datasetId, evidence) =>
              evidence.headOption.flatMap { first =>
                first.metadata.datasets
                  .find(_.id == datasetId)
                  .flatMap(_.timeZone)
                  .map(zone => now.atZone(zone).toLocalDate)
              }
          }.distinct
          if unsafeCoverage || datasets.isEmpty || datasets.size > MaximumScopes ||
            serviceDates.size != 1
          then IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
          else
            val serviceDate = serviceDates.head
            decodeRouteCursor(cursor) match
              case Left(problem) => IO.pure(Left(problem))
              case Right(Some(decoded))
                  if decoded.regionId != regionId.value ||
                    decoded.serviceDate != serviceDate =>
                IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
              case Right(decoded) =>
                val after = decoded.flatMap(_.after)
                database.schedules
                  .publicRoutes(
                    datasets,
                    serviceDate,
                    after,
                    limit
                  )
                  .attempt
                  .flatMap {
                    case Left(_) =>
                      IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                    case Right(page) if page.activeVersions.isEmpty =>
                      IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                    case Right(page)
                        if decoded.exists(_.versions != page.activeVersions) =>
                      IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
                    case Right(page) =>
                      val sourceByDataset = scopes
                        .groupBy(_.scope.datasetId)
                        .view
                        .mapValues(_.head)
                        .toMap
                      val mapped = page.routes.traverse { row =>
                        sourceByDataset
                          .get(row.versionId.datasetId)
                          .toRight(ApiProblemKind.EvidenceUnavailable)
                          .flatMap(source => toApiRoute(row, regionId, source))
                      }
                      val nextCursor =
                        if page.hasMore then
                          page.routes.lastOption.map(row =>
                            encodeRouteCursor(
                              RouteCursor(
                                regionId.value,
                                serviceDate,
                                page.activeVersions,
                                Some(
                                  RoutePageKey(
                                    row.versionId.datasetId.providerId,
                                    row.versionId.datasetId,
                                    row.route.id
                                  )
                                )
                              )
                            )
                          )
                        else None
                      mapped match
                        case Left(problem) => IO.pure(Left(problem))
                        case Right(values)
                            if !routeResponseWithinBudget(
                              values,
                              page.activeVersions,
                              nextCursor
                            ) =>
                          IO.pure(Left(ApiProblemKind.ResponseTooLarge))
                        case Right(values) =>
                          IO.pure(
                            Right(
                              ApiRoutePage(
                                now.toString,
                                regionId.value,
                                page.activeVersions.map(version =>
                                  s"${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
                                ),
                                values,
                                nextCursor
                              )
                            )
                          )
                  }
      }
    }

  def vehiclesStream(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int,
      lastEventId: Option[String]
  ): IO[Either[ApiProblemKind, Stream[IO, String]]] =
    val invalidCursor = lastEventId.exists(value =>
      value == null || value.length > 512 ||
        value.exists(character => character == '\r' || character == '\n')
    )
    if limit <= 0 || limit > 100 || invalidCursor then
      IO.pure(Left(ApiProblemKind.InvalidParameter))
    else
      vehicleReadView.tryAcquireStream.flatMap {
        case false => IO.pure(Left(ApiProblemKind.RateLimited))
        case true  =>
          vehicleReadView
            .region(regionId)
            .flatMap {
              case Left(problem) =>
                vehicleReadView.releaseStream.as(Left(problem))
              case Right(generation) =>
                vehicleSnapshot(regionId, bounds, limit, generation) match
                  case Left(problem) =>
                    vehicleReadView.releaseStream.as(Left(problem))
                  case Right(snapshot) =>
                    val initial = ApiVehicleSseFrame
                      .event(
                        snapshot.snapshotCursor,
                        "snapshot",
                        snapshot.asJson.noSpaces
                      )
                      .toOption
                      .filter(frameWithinSseBudget)
                    initial match
                      case None =>
                        vehicleReadView.releaseStream
                          .as(Left(ApiProblemKind.ResponseTooLarge))
                      case Some(_) =>
                        val body = vehicleStreamBody(regionId, bounds, limit)
                          .onFinalize(vehicleReadView.releaseStream)
                        IO.pure(Right(body))
            }
            .onError(_ => vehicleReadView.releaseStream)
      }

  def routeGeometry(
      regionId: RegionId,
      rawRouteId: String,
      direction: Option[String],
      shape: Option[String]
  ): IO[Either[ApiProblemKind, ApiRouteGeometry]] =
    PublicScopedId.parse(rawRouteId) match
      case Left(_)            => IO.pure(Left(ApiProblemKind.InvalidParameter))
      case Right(scopedRoute) =>
        val namespace = SourceNamespace.forDataset(scopedRoute.datasetId)
        RouteId.from(namespace, scopedRoute.nativeId) match
          case Left(_)        => IO.pure(Left(ApiProblemKind.InvalidParameter))
          case Right(routeId) =>
            capabilityScopes(regionId, TransitCapability.StaticSchedule)
              .flatMap {
                case Left(problem)         => IO.pure(Left(problem))
                case Right(scheduleScopes) =>
                  capabilityScopes(regionId, TransitCapability.RouteGeometry)
                    .flatMap {
                      case Left(problem)         => IO.pure(Left(problem))
                      case Right(geometryScopes) =>
                        val matchingScopes = for
                          scheduleScope <- scheduleScopes.scopes
                          geometryScope <- geometryScopes.scopes
                          if scheduleScope.scope.datasetId == scopedRoute.datasetId &&
                            geometryScope.scope.datasetId == scopedRoute.datasetId &&
                            scheduleScope.scope.networkId == geometryScope.scope.networkId &&
                            scheduleScope.scope.mode.isEmpty && geometryScope.scope.mode.isEmpty
                        yield scheduleScope
                        matchingScopes.headOption match
                          case Some(source) =>
                            val zone = source.metadata.datasets
                              .find(
                                _.id == scopedRoute.datasetId
                              )
                              .flatMap(_.timeZone)
                            zone match
                              case None =>
                                IO.pure(
                                  Left(ApiProblemKind.EvidenceUnavailable)
                                )
                              case Some(scheduleZone) =>
                                val parsedDirection =
                                  direction.traverse(value =>
                                    DirectionId
                                      .from(namespace, value)
                                      .left
                                      .map(_ => ApiProblemKind.InvalidParameter)
                                  )
                                val parsedShape = shape.traverse(value =>
                                  ShapeId
                                    .from(namespace, value)
                                    .left
                                    .map(_ => ApiProblemKind.InvalidParameter)
                                )
                                (parsedDirection, parsedShape) match
                                  case (Left(problem), _) =>
                                    IO.pure(Left(problem))
                                  case (_, Left(problem)) =>
                                    IO.pure(Left(problem))
                                  case (Right(directionId), Right(shapeId)) =>
                                    IO.realTimeInstant.flatMap { now =>
                                      val serviceDate =
                                        now.atZone(scheduleZone).toLocalDate
                                      database.schedules
                                        .publicRouteGeometry(
                                          scopedRoute.datasetId,
                                          serviceDate,
                                          routeId,
                                          directionId.map(_.value),
                                          shapeId.map(_.value)
                                        )
                                        .attempt
                                        .flatMap {
                                          case Left(_) =>
                                            IO.pure(
                                              Left(
                                                ApiProblemKind.EvidenceUnavailable
                                              )
                                            )
                                          case Right(result)
                                              if !result.routeExists =>
                                            IO.pure(
                                              Left(ApiProblemKind.NotFound)
                                            )
                                          case Right(result)
                                              if result.versionId.isEmpty =>
                                            IO.pure(
                                              Left(
                                                ApiProblemKind.EvidenceUnavailable
                                              )
                                            )
                                          case Right(result)
                                              if result.hasMoreVariants ||
                                                result.variants.exists(
                                                  _.tooManyPoints
                                                ) =>
                                            IO.pure(
                                              Left(
                                                ApiProblemKind.ResponseTooLarge
                                              )
                                            )
                                          case Right(result)
                                              if result.variants.isEmpty =>
                                            IO.pure(
                                              Left(ApiProblemKind.NotFound)
                                            )
                                          case Right(result) =>
                                            val versionId = result.versionId.get
                                            database.schedules
                                              .findVersion(versionId)
                                              .attempt
                                              .map {
                                                case Left(_) =>
                                                  Left(
                                                    ApiProblemKind.EvidenceUnavailable
                                                  )
                                                case Right(None) =>
                                                  Left(
                                                    ApiProblemKind.ObsoleteSnapshot
                                                  )
                                                case Right(Some(version)) =>
                                                  result.variants
                                                    .traverse { variant =>
                                                      val shapePublicId =
                                                        variant.shapeId
                                                          .traverse(id =>
                                                            PublicScopedId
                                                              .encode(
                                                                scopedRoute.providerId,
                                                                scopedRoute.datasetId,
                                                                id
                                                              )
                                                              .left
                                                              .map(_ =>
                                                                ApiProblemKind.EvidenceUnavailable
                                                              )
                                                          )
                                                      val directionPublicId =
                                                        variant.directionId
                                                          .traverse(id =>
                                                            PublicScopedId
                                                              .encode(
                                                                scopedRoute.providerId,
                                                                scopedRoute.datasetId,
                                                                id
                                                              )
                                                              .left
                                                              .map(_ =>
                                                                ApiProblemKind.EvidenceUnavailable
                                                              )
                                                          )
                                                      for
                                                        shapeIdValue <-
                                                          shapePublicId
                                                        directionIdValue <-
                                                          directionPublicId
                                                        variantId <-
                                                          PublicScopedId
                                                            .encode(
                                                              scopedRoute.providerId,
                                                              scopedRoute.datasetId,
                                                              s"${variant.directionId.getOrElse("-")}|${variant.shapeId.getOrElse("no-shape")}"
                                                            )
                                                            .left
                                                            .map(_ =>
                                                              ApiProblemKind.EvidenceUnavailable
                                                            )
                                                      yield ApiRouteVariant(
                                                        variantId,
                                                        directionIdValue,
                                                        shapeIdValue,
                                                        Option.when(
                                                          variant.points.size >= 2
                                                        )(
                                                          ApiLineString(
                                                            "LineString",
                                                            variant.points.map(
                                                              point =>
                                                                ApiCoordinate(
                                                                  point.longitude.value,
                                                                  point.latitude.value
                                                                )
                                                            )
                                                          )
                                                        ),
                                                        if variant.shapeId.isEmpty
                                                        then "missing_shape"
                                                        else if variant.points.size < 2
                                                        then
                                                          "insufficient_geometry"
                                                        else "available"
                                                      )
                                                    }
                                                    .flatMap { variants =>
                                                      val response =
                                                        ApiRouteGeometry(
                                                          regionId.value,
                                                          rawRouteId,
                                                          versionId.value,
                                                          version.publishedAt
                                                            .map(_.toString),
                                                          variants
                                                        )
                                                      Either.cond(
                                                        routeGeometryResponseWithinBudget(
                                                          response
                                                        ),
                                                        response,
                                                        ApiProblemKind.ResponseTooLarge
                                                      )
                                                    }
                                              }
                                        }
                                    }
                          case None => IO.pure(Left(ApiProblemKind.NotFound))
                    }
              }

  def departures(
      regionId: RegionId,
      rawStopId: String,
      rawFrom: String,
      rawHorizonMinutes: Option[String],
      rawLimit: Option[String]
  ): IO[Either[ApiProblemKind, ApiDeparturePage]] =
    val parsedRequest = for
      stopValue <- PublicScopedId
        .parse(rawStopId)
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
      stop <- StopId
        .from(
          SourceNamespace.forDataset(stopValue.datasetId),
          stopValue.nativeId
        )
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
      from <- Either
        .catchNonFatal(java.time.OffsetDateTime.parse(rawFrom).toInstant)
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
      horizon <- rawHorizonMinutes match
        case None        => Right(60)
        case Some(value) =>
          value.toIntOption
            .filter(minutes => minutes > 0 && minutes <= 120)
            .toRight(ApiProblemKind.InvalidParameter)
      limit <- rawLimit match
        case None        => Right(50)
        case Some(value) =>
          value.toIntOption
            .filter(rows => rows > 0 && rows <= 100)
            .toRight(ApiProblemKind.InvalidParameter)
    yield (stopValue, stop, from, horizon, limit)
    parsedRequest match
      case Left(problem) => IO.pure(Left(problem))
      case Right((stopValue, stop, from, horizon, limit)) =>
        capabilityScopes(regionId, TransitCapability.StaticSchedule).flatMap {
          case Left(problem)         => IO.pure(Left(problem))
          case Right(scheduleScopes) =>
            capabilityScopes(regionId, TransitCapability.StopDepartures)
              .flatMap {
                case Left(problem)          => IO.pure(Left(problem))
                case Right(departureScopes) =>
                  val staticByDataset = scheduleScopes.scopes
                    .filter(_.scope.mode.isEmpty)
                    .groupBy(_.scope.datasetId)
                  val supportedDatasets = departureScopes.scopes
                    .filter(_.scope.mode.isEmpty)
                    .filter(scope =>
                      staticByDataset
                        .get(scope.scope.datasetId)
                        .exists(
                          _.exists(_.scope.networkId == scope.scope.networkId)
                        )
                    )
                    .map(_.scope.datasetId)
                    .toSet
                  val selected = staticByDataset
                    .get(stopValue.datasetId)
                    .flatMap(_.headOption)
                    .filter(_ =>
                      supportedDatasets.contains(stopValue.datasetId)
                    )
                  selected match
                    case None         => IO.pure(Left(ApiProblemKind.NotFound))
                    case Some(source) =>
                      val zone = source.metadata.datasets
                        .find(
                          _.id == stopValue.datasetId
                        )
                        .flatMap(_.timeZone)
                      zone match
                        case None =>
                          IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                        case Some(scheduleZone) =>
                          val until = from.plusSeconds(horizon.toLong * 60L)
                          val currentServiceDate =
                            from.atZone(scheduleZone).toLocalDate
                          val serviceDates = Vector(
                            currentServiceDate.minusDays(1),
                            currentServiceDate
                          )
                          val windows = serviceDates.flatMap { date =>
                            val serviceDay = ServiceDate
                              .from(date)
                              .toOption
                              .flatMap(value =>
                                ServiceDay.from(value, scheduleZone).toOption
                              )
                            val zeroSeconds =
                              ServiceTime.fromSeconds(0).toOption
                            serviceDay
                              .flatMap(day =>
                                zeroSeconds.flatMap(day.instantFor(_).toOption)
                              )
                              .flatMap { dayStart =>
                                val lowerDuration =
                                  java.time.Duration.between(dayStart, from)
                                val upperDuration =
                                  java.time.Duration.between(dayStart, until)
                                val lower = lowerDuration.getSeconds
                                val upper = upperDuration.getSeconds +
                                  (if upperDuration.getNano > 0 then 1L else 0L)
                                Option.when(
                                  upper >= 0 && lower >= 0 && upper >= lower
                                )(
                                  DepartureServiceWindow(
                                    stopValue.datasetId,
                                    stop,
                                    date,
                                    lower,
                                    upper
                                  )
                                )
                              }
                          }
                          if windows.isEmpty then
                            IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                          else
                            database.schedules
                              .publicDepartures(windows, limit)
                              .attempt
                              .flatMap {
                                case Left(_) =>
                                  IO.pure(
                                    Left(ApiProblemKind.EvidenceUnavailable)
                                  )
                                case Right(page)
                                    if page.activeVersions.isEmpty =>
                                  IO.pure(
                                    Left(ApiProblemKind.EvidenceUnavailable)
                                  )
                                case Right(page) =>
                                  val dayByDate = windows
                                    .flatMap(window =>
                                      ServiceDate
                                        .from(window.serviceDate)
                                        .toOption
                                        .flatMap(date =>
                                          ServiceDay
                                            .from(date, scheduleZone)
                                            .toOption
                                            .map(window.serviceDate -> _)
                                        )
                                    )
                                    .toMap
                                  val mapped = page.departures.traverse {
                                    departure =>
                                      dayByDate
                                        .get(departure.serviceDate)
                                        .toRight(
                                          ApiProblemKind.EvidenceUnavailable
                                        )
                                        .flatMap { serviceDay =>
                                          val departureAt = serviceDay
                                            .instantFor(
                                              departure.departureSeconds
                                            )
                                            .left
                                            .map(_ =>
                                              ApiProblemKind.EvidenceUnavailable
                                            )
                                          val endAt =
                                            departure.frequencyEndSeconds
                                              .traverse(time =>
                                                serviceDay
                                                  .instantFor(time)
                                                  .left
                                                  .map(_ =>
                                                    ApiProblemKind.EvidenceUnavailable
                                                  )
                                              )
                                          val tripId = PublicScopedId
                                            .encode(
                                              departure.versionId.datasetId.providerId,
                                              departure.versionId.datasetId,
                                              departure.tripId.value
                                            )
                                            .left
                                            .map(_ =>
                                              ApiProblemKind.EvidenceUnavailable
                                            )
                                          val routeId = PublicScopedId
                                            .encode(
                                              departure.versionId.datasetId.providerId,
                                              departure.versionId.datasetId,
                                              departure.routeId.value
                                            )
                                            .left
                                            .map(_ =>
                                              ApiProblemKind.EvidenceUnavailable
                                            )
                                          for
                                            time <- departureAt
                                            frequencyEnd <- endAt
                                            tripPublicId <- tripId
                                            routePublicId <- routeId
                                            _ <- Either.cond(
                                              !time.isBefore(from) && !time
                                                .isAfter(until),
                                              (),
                                              ApiProblemKind.EvidenceUnavailable
                                            )
                                            sourceScope <- staticByDataset
                                              .get(
                                                departure.versionId.datasetId
                                              )
                                              .flatMap(_.headOption)
                                              .toRight(
                                                ApiProblemKind.EvidenceUnavailable
                                              )
                                            source = sourceInfo(
                                              sourceScope,
                                              SourceNamespace.forDataset(
                                                departure.versionId.datasetId
                                              )
                                            )
                                            departureKey <- Either.cond(
                                              tripPublicId.length + 64 <= 512,
                                              s"$tripPublicId.${departure.serviceDate}.${departure.stopSequence}.${departure.frequencyWindowSequence.fold("scheduled")(_.toString)}",
                                              ApiProblemKind.EvidenceUnavailable
                                            )
                                          yield ApiDeparture(
                                            departureKey,
                                            departure.serviceDate.toString,
                                            time.toString,
                                            departure.departureSeconds.render,
                                            if departure.frequencySemantics.nonEmpty
                                            then "frequency_window"
                                            else "scheduled",
                                            frequencyEnd.map(_.toString),
                                            departure.frequencyHeadwaySeconds,
                                            departure.frequencySemantics,
                                            tripPublicId,
                                            routePublicId,
                                            departure.routeName,
                                            departure.routeShortName,
                                            transportModeName(
                                              departure.routeMode
                                            ),
                                            departure.pickupRule,
                                            source,
                                            departure.versionId.value,
                                            departure.publishedAt
                                              .map(_.toString)
                                          )
                                        }
                                  }
                                  mapped match
                                    case Left(problem) => IO.pure(Left(problem))
                                    case Right(values)
                                        if !departureResponseWithinBudget(
                                          values.sortBy(value =>
                                            (value.departureAt, value.id)
                                          ),
                                          page.activeVersions
                                        ) =>
                                      IO.pure(
                                        Left(ApiProblemKind.ResponseTooLarge)
                                      )
                                    case Right(values) =>
                                      IO.realTimeInstant.map(now =>
                                        Right(
                                          ApiDeparturePage(
                                            now.toString,
                                            regionId.value,
                                            from.toString,
                                            horizon,
                                            page.activeVersions.map {
                                              (date, version) =>
                                                s"${date.toString}:${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
                                            },
                                            "scheduled_only",
                                            values.sortBy(value =>
                                              (value.departureAt, value.id)
                                            ),
                                            page.hasMore
                                          )
                                        )
                                      )
                              }
              }
        }

  def alerts(
      regionId: RegionId,
      limit: Int,
      rawCursor: Option[String]
  ): IO[Either[ApiProblemKind, ApiAlertPage]] =
    if limit <= 0 || limit > 100 then
      IO.pure(Left(ApiProblemKind.InvalidParameter))
    else
      IO.realTimeInstant.flatMap { now =>
        capabilityScopes(regionId, TransitCapability.ServiceAlerts).flatMap {
          case Left(problem) => IO.pure(Left(problem))
          case Right(resolved) if resolved.status.availability != "available" =>
            IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
          case Right(resolved) if resolved.scopes.size > MaximumScopes =>
            IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
          case Right(resolved) =>
            val evidence = resolved.scopes.sortBy(_.scope.key)
            val scopeKeys = evidence.map(_.scope.key)
            decodeAlertCursor(rawCursor) match
              case Left(problem) => IO.pure(Left(problem))
              case Right(Some(decoded))
                  if decoded.regionId != regionId.value || decoded.scopeKeys != scopeKeys =>
                IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
              case Right(decoded) =>
                toFeedScopes(evidence) match
                  case Left(problem)     => IO.pure(Left(problem))
                  case Right(feedScopes) =>
                    val reads = evidence.zip(feedScopes).parTraverse {
                      case (source, feedScope) =>
                        val after =
                          decoded.flatMap(_.after.get(source.scope.key))
                        database.realtime
                          .readTypedCurrentSnapshotPage(
                            feedScope,
                            after,
                            limit + 1
                          )
                          .attempt
                          .map(result => (source, result))
                    }
                    reads.flatMap { results =>
                      results.collectFirst { case (_, Left(_)) => () } match
                        case Some(_) =>
                          IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                        case None =>
                          val pages = results.collect {
                            case (source, Right(page)) => source -> page
                          }
                          if pages.exists(_._2.feedState.isEmpty) then
                            IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                          else
                            val generations = pages.map { (source, page) =>
                              source.scope.key -> page.feedState.get.lastGenerationId
                            }
                            if decoded.exists(_.generations != generations) then
                              IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
                            else
                              val rows = pages
                                .flatMap { (source, page) =>
                                  page.values.map(state => (source, state))
                                }
                                .sortBy { (source, state) =>
                                  (source.scope.key, state.entityKey)
                                }
                              val decodedAlerts = rows.traverse {
                                (source, state) =>
                                  decodePublicAlert(
                                    state,
                                    source,
                                    regionId,
                                    now
                                  )
                                    .map(alert =>
                                      (source.scope.key, state.entityKey, alert)
                                    )
                              }
                              decodedAlerts match
                                case Left(problem) => IO.pure(Left(problem))
                                case Right(parsed) =>
                                  val active = parsed.collect {
                                    case (scopeKey, entityKey, Some(alert)) =>
                                      (scopeKey, entityKey, alert)
                                  }
                                  val selected = active.take(limit)
                                  val cutoff = selected.lastOption.map(item =>
                                    item._1 -> item._2
                                  )
                                  val hasMore = active.size > limit ||
                                    pages.exists(_._2.values.size >= limit + 1)
                                  val consumed = cutoff match
                                    case None => rows
                                    case Some((cutoffScope, cutoffEntity)) =>
                                      rows.filter { (source, state) =>
                                        source.scope.key < cutoffScope ||
                                        (source.scope.key == cutoffScope &&
                                          state.entityKey <= cutoffEntity)
                                      }
                                  val nextAfter = consumed
                                    .groupBy(_._1.scope.key)
                                    .view
                                    .mapValues(_.map(_._2.entityKey).max)
                                    .toMap
                                  val nextCursor = Option.when(hasMore)(
                                    encodeAlertCursor(
                                      AlertCursor(
                                        regionId.value,
                                        scopeKeys,
                                        generations,
                                        nextAfter
                                      )
                                    )
                                  )
                                  val alertValues = selected.map(_._3)
                                  val sourceSnapshots = pages.flatMap {
                                    (source, page) =>
                                      page.feedState.map(state =>
                                        ApiAlertSourceSnapshot(
                                          source.scope.providerId.value,
                                          source.scope.datasetId.value,
                                          source.scope.feedId.value,
                                          state.lastSnapshotReceivedAt.toString,
                                          state.lastSnapshotPublishedAt.map(
                                            _.toString
                                          ),
                                          state.updateMode,
                                          state.completeness
                                        )
                                      )
                                  }
                                  val sourceStatus =
                                    if sourceSnapshots.exists(
                                        _.completeness == "partial"
                                      )
                                    then "partial"
                                    else if active.isEmpty then "complete_empty"
                                    else "complete"
                                  if !alertResponseWithinBudget(
                                      alertValues,
                                      sourceSnapshots,
                                      nextCursor
                                    )
                                  then
                                    IO.pure(
                                      Left(ApiProblemKind.ResponseTooLarge)
                                    )
                                  else
                                    IO.pure(
                                      Right(
                                        ApiAlertPage(
                                          now.toString,
                                          regionId.value,
                                          sourceStatus,
                                          sourceSnapshots,
                                          alertValues,
                                          nextCursor
                                        )
                                      )
                                    )
                    }
        }
      }

  private def stopPage(
      regionId: RegionId,
      filterKey: String,
      limit: Int,
      rawCursor: Option[String],
      nearby: Option[(GeoPosition, NearbyRadius)],
      viewport: Option[BoundingBox],
      now: Instant
  ): IO[Either[ApiProblemKind, ApiStopPage]] =
    capabilityScopes(regionId, TransitCapability.StaticSchedule).flatMap {
      case Left(problem)   => IO.pure(Left(problem))
      case Right(resolved) =>
        val allScheduleScopes = resolved.scopes
        val scheduleScopes = resolved.scopes.filter(_.scope.mode.isEmpty)
        val byDataset = scheduleScopes.groupBy(_.scope.datasetId)
        val unsafeScopeCoverage =
          allScheduleScopes.exists(_.scope.mode.nonEmpty) ||
            byDataset.values.exists(_.map(_.scope.networkId).distinct.size != 1)
        val datasets = byDataset.keys.toVector.sortBy(dataset =>
          dataset.providerId.value + "|" + dataset.value
        )
        if unsafeScopeCoverage || datasets.isEmpty || datasets.size > MaximumScopes
        then
          IO.pure(
            Left(
              if resolved.status.availability == "unsupported" then
                ApiProblemKind.UnsupportedRequest
              else ApiProblemKind.EvidenceUnavailable
            )
          )
        else
          val serviceDate = now.atZone(PolandZone).toLocalDate
          val effectiveFilter =
            s"$filterKey|service-date=${serviceDate.toString}"
          decodeStopCursor(rawCursor) match
            case Left(problem) => IO.pure(Left(problem))
            case Right(Some(decoded))
                if decoded.regionId != regionId.value ||
                  decoded.filterKey != effectiveFilter =>
              IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
            case Right(decoded) =>
              val after = decoded.flatMap(_.after)
              val query = nearby match
                case Some((center, radius)) =>
                  database.schedules.publicNearbyStops(
                    datasets,
                    serviceDate,
                    center,
                    radius,
                    after,
                    limit
                  )
                case None =>
                  database.schedules.publicStopsInViewport(
                    datasets,
                    serviceDate,
                    viewport.get,
                    after,
                    limit
                  )
              query.attempt.flatMap {
                case Left(_) =>
                  IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                case Right(page) if page.activeVersions.isEmpty =>
                  IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
                case Right(page)
                    if decoded.exists(_.versions != page.activeVersions) =>
                  IO.pure(Left(ApiProblemKind.ObsoleteSnapshot))
                case Right(page) =>
                  val cursorAfter = page.stops.lastOption.map { row =>
                    StopPageKey(
                      row.versionId.datasetId.providerId,
                      row.versionId.datasetId,
                      row.stop.id
                    )
                  }
                  val nextCursor =
                    if page.hasMore then
                      cursorAfter.map(key =>
                        encodeStopCursor(
                          StopCursor(
                            regionId.value,
                            effectiveFilter,
                            page.activeVersions,
                            Some(key)
                          )
                        )
                      )
                    else None
                  val sourceByDataset = scheduleScopes
                    .groupBy(_.scope.datasetId)
                    .view
                    .mapValues(_.head)
                    .toMap
                  val mapped = page.stops.traverse { row =>
                    sourceByDataset
                      .get(row.versionId.datasetId)
                      .toRight(ApiProblemKind.EvidenceUnavailable)
                      .flatMap(source => toApiStop(row, regionId, source))
                  }
                  mapped match
                    case Left(problem) => IO.pure(Left(problem))
                    case Right(stops)
                        if !stopResponseWithinBudget(
                          stops,
                          page.activeVersions.map(version =>
                            s"${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
                          ),
                          nextCursor
                        ) =>
                      IO.pure(Left(ApiProblemKind.ResponseTooLarge))
                    case Right(stops) =>
                      IO.pure(
                        Right(
                          ApiStopPage(
                            now.toString,
                            regionId.value,
                            page.activeVersions.map(version =>
                              s"${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
                            ),
                            stops,
                            nextCursor,
                            Option.when(nearby.nonEmpty)(
                              "radius matches ordered by scoped stop ID; not nearest-first"
                            )
                          )
                        )
                      )
              }
    }

  private def capabilityScopes(
      regionId: RegionId,
      capability: TransitCapability
  ): IO[Either[ApiProblemKind, PublicCapabilityScopeSnapshot]] =
    catalog.capabilityScopes(regionId, capability).map {
      case Left(_)     => Left(ApiProblemKind.EvidenceUnavailable)
      case Right(None) => Left(ApiProblemKind.NotFound)
      case Right(Some(value))
          if value.scopes.isEmpty &&
            value.status.availability == "unsupported" =>
        Left(ApiProblemKind.UnsupportedRequest)
      case Right(Some(value)) if value.scopes.isEmpty =>
        Left(ApiProblemKind.EvidenceUnavailable)
      case Right(Some(value)) => Right(value)
    }

  private def toFeedScopes(
      evidence: Vector[PublicReadScopeEvidence]
  ): Either[ApiProblemKind, Vector[FeedSnapshotScope]] =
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
        .map(_ => ApiProblemKind.EvidenceUnavailable)
        .flatMap(
          FeedSnapshotScope
            .from(_)
            .left
            .map(_ => ApiProblemKind.EvidenceUnavailable)
        )
    }

  private def traverseVehicles(
      positions: Vector[LatestVehiclePosition],
      evidence: Vector[PublicReadScopeEvidence]
  ): Either[ApiProblemKind, Vector[ApiVehicle]] =
    positions.traverse { position =>
      Option(position.regionId).flatten
        .toRight(ApiProblemKind.EvidenceUnavailable)
        .flatMap(region => toApiVehicle(position, evidence, region))
    }

  private def toApiVehicle(
      position: LatestVehiclePosition,
      evidence: Vector[PublicReadScopeEvidence],
      regionId: RegionId
  ): Either[ApiProblemKind, ApiVehicle] =
    for
      networkId <- Option(position.networkId).flatten
        .toRight(ApiProblemKind.EvidenceUnavailable)
      source <- evidence
        .find(value =>
          value.scope.providerId == position.datasetId.providerId &&
            value.scope.datasetId == position.datasetId &&
            value.scope.feedId == position.feedId &&
            value.scope.namespace == position.vehicleId.namespace &&
            value.scope.regionId == regionId &&
            value.scope.networkId == networkId
        )
        .toRight(ApiProblemKind.EvidenceUnavailable)
      apiSource = sourceInfo(source, position.vehicleId.namespace)
      publicId <- PublicVehicleId
        .encode(position.vehicleId)
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
    yield ApiVehicle(
      publicId,
      regionId.value,
      networkId.value,
      position.vehicleId.value,
      apiSource,
      ApiCoordinate(
        position.position.longitude.value,
        position.position.latitude.value
      ),
      position.observedAt.toString,
      position.receivedAt.toString,
      position.publishedAt.map(_.toString),
      position.evidence.toString.toLowerCase(java.util.Locale.ROOT)
    )

  private def toApiStop(
      row: toolycity.persistence.VersionedScheduleStop,
      regionId: RegionId,
      scope: PublicReadScopeEvidence
  ): Either[ApiProblemKind, ApiStop] =
    val stop = row.stop
    for
      position <- Option(stop.position).flatten
        .toRight(ApiProblemKind.EvidenceUnavailable)
      publicId <- PublicStaticId
        .encode(
          row.versionId.datasetId.providerId,
          row.versionId.datasetId,
          stop.id.value
        )
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      parentAreaId <- stop.parentAreaId.traverse(parent =>
        PublicStaticId
          .encode(
            row.versionId.datasetId.providerId,
            row.versionId.datasetId,
            parent.value
          )
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
      )
    yield ApiStop(
      publicId,
      regionId.value,
      stop.id.value,
      sourceInfo(scope, SourceNamespace.forDataset(row.versionId.datasetId)),
      stop.name,
      ApiCoordinate(position.longitude.value, position.latitude.value),
      parentAreaId,
      stop.wheelchairBoarding.fold("unknown")(accessibilityName),
      row.versionId.value
    )

  private def toApiRoute(
      row: VersionedScheduleRoute,
      regionId: RegionId,
      scope: PublicReadScopeEvidence
  ): Either[ApiProblemKind, ApiRoute] =
    PublicScopedId
      .encode(
        row.versionId.datasetId.providerId,
        row.versionId.datasetId,
        row.route.id.value
      )
      .left
      .map(_ => ApiProblemKind.EvidenceUnavailable)
      .map { publicId =>
        ApiRoute(
          publicId,
          regionId.value,
          sourceInfo(
            scope,
            SourceNamespace.forDataset(row.versionId.datasetId)
          ),
          row.route.name,
          row.route.shortName,
          transportModeName(row.route.mode),
          row.agencyName,
          row.versionId.value,
          row.publishedAt.map(_.toString)
        )
      }

  private def decodePublicAlert(
      state: toolycity.persistence.RealtimeTypedCurrentState,
      source: PublicReadScopeEvidence,
      regionId: RegionId,
      now: Instant
  ): Either[ApiProblemKind, Option[ApiAlert]] =
    if !state.expiresAt.isAfter(now) then Right(None)
    else
      for
        json <- parser
          .parse(state.payload)
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        periodValues <- json.hcursor
          .get[Vector[Json]]("activePeriods")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        periods <- periodValues.traverse(parseAlertPeriod)
        textValues <- json.hcursor
          .get[Vector[Json]]("text")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        _ <- Either.cond(
          textValues.size <= 32,
          (),
          ApiProblemKind.ResponseTooLarge
        )
        texts <- textValues.traverse(parseAlertText)
        causeJson <- json.hcursor
          .get[Option[Json]]("cause")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        effectJson <- json.hcursor
          .get[Option[Json]]("effect")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        cause <- causeJson.traverse(alertCode)
        effect <- effectJson.traverse(alertCode)
        selectors <- json.hcursor
          .get[Option[Vector[Vector[Json]]]]("selectors")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        references = selectors.toVector.flatten.flatten.flatMap(target =>
          decodeAlertReference(target, source)
        )
        relevant = selectors.isEmpty || references.exists(_._2)
        idJson <- json.hcursor
          .get[Option[Json]]("sourceAlertId")
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
        publicId <- idJson
          .flatMap(value => publicAlertSourceId(value, source).toOption)
          .orElse(Some(stableAlertId(state, source)))
          .toRight(ApiProblemKind.EvidenceUnavailable)
        alert = ApiAlert(
          Some(publicId),
          regionId.value,
          sourceInfo(source, source.scope.namespace),
          cause,
          effect,
          texts,
          periods,
          references.collect { case (Some(reference), true) => reference },
          state.sourceObservedAt.map(_.toString),
          state.sourcePublishedAt.map(_.toString),
          state.sourceReceivedAt.toString,
          state.sourceQuality,
          state.revision,
          state.expiresAt.toString
        )
        isActive = periods.isEmpty || periods.exists { period =>
          val afterStart =
            period.start.forall(value => !now.isBefore(Instant.parse(value)))
          val beforeEnd =
            period.end.forall(value => !now.isAfter(Instant.parse(value)))
          afterStart && beforeEnd
        }
      yield Option.when(isActive && relevant)(alert)

  private def parseAlertPeriod(
      json: Json
  ): Either[ApiProblemKind, ApiAlertPeriod] =
    for
      startText <- json.hcursor
        .get[Option[String]]("start")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      endText <- json.hcursor
        .get[Option[String]]("end")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      start <- startText.traverse(value =>
        Either
          .catchNonFatal(Instant.parse(value))
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
      )
      end <- endText.traverse(value =>
        Either
          .catchNonFatal(Instant.parse(value))
          .left
          .map(_ => ApiProblemKind.EvidenceUnavailable)
      )
      _ <- Either.cond(
        !start.exists(first => end.exists(_.isBefore(first))),
        (),
        ApiProblemKind.EvidenceUnavailable
      )
    yield ApiAlertPeriod(start.map(_.toString), end.map(_.toString))

  private def parseAlertText(json: Json): Either[ApiProblemKind, ApiAlertText] =
    for
      role <- json.hcursor
        .get[String]("role")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      language <- json.hcursor
        .get[Option[String]]("language")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      value <- json.hcursor
        .get[String]("value")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      _ <- Either.cond(
        Set("header", "description", "text").contains(
          role
        ) && value.nonEmpty && value.length <= 16000,
        (),
        ApiProblemKind.ResponseTooLarge
      )
    yield ApiAlertText(role, language, value)

  private def alertCode(json: Json): Either[ApiProblemKind, String] =
    json.asString match
      case Some(value) if value.length <= 128 => Right(value)
      case Some(_) => Left(ApiProblemKind.ResponseTooLarge)
      case None    =>
        for
          kind <- json.hcursor
            .get[String]("kind")
            .left
            .map(_ => ApiProblemKind.EvidenceUnavailable)
          sourceCode <- json.hcursor
            .get[String]("sourceCode")
            .left
            .map(_ => ApiProblemKind.EvidenceUnavailable)
          _ <- Either.cond(
            kind == "other" && sourceCode.length <= 128,
            (),
            ApiProblemKind.ResponseTooLarge
          )
        yield s"other:$sourceCode"

  private def decodeAlertReference(
      target: Json,
      source: PublicReadScopeEvidence
  ): Option[(Option[ApiAlertReference], Boolean)] =
    val kind = target.hcursor.get[String]("kind").toOption
    kind.flatMap {
      case "network" =>
        target.hcursor.get[String]("id").toOption.map { id =>
          val matchesRegion = id == source.scope.networkId.value
          (
            Option.when(matchesRegion)(ApiAlertReference("network", Some(id))),
            matchesRegion
          )
        }
      case targetKind @ ("agency" | "route" | "stop") =>
        target.hcursor.get[Json]("id").toOption.flatMap { value =>
          val namespaceCursor = value.hcursor.downField("namespace")
          for
            namespaceKind <- namespaceCursor.get[String]("kind").toOption
            namespaceValue <- namespaceCursor.get[String]("value").toOption
            nativeId <- value.hcursor.get[String]("value").toOption
            dataset <- Option.when(
              namespaceKind == "dataset" && namespaceValue == source.scope.datasetId.value
            )(source.scope.datasetId)
            encoded <- PublicScopedId
              .encode(
                source.scope.providerId,
                dataset,
                nativeId
              )
              .toOption
          yield (Some(ApiAlertReference(targetKind, Some(encoded))), true)
        }
      case "trip" =>
        target.hcursor.get[Json]("reference").toOption.flatMap { reference =>
          val namespaceCursor = reference.hcursor.downField("namespace")
          val tripJson =
            reference.hcursor.get[Option[Json]]("tripId").toOption.flatten
          for
            namespaceKind <- namespaceCursor.get[String]("kind").toOption
            namespaceValue <- namespaceCursor.get[String]("value").toOption
            sourceTrip <- tripJson
            nativeId <- sourceTrip.hcursor.get[String]("value").toOption
            dataset <- Option.when(
              namespaceKind == "dataset" && namespaceValue == source.scope.datasetId.value
            )(source.scope.datasetId)
            encoded <- PublicScopedId
              .encode(source.scope.providerId, dataset, nativeId)
              .toOption
          yield (Some(ApiAlertReference("trip", Some(encoded))), true)
        }
      case _ => None
    }

  private def publicAlertSourceId(
      json: Json,
      source: PublicReadScopeEvidence
  ): Either[ApiProblemKind, String] =
    val namespaceCursor = json.hcursor.downField("namespace")
    for
      kind <- namespaceCursor
        .get[String]("kind")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      namespaceValue <- namespaceCursor
        .get[String]("value")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      nativeId <- json.hcursor
        .get[String]("value")
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
      _ <- Either.cond(
        kind == "dataset" && namespaceValue == source.scope.datasetId.value,
        (),
        ApiProblemKind.EvidenceUnavailable
      )
      value <- PublicScopedId
        .encode(source.scope.providerId, source.scope.datasetId, nativeId)
        .left
        .map(_ => ApiProblemKind.EvidenceUnavailable)
    yield value

  private def stableAlertId(
      state: toolycity.persistence.RealtimeTypedCurrentState,
      source: PublicReadScopeEvidence
  ): String =
    val digest = java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(state.entityKey.getBytes(StandardCharsets.UTF_8))
    val suffix = java.util.HexFormat.of().formatHex(digest)
    PublicScopedId
      .encode(
        source.scope.providerId,
        source.scope.datasetId,
        s"${source.scope.feedId.value}-$suffix"
      )
      .getOrElse(
        throw new IllegalStateException("alert identity could not be encoded")
      )

  private def alertResponseWithinBudget(
      alerts: Vector[ApiAlert],
      sources: Vector[ApiAlertSourceSnapshot],
      cursor: Option[String]
  ): Boolean =
    boundedUtf8Bytes(
      cursor.iterator ++ sources.iterator.flatMap(source =>
        Iterator(
          source.providerId,
          source.datasetId,
          source.feedId,
          source.receivedAt,
          source.publishedAt.orNull,
          source.updateMode,
          source.completeness
        )
      ) ++ alerts.iterator.flatMap(alert =>
        Iterator(
          alert.id.orNull,
          alert.regionId,
          alert.cause.orNull,
          alert.effect.orNull,
          alert.source.providerId,
          alert.source.datasetId,
          alert.source.feedId,
          alert.source.namespace,
          alert.source.attribution.orNull,
          alert.sourceObservedAt.orNull,
          alert.sourcePublishedAt.orNull,
          alert.sourceReceivedAt,
          alert.sourceQuality,
          alert.expiresAt
        ) ++ alert.texts.iterator.flatMap(text =>
          Iterator(text.role, text.language.orNull, text.value)
        ) ++ alert.activePeriods.iterator.flatMap(period =>
          Iterator(period.start.orNull, period.end.orNull)
        ) ++ alert.affectedReferences.iterator.flatMap(reference =>
          Iterator(reference.kind, reference.id.orNull)
        )
      ),
      256L + alerts.size.toLong * 640L +
        alerts.iterator.map(_.texts.size.toLong * 64L).sum
    )

  private def transportModeName(value: TransportMode): String = value match
    case TransportMode.Tram        => "tram"
    case TransportMode.Metro       => "metro"
    case TransportMode.Rail        => "rail"
    case TransportMode.Bus         => "bus"
    case TransportMode.Ferry       => "ferry"
    case TransportMode.CableCar    => "cable_car"
    case TransportMode.Gondola     => "gondola"
    case TransportMode.Funicular   => "funicular"
    case TransportMode.Trolleybus  => "trolleybus"
    case TransportMode.Other(code) => s"other:$code"
    case TransportMode.Unknown     => "unknown"

  private def routeResponseWithinBudget(
      routes: Vector[ApiRoute],
      versions: Vector[ScheduleVersionId],
      cursor: Option[String]
  ): Boolean =
    val initial = 256L + routes.size.toLong * 320L
    boundedUtf8Bytes(
      versions.iterator.map(version =>
        s"${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
      ) ++ cursor.iterator ++ routes.iterator.flatMap(route =>
        Iterator(
          route.id,
          route.regionId,
          route.name.orNull,
          route.number.orNull,
          route.mode,
          route.agencyName.orNull,
          route.source.providerId,
          route.source.datasetId,
          route.source.feedId,
          route.source.namespace,
          route.source.attribution.orNull,
          route.scheduleVersionId,
          route.publishedAt.orNull
        )
      ),
      initial
    )

  private def routeGeometryResponseWithinBudget(
      response: ApiRouteGeometry
  ): Boolean =
    val pointCount =
      response.variants.iterator.map(_.geometry.fold(0)(_.coordinates.size)).sum
    boundedUtf8Bytes(
      Iterator(
        response.regionId,
        response.routeId,
        response.scheduleVersionId
      ) ++
        response.variants.iterator.flatMap(variant =>
          Iterator(
            variant.variantId,
            variant.directionId.orNull,
            variant.shapeId.orNull,
            variant.geometryStatus
          )
        ),
      256L + pointCount.toLong * 32L
    )

  private def departureResponseWithinBudget(
      values: Vector[ApiDeparture],
      versions: Vector[(LocalDate, ScheduleVersionId)]
  ): Boolean =
    val initial = 256L + values.size.toLong * 480L
    boundedUtf8Bytes(
      versions.iterator.map { (date, version) =>
        s"$date:${version.datasetId.providerId.value}/${version.datasetId.value}/${version.value}"
      } ++ values.iterator.flatMap(value =>
        Iterator(
          value.id,
          value.serviceDate,
          value.departureAt,
          value.serviceTime,
          value.kind,
          value.frequencyEndAt.orNull,
          value.frequencySemantics.orNull,
          value.tripId,
          value.routeId,
          value.routeName.orNull,
          value.routeNumber.orNull,
          value.mode,
          value.pickupRule,
          value.source.providerId,
          value.source.datasetId,
          value.source.feedId,
          value.source.namespace,
          value.source.attribution.orNull,
          value.scheduleVersionId,
          value.publishedAt.orNull
        )
      ),
      initial
    )

  private def sourceInfo(
      evidence: PublicReadScopeEvidence,
      namespace: SourceNamespace
  ): ApiMobilitySource =
    val namespaceKind = namespace match
      case _: DatasetId           => "dataset"
      case _: IdentityAuthorityId => "authority"
    ApiMobilitySource(
      evidence.scope.providerId.value,
      evidence.scope.datasetId.value,
      evidence.scope.feedId.value,
      namespaceKind,
      namespace.value,
      evidence.attribution
    )

  private def accessibilityName(value: AccessibilityStatus): String =
    value match
      case AccessibilityStatus.Accessible          => "accessible"
      case AccessibilityStatus.NotAccessible       => "not_accessible"
      case AccessibilityStatus.InheritedFromParent => "inherited_from_parent"
      case AccessibilityStatus.Unknown             => "unknown"
      case AccessibilityStatus.Other(_)            => "other"

  private def vehicleResponseWithinBudget(values: Vector[ApiVehicle]): Boolean =
    val estimatedStructuralBytes = 256L + values.size.toLong * 320L
    boundedUtf8Bytes(
      values.iterator.flatMap { value =>
        Iterator(
          value.id,
          value.regionId,
          value.networkId,
          value.nativeId,
          value.source.providerId,
          value.source.datasetId,
          value.source.feedId,
          value.source.namespaceKind,
          value.source.namespace,
          value.source.attribution.orNull,
          value.observedAt,
          value.receivedAt,
          value.publishedAt.orNull,
          value.evidence
        )
      },
      estimatedStructuralBytes
    )

  private def vehicleSnapshot(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int,
      generation: PublicVehicleRegionGeneration
  ): Either[ApiProblemKind, ApiVehicleSnapshot] =
    val filter = s"${PublicSpatialRequest.viewportKey(bounds)};limit=$limit"
    traverseVehicles(generation.positions, generation.scopes).flatMap {
      vehicles =>
        val inViewport = vehicles
          .filter(vehicle =>
            vehicle.position.longitude >= bounds.west.value &&
              vehicle.position.longitude <= bounds.east.value &&
              vehicle.position.latitude >= bounds.south.value &&
              vehicle.position.latitude <= bounds.north.value
          )
          .sortBy(_.id)
        if inViewport.size > limit then Left(ApiProblemKind.ViewportTooDense)
        else if !vehicleResponseWithinBudget(inViewport) then
          Left(ApiProblemKind.ResponseTooLarge)
        else
          Right(
            ApiVehicleSnapshot(
              1,
              regionId.value,
              filter,
              vehicleSnapshotCursor(generation, filter),
              generation.capturedAt.toString,
              complete = true,
              status = "available",
              vehicles = inViewport
            )
          )
    }

  private def vehicleStreamBody(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int
  ): Stream[IO, String] =
    Stream.eval(Ref.of[IO, Option[SentVehicleSnapshot]](None)).flatMap {
      lastSent =>
        val updates = vehicleReadView
          .changes(regionId)
          .evalMap(_ => nextStreamFrame(regionId, bounds, limit, lastSent))
          .unNoneTerminate
          .unNone
        val heartbeats = Stream
          .awakeEvery[IO](15.seconds)
          .evalMap(_ =>
            IO.fromEither(
              ApiVehicleSseFrame
                .comment("keepalive")
                .left
                .map(message => new IllegalStateException(message))
            ).flatTap(frame =>
              IO(
                vehicleReadView.recordStreamEvent(
                  "heartbeat",
                  frame.getBytes(StandardCharsets.UTF_8).length
                )
              )
            )
          )
        updates.mergeHaltBoth(heartbeats)
    }

  private def nextStreamFrame(
      regionId: RegionId,
      bounds: BoundingBox,
      limit: Int,
      lastSent: Ref[IO, Option[SentVehicleSnapshot]]
  ): IO[Option[Option[String]]] =
    vehicleReadView.region(regionId).flatMap {
      case Left(_) =>
        IO(vehicleReadView.recordStreamEvent("resync_closed", 0)).as(None)
      case Right(generation) =>
        vehicleSnapshot(regionId, bounds, limit, generation) match
          case Left(_) =>
            IO(vehicleReadView.recordStreamEvent("resync_closed", 0)).as(None)
          case Right(snapshot) =>
            lastSent.get.flatMap {
              case None =>
                encodedVehicleEvent(
                  snapshot.snapshotCursor,
                  "snapshot",
                  snapshot.asJson.noSpaces
                ) match
                  case None        => IO.pure(None)
                  case Some(frame) =>
                    lastSent
                      .set(Some(sentVehicleSnapshot(snapshot)))
                      .flatTap(_ =>
                        IO(
                          vehicleReadView.recordStreamEvent(
                            "snapshot",
                            frame.getBytes(StandardCharsets.UTF_8).length
                          )
                        )
                      )
                      .as(Some(Some(frame)))
              case Some(previous) =>
                val newById = snapshot.vehicles.iterator
                  .map(value => value.id -> vehicleFingerprint(value))
                  .toMap
                if previous.fingerprints == newById then IO.pure(Some(None))
                else
                  val upserts = snapshot.vehicles.filter(value =>
                    previous.fingerprints
                      .get(value.id)
                      .forall(_ != newById(value.id))
                  )
                  val removed = previous.fingerprints.keysIterator
                    .filterNot(newById.contains)
                    .toVector
                  val delta = ApiVehicleDelta(
                    1,
                    regionId.value,
                    snapshot.filter,
                    previous.cursor,
                    snapshot.snapshotCursor,
                    snapshot.asOf,
                    upserts,
                    removed
                  )
                  encodedVehicleEvent(
                    delta.toCursor,
                    "delta",
                    delta.asJson.noSpaces
                  ) match
                    case None        => IO.pure(None)
                    case Some(frame) =>
                      lastSent
                        .set(Some(sentVehicleSnapshot(snapshot)))
                        .flatTap(_ =>
                          IO(
                            vehicleReadView.recordStreamEvent(
                              "delta",
                              frame.getBytes(StandardCharsets.UTF_8).length
                            )
                          )
                        )
                        .as(Some(Some(frame)))
            }
    }

  private def sentVehicleSnapshot(
      snapshot: ApiVehicleSnapshot
  ): SentVehicleSnapshot =
    SentVehicleSnapshot(
      snapshot.snapshotCursor,
      snapshot.vehicles.iterator
        .map(value => value.id -> vehicleFingerprint(value))
        .toMap
    )

  private def vehicleFingerprint(vehicle: ApiVehicle): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(vehicle.asJson.noSpaces.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString

  private def encodedVehicleEvent(
      id: String,
      event: String,
      json: String
  ): Option[String] =
    ApiVehicleSseFrame
      .event(id, event, json)
      .toOption
      .filter(frameWithinSseBudget)

  private def frameWithinSseBudget(frame: String): Boolean =
    frame != null && frame.getBytes(StandardCharsets.UTF_8).length <= 64 * 1024

  private def vehicleSnapshotCursor(
      generation: PublicVehicleRegionGeneration,
      filter: String
  ): String =
    val filterDigest = MessageDigest
      .getInstance("SHA-256")
      .digest(filter.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
    val payload = s"v1|${generation.epoch}|${generation.revision}|$filterDigest"
    Base64.getUrlEncoder
      .withoutPadding()
      .encodeToString(payload.getBytes(StandardCharsets.UTF_8))

  private def stopResponseWithinBudget(
      values: Vector[ApiStop],
      versions: Vector[String],
      cursor: Option[String]
  ): Boolean =
    val estimatedStructuralBytes = 256L + values.size.toLong * 384L
    boundedUtf8Bytes(
      versions.iterator ++ cursor.iterator ++ values.iterator.flatMap { value =>
        Iterator(
          value.id,
          value.regionId,
          value.nativeId,
          value.source.providerId,
          value.source.datasetId,
          value.source.feedId,
          value.source.namespaceKind,
          value.source.namespace,
          value.source.attribution.orNull,
          value.name.orNull,
          value.parentAreaId.orNull,
          value.accessibility,
          value.scheduleVersionId
        )
      },
      estimatedStructuralBytes
    )

  private def boundedUtf8Bytes(
      values: Iterator[String],
      initialBytes: Long
  ): Boolean =
    var total = initialBytes
    if total > MaximumPublicResponseBytes then false
    else
      while values.hasNext && total <= MaximumPublicResponseBytes do
        val value = values.next()
        if value != null then
          var offset = 0
          while offset < value.length && total <= MaximumPublicResponseBytes do
            val codePoint = value.codePointAt(offset)
            val increment =
              if codePoint <= 0x7f then 1L
              else if codePoint <= 0x7ff then 2L
              else if codePoint <= 0xffff then 3L
              else 4L
            total += increment
            offset += Character.charCount(codePoint)
      total <= MaximumPublicResponseBytes

  private final case class StopCursor(
      regionId: String,
      filterKey: String,
      versions: Vector[ScheduleVersionId],
      after: Option[StopPageKey]
  )

  private final case class RouteCursor(
      regionId: String,
      serviceDate: LocalDate,
      versions: Vector[ScheduleVersionId],
      after: Option[RoutePageKey]
  )

  private final case class AlertCursor(
      regionId: String,
      scopeKeys: Vector[String],
      generations: Vector[(String, String)],
      after: Map[String, String]
  )

  private def encodeRouteCursor(value: RouteCursor): String =
    val json = Json.obj(
      "region" -> Json.fromString(value.regionId),
      "serviceDate" -> Json.fromString(value.serviceDate.toString),
      "versions" -> Json.fromValues(
        value.versions.map(version =>
          Json.arr(
            Json.fromString(version.datasetId.providerId.value),
            Json.fromString(version.datasetId.value),
            Json.fromString(version.value)
          )
        )
      ),
      "after" -> value.after.fold(Json.Null)(key =>
        Json.arr(
          Json.fromString(key.providerId.value),
          Json.fromString(key.datasetId.value),
          Json.fromString(key.routeId.value)
        )
      )
    )
    PublicCursor.encode("r1.", json)

  private def decodeRouteCursor(
      raw: Option[String]
  ): Either[ApiProblemKind, Option[RouteCursor]] =
    raw.traverse { token =>
      PublicCursor
        .decode("r1.", token)
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
        .flatMap { json =>
          for
            region <- json.hcursor
              .get[String]("region")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            serviceDateText <- json.hcursor
              .get[String]("serviceDate")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            serviceDate <- Either
              .catchNonFatal(LocalDate.parse(serviceDateText))
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            versionsJson <- json.hcursor
              .get[Vector[Json]]("versions")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            versions <- versionsJson
              .traverse(parseVersion)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            afterJson <- json.hcursor
              .get[Option[Json]]("after")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            after <- afterJson
              .traverse(parseRouteKey)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            _ <- Either.cond(
              json.asObject.exists(
                _.keys.toSet == Set(
                  "region",
                  "serviceDate",
                  "versions",
                  "after"
                )
              ) &&
                versions.nonEmpty && versions.size <= MaximumScopes,
              (),
              ApiProblemKind.InvalidParameter
            )
          yield RouteCursor(region, serviceDate, versions, after)
        }
    }

  private def parseRouteKey(json: Json): Either[String, RoutePageKey] =
    for
      values <- json.asArray.toRight("cursor route key is not an array")
      _ <- Either.cond(
        values.size == 3,
        (),
        "cursor route key fields are invalid"
      )
      providerValue <- values(0).asString.toRight("cursor provider is invalid")
      datasetValue <- values(1).asString.toRight("cursor dataset is invalid")
      routeValue <- values(2).asString.toRight("cursor route is invalid")
      provider <- ProviderId.from(providerValue).left.map(_.message)
      dataset <- DatasetId.from(provider, datasetValue).left.map(_.message)
      route <- RouteId
        .from(SourceNamespace.forDataset(dataset), routeValue)
        .left
        .map(_.message)
    yield RoutePageKey(provider, dataset, route)

  private def encodeAlertCursor(value: AlertCursor): String =
    val json = Json.obj(
      "region" -> Json.fromString(value.regionId),
      "scopes" -> Json.fromValues(value.scopeKeys.map(Json.fromString)),
      "generations" -> Json.fromValues(value.generations.map {
        (scope, generation) =>
          Json.arr(Json.fromString(scope), Json.fromString(generation))
      }),
      "after" -> Json.fromValues(value.after.toVector.sortBy(_._1).map {
        (scope, key) =>
          Json.arr(Json.fromString(scope), Json.fromString(key))
      })
    )
    PublicCursor.encode("a1.", json)

  private def decodeAlertCursor(
      raw: Option[String]
  ): Either[ApiProblemKind, Option[AlertCursor]] =
    raw.traverse { token =>
      PublicCursor
        .decode("a1.", token)
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
        .flatMap { json =>
          for
            region <- json.hcursor
              .get[String]("region")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            scopes <- json.hcursor
              .get[Vector[String]]("scopes")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            generationsJson <- json.hcursor
              .get[Vector[Json]]("generations")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            generations <- generationsJson
              .traverse(parseCursorPair)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            afterJson <- json.hcursor
              .get[Vector[Json]]("after")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            afterPairs <- afterJson
              .traverse(parseCursorPair)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            _ <- Either.cond(
              json.asObject.exists(
                _.keys.toSet == Set("region", "scopes", "generations", "after")
              ) &&
                scopes.nonEmpty && scopes.size <= MaximumScopes &&
                scopes.distinct.size == scopes.size &&
                generations.map(_._1) == scopes &&
                generations.map(_._1).distinct.size == generations.size &&
                afterPairs.map(_._1).distinct.size == afterPairs.size &&
                afterPairs.forall((scope, key) =>
                  scopes.contains(scope) && key.nonEmpty && key.length <= 1024
                ),
              (),
              ApiProblemKind.InvalidParameter
            )
          yield AlertCursor(region, scopes, generations, afterPairs.toMap)
        }
    }

  private def parseCursorPair(json: Json): Either[String, (String, String)] =
    for
      values <- json.asArray.toRight("cursor pair is not an array")
      _ <- Either.cond(values.size == 2, (), "cursor pair has invalid length")
      first <- values(0).asString.toRight("cursor pair key is invalid")
      second <- values(1).asString.toRight("cursor pair value is invalid")
      _ <- Either.cond(
        first.nonEmpty && first.length <= 1024,
        (),
        "cursor pair key length is invalid"
      )
      _ <- Either.cond(
        second.nonEmpty && second.length <= 1024,
        (),
        "cursor pair value length is invalid"
      )
    yield first -> second

  private def encodeStopCursor(value: StopCursor): String =
    val json = Json.obj(
      "region" -> Json.fromString(value.regionId),
      "filter" -> Json.fromString(value.filterKey),
      "versions" -> Json.fromValues(
        value.versions.map(version =>
          Json.arr(
            Json.fromString(version.datasetId.providerId.value),
            Json.fromString(version.datasetId.value),
            Json.fromString(version.value)
          )
        )
      ),
      "after" -> value.after.fold(Json.Null)(key =>
        Json.arr(
          Json.fromString(key.providerId.value),
          Json.fromString(key.datasetId.value),
          Json.fromString(key.stopId.value)
        )
      )
    )
    PublicCursor.encode("c1.", json)

  private def decodeStopCursor(
      raw: Option[String]
  ): Either[ApiProblemKind, Option[StopCursor]] =
    raw.traverse { token =>
      PublicCursor
        .decode("c1.", token)
        .left
        .map(_ => ApiProblemKind.InvalidParameter)
        .flatMap { json =>
          for
            region <- json.hcursor
              .get[String]("region")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            filter <- json.hcursor
              .get[String]("filter")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            versionsJson <- json.hcursor
              .get[Vector[Json]]("versions")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            versions <- versionsJson
              .traverse(parseVersion)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            afterJson <- json.hcursor
              .get[Option[Json]]("after")
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            after <- afterJson
              .traverse(parseStopKey)
              .left
              .map(_ => ApiProblemKind.InvalidParameter)
            _ <- Either.cond(
              json.asObject.exists(
                _.keys.toSet == Set("region", "filter", "versions", "after")
              ) && versions.nonEmpty && versions.size <= MaximumScopes,
              (),
              ApiProblemKind.InvalidParameter
            )
          yield StopCursor(region, filter, versions, after)
        }
    }

  private def parseVersion(json: Json): Either[String, ScheduleVersionId] =
    for
      values <- json.asArray.toRight("cursor version is not an array")
      _ <- Either.cond(
        values.size == 3,
        (),
        "cursor version fields are invalid"
      )
      providerValue <- values(0).asString.toRight("cursor provider is invalid")
      datasetValue <- values(1).asString.toRight("cursor dataset is invalid")
      versionValue <- values(2).asString.toRight("cursor version is invalid")
      provider <- ProviderId.from(providerValue).left.map(_.message)
      dataset <- DatasetId.from(provider, datasetValue).left.map(_.message)
      version <- ScheduleVersionId
        .from(dataset, versionValue)
        .left
        .map(_.message)
    yield version

  private def parseStopKey(json: Json): Either[String, StopPageKey] =
    for
      values <- json.asArray.toRight("cursor stop key is not an array")
      _ <- Either.cond(
        values.size == 3,
        (),
        "cursor stop key fields are invalid"
      )
      providerValue <- values(0).asString.toRight("cursor provider is invalid")
      datasetValue <- values(1).asString.toRight("cursor dataset is invalid")
      stopValue <- values(2).asString.toRight("cursor stop is invalid")
      provider <- ProviderId.from(providerValue).left.map(_.message)
      dataset <- DatasetId.from(provider, datasetValue).left.map(_.message)
      stop <- StopId
        .from(SourceNamespace.forDataset(dataset), stopValue)
        .left
        .map(_.message)
    yield StopPageKey(provider, dataset, stop)

object PublicVehicleId:
  private val Prefix = "v1."
  private val MaximumLength = 512

  def encode(vehicleId: VehicleId): Either[String, String] =
    if vehicleId.asInstanceOf[AnyRef] == null then Left("vehicle id is missing")
    else
      val namespace = vehicleId.namespace
      val kind = namespace match
        case _: DatasetId           => "dataset"
        case _: IdentityAuthorityId => "authority"
      val json = Json.arr(
        Json.fromString(namespace.providerId.value),
        Json.fromString(kind),
        Json.fromString(namespace.value),
        Json.fromString(vehicleId.value)
      )
      val encoded = PublicCursor.encode(Prefix, json)
      Either.cond(
        encoded.length <= MaximumLength,
        encoded,
        "vehicle id is too long"
      )

  def parse(raw: String): Either[String, VehicleId] =
    for
      _ <- Either.cond(
        raw != null && raw.length <= MaximumLength,
        (),
        "vehicle id is too long"
      )
      json <- PublicCursor.decode(Prefix, raw)
      values <- json.asArray.toRight("vehicle id is not an array")
      _ <- Either.cond(values.size == 4, (), "vehicle id fields are invalid")
      providerValue <- values(0).asString.toRight("vehicle provider is invalid")
      kind <- values(1).asString.toRight("vehicle namespace kind is invalid")
      namespaceValue <- values(2).asString.toRight(
        "vehicle namespace is invalid"
      )
      vehicleValue <- values(3).asString.toRight("vehicle native id is invalid")
      provider <- ProviderId.from(providerValue).left.map(_.message)
      namespace <- kind match
        case "dataset" =>
          DatasetId
            .from(provider, namespaceValue)
            .left
            .map(_.message)
            .map(identity[SourceNamespace])
        case "authority" =>
          IdentityAuthorityId
            .from(provider, namespaceValue)
            .left
            .map(_.message)
            .map(identity[SourceNamespace])
        case _ => Left("vehicle namespace kind is invalid")
      vehicle <- VehicleId.from(namespace, vehicleValue).left.map(_.message)
      canonical <- encode(vehicle)
      _ <- Either.cond(canonical == raw, (), "vehicle id is not canonical")
    yield vehicle

object PublicStaticId:
  private val Prefix = "s1."
  private val MaximumLength = 512

  final case class Value(
      providerId: ProviderId,
      datasetId: DatasetId,
      stopId: StopId
  )

  def encode(
      providerId: ProviderId,
      datasetId: DatasetId,
      nativeId: String
  ): Either[String, String] =
    if providerId.asInstanceOf[AnyRef] == null ||
      datasetId.asInstanceOf[AnyRef] == null || nativeId == null ||
      datasetId.providerId != providerId
    then Left("static identity fields are invalid")
    else
      StopId
        .from(SourceNamespace.forDataset(datasetId), nativeId)
        .left
        .map(_.message)
        .map { stopId =>
          val json = Json.arr(
            Json.fromString(providerId.value),
            Json.fromString(datasetId.value),
            Json.fromString(stopId.value)
          )
          PublicCursor.encode(Prefix, json)
        }
        .flatMap(encoded =>
          Either.cond(
            encoded.length <= MaximumLength,
            encoded,
            "static id is too long"
          )
        )

  def parse(raw: String): Either[String, Value] =
    for
      _ <- Either.cond(
        raw != null && raw.length <= MaximumLength,
        (),
        "static id is too long"
      )
      json <- PublicCursor.decode(Prefix, raw)
      values <- json.asArray.toRight("static id is not an array")
      _ <- Either.cond(values.size == 3, (), "static id fields are invalid")
      providerValue <- values(0).asString.toRight("static provider is invalid")
      datasetValue <- values(1).asString.toRight("static dataset is invalid")
      stopValue <- values(2).asString.toRight("static stop is invalid")
      provider <- ProviderId.from(providerValue).left.map(_.message)
      dataset <- DatasetId.from(provider, datasetValue).left.map(_.message)
      stop <- StopId
        .from(SourceNamespace.forDataset(dataset), stopValue)
        .left
        .map(_.message)
      result = Value(provider, dataset, stop)
      canonical <- encode(provider, dataset, stop.value)
      _ <- Either.cond(canonical == raw, (), "static id is not canonical")
    yield result

private object PublicCursor:
  private val Encoder = Base64.getUrlEncoder.withoutPadding()
  private val Decoder = Base64.getUrlDecoder
  private val MaximumLength = 8192

  def encode(prefix: String, value: Json): String =
    prefix + Encoder.encodeToString(
      value.noSpaces.getBytes(StandardCharsets.UTF_8)
    )

  def decode(prefix: String, raw: String): Either[String, Json] =
    if raw == null || raw.length > MaximumLength || !raw.startsWith(prefix) then
      Left("cursor token is invalid")
    else
      val encoded = raw.substring(prefix.length)
      for
        bytes <- scala.util
          .Try(Decoder.decode(encoded))
          .toEither
          .left
          .map(_ => "cursor encoding is invalid")
        text = new String(bytes, StandardCharsets.UTF_8)
        json <- parser.parse(text).left.map(_ => "cursor JSON is invalid")
        _ <- Either.cond(
          encode(prefix, json) == raw,
          (),
          "cursor encoding is not canonical"
        )
      yield json

object PublicSpatialRequest:
  private val MaximumViewportWidth = 20.0
  private val MaximumViewportHeight = 12.0
  private val MaximumViewportArea = 160.0
  val DefaultLimit = 100
  val MaximumLimit = 500
  val MaximumStreamLimit = 100
  val DefaultNearbyRadiusMetres = 1000.0

  def viewport(raw: String): Either[String, BoundingBox] =
    for
      parts <- Option(raw)
        .filter(_.length <= 256)
        .toRight("viewport is invalid")
        .map(_.split(",", -1).toVector)
      _ <- Either.cond(
        parts.size == 4,
        (),
        "viewport must have four coordinates"
      )
      westValue <- number(parts(0))
      southValue <- number(parts(1))
      eastValue <- number(parts(2))
      northValue <- number(parts(3))
      west <- Longitude.from(westValue).left.map(_.message)
      south <- Latitude.from(southValue).left.map(_.message)
      east <- Longitude.from(eastValue).left.map(_.message)
      north <- Latitude.from(northValue).left.map(_.message)
      _ <- Either.cond(
        westValue < eastValue && southValue < northValue,
        (),
        "viewport is degenerate or inverted"
      )
      width = eastValue - westValue
      height = northValue - southValue
      _ <- Either.cond(
        width <= MaximumViewportWidth && height <= MaximumViewportHeight && width * height <= MaximumViewportArea,
        (),
        "viewport exceeds the supported spatial area"
      )
      bounds <- BoundingBox.from(south, west, north, east).left.map(_.message)
    yield bounds

  def nearby(
      longitudeRaw: String,
      latitudeRaw: String,
      radiusRaw: Option[String]
  ): Either[String, (GeoPosition, NearbyRadius)] =
    for
      longitudeValue <- number(longitudeRaw)
      latitudeValue <- number(latitudeRaw)
      position <- GeoPosition
        .from(latitudeValue, longitudeValue)
        .toEither
        .left
        .map(_.head.message)
      radiusValue <- radiusRaw
        .traverse(number)
        .map(_.getOrElse(DefaultNearbyRadiusMetres))
      radius <- NearbyRadius.fromMetres(radiusValue).left.map(_.message)
    yield position -> radius

  def limit(raw: Option[String]): Either[String, Int] =
    raw match
      case None        => Right(DefaultLimit)
      case Some(value) =>
        value.toIntOption
          .filter(number => number > 0 && number <= MaximumLimit)
          .toRight("limit must be between 1 and 500")

  def streamLimit(raw: Option[String]): Either[String, Int] =
    limit(raw).flatMap(value =>
      Either.cond(
        value <= MaximumStreamLimit,
        value,
        "stream limit must be between 1 and 100"
      )
    )

  def cursor(raw: Option[String]): Either[String, Option[String]] =
    raw match
      case None                                                  => Right(None)
      case Some(value) if value.length <= 8192 && value.nonEmpty =>
        Right(Some(value))
      case _ => Left("cursor is invalid")

  def viewportKey(bounds: BoundingBox): String =
    s"bbox=${java.lang.Double.toString(bounds.west.value)},${java.lang.Double.toString(bounds.south.value)},${java.lang.Double.toString(bounds.east.value)},${java.lang.Double.toString(bounds.north.value)}"

  def nearbyKey(center: GeoPosition, radius: NearbyRadius): String =
    s"nearby=${java.lang.Double.toString(center.longitude.value)},${java.lang.Double.toString(center.latitude.value)},${java.lang.Double.toString(radius.metres)}"

  private def number(raw: String): Either[String, Double] =
    if raw == null || raw.isEmpty || raw.length > 64 then
      Left("number is invalid")
    else
      scala.util
        .Try(java.lang.Double.parseDouble(raw))
        .toEither
        .left
        .map(_ => "number is invalid")
        .flatMap(value =>
          Either.cond(
            java.lang.Double.isFinite(value),
            value,
            "number must be finite"
          )
        )
