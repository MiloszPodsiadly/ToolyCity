package toolycity.api.catalog

import cats.effect.IO
import cats.syntax.all.*
import ciris.env
import toolycity.domain.*

final case class PublicReadScope private (
    providerId: ProviderId,
    datasetId: DatasetId,
    feedId: FeedId,
    namespace: SourceNamespace,
    capability: TransitCapability,
    regionId: RegionId,
    networkId: NetworkId,
    mode: Option[TransportMode]
):
  def key: String =
    val namespaceKind = namespace match
      case _: DatasetId           => "dataset"
      case _: IdentityAuthorityId => "authority"
    val modeCode = mode.fold("-")(PublicReadScope.modeCode)
    s"${providerId.value}|${datasetId.value}|${feedId.value}|$namespaceKind|${namespace.value}|${PublicReadScope.capabilityCode(capability)}|${regionId.value}|${networkId.value}|$modeCode"

object PublicReadScope:
  private val MaximumIdLength = 63

  def from(
      providerId: ProviderId,
      datasetId: DatasetId,
      feedId: FeedId,
      namespace: SourceNamespace,
      capability: TransitCapability,
      regionId: RegionId,
      networkId: NetworkId,
      mode: Option[TransportMode] = None
  ): Either[String, PublicReadScope] =
    val fields = Vector(
      providerId,
      datasetId,
      feedId,
      namespace,
      capability,
      regionId,
      networkId
    )
    if fields.exists(_ == null) || mode == null || mode.exists(_ == null) then
      Left("public read scope fields must be present")
    else if datasetId.providerId != providerId || feedId.providerId != providerId ||
      namespace.providerId != providerId
    then Left("public read scope provider ownership is inconsistent")
    else if mode.exists {
        case TransportMode.Other(_) | TransportMode.Unknown => true
        case _                                              => false
      }
    then Left("public read scope mode is not canonical")
    else
      Right(
        PublicReadScope(
          providerId,
          datasetId,
          feedId,
          namespace,
          capability,
          regionId,
          networkId,
          mode
        )
      )

  def parse(raw: String): Either[String, PublicReadScope] =
    val parts = Option(raw).toVector.flatMap(_.split("\\|", -1).toVector)
    if parts.size != 9 || parts.exists(_.isEmpty) then
      Left("public read scope must contain nine canonical fields")
    else
      for
        providerId <- ProviderId
          .from(parts(0))
          .leftMap(_ => "invalid provider id")
        datasetId <- DatasetId
          .from(providerId, parts(1))
          .leftMap(_ => "invalid dataset id")
        feedId <- FeedId
          .from(providerId, parts(2))
          .leftMap(_ => "invalid feed id")
        namespace <- parseNamespace(providerId, parts(3), parts(4))
        capability <- parseCapability(parts(5))
        regionId <- RegionId.from(parts(6)).leftMap(_ => "invalid region id")
        networkId <- NetworkId.from(parts(7)).leftMap(_ => "invalid network id")
        mode <- parseMode(parts(8))
        scope <- from(
          providerId,
          datasetId,
          feedId,
          namespace,
          capability,
          regionId,
          networkId,
          mode
        )
        _ <- Either.cond(
          scope.key == raw,
          scope,
          "public read scope is not canonical"
        )
      yield scope

  private def parseNamespace(
      providerId: ProviderId,
      kind: String,
      value: String
  ): Either[String, SourceNamespace] =
    kind match
      case "dataset" =>
        DatasetId
          .from(providerId, value)
          .leftMap(_ => "invalid dataset namespace")
          .map(identity[SourceNamespace])
      case "authority" =>
        IdentityAuthorityId
          .from(providerId, value)
          .leftMap(_ => "invalid identity authority namespace")
          .map(identity[SourceNamespace])
      case _ => Left("invalid namespace kind")

  private def parseCapability(
      value: String
  ): Either[String, TransitCapability] =
    val capability = value match
      case "static_schedule"   => Some(TransitCapability.StaticSchedule)
      case "vehicle_positions" => Some(TransitCapability.VehiclePositions)
      case "trip_updates"      => Some(TransitCapability.TripUpdates)
      case "service_alerts"    => Some(TransitCapability.ServiceAlerts)
      case "route_geometry"    => Some(TransitCapability.RouteGeometry)
      case "stop_departures"   => Some(TransitCapability.StopDepartures)
      case "vehicle_occupancy" => Some(TransitCapability.VehicleOccupancy)
      case _                   => None
    capability.toRight("invalid capability")

  private def parseMode(value: String): Either[String, Option[TransportMode]] =
    val mode = value match
      case "-"          => Some(None)
      case "tram"       => Some(Some(TransportMode.Tram))
      case "metro"      => Some(Some(TransportMode.Metro))
      case "rail"       => Some(Some(TransportMode.Rail))
      case "bus"        => Some(Some(TransportMode.Bus))
      case "ferry"      => Some(Some(TransportMode.Ferry))
      case "cable_car"  => Some(Some(TransportMode.CableCar))
      case "gondola"    => Some(Some(TransportMode.Gondola))
      case "funicular"  => Some(Some(TransportMode.Funicular))
      case "trolleybus" => Some(Some(TransportMode.Trolleybus))
      case _            => None
    mode.toRight("invalid mode")

  private[catalog] def capabilityCode(value: TransitCapability): String =
    value match
      case TransitCapability.StaticSchedule   => "static_schedule"
      case TransitCapability.VehiclePositions => "vehicle_positions"
      case TransitCapability.TripUpdates      => "trip_updates"
      case TransitCapability.ServiceAlerts    => "service_alerts"
      case TransitCapability.RouteGeometry    => "route_geometry"
      case TransitCapability.StopDepartures   => "stop_departures"
      case TransitCapability.VehicleOccupancy => "vehicle_occupancy"

  private[catalog] def modeCode(value: TransportMode): String =
    value match
      case TransportMode.Tram       => "tram"
      case TransportMode.Metro      => "metro"
      case TransportMode.Rail       => "rail"
      case TransportMode.Bus        => "bus"
      case TransportMode.Ferry      => "ferry"
      case TransportMode.CableCar   => "cable_car"
      case TransportMode.Gondola    => "gondola"
      case TransportMode.Funicular  => "funicular"
      case TransportMode.Trolleybus => "trolleybus"
      case TransportMode.Other(_)   => "other"
      case TransportMode.Unknown    => "unknown"

final case class PublicReadPolicy private (scopes: Set[PublicReadScope]):
  def allows(scope: PublicReadScope): Boolean = scopes.contains(scope)

  def authorizes(
      metadata: ProviderMetadata,
      scope: PublicReadScope,
      purpose: AdmissionPurpose
  ): Boolean =
    metadata != null && scope != null && purpose == AdmissionPurpose.Production &&
      metadata.providerId == scope.providerId &&
      metadata.certification == ProviderCertification.Verified &&
      allows(scope) &&
      metadata
        .admitSourceScope(
          scope.feedId,
          scope.datasetId,
          scope.namespace,
          scope.capability,
          Some(scope.regionId),
          Some(scope.networkId),
          scope.mode,
          purpose
        )
        .isRight

object PublicReadPolicy:
  private val MaximumScopes = 64

  val disabled: PublicReadPolicy = new PublicReadPolicy(Set.empty)

  def from(scopes: Vector[PublicReadScope]): Either[String, PublicReadPolicy] =
    if scopes == null || scopes.exists(_ == null) then
      Left("public read policy scopes must be present")
    else if scopes.size > MaximumScopes then
      Left("public read policy exceeds its bounded scope limit")
    else if scopes.distinct.size != scopes.size then
      Left("public read policy contains duplicate scopes")
    else Right(new PublicReadPolicy(scopes.toSet))

  def parse(raw: String): Either[String, PublicReadPolicy] =
    if raw == null then Left("public read policy must be present")
    else if raw.isEmpty then Right(disabled)
    else
      val tokens = raw.split(";", -1).toVector
      if tokens.exists(_.isEmpty) then
        Left("public read policy contains an empty scope")
      else tokens.traverse(PublicReadScope.parse).flatMap(from)

  def load: IO[PublicReadPolicy] =
    env("TOOLYCITY_PUBLIC_READ_SCOPES")
      .default("")
      .load[IO]
      .flatMap(raw =>
        IO.fromEither(parse(raw).leftMap(new IllegalArgumentException(_)))
      )
