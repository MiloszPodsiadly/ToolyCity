package toolycity.api.mobility

import io.circe.{Decoder, Encoder}
import io.circe.syntax.*
import java.nio.charset.StandardCharsets
import java.util.Base64
import sttp.tapir.Schema
import toolycity.domain.{DatasetId, ProviderId, SourceNamespace}

final case class ApiRoute(
    id: String,
    regionId: String,
    source: ApiMobilitySource,
    name: Option[String],
    number: Option[String],
    mode: String,
    agencyName: Option[String],
    scheduleVersionId: String,
    publishedAt: Option[String]
) derives Schema

object ApiRoute:
  given Encoder[ApiRoute] = Encoder.forProduct9(
    "id",
    "regionId",
    "source",
    "name",
    "number",
    "mode",
    "agencyName",
    "scheduleVersionId",
    "publishedAt"
  )(value =>
    (
      value.id,
      value.regionId,
      value.source,
      value.name,
      value.number,
      value.mode,
      value.agencyName,
      value.scheduleVersionId,
      value.publishedAt
    )
  )
  given Decoder[ApiRoute] = Decoder.forProduct9(
    "id",
    "regionId",
    "source",
    "name",
    "number",
    "mode",
    "agencyName",
    "scheduleVersionId",
    "publishedAt"
  )(ApiRoute.apply)

final case class ApiRoutePage(
    asOf: String,
    regionId: String,
    scheduleVersions: Vector[String],
    routes: Vector[ApiRoute],
    nextCursor: Option[String]
) derives Schema

object ApiRoutePage:
  given Encoder[ApiRoutePage] = Encoder.forProduct5(
    "asOf",
    "regionId",
    "scheduleVersions",
    "routes",
    "nextCursor"
  )(value =>
    (
      value.asOf,
      value.regionId,
      value.scheduleVersions,
      value.routes,
      value.nextCursor
    )
  )
  given Decoder[ApiRoutePage] = Decoder.forProduct5(
    "asOf",
    "regionId",
    "scheduleVersions",
    "routes",
    "nextCursor"
  )(ApiRoutePage.apply)

final case class ApiLineString(
    typeName: String,
    coordinates: Vector[ApiCoordinate]
) derives Schema

object ApiLineString:
  given Encoder[ApiLineString] = Encoder.forProduct2("type", "coordinates")(
    value => (value.typeName, value.coordinates)
  )
  given Decoder[ApiLineString] = Decoder.forProduct2("type", "coordinates")(
    ApiLineString.apply
  )

final case class ApiRouteVariant(
    variantId: String,
    directionId: Option[String],
    shapeId: Option[String],
    geometry: Option[ApiLineString],
    geometryStatus: String
) derives Schema

object ApiRouteVariant:
  given Encoder[ApiRouteVariant] = Encoder.forProduct5(
    "variantId",
    "directionId",
    "shapeId",
    "geometry",
    "geometryStatus"
  )(value =>
    (
      value.variantId,
      value.directionId,
      value.shapeId,
      value.geometry,
      value.geometryStatus
    )
  )
  given Decoder[ApiRouteVariant] = Decoder.forProduct5(
    "variantId",
    "directionId",
    "shapeId",
    "geometry",
    "geometryStatus"
  )(ApiRouteVariant.apply)

final case class ApiRouteGeometry(
    regionId: String,
    routeId: String,
    scheduleVersionId: String,
    publishedAt: Option[String],
    variants: Vector[ApiRouteVariant]
) derives Schema

object ApiRouteGeometry:
  given Encoder[ApiRouteGeometry] = Encoder.forProduct5(
    "regionId",
    "routeId",
    "scheduleVersionId",
    "publishedAt",
    "variants"
  )(value =>
    (
      value.regionId,
      value.routeId,
      value.scheduleVersionId,
      value.publishedAt,
      value.variants
    )
  )
  given Decoder[ApiRouteGeometry] = Decoder.forProduct5(
    "regionId",
    "routeId",
    "scheduleVersionId",
    "publishedAt",
    "variants"
  )(ApiRouteGeometry.apply)

final case class ApiDeparture(
    id: String,
    serviceDate: String,
    departureAt: String,
    serviceTime: String,
    kind: String,
    frequencyEndAt: Option[String],
    headwaySeconds: Option[Long],
    frequencySemantics: Option[String],
    tripId: String,
    routeId: String,
    routeName: Option[String],
    routeNumber: Option[String],
    mode: String,
    pickupRule: String,
    source: ApiMobilitySource,
    scheduleVersionId: String,
    publishedAt: Option[String]
) derives Schema

object ApiDeparture:
  given Encoder[ApiDeparture] = Encoder.forProduct17(
    "id",
    "serviceDate",
    "departureAt",
    "serviceTime",
    "kind",
    "frequencyEndAt",
    "headwaySeconds",
    "frequencySemantics",
    "tripId",
    "routeId",
    "routeName",
    "routeNumber",
    "mode",
    "pickupRule",
    "source",
    "scheduleVersionId",
    "publishedAt"
  )(value =>
    (
      value.id,
      value.serviceDate,
      value.departureAt,
      value.serviceTime,
      value.kind,
      value.frequencyEndAt,
      value.headwaySeconds,
      value.frequencySemantics,
      value.tripId,
      value.routeId,
      value.routeName,
      value.routeNumber,
      value.mode,
      value.pickupRule,
      value.source,
      value.scheduleVersionId,
      value.publishedAt
    )
  )
  given Decoder[ApiDeparture] = Decoder.forProduct17(
    "id",
    "serviceDate",
    "departureAt",
    "serviceTime",
    "kind",
    "frequencyEndAt",
    "headwaySeconds",
    "frequencySemantics",
    "tripId",
    "routeId",
    "routeName",
    "routeNumber",
    "mode",
    "pickupRule",
    "source",
    "scheduleVersionId",
    "publishedAt"
  )(ApiDeparture.apply)

final case class ApiDeparturePage(
    asOf: String,
    regionId: String,
    from: String,
    horizonMinutes: Int,
    scheduleVersions: Vector[String],
    status: String,
    departures: Vector[ApiDeparture],
    hasMore: Boolean
) derives Schema

object ApiDeparturePage:
  given Encoder[ApiDeparturePage] = Encoder.forProduct8(
    "asOf",
    "regionId",
    "from",
    "horizonMinutes",
    "scheduleVersions",
    "status",
    "departures",
    "hasMore"
  )(value =>
    (
      value.asOf,
      value.regionId,
      value.from,
      value.horizonMinutes,
      value.scheduleVersions,
      value.status,
      value.departures,
      value.hasMore
    )
  )
  given Decoder[ApiDeparturePage] = Decoder.forProduct8(
    "asOf",
    "regionId",
    "from",
    "horizonMinutes",
    "scheduleVersions",
    "status",
    "departures",
    "hasMore"
  )(ApiDeparturePage.apply)

final case class ApiAlertText(
    role: String,
    language: Option[String],
    value: String
) derives Schema

object ApiAlertText:
  given Encoder[ApiAlertText] =
    Encoder.forProduct3("role", "language", "value")(value =>
      (value.role, value.language, value.value)
    )
  given Decoder[ApiAlertText] =
    Decoder.forProduct3("role", "language", "value")(
      ApiAlertText.apply
    )

final case class ApiAlertPeriod(start: Option[String], end: Option[String])
    derives Schema

object ApiAlertPeriod:
  given Encoder[ApiAlertPeriod] =
    Encoder.forProduct2("start", "end")(value => (value.start, value.end))
  given Decoder[ApiAlertPeriod] = Decoder.forProduct2("start", "end")(
    ApiAlertPeriod.apply
  )

final case class ApiAlertReference(kind: String, id: Option[String])
    derives Schema

object ApiAlertReference:
  given Encoder[ApiAlertReference] =
    Encoder.forProduct2("kind", "id")(value => (value.kind, value.id))
  given Decoder[ApiAlertReference] = Decoder.forProduct2("kind", "id")(
    ApiAlertReference.apply
  )

final case class ApiAlert(
    id: Option[String],
    regionId: String,
    source: ApiMobilitySource,
    cause: Option[String],
    effect: Option[String],
    texts: Vector[ApiAlertText],
    activePeriods: Vector[ApiAlertPeriod],
    affectedReferences: Vector[ApiAlertReference],
    sourceObservedAt: Option[String],
    sourcePublishedAt: Option[String],
    sourceReceivedAt: String,
    sourceQuality: String,
    projectionRevision: Long,
    expiresAt: String
) derives Schema

object ApiAlert:
  given Encoder[ApiAlert] = Encoder.forProduct14(
    "id",
    "regionId",
    "source",
    "cause",
    "effect",
    "texts",
    "activePeriods",
    "affectedReferences",
    "sourceObservedAt",
    "sourcePublishedAt",
    "sourceReceivedAt",
    "sourceQuality",
    "projectionRevision",
    "expiresAt"
  )(value =>
    (
      value.id,
      value.regionId,
      value.source,
      value.cause,
      value.effect,
      value.texts,
      value.activePeriods,
      value.affectedReferences,
      value.sourceObservedAt,
      value.sourcePublishedAt,
      value.sourceReceivedAt,
      value.sourceQuality,
      value.projectionRevision,
      value.expiresAt
    )
  )
  given Decoder[ApiAlert] = Decoder.forProduct14(
    "id",
    "regionId",
    "source",
    "cause",
    "effect",
    "texts",
    "activePeriods",
    "affectedReferences",
    "sourceObservedAt",
    "sourcePublishedAt",
    "sourceReceivedAt",
    "sourceQuality",
    "projectionRevision",
    "expiresAt"
  )(ApiAlert.apply)

final case class ApiAlertPage(
    asOf: String,
    regionId: String,
    sourceStatus: String,
    sourceSnapshots: Vector[ApiAlertSourceSnapshot],
    alerts: Vector[ApiAlert],
    nextCursor: Option[String]
) derives Schema

object ApiAlertPage:
  given Encoder[ApiAlertPage] = Encoder.forProduct6(
    "asOf",
    "regionId",
    "sourceStatus",
    "sourceSnapshots",
    "alerts",
    "nextCursor"
  )(value =>
    (
      value.asOf,
      value.regionId,
      value.sourceStatus,
      value.sourceSnapshots,
      value.alerts,
      value.nextCursor
    )
  )
  given Decoder[ApiAlertPage] = Decoder.forProduct6(
    "asOf",
    "regionId",
    "sourceStatus",
    "sourceSnapshots",
    "alerts",
    "nextCursor"
  )(ApiAlertPage.apply)

final case class ApiAlertSourceSnapshot(
    providerId: String,
    datasetId: String,
    feedId: String,
    receivedAt: String,
    publishedAt: Option[String],
    updateMode: String,
    completeness: String
) derives Schema

object ApiAlertSourceSnapshot:
  given Encoder[ApiAlertSourceSnapshot] = Encoder.forProduct7(
    "providerId",
    "datasetId",
    "feedId",
    "receivedAt",
    "publishedAt",
    "updateMode",
    "completeness"
  )(value =>
    (
      value.providerId,
      value.datasetId,
      value.feedId,
      value.receivedAt,
      value.publishedAt,
      value.updateMode,
      value.completeness
    )
  )
  given Decoder[ApiAlertSourceSnapshot] = Decoder.forProduct7(
    "providerId",
    "datasetId",
    "feedId",
    "receivedAt",
    "publishedAt",
    "updateMode",
    "completeness"
  )(ApiAlertSourceSnapshot.apply)

object PublicScopedId:
  private val Prefix = "p1."
  private val MaximumLength = 512

  final case class Value(
      providerId: ProviderId,
      datasetId: DatasetId,
      nativeId: String
  )

  def encode(
      providerId: ProviderId,
      datasetId: DatasetId,
      nativeId: String
  ): Either[String, String] =
    if providerId.asInstanceOf[AnyRef] == null ||
      datasetId.asInstanceOf[AnyRef] == null || nativeId == null ||
      datasetId.providerId != providerId || nativeId.isEmpty || nativeId.length > 256
    then Left("scoped identity fields are invalid")
    else
      val json = io.circe.Json.arr(
        io.circe.Json.fromString(providerId.value),
        io.circe.Json.fromString(datasetId.value),
        io.circe.Json.fromString(nativeId)
      )
      val encoded = Prefix + Base64.getUrlEncoder
        .withoutPadding()
        .encodeToString(
          json.noSpaces.getBytes(StandardCharsets.UTF_8)
        )
      Either.cond(
        encoded.length <= MaximumLength,
        encoded,
        "scoped identity is too long"
      )

  def parse(raw: String): Either[String, Value] =
    if raw == null || raw.length > MaximumLength || !raw.startsWith(Prefix) then
      Left("scoped identity is invalid")
    else
      for
        bytes <-
          try Right(Base64.getUrlDecoder.decode(raw.substring(Prefix.length)))
          catch
            case _: IllegalArgumentException =>
              Left("scoped identity encoding is invalid")
        json <- io.circe.parser
          .parse(new String(bytes, StandardCharsets.UTF_8))
          .left
          .map(_.message)
        values <- json.asArray.toRight("scoped identity must be an array")
        _ <- Either.cond(
          values.size == 3,
          (),
          "scoped identity fields are invalid"
        )
        providerValue <- values(0).asString.toRight(
          "provider identity is invalid"
        )
        datasetValue <- values(1).asString.toRight(
          "dataset identity is invalid"
        )
        nativeId <- values(2).asString.toRight("native identity is invalid")
        provider <- ProviderId.from(providerValue).left.map(_.message)
        dataset <- DatasetId.from(provider, datasetValue).left.map(_.message)
        canonical <- encode(provider, dataset, nativeId)
        _ <- Either.cond(
          canonical == raw,
          (),
          "scoped identity is not canonical"
        )
      yield Value(provider, dataset, nativeId)
