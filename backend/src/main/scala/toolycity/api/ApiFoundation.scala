package toolycity.api

import cats.data.OptionT
import cats.effect.{IO, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Stream
import io.circe.{Decoder, Encoder, Json, Printer}
import io.circe.syntax.*
import org.http4s.{HttpRoutes, Request, Response, Status}
import org.http4s.circe.CirceEntityEncoder.*
import org.http4s.dsl.io.*
import org.typelevel.ci.CIString
import sttp.apispec.openapi.circe.*
import sttp.model.StatusCode
import sttp.tapir.*
import sttp.tapir.docs.openapi.OpenAPIDocsInterpreter
import sttp.tapir.json.circe.*
import sttp.tapir.server.http4s.Http4sServerInterpreter
import java.util.UUID
import scala.concurrent.duration.FiniteDuration
import toolycity.api.catalog.{
  ApiProviderCatalog,
  ApiRegionCapabilities,
  ApiRegionCatalog,
  CatalogEvidenceFailure,
  PublicCatalogService
}
import toolycity.api.mobility.{
  ApiAlertPage,
  ApiDeparturePage,
  ApiRouteGeometry,
  ApiRoutePage,
  ApiStopPage,
  ApiVehicle,
  ApiVehicleSnapshot,
  PublicVehicleReadView,
  PublicMobilityReader,
  PublicSpatialRequest
}
import sttp.capabilities.fs2.Fs2Streams
import toolycity.Database
import toolycity.ApiGatewayConfig
import toolycity.RuntimeMetrics
import toolycity.domain.RegionId

final case class ApiEnvelope[A](data: A, requestId: String) derives Schema

object ApiEnvelope:
  given [A: Encoder]: Encoder[ApiEnvelope[A]] =
    Encoder.forProduct2("data", "requestId")(value =>
      (value.data, value.requestId)
    )

  given [A: Decoder]: Decoder[ApiEnvelope[A]] =
    Decoder.forProduct2("data", "requestId")(ApiEnvelope.apply[A])

final case class ApiIndex(apiVersion: String, openApi: String) derives Schema

object ApiIndex:
  given Encoder[ApiIndex] =
    Encoder.forProduct2("apiVersion", "openApi")(value =>
      (value.apiVersion, value.openApi)
    )

  given Decoder[ApiIndex] =
    Decoder.forProduct2("apiVersion", "openApi")(ApiIndex.apply)

enum ApiProblemKind(
    val code: String,
    val status: Int,
    val message: String
):
  case InvalidRequestId
      extends ApiProblemKind(
        "invalid_request_id",
        400,
        "X-Request-Id must contain 1 to 64 ASCII letters, digits, dots, underscores or hyphens."
      )
  case InvalidParameter
      extends ApiProblemKind(
        "invalid_parameter",
        400,
        "A request parameter is invalid."
      )
  case NotFound
      extends ApiProblemKind(
        "not_found",
        404,
        "The requested API resource was not found."
      )
  case ObsoleteSnapshot
      extends ApiProblemKind(
        "obsolete_snapshot",
        409,
        "The requested snapshot is no longer current."
      )
  case UnsupportedRequest
      extends ApiProblemKind(
        "unsupported_request",
        422,
        "The request is valid but cannot be served."
      )
  case ViewportTooDense
      extends ApiProblemKind(
        "viewport_too_dense",
        422,
        "The viewport contains more current vehicles than the response limit; narrow the viewport."
      )
  case CapacityExceeded
      extends ApiProblemKind(
        "read_capacity_exceeded",
        503,
        "The complete current vehicle population exceeds the supported regional read capacity."
      )
  case ResponseTooLarge
      extends ApiProblemKind(
        "response_too_large",
        422,
        "The result exceeds the bounded public response size; lower the limit or narrow the spatial filter."
      )
  case RateLimited
      extends ApiProblemKind(
        "rate_limited",
        429,
        "The request limit has been reached."
      )
  case EvidenceUnavailable
      extends ApiProblemKind(
        "evidence_unavailable",
        503,
        "Required service evidence is temporarily unavailable."
      )

final case class ApiProblem(
    code: String,
    status: Int,
    message: String,
    requestId: String
) derives Schema

object ApiProblem:
  def from(kind: ApiProblemKind, requestId: String): ApiProblem =
    ApiProblem(kind.code, kind.status, kind.message, requestId)

  given Encoder[ApiProblem] =
    Encoder.forProduct4("code", "status", "message", "requestId")(value =>
      (value.code, value.status, value.message, value.requestId)
    )

  given Decoder[ApiProblem] =
    Decoder.forProduct4("code", "status", "message", "requestId")(
      ApiProblem.apply
    )

object ApiFoundation:
  private val ApiVersion = "v1"
  private val IndexPath = "/api/v1"
  private val OpenApiPath = "/api/v1/openapi.json"
  private val RequestIdHeader = CIString("X-Request-Id")
  private val RequestIdPattern = "[A-Za-z0-9._-]{1,64}".r
  private val badRequestVariant =
    oneOfVariantValueMatcher(StatusCode.BadRequest, jsonBody[ApiProblem]) {
      case problem: ApiProblem
          if problem.status == StatusCode.BadRequest.code =>
        true
      case _ => false
    }
  private val notFoundVariant =
    oneOfVariantValueMatcher(StatusCode.NotFound, jsonBody[ApiProblem]) {
      case problem: ApiProblem if problem.status == StatusCode.NotFound.code =>
        true
      case _ => false
    }
  private val conflictVariant =
    oneOfVariantValueMatcher(StatusCode.Conflict, jsonBody[ApiProblem]) {
      case problem: ApiProblem if problem.status == StatusCode.Conflict.code =>
        true
      case _ => false
    }
  private val unsupportedVariant =
    oneOfVariantValueMatcher(
      StatusCode.UnprocessableEntity,
      jsonBody[ApiProblem]
    ) {
      case problem: ApiProblem
          if problem.status == StatusCode.UnprocessableEntity.code =>
        true
      case _ => false
    }
  private val rateLimitedVariant =
    oneOfVariantValueMatcher(StatusCode.TooManyRequests, jsonBody[ApiProblem]) {
      case problem: ApiProblem
          if problem.status == StatusCode.TooManyRequests.code =>
        true
      case _ => false
    }
  private val unavailableVariant =
    oneOfVariantValueMatcher(
      StatusCode.ServiceUnavailable,
      jsonBody[ApiProblem]
    ) {
      case problem: ApiProblem
          if problem.status == StatusCode.ServiceUnavailable.code =>
        true
      case _ => false
    }
  private val badRequestOutput = oneOf[ApiProblem](badRequestVariant)
  private val mobilityErrorOutput = oneOf[ApiProblem](
    badRequestVariant,
    notFoundVariant,
    conflictVariant,
    unsupportedVariant,
    rateLimitedVariant,
    unavailableVariant
  )
  private val catalogErrorOutput =
    oneOf[ApiProblem](badRequestVariant, unavailableVariant)
  private val regionCapabilitiesErrorOutput =
    oneOf[ApiProblem](badRequestVariant, notFoundVariant, unavailableVariant)
  private val indexEndpoint =
    endpoint.get
      .in("api" / "v1")
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiIndex]])
      .errorOut(header[String]("X-Request-Id").and(badRequestOutput))
      .name("getApiIndex")
      .summary("API version and contract location")
      .description("Returns the implemented versioned API entry point.")

  private val openApiEndpoint =
    endpoint.get
      .in("api" / "v1" / "openapi.json")
      .out(jsonBody[Json])
      .name("getOpenApiDocument")
      .summary("Generated OpenAPI contract")

  private val regionsEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions")
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiRegionCatalog]])
      .errorOut(header[String]("X-Request-Id").and(catalogErrorOutput))
      .name("listRegions")
      .summary("List supported mobility regions and current status")

  private val regionCapabilitiesEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId"))
      .in("capabilities")
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiRegionCapabilities]])
      .errorOut(
        header[String]("X-Request-Id").and(regionCapabilitiesErrorOutput)
      )
      .name("getRegionCapabilities")
      .summary("Get declared and available region capabilities")

  private val providerStatusEndpoint =
    endpoint.get
      .in("api" / "v1" / "status" / "providers")
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiProviderCatalog]])
      .errorOut(header[String]("X-Request-Id").and(catalogErrorOutput))
      .name("listProviderStatuses")
      .summary("List current managed provider status")

  private val vehiclesEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId") / "vehicles")
      .in(
        query[String]("bbox").description(
          "west,south,east,north in WGS84 longitude/latitude order; finite, nondegenerate, antimeridian unsupported; maximum 20 degrees wide, 12 degrees high and 160 square degrees"
        )
      )
      .in(
        query[Option[String]]("limit").description(
          "Maximum complete response rows, 1 to 500; default 100"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(header[String]("Cache-Control"))
      .out(jsonBody[ApiEnvelope[ApiVehicleSnapshot]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listVehiclesInViewport")
      .summary("Return a complete current vehicle viewport snapshot")

  private val vehicleEndpoint =
    endpoint.get
      .in(
        "api" / "v1" / "regions" / path[String]("regionId") / "vehicles" / path[
          String
        ]("vehicleId").description(
          "Canonical URL-safe namespaced vehicle identifier returned by the vehicles endpoint"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(header[String]("Cache-Control"))
      .out(jsonBody[ApiEnvelope[ApiVehicle]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("getVehicle")
      .summary("Read a current namespaced vehicle position")

  private val vehicleStreamEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId") / "stream")
      .in(
        query[String]("bbox").description(
          "west,south,east,north in WGS84 longitude/latitude order"
        )
      )
      .in(query[Option[String]]("limit").description("1 to 100; default 100"))
      .in(
        header[Option[String]]("Last-Event-ID")
          .description(
            "Bounded opaque resume hint; reconnects always receive a complete snapshot"
          )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(header[String]("Cache-Control"))
      .out(header[String]("X-Accel-Buffering"))
      .out(streamTextBody(Fs2Streams[IO])(CodecFormat.TextEventStream()))
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("streamVehicles")
      .summary("Stream versioned vehicle snapshots and exact deltas")
      .description(
        "SSE v1 events are snapshot, delta, and resync_required. Snapshot data uses ApiVehicleSnapshot; delta data uses ApiVehicleDelta; every reconnect begins with a complete snapshot."
      )

  private val stopsEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId") / "stops")
      .in(
        query[String]("bbox").description(
          "west,south,east,north in WGS84 longitude/latitude order; finite, nondegenerate, antimeridian unsupported; maximum 20 degrees wide, 12 degrees high and 160 square degrees"
        )
      )
      .in(
        query[Option[String]]("limit").description(
          "Maximum page rows, 1 to 500; default 100"
        )
      )
      .in(
        query[Option[String]]("cursor").description(
          "Canonical URL-safe cursor up to 8192 characters, bound to region, filter, service date and active schedule versions"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiStopPage]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listStopsInViewport")
      .summary("Return a bounded active schedule stop page")

  private val nearbyStopsEndpoint =
    endpoint.get
      .in(
        "api" / "v1" / "regions" / path[String]("regionId") / "stops" / "nearby"
      )
      .in(
        query[String]("lon").description(
          "WGS84 longitude from -180 through 180"
        )
      )
      .in(
        query[String]("lat").description("WGS84 latitude from -90 through 90")
      )
      .in(
        query[Option[String]]("radius").description(
          "Radius in metres, default 1000, maximum 50000"
        )
      )
      .in(
        query[Option[String]]("limit").description(
          "Maximum page rows, 1 to 500; default 100"
        )
      )
      .in(
        query[Option[String]]("cursor").description(
          "Canonical URL-safe cursor up to 8192 characters, bound to region, filter, service date and active schedule versions"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiStopPage]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listNearbyStops")
      .summary("Return bounded radius matches ordered by stable stop identity")

  private val routesEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId") / "routes")
      .in(
        query[Option[String]]("limit").description(
          "Maximum page rows, 1 to 500; default 100"
        )
      )
      .in(
        query[Option[String]]("cursor").description(
          "Canonical URL-safe cursor bound to region, service date and active schedule versions"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiRoutePage]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listRoutes")
      .summary("Return a bounded page of current published routes")

  private val routeGeometryEndpoint =
    endpoint.get
      .in(
        "api" / "v1" / "regions" / path[String]("regionId") / "routes" /
          path[String]("routeId").description(
            "Canonical provider and dataset scoped route ID"
          ) /
          "geometry"
      )
      .in(query[Option[String]]("direction"))
      .in(query[Option[String]]("shape"))
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiRouteGeometry]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("getRouteGeometry")
      .summary("Return authorized actual route shape variants")

  private val departuresEndpoint =
    endpoint.get
      .in(
        "api" / "v1" / "regions" / path[String]("regionId") / "stops" /
          path[String]("stopId").description(
            "Canonical provider and dataset scoped stop ID"
          ) /
          "departures"
      )
      .in(
        query[String]("from").description(
          "RFC3339 timestamp with an explicit UTC offset"
        )
      )
      .in(
        query[Option[String]]("horizonMinutes").description(
          "1 to 120; default 60"
        )
      )
      .in(query[Option[String]]("limit").description("1 to 100; default 50"))
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiDeparturePage]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listStopDepartures")
      .summary("Return bounded scheduled departures and frequency windows")

  private val alertsEndpoint =
    endpoint.get
      .in("api" / "v1" / "regions" / path[String]("regionId") / "alerts")
      .in(
        query[Option[String]]("limit").description(
          "Maximum page rows, 1 to 100; default 50"
        )
      )
      .in(
        query[Option[String]]("cursor").description(
          "Canonical bounded cursor tied to current alert generations"
        )
      )
      .in(header[Option[String]]("X-Request-Id"))
      .out(header[String]("X-Request-Id"))
      .out(jsonBody[ApiEnvelope[ApiAlertPage]])
      .errorOut(header[String]("X-Request-Id").and(mobilityErrorOutput))
      .name("listServiceAlerts")
      .summary("Return a bounded page of current authorized service alerts")

  private[api] def openApiDocument(includeCatalog: Boolean): Json =
    val endpoints =
      if includeCatalog then
        List(
          indexEndpoint,
          regionsEndpoint,
          regionCapabilitiesEndpoint,
          providerStatusEndpoint,
          vehiclesEndpoint,
          vehicleEndpoint,
          vehicleStreamEndpoint,
          stopsEndpoint,
          nearbyStopsEndpoint,
          routesEndpoint,
          routeGeometryEndpoint,
          departuresEndpoint,
          alertsEndpoint,
          openApiEndpoint
        )
      else List(indexEndpoint, openApiEndpoint)
    OpenAPIDocsInterpreter()
      .toOpenAPI(
        endpoints,
        "ToolyCity Mobility API",
        "1.0.0"
      )
      .asJson

  def resource(
      requestIdGenerator: () => String = () => UUID.randomUUID().toString
  ): Resource[IO, HttpRoutes[IO]] =
    ApiRequestAdmission
      .resource(ApiGatewayConfig.defaults)
      .evalMap(admission =>
        IO.delay(
          routes(
            requestIdGenerator,
            openApiDocument(false),
            None,
            admission,
            None
          )
        )
      )

  def withCatalog(
      database: Database,
      catalog: PublicCatalogService,
      config: ApiGatewayConfig,
      metrics: Option[RuntimeMetrics],
      requestIdGenerator: () => String = () => UUID.randomUUID().toString
  ): Resource[IO, HttpRoutes[IO]] =
    val (boundedViewConcurrency, boundedScheduleConcurrency) =
      publicPoolConcurrency(database.maxPoolSize, config)
    val boundedConfig = config.copy(
      maxConcurrentRegionReads = boundedViewConcurrency
    )
    for
      scheduleReadSlots <- Resource.eval(
        Semaphore[IO](boundedScheduleConcurrency.toLong)
      )
      vehicleReadView <- PublicVehicleReadView.resource(
        database,
        catalog,
        boundedConfig,
        metrics
      )
      admission <- ApiRequestAdmission.resource(config)
      routes <- Resource.eval(
        IO.delay(
          routes(
            requestIdGenerator,
            openApiDocument(true),
            Some(catalog),
            admission,
            metrics,
            Some(
              new PublicMobilityReader(
                database,
                catalog,
                vehicleReadView,
                scheduleReadSlots
              )
            )
          )
        )
      )
    yield routes

  private[api] def publicPoolConcurrency(
      maxPoolSize: Int,
      config: ApiGatewayConfig
  ): (Int, Int) =
    val publicPoolBudget = (maxPoolSize / 2).max(1)
    val boundedViewConcurrency = config.maxConcurrentRegionReads
      .min((publicPoolBudget - 1).max(1))
    val boundedScheduleConcurrency = config.maxConcurrentScheduleReads
      .min((publicPoolBudget - boundedViewConcurrency).max(0))
    require(
      boundedViewConcurrency > 0 && boundedScheduleConcurrency > 0,
      "database pool is too small to reserve public read capacity for both vehicle views and scheduled data"
    )
    boundedViewConcurrency -> boundedScheduleConcurrency

  private[api] def routes(
      requestIdGenerator: () => String,
      document: Json,
      catalog: Option[PublicCatalogService],
      admission: ApiRequestAdmission,
      metrics: Option[RuntimeMetrics],
      mobilityReader: Option[PublicMobilityReader] = None
  ): HttpRoutes[IO] =
    val indexRoutes = Http4sServerInterpreter[IO]().toRoutes(
      indexEndpoint.serverLogic[IO] { candidate =>
        resolveRequestId(candidate, requestIdGenerator) match
          case Left(problem)    => IO.pure(Left(errorOutput(problem)))
          case Right(requestId) =>
            IO.pure(
              Right(
                (
                  requestId,
                  ApiEnvelope(
                    ApiIndex(ApiVersion, OpenApiPath),
                    requestId
                  )
                )
              )
            )
      }
    )
    val openApiRoutes = Http4sServerInterpreter[IO]().toRoutes(
      openApiEndpoint.serverLogicSuccess[IO](_ => IO.pure(document))
    )
    val catalogRoutes = catalog.fold(HttpRoutes.empty[IO]) { service =>
      regionRoutes(requestIdGenerator, service) <+>
        providerStatusRoutes(requestIdGenerator, service) <+>
        mobilityReader.fold(HttpRoutes.empty[IO])(
          mobilityRoutes(requestIdGenerator, _)
        )
    }
    val allRoutes = indexRoutes <+> openApiRoutes <+> catalogRoutes <+>
      fallbackRoutes(requestIdGenerator)
    protect(allRoutes, requestIdGenerator, admission, metrics)

  private def protect(
      routes: HttpRoutes[IO],
      requestIdGenerator: () => String,
      admission: ApiRequestAdmission,
      metrics: Option[RuntimeMetrics]
  ): HttpRoutes[IO] =
    org.http4s.HttpRoutes[IO] { request =>
      if !isVersionedApiPath(request) then routes(request)
      else
        OptionT(
          admission.request(request.remoteAddr.map(_.toString)).use {
            case false =>
              val candidate = request.headers.headers
                .find(_.name == RequestIdHeader)
                .map(_.value)
              resolveRequestId(candidate, requestIdGenerator) match
                case Left(problem) =>
                  renderProblem(problem, problem.requestId).map(Some(_))
                case Right(requestId) =>
                  renderProblem(
                    ApiProblem.from(ApiProblemKind.RateLimited, requestId),
                    requestId
                  ).map(response => Some(withRetryAfter(response)))
            case true =>
              IO.monotonic.flatMap { started =>
                routes(request).value
                  .flatMap { result =>
                    IO.monotonic.flatMap { ended =>
                      val endpoint = apiEndpointName(request)
                      val status = result.fold(404)(_.status.code)
                      val recordRequest = metrics.traverse_(value =>
                        IO(
                          value.apiRequest(
                            endpoint,
                            status,
                            (ended - started).toNanos
                          )
                        )
                      )
                      val response = result.map(withRetryAfter)
                      recordRequest *> response.traverse { value =>
                        instrumentResponseBody(
                          value,
                          endpoint,
                          started,
                          metrics
                        )
                      }
                    }
                  }
              }
          }
        )
    }

  private def instrumentResponseBody(
      response: Response[IO],
      endpoint: String,
      requestStartedAt: FiniteDuration,
      metrics: Option[RuntimeMetrics]
  ): IO[Response[IO]] =
    if endpoint == "vehicle_stream" then IO.pure(response)
    else
      metrics match
        case None        => IO.pure(response)
        case Some(value) =>
          for
            firstChunkRecorded <- Ref.of[IO, Boolean](false)
            emittedBytes <- Ref.of[IO, Long](0L)
            body = Stream.eval(IO.monotonic).flatMap { bodyStartedAt =>
              response.body.chunks
                .evalTap { chunk =>
                  if chunk.isEmpty then IO.unit
                  else
                    emittedBytes.update(_ + chunk.size.toLong) *>
                      firstChunkRecorded.getAndSet(true).flatMap {
                        case true  => IO.unit
                        case false =>
                          IO.monotonic.flatMap { emittedAt =>
                            IO(
                              value.apiResponseFirstChunk(
                                endpoint,
                                (emittedAt - requestStartedAt).toNanos
                              )
                            )
                          }
                      }
                }
                .onFinalize(
                  IO.monotonic.flatMap { finishedAt =>
                    emittedBytes.get.flatMap(bytes =>
                      IO(
                        value.apiResponseBodyTerminated(
                          endpoint,
                          (finishedAt - bodyStartedAt).toNanos,
                          bytes
                        )
                      )
                    )
                  }
                )
                .unchunks
            }
          yield response.withBodyStream(body)

  private[api] def withRetryAfter(response: Response[IO]): Response[IO] =
    if response.status.code == ApiProblemKind.RateLimited.status then
      response.putHeaders(
        org.http4s.Header.Raw(CIString("Retry-After"), "1")
      )
    else response

  private def apiEndpointName(request: Request[IO]): String =
    val path = request.uri.path.renderString
    if path == "/api/v1" then "index"
    else if path == "/api/v1/openapi.json" then "openapi"
    else if path == "/api/v1/regions" then "regions"
    else if path.matches("/api/v1/regions/[^/]+/capabilities") then
      "region_capabilities"
    else if path == "/api/v1/status/providers" then "provider_status"
    else if path.matches("/api/v1/regions/[^/]+/vehicles") then "vehicles"
    else if path.matches("/api/v1/regions/[^/]+/vehicles/[^/]+") then
      "vehicle_detail"
    else if path.matches("/api/v1/regions/[^/]+/stream") then "vehicle_stream"
    else if path.matches("/api/v1/regions/[^/]+/stops") then "stops"
    else if path.matches("/api/v1/regions/[^/]+/stops/nearby") then
      "nearby_stops"
    else if path.matches("/api/v1/regions/[^/]+/routes") then "routes"
    else if path.matches("/api/v1/regions/[^/]+/routes/[^/]+/geometry") then
      "route_geometry"
    else if path.matches("/api/v1/regions/[^/]+/stops/[^/]+/departures") then
      "departures"
    else if path.matches("/api/v1/regions/[^/]+/alerts") then "alerts"
    else "other"

  private def regionRoutes(
      requestIdGenerator: () => String,
      catalog: PublicCatalogService
  ): HttpRoutes[IO] =
    val regions = Http4sServerInterpreter[IO]().toRoutes(
      regionsEndpoint.serverLogic[IO] { candidate =>
        resolveRequestId(candidate, requestIdGenerator) match
          case Left(problem)    => IO.pure(Left(errorOutput(problem)))
          case Right(requestId) =>
            catalog.snapshot.map {
              case Right(snapshot) =>
                Right((requestId, ApiEnvelope(snapshot.regions, requestId)))
              case Left(CatalogEvidenceFailure.Unavailable) =>
                Left(
                  errorOutput(
                    ApiProblem.from(
                      ApiProblemKind.EvidenceUnavailable,
                      requestId
                    )
                  )
                )
            }
      }
    )
    val capabilities = Http4sServerInterpreter[IO]().toRoutes(
      regionCapabilitiesEndpoint.serverLogic[IO] { (rawRegionId, candidate) =>
        resolveRequestId(candidate, requestIdGenerator) match
          case Left(problem)    => IO.pure(Left(errorOutput(problem)))
          case Right(requestId) =>
            RegionId.from(rawRegionId) match
              case Left(_) =>
                IO.pure(
                  Left(
                    errorOutput(
                      ApiProblem.from(
                        ApiProblemKind.InvalidParameter,
                        requestId
                      )
                    )
                  )
                )
              case Right(regionId) =>
                catalog.snapshot.map {
                  case Left(CatalogEvidenceFailure.Unavailable) =>
                    Left(
                      errorOutput(
                        ApiProblem.from(
                          ApiProblemKind.EvidenceUnavailable,
                          requestId
                        )
                      )
                    )
                  case Right(snapshot) =>
                    snapshot.capabilitiesByRegion.get(regionId.value) match
                      case Some(value) =>
                        Right((requestId, ApiEnvelope(value, requestId)))
                      case None =>
                        Left(
                          errorOutput(
                            ApiProblem.from(ApiProblemKind.NotFound, requestId)
                          )
                        )
                }
      }
    )
    regions <+> capabilities

  private def mobilityRoutes(
      requestIdGenerator: () => String,
      reader: PublicMobilityReader
  ): HttpRoutes[IO] =
    val vehicles = Http4sServerInterpreter[IO]().toRoutes(
      vehiclesEndpoint.serverLogic[IO] {
        case (rawRegionId, rawBounds, rawLimit, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                bounds <- PublicSpatialRequest
                  .viewport(rawBounds)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- PublicSpatialRequest
                  .limit(rawLimit)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield regionId -> (bounds, limit)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, (bounds, limit))) =>
                  reader.vehiclesInViewport(regionId, bounds, limit).map {
                    case Left(kind) =>
                      Left(errorOutput(ApiProblem.from(kind, requestId)))
                    case Right(snapshot) =>
                      Right(
                        (
                          requestId,
                          "no-store",
                          ApiEnvelope(snapshot, requestId)
                        )
                      )
                  }
      }
    )
    val vehicle = Http4sServerInterpreter[IO]().toRoutes(
      vehicleEndpoint.serverLogic[IO] {
        case (rawRegionId, rawVehicleId, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              RegionId.from(rawRegionId) match
                case Left(_) =>
                  IO.pure(
                    Left(
                      errorOutput(
                        ApiProblem.from(
                          ApiProblemKind.InvalidParameter,
                          requestId
                        )
                      )
                    )
                  )
                case Right(regionId) =>
                  reader.vehicle(regionId, rawVehicleId).map {
                    case Left(kind) =>
                      Left(errorOutput(ApiProblem.from(kind, requestId)))
                    case Right(value) =>
                      Right(
                        (requestId, "no-store", ApiEnvelope(value, requestId))
                      )
                  }
      }
    )
    val vehicleStream = Http4sServerInterpreter[IO]().toRoutes(
      vehicleStreamEndpoint.serverLogic[IO] {
        case (rawRegionId, rawBounds, rawLimit, lastEventId, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                bounds <- PublicSpatialRequest
                  .viewport(rawBounds)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- PublicSpatialRequest
                  .streamLimit(rawLimit)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield (regionId, bounds, limit)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, bounds, limit)) =>
                  reader
                    .vehiclesStream(regionId, bounds, limit, lastEventId)
                    .map {
                      case Left(kind) =>
                        Left(errorOutput(ApiProblem.from(kind, requestId)))
                      case Right(stream) =>
                        Right(
                          (
                            requestId,
                            "no-cache, no-transform",
                            "no",
                            stream.through(fs2.text.utf8.encode)
                          )
                        )
                    }
      }
    )
    val stops = Http4sServerInterpreter[IO]().toRoutes(
      stopsEndpoint.serverLogic[IO] {
        case (rawRegionId, rawBounds, rawLimit, rawCursor, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                bounds <- PublicSpatialRequest
                  .viewport(rawBounds)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- PublicSpatialRequest
                  .limit(rawLimit)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                cursor <- PublicSpatialRequest
                  .cursor(rawCursor)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield (regionId, bounds, limit, cursor)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, bounds, limit, cursor)) =>
                  reader.stopsInViewport(regionId, bounds, limit, cursor).map {
                    case Left(kind) =>
                      Left(errorOutput(ApiProblem.from(kind, requestId)))
                    case Right(page) =>
                      Right((requestId, ApiEnvelope(page, requestId)))
                  }
      }
    )
    val nearby = Http4sServerInterpreter[IO]().toRoutes(
      nearbyStopsEndpoint.serverLogic[IO] {
        case (
              rawRegionId,
              rawLon,
              rawLat,
              rawRadius,
              rawLimit,
              rawCursor,
              candidate
            ) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                (center, radius) <- PublicSpatialRequest
                  .nearby(rawLon, rawLat, rawRadius)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- PublicSpatialRequest
                  .limit(rawLimit)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                cursor <- PublicSpatialRequest
                  .cursor(rawCursor)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield (regionId, center, radius, limit, cursor)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, center, radius, limit, cursor)) =>
                  reader
                    .nearbyStops(regionId, center, radius, limit, cursor)
                    .map {
                      case Left(kind) =>
                        Left(errorOutput(ApiProblem.from(kind, requestId)))
                      case Right(page) =>
                        Right((requestId, ApiEnvelope(page, requestId)))
                    }
      }
    )
    val routePages = Http4sServerInterpreter[IO]().toRoutes(
      routesEndpoint.serverLogic[IO] {
        case (rawRegionId, rawLimit, rawCursor, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- PublicSpatialRequest
                  .limit(rawLimit)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                cursor <- PublicSpatialRequest
                  .cursor(rawCursor)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield (regionId, limit, cursor)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, limit, cursor)) =>
                  reader.routes(regionId, limit, cursor).map {
                    case Left(kind) =>
                      Left(errorOutput(ApiProblem.from(kind, requestId)))
                    case Right(page) =>
                      Right((requestId, ApiEnvelope(page, requestId)))
                  }
      }
    )
    val routeGeometry = Http4sServerInterpreter[IO]().toRoutes(
      routeGeometryEndpoint.serverLogic[IO] {
        case (rawRegionId, rawRouteId, direction, shape, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              RegionId.from(rawRegionId) match
                case Left(_) =>
                  IO.pure(
                    Left(
                      errorOutput(
                        ApiProblem.from(
                          ApiProblemKind.InvalidParameter,
                          requestId
                        )
                      )
                    )
                  )
                case Right(regionId) =>
                  reader
                    .routeGeometry(regionId, rawRouteId, direction, shape)
                    .map {
                      case Left(kind) =>
                        Left(errorOutput(ApiProblem.from(kind, requestId)))
                      case Right(value) =>
                        Right((requestId, ApiEnvelope(value, requestId)))
                    }
      }
    )
    val departures = Http4sServerInterpreter[IO]().toRoutes(
      departuresEndpoint.serverLogic[IO] {
        case (
              rawRegionId,
              rawStopId,
              rawFrom,
              rawHorizon,
              rawLimit,
              candidate
            ) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              RegionId.from(rawRegionId) match
                case Left(_) =>
                  IO.pure(
                    Left(
                      errorOutput(
                        ApiProblem.from(
                          ApiProblemKind.InvalidParameter,
                          requestId
                        )
                      )
                    )
                  )
                case Right(regionId) =>
                  reader
                    .departures(
                      regionId,
                      rawStopId,
                      rawFrom,
                      rawHorizon,
                      rawLimit
                    )
                    .map {
                      case Left(kind) =>
                        Left(errorOutput(ApiProblem.from(kind, requestId)))
                      case Right(value) =>
                        Right((requestId, ApiEnvelope(value, requestId)))
                    }
      }
    )
    val alerts = Http4sServerInterpreter[IO]().toRoutes(
      alertsEndpoint.serverLogic[IO] {
        case (rawRegionId, rawLimit, rawCursor, candidate) =>
          resolveRequestId(candidate, requestIdGenerator) match
            case Left(problem)    => IO.pure(Left(errorOutput(problem)))
            case Right(requestId) =>
              val result = for
                regionId <- RegionId
                  .from(rawRegionId)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
                limit <- rawLimit match
                  case None        => Right(50)
                  case Some(value) =>
                    value.toIntOption
                      .filter(rows => rows > 0 && rows <= 100)
                      .toRight(ApiProblemKind.InvalidParameter)
                cursor <- PublicSpatialRequest
                  .cursor(rawCursor)
                  .left
                  .map(_ => ApiProblemKind.InvalidParameter)
              yield (regionId, limit, cursor)
              result match
                case Left(kind) =>
                  IO.pure(Left(errorOutput(ApiProblem.from(kind, requestId))))
                case Right((regionId, limit, cursor)) =>
                  reader.alerts(regionId, limit, cursor).map {
                    case Left(kind) =>
                      Left(errorOutput(ApiProblem.from(kind, requestId)))
                    case Right(value) =>
                      Right((requestId, ApiEnvelope(value, requestId)))
                  }
      }
    )
    vehicles <+> vehicle <+> vehicleStream <+> stops <+> nearby <+> routePages <+> routeGeometry <+> departures <+> alerts

  private def providerStatusRoutes(
      requestIdGenerator: () => String,
      catalog: PublicCatalogService
  ): HttpRoutes[IO] =
    Http4sServerInterpreter[IO]().toRoutes(
      providerStatusEndpoint.serverLogic[IO] { candidate =>
        resolveRequestId(candidate, requestIdGenerator) match
          case Left(problem)    => IO.pure(Left(errorOutput(problem)))
          case Right(requestId) =>
            catalog.snapshot.map {
              case Right(snapshot) =>
                Right((requestId, ApiEnvelope(snapshot.providers, requestId)))
              case Left(CatalogEvidenceFailure.Unavailable) =>
                Left(
                  errorOutput(
                    ApiProblem.from(
                      ApiProblemKind.EvidenceUnavailable,
                      requestId
                    )
                  )
                )
            }
      }
    )

  private def fallbackRoutes(
      requestIdGenerator: () => String
  ): HttpRoutes[IO] =
    HttpRoutes.of[IO] {
      case request if isVersionedApiPath(request) =>
        val candidate = request.headers.headers
          .find(_.name == RequestIdHeader)
          .map(_.value)
        resolveRequestId(candidate, requestIdGenerator) match
          case Left(problem)    => renderProblem(problem, problem.requestId)
          case Right(requestId) =>
            val problem = ApiProblem.from(ApiProblemKind.NotFound, requestId)
            renderProblem(problem, requestId)
    }

  private def resolveRequestId(
      candidate: Option[String],
      requestIdGenerator: () => String
  ): Either[ApiProblem, String] =
    val generatedId = safeGeneratedRequestId(requestIdGenerator)
    candidate match
      case None                                           => Right(generatedId)
      case Some(value) if RequestIdPattern.matches(value) => Right(value)
      case Some(_)                                        =>
        Left(ApiProblem.from(ApiProblemKind.InvalidRequestId, generatedId))

  private def errorOutput(
      problem: ApiProblem
  ): (String, ApiProblem) = (problem.requestId, problem)

  private def safeGeneratedRequestId(requestIdGenerator: () => String): String =
    Option(requestIdGenerator())
      .filter(RequestIdPattern.matches)
      .getOrElse(UUID.randomUUID().toString)

  private def isVersionedApiPath(request: Request[IO]): Boolean =
    val path = request.uri.path.renderString
    path == IndexPath || path.startsWith(IndexPath + "/")

  private def renderProblem(
      problem: ApiProblem,
      responseRequestId: String
  ): IO[Response[IO]] =
    val status = Status
      .fromInt(problem.status)
      .getOrElse(Status.InternalServerError)
    IO.pure(
      Response[IO](status)
        .putHeaders(org.http4s.Header.Raw(RequestIdHeader, responseRequestId))
        .withEntity(problem)
    )
