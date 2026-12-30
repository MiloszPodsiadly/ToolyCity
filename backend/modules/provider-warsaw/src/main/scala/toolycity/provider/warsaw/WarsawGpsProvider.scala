package toolycity.provider.warsaw

import cats.effect.{Clock, IO, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.Json
import java.nio.charset.StandardCharsets
import java.time.{Instant, ZonedDateTime}
import java.time.format.DateTimeFormatter
import org.http4s.{Header, Headers, Method, Request, Status, Uri}
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.ci.CIString
import scala.concurrent.duration.*
import scala.util.control.NonFatal
import toolycity.domain.*
import toolycity.gtfs.GtfsInputError
import toolycity.provider.*

final class WarsawGpsProvider private[warsaw] (
    private val client: Client[IO],
    private val apiKey: WarsawGpsApiKey,
    private val settings: WarsawGpsSettings,
    private val endpoint: Uri,
    sourceApproved: Boolean
) extends TransitProvider[IO]:
  override val metadata: ProviderMetadata =
    WarsawGpsProviderCatalog.metadataFor(sourceApproved)

  override def fetchSchedule(
      request: ScheduleRequest
  ): Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]] =
    Resource.pure(
      Left(
        ProviderError.UnsupportedCapability(
          WarsawGpsProviderCatalog.providerId,
          TransitCapability.StaticSchedule,
          Option(request).map(_.feedId)
        )
      )
    )

  override def fetchVehicleObservations(
      request: VehicleObservationsRequest
  ): IO[Either[ProviderError, FeedSnapshot[VehicleObservation]]] =
    selectedFeed(request) match
      case Left(error) => IO.pure(Left(error))
      case Right(feed)
          if request.scope.purpose == AdmissionPurpose.Production &&
            metadata.certification != ProviderCertification.Verified =>
        IO.pure(
          Left(
            ProviderError.CapabilityUnverified(
              WarsawGpsProviderCatalog.providerId,
              TransitCapability.VehiclePositions,
              Some(feed.feedId)
            )
          )
        )
      case Right(feed) =>
        val body = Json
          .obj("type" -> Json.fromInt(feed.typeCode))
          .noSpaces
          .getBytes(StandardCharsets.UTF_8)
        val httpRequest = Request[IO](
          method = Method.POST,
          uri = endpoint,
          headers = Headers(
            Header.Raw(CIString("Authorization"), apiKey.authorizationValue),
            Header.Raw(CIString("Accept"), "application/json"),
            Header.Raw(CIString("Accept-Encoding"), "identity"),
            Header.Raw(CIString("Content-Type"), "application/json")
          ),
          body = Stream.emits(body).covary[IO]
        )
        execute(httpRequest, request, feed)

  override def fetchTripUpdates(
      request: TripUpdatesRequest
  ): IO[Either[ProviderError, FeedSnapshot[TripUpdate]]] =
    IO.pure(Left(unsupported(TransitCapability.TripUpdates, request)))

  override def fetchServiceAlerts(
      request: ServiceAlertsRequest
  ): IO[Either[ProviderError, FeedSnapshot[ServiceAlert]]] =
    IO.pure(Left(unsupported(TransitCapability.ServiceAlerts, request)))

  override def fetchStopDepartures(
      request: StopDeparturesRequest
  ): IO[Either[ProviderError, FeedSnapshot[DeparturePrediction]]] =
    IO.pure(Left(unsupported(TransitCapability.StopDepartures, request)))

  private def execute(
      request: Request[IO],
      original: VehicleObservationsRequest,
      feed: WarsawGpsFeed
  ): IO[Either[ProviderError, FeedSnapshot[VehicleObservation]]] =
    client
      .run(request)
      .use(response =>
        if response.status.code == Status.Unauthorized.code then
          IO.pure(
            Left(ProviderError.Unauthorized(metadata.providerId, feed.feedId))
          )
        else if response.status.code == Status.Forbidden.code then
          IO.pure(
            Left(ProviderError.Forbidden(metadata.providerId, feed.feedId))
          )
        else if response.status.code == Status.TooManyRequests.code then
          Clock[IO].realTimeInstant.map(now =>
            Left(
              ProviderError.RateLimited(
                metadata.providerId,
                feed.feedId,
                retryAfter(response.headers, now)
              )
            )
          )
        else if response.status.code >= 300 && response.status.code < 400 then
          IO.pure(Left(invalidPayload(feed)))
        else if response.status.code != Status.Ok.code then
          if response.status.code >= 500 then
            IO.pure(
              Left(ProviderError.Unavailable(metadata.providerId, feed.feedId))
            )
          else IO.pure(Left(invalidPayload(feed)))
        else if invalidBodyHeaders(response.headers) then
          IO.pure(Left(invalidPayload(feed)))
        else
          response.body
            .take(settings.maxResponseBytes + 1L)
            .compile
            .toVector
            .timeout(settings.bodyIdleTimeout)
            .flatMap { bytes =>
              if bytes.size.toLong > settings.maxResponseBytes then
                IO.pure(Left(invalidPayload(feed)))
              else
                WarsawGpsPayloadDecoder
                  .decode(original, bytes.toArray, settings.maxRows)
                  .fold(_ => Left(invalidPayload(feed)), Right(_))
                  .pure[IO]
            }
      )
      .timeoutTo(
        settings.requestTimeout,
        IO.pure(Left(ProviderError.Timeout(metadata.providerId, feed.feedId)))
      )
      .handleErrorWith {
        case _: java.util.concurrent.TimeoutException =>
          IO.pure(Left(ProviderError.Timeout(metadata.providerId, feed.feedId)))
        case NonFatal(_) =>
          IO.pure(
            Left(ProviderError.Unavailable(metadata.providerId, feed.feedId))
          )
      }

  private def selectedFeed(
      request: VehicleObservationsRequest
  ): Either[ProviderError, WarsawGpsFeed] =
    if request == null || request.scope == null then
      Left(
        ProviderError.InvalidPayload(
          metadata.providerId,
          WarsawGpsProviderCatalog.busFeedId,
          PayloadProblem.InvalidReference
        )
      )
    else
      WarsawGpsFeed.values
        .find { feed =>
          request.scope.providerId == metadata.providerId &&
          request.scope.feedId == feed.feedId &&
          request.scope.datasetId == feed.datasetId &&
          request.scope.identityNamespace == feed.namespace &&
          request.scope.capability == TransitCapability.VehiclePositions &&
          request.scope.sourceScope.region.contains(
            WarsawGpsProviderCatalog.regionId
          ) &&
          request.scope.sourceScope.network.contains(
            WarsawGpsProviderCatalog.networkId
          ) &&
          request.scope.sourceScope.mode.contains(feed.mode)
        }
        .toRight(
          ProviderError.InvalidPayload(
            metadata.providerId,
            request.scope.feedId,
            PayloadProblem.InvalidReference
          )
        )

  private def unsupported[A](
      capability: TransitCapability,
      request: A
  ): ProviderError.UnsupportedCapability =
    val feedId = request match
      case value: TripUpdatesRequest    => Option(value).map(_.scope.feedId)
      case value: ServiceAlertsRequest  => Option(value).map(_.scope.feedId)
      case value: StopDeparturesRequest => Option(value).map(_.scope.feedId)
      case _                            => None
    ProviderError.UnsupportedCapability(metadata.providerId, capability, feedId)

  private def invalidPayload(feed: WarsawGpsFeed): ProviderError =
    ProviderError.InvalidPayload(
      metadata.providerId,
      feed.feedId,
      PayloadProblem.Malformed
    )

  private def invalidBodyHeaders(headers: Headers): Boolean =
    val contentLength =
      headers.headers.find(_.name == CIString("Content-Length"))
    val invalidLength = contentLength.exists { header =>
      header.value.toLongOption.forall(_ < 0L) ||
      header.value.toLongOption.exists(_ > settings.maxResponseBytes)
    }
    val unsupportedEncoding = headers.headers
      .find(_.name == CIString("Content-Encoding"))
      .exists(header => !header.value.equalsIgnoreCase("identity"))
    invalidLength || unsupportedEncoding

  private def retryAfter(headers: Headers, now: Instant): Option[Instant] =
    headers.headers
      .find(_.name == CIString("Retry-After"))
      .flatMap { header =>
        header.value.toLongOption
          .filter(_ >= 0L)
          .flatMap(seconds => safely(now.plusSeconds(seconds)))
          .orElse(
            Either
              .catchNonFatal(
                ZonedDateTime
                  .parse(header.value, DateTimeFormatter.RFC_1123_DATE_TIME)
                  .toInstant
              )
              .toOption
          )
      }

  private def safely(value: => Instant): Option[Instant] =
    Either.catchNonFatal(value).toOption

object WarsawGpsProvider:
  private[warsaw] val endpoint: Uri =
    Uri.unsafeFromString(
      "https://dane.um.warszawa.pl/api/action/get_ztm_lokalizacja_pojazdow"
    )

  def resource(
      apiKey: WarsawGpsApiKey,
      sourceApproved: Boolean = false,
      settings: WarsawGpsSettings = WarsawGpsSettings.defaults
  ): Resource[IO, WarsawGpsProvider] =
    require(apiKey != null && settings != null, "invalid Warsaw GPS settings")
    EmberClientBuilder
      .default[IO]
      .withMaxTotal(2)
      .withMaxPerKey(_ => 2)
      .withRetryPolicy((_, _, _) => None)
      .withMaxDrainBytes(0L)
      .build
      .map(client =>
        new WarsawGpsProvider(
          client,
          apiKey,
          settings,
          endpoint,
          sourceApproved
        )
      )

  private[warsaw] def injected(
      client: Client[IO],
      apiKey: WarsawGpsApiKey,
      settings: WarsawGpsSettings = WarsawGpsSettings.defaults,
      endpoint: Uri = WarsawGpsProvider.endpoint,
      sourceApproved: Boolean = false
  ): Either[WarsawGpsConfigurationError, WarsawGpsProvider] =
    if client == null || apiKey == null || settings == null || endpoint == null
    then Left(WarsawGpsConfigurationError.InvalidSettings)
    else
      Right(
        new WarsawGpsProvider(
          client,
          apiKey,
          settings,
          endpoint,
          sourceApproved
        )
      )
