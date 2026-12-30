package toolycity

import cats.effect.{Clock, IO}
import cats.syntax.all.*
import java.time.temporal.ChronoUnit
import scala.concurrent.duration.*
import toolycity.domain.AdmissionPurpose
import toolycity.provider.{ProviderError, VehicleObservationsRequest}
import toolycity.provider.warsaw.{
  WarsawGpsFeed,
  WarsawGpsProvider,
  WarsawGpsProviderCatalog
}
import toolycity.realtime.ProviderIngestionFeed

object WarsawGpsIngestionFeeds:
  def create(
      provider: WarsawGpsProvider,
      feeds: Vector[WarsawGpsFeed],
      pollInterval: FiniteDuration
  ): Either[String, Vector[ProviderIngestionFeed]] =
    if provider == null || feeds == null || pollInterval < 10.seconds ||
      feeds.isEmpty || feeds.distinct.size != feeds.size
    then Left("Warsaw GPS feed configuration is invalid")
    else
      Right(
        feeds.map { feed =>
          val initialDelay =
            if feed == WarsawGpsFeed.Tram && feeds.size > 1 then
              pollInterval / 2
            else Duration.Zero
          ProviderIngestionFeed(
            id = s"warsaw-${feed.suffix}",
            initialDelay = initialDelay,
            poll = Clock[IO].realTimeInstant
              .map(_.truncatedTo(ChronoUnit.MICROS))
              .flatMap { receivedAt =>
                WarsawGpsProviderCatalog
                  .scope(
                    feed,
                    AdmissionPurpose.Production,
                    sourceApproved = true
                  )
                  .flatMap(scope =>
                    VehicleObservationsRequest.from(scope, receivedAt)
                  ) match
                  case Left(_) =>
                    IO.pure(
                      Left(
                        ProviderError.CapabilityUnverified(
                          WarsawGpsProviderCatalog.providerId,
                          toolycity.domain.TransitCapability.VehiclePositions,
                          Some(feed.feedId)
                        )
                      )
                    )
                  case Right(request) =>
                    provider.fetchVehicleObservations(request)
              }
          )
        }
      )
