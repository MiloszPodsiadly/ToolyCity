package toolycity.provider

import cats.effect.Resource
import fs2.Stream
import toolycity.domain.*

trait TransitProvider[F[_]]:
  def metadata: ProviderMetadata

  /** The schedule stream is incremental. Normal stream termination without a
    * `Left` is the completion signal; stream failure and cancellation are not
    * successful completion. The Resource owns any adapter resources for the
    * duration of consumption.
    */
  def fetchSchedule(
      request: ScheduleRequest
  ): Resource[F, Either[ProviderError, ScheduleAcquisition[F]]]

  def fetchVehiclePositions(
      request: VehiclePositionsRequest
  ): F[Either[ProviderError, FeedSnapshot[PositionedVehicleObservation]]]

  def fetchTripUpdates(
      request: TripUpdatesRequest
  ): F[Either[ProviderError, FeedSnapshot[TripUpdate]]]

  def fetchServiceAlerts(
      request: ServiceAlertsRequest
  ): F[Either[ProviderError, FeedSnapshot[ServiceAlert]]]

  def fetchStopDepartures(
      request: StopDeparturesRequest
  ): F[Either[ProviderError, FeedSnapshot[DeparturePrediction]]]
