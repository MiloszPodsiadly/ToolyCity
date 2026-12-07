package toolycity.provider

import java.time.Instant
import toolycity.domain.*

final class RealtimeFeedScope private (
    val providerId: ProviderId,
    val feedId: FeedId,
    val datasetId: DatasetId,
    val identityNamespace: SourceNamespace,
    val capability: TransitCapability
)

object RealtimeFeedScope:
  def from(
      providerId: ProviderId,
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      capability: TransitCapability
  ): Either[DomainError, RealtimeFeedScope] =
    if feedId == null || datasetId == null ||
      identityNamespace == null || capability == null
    then Left(InconsistentReference("realtime request fields"))
    else if feedId.providerId != providerId || datasetId.providerId != providerId ||
      identityNamespace.providerId != providerId
    then Left(InconsistentReference("realtime request provider scope"))
    else
      Right(
        new RealtimeFeedScope(
          providerId,
          feedId,
          datasetId,
          identityNamespace,
          capability
        )
      )

sealed trait RealtimeRequest:
  def scope: RealtimeFeedScope
  def receivedAt: Instant

final class VehiclePositionsRequest private (
    val scope: RealtimeFeedScope,
    val receivedAt: Instant
) extends RealtimeRequest

object VehiclePositionsRequest:
  def from(
      scope: RealtimeFeedScope,
      receivedAt: Instant
  ): Either[DomainError, VehiclePositionsRequest] =
    RealtimeRequest
      .validate(scope, receivedAt, TransitCapability.VehiclePositions)
      .map(_ => new VehiclePositionsRequest(scope, receivedAt))

final class TripUpdatesRequest private (
    val scope: RealtimeFeedScope,
    val receivedAt: Instant
) extends RealtimeRequest

object TripUpdatesRequest:
  def from(
      scope: RealtimeFeedScope,
      receivedAt: Instant
  ): Either[DomainError, TripUpdatesRequest] =
    RealtimeRequest
      .validate(scope, receivedAt, TransitCapability.TripUpdates)
      .map(_ => new TripUpdatesRequest(scope, receivedAt))

final class ServiceAlertsRequest private (
    val scope: RealtimeFeedScope,
    val receivedAt: Instant
) extends RealtimeRequest

object ServiceAlertsRequest:
  def from(
      scope: RealtimeFeedScope,
      receivedAt: Instant
  ): Either[DomainError, ServiceAlertsRequest] =
    RealtimeRequest
      .validate(scope, receivedAt, TransitCapability.ServiceAlerts)
      .map(_ => new ServiceAlertsRequest(scope, receivedAt))

final class StopDeparturesRequest private (
    val scope: RealtimeFeedScope,
    val receivedAt: Instant
) extends RealtimeRequest

object StopDeparturesRequest:
  def from(
      scope: RealtimeFeedScope,
      receivedAt: Instant
  ): Either[DomainError, StopDeparturesRequest] =
    RealtimeRequest
      .validate(scope, receivedAt, TransitCapability.StopDepartures)
      .map(_ => new StopDeparturesRequest(scope, receivedAt))

private object RealtimeRequest:
  def validate(
      scope: RealtimeFeedScope,
      receivedAt: Instant,
      expectedCapability: TransitCapability
  ): Either[DomainError, Unit] =
    if scope == null || receivedAt == null then
      Left(InconsistentReference("realtime request fields"))
    else if scope.capability != expectedCapability then
      Left(InconsistentReference("realtime request capability"))
    else Right(())
