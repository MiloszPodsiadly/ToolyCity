package toolycity.provider

import java.time.Instant
import toolycity.domain.*

final class RealtimeFeedScope private (
    val sourceScope: AuthorizedSourceScope
):
  def providerId: ProviderId = sourceScope.providerId
  def feedId: FeedId = sourceScope.feedId
  def datasetId: DatasetId = sourceScope.datasetId
  def identityNamespace: SourceNamespace = sourceScope.identityNamespace
  def capability: TransitCapability = sourceScope.capability
  def purpose: AdmissionPurpose = sourceScope.purpose
  def hasReferenceAuthority(
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean = sourceScope.hasReferenceAuthority(namespace, role)

object RealtimeFeedScope:
  def from(
      metadata: ProviderMetadata,
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      capability: TransitCapability,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None,
      purpose: AdmissionPurpose = AdmissionPurpose.Production
  ): Either[DomainError, RealtimeFeedScope] =
    if metadata == null then
      Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else
      metadata
        .admitSourceScope(
          feedId,
          datasetId,
          identityNamespace,
          capability,
          region,
          network,
          mode,
          purpose
        )
        .map(new RealtimeFeedScope(_))

sealed trait RealtimeRequest:
  def scope: RealtimeFeedScope
  def receivedAt: Instant

final class VehicleObservationsRequest private (
    val scope: RealtimeFeedScope,
    val receivedAt: Instant
) extends RealtimeRequest

object VehicleObservationsRequest:
  def from(
      scope: RealtimeFeedScope,
      receivedAt: Instant
  ): Either[DomainError, VehicleObservationsRequest] =
    RealtimeRequest
      .validate(scope, receivedAt, TransitCapability.VehiclePositions)
      .map(_ => new VehicleObservationsRequest(scope, receivedAt))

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
