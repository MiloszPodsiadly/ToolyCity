package toolycity.domain

import java.time.Instant
import munit.FunSuite
import ProviderMetadataFixtures.*

final class ProviderReferenceAuthorizationSuite extends FunSuite:
  test("snapshot admission authorizes only declared nested reference roles") {
    val scheduleNamespace = SourceNamespace.forDataset(datasetM)
    val feedId = right(FeedId.from(providerId, "scoped-positions"))
    val roles = right(
      FeedIdentityScope.from(
        sharedNamespace,
        Set(datasetA),
        Set(SourceReferenceRole.Vehicle)
      )
    )
    val scheduleReferences = right(
      FeedIdentityScope.from(
        scheduleNamespace,
        Set(datasetA),
        Set(SourceReferenceRole.Trip, SourceReferenceRole.Route)
      )
    )
    val scopedFeed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(roles, scheduleReferences),
        Vector(capability(TransitCapability.VehiclePositions)),
        FeedUpdateSemantics.FullOnly
      )
    )
    val provider = metadata(feeds = Vector(scopedFeed))
    val authorized = right(
      provider.admitSourceScope(
        feedId,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        region = Some(regionA),
        network = Some(networkId),
        mode = Some(TransportMode.Tram),
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    val snapshotScope = right(FeedSnapshotScope.from(authorized))
    val source = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, feedId)
    )
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val metadataValue = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        Instant.parse("2026-12-07T10:00:00Z")
      )
    )
    val position = right(
      GeoPosition.from(0.0, 0.0).toEither.left.map(_.head)
    )
    val vehicleId = right(VehicleId.from(sharedNamespace, "vehicle-1"))
    val companionTripId = right(TripId.from(scheduleNamespace, "trip-1"))
    val companionRouteId = right(RouteId.from(scheduleNamespace, "route-1"))
    val companionHints = right(
      SourceTripReference.from(
        scheduleNamespace,
        Some(companionTripId),
        Some(companionRouteId),
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    val companionReference = right(
      TripReference.unresolved(
        companionHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val companionObservation = right(
      PositionedVehicleObservation.from(
        metadataValue,
        position,
        PositionEvidence.Observed,
        Some(vehicleId),
        Some(companionReference),
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val companionRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(companionObservation))
      )
    )
    val unrelatedDataset = right(
      DatasetId.from(providerId, "unrelated-schedule")
    )
    val unrelatedNamespace = SourceNamespace.forDataset(unrelatedDataset)
    val unrelatedStop = right(StopId.from(unrelatedNamespace, "stop-1"))
    val unrelatedTrip = right(TripId.from(unrelatedNamespace, "trip-1"))
    val unrelatedRoute = right(RouteId.from(unrelatedNamespace, "route-1"))
    val unrelatedHints = right(
      SourceTripReference.from(
        unrelatedNamespace,
        Some(unrelatedTrip),
        Some(unrelatedRoute),
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    val unrelatedReference = right(
      TripReference.unresolved(
        unrelatedHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val unrelatedObservation = right(
      PositionedVehicleObservation.from(
        metadataValue,
        position,
        PositionEvidence.Observed,
        Some(vehicleId),
        Some(unrelatedReference),
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val unrelatedRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(unrelatedObservation))
      )
    )
    val unrelatedStopObservation = right(
      PositionedVehicleObservation.from(
        metadataValue,
        position,
        PositionEvidence.Observed,
        Some(vehicleId),
        None,
        None,
        None,
        None,
        None,
        Some(unrelatedStop),
        None,
        None
      )
    )
    val unrelatedStopRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(unrelatedStopObservation))
      )
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          snapshotScope,
          companionRecords,
          None,
          receivedAt
        )
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          snapshotScope,
          unrelatedRecords,
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          snapshotScope,
          unrelatedStopRecords,
          None,
          receivedAt
        )
        .isLeft
    )
  }
