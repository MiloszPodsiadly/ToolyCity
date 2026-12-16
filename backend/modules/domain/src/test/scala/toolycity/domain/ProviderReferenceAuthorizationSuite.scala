package toolycity.domain

import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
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

  test(
    "schedule delay authorizes its nested stop when the source reference uses only sequence"
  ) {
    val scheduleNamespace = SourceNamespace.forDataset(datasetM)
    val feedId = right(FeedId.from(providerId, "trip-update-stop-authority"))
    val serviceDate = right(ServiceDate.from(LocalDate.parse("2026-12-07")))
    val scheduleVersionId = right(
      ScheduleVersionId.from(datasetM, "authorization-schedule-v1")
    )
    val tripId = right(TripId.from(scheduleNamespace, "authorization-trip"))
    val routeId = right(RouteId.from(scheduleNamespace, "authorization-route"))
    val serviceId = right(
      ServiceId.from(scheduleNamespace, "authorization-service")
    )
    val stopId = right(StopId.from(scheduleNamespace, "authorization-stop"))
    val stopSequence = right(StopSequence.from(10))
    val scheduledTime = right(ServiceTime.parse("08:00:00"))
    val stopTime = right(
      StopTime.from(
        stopSequence,
        stopId,
        Some(scheduledTime),
        Some(scheduledTime),
        None
      )
    )
    val trip = right(
      Trip.from(
        tripId,
        scheduleVersionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        Vector(stopTime),
        Vector.empty,
        Some(ZoneId.of("Europe/Warsaw"))
      )
    )
    val scheduleVersion = right(
      ScheduleVersion.from(scheduleVersionId, None, None, None, None)
    )
    val weeklyService = right(
      WeeklyService.from(
        right(ServiceDate.from(LocalDate.parse("2026-01-01"))),
        right(ServiceDate.from(LocalDate.parse("2027-12-31"))),
        DayOfWeek.values().toSet
      )
    )
    val calendar = right(
      ServiceCalendar.from(
        scheduleVersionId,
        serviceId,
        Some(weeklyService),
        Vector.empty
      )
    )
    val sourceTrip = right(
      SourceTripReference.from(
        scheduleNamespace,
        Some(tripId),
        Some(routeId),
        None,
        Some(serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    val tripReference = right(
      TripReference.resolved(
        sourceTrip,
        trip,
        Some(scheduleVersion),
        Some(calendar)
      )
    )
    val sourceStop = right(
      SourceStopReference.from(None, Some(stopSequence))
    )
    val occurrence = right(
      ScheduledStopOccurrence.from(
        tripReference,
        trip,
        sourceStop,
        ScheduledEventKind.Arrival,
        ZoneId.of("Europe/Warsaw")
      )
    )
    val delay = right(
      StopTimeEvent.from(
        None,
        Some(
          TimePrediction.DelayFromSchedule(
            SignedDelay.fromSeconds(-30),
            occurrence
          )
        ),
        None
      )
    )
    val stopUpdate = right(
      StopTimeUpdate.timed(sourceStop, Some(delay), None)
    )
    val receivedAt = Instant.parse("2026-12-07T10:00:00Z")
    val realtimeSource = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, feedId)
    )
    val observationMetadata = right(
      ObservationMetadata.from(
        realtimeSource,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )
    val update = right(
      TripUpdate.from(
        observationMetadata,
        Some(tripReference),
        None,
        Vector(stopUpdate),
        SourceTripRelationship.Scheduled
      )
    )
    val records = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(update))
      )
    )

    def admittedSnapshot(stopRoleAllowed: Boolean) =
      val scheduleRoles =
        Set(SourceReferenceRole.Trip, SourceReferenceRole.Route) ++
          (if stopRoleAllowed then Set(SourceReferenceRole.Stop) else Set.empty)
      val feed = right(
        FeedDescriptor.from(
          feedId,
          FeedKind.TripUpdates,
          SourceFormat.GtfsRealtime,
          Vector(
            right(
              FeedIdentityScope.from(sharedNamespace, Set(datasetA))
            ),
            right(
              FeedIdentityScope.from(
                scheduleNamespace,
                Set(datasetA),
                scheduleRoles
              )
            )
          ),
          Vector(capability(TransitCapability.TripUpdates)),
          FeedUpdateSemantics.FullOnly
        )
      )
      val provider = right(
        ProviderMetadata.from(
          providerId,
          None,
          right(
            ProviderCoverage.from(
              DeclaredCoverage.ProviderWide,
              DeclaredCoverage.ProviderWide
            )
          ),
          datasets,
          Vector(feed),
          ProviderCertification.Proposed,
          ProviderOperationalState.Healthy
        )
      )
      val authorized = right(
        provider.admitSourceScope(
          feedId,
          datasetA,
          sharedNamespace,
          TransitCapability.TripUpdates,
          purpose = AdmissionPurpose.ControlledValidation
        )
      )
      val scope = right(FeedSnapshotScope.from(authorized))
      FeedSnapshot.tripUpdates(scope, records, None, receivedAt)

    assert(admittedSnapshot(stopRoleAllowed = false).isLeft)
    assert(admittedSnapshot(stopRoleAllowed = true).isRight)
  }
