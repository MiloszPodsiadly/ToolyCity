package toolycity.domain

import java.time.Instant
import java.time.ZoneId
import munit.FunSuite
import scala.compiletime.testing.typeChecks

final class ProviderMetadataSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def unkeyed[A](value: A): FeedRecord[A] =
    right(FeedRecord.from(None, value))

  private def alertMetadata(
      source: RealtimeSourceContext,
      receivedAt: Instant
  ): ObservationMetadata =
    right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )

  private val providerId = right(ProviderId.from("metadata-test-provider"))
  private val regionA = right(RegionId.from("test-region-a"))
  private val networkId = right(NetworkId.from("test-network"))
  private val datasetA = right(DatasetId.from(providerId, "test-dataset-A"))
  private val datasetM = right(DatasetId.from(providerId, "test-dataset-M"))
  private val datasetT = right(DatasetId.from(providerId, "test-dataset-T"))
  private val sharedAuthority = right(
    IdentityAuthorityId.from(providerId, "test-shared-identity-scope")
  )
  private val sharedNamespace =
    SourceNamespace.forIdentityAuthority(sharedAuthority)

  private def capability(
      kind: TransitCapability,
      support: CapabilitySupport = CapabilitySupport.Supported,
      regions: DeclaredCoverage[RegionId] = DeclaredCoverage.ProviderWide,
      modes: DeclaredCoverage[TransportMode] = DeclaredCoverage.ProviderWide
  ): CapabilityDeclaration =
    right(CapabilityDeclaration.from(kind, support, regions, modes))

  private def feedScope(
      datasets: Set[DatasetId] = Set(datasetA)
  ): FeedIdentityScope =
    right(
      FeedIdentityScope.from(
        sharedNamespace,
        datasets,
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Alert,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Route,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Vehicle
        )
      )
    )

  private def feed(
      name: String,
      kind: FeedKind,
      datasets: Set[DatasetId],
      capabilities: Vector[CapabilityDeclaration],
      semantics: FeedUpdateSemantics = FeedUpdateSemantics.FullOnly
  ): FeedDescriptor =
    right(
      FeedDescriptor.from(
        right(FeedId.from(providerId, name)),
        kind,
        SourceFormat.GtfsRealtime,
        Vector(feedScope(datasets)),
        capabilities,
        semantics
      )
    )

  private val datasets = Vector(
    right(
      DatasetDescriptor.from(
        datasetA,
        Some("Synthetic A dataset"),
        SourceFormat.GtfsSchedule,
        Some(ZoneId.of("Europe/Warsaw")),
        Set(datasetM, datasetT)
      )
    ),
    right(
      DatasetDescriptor.from(
        datasetM,
        Some("Synthetic M dataset"),
        SourceFormat.GtfsSchedule,
        Some(ZoneId.of("Europe/Warsaw")),
        Set(datasetA, datasetT)
      )
    ),
    right(
      DatasetDescriptor.from(
        datasetT,
        Some("Synthetic T dataset"),
        SourceFormat.GtfsSchedule,
        Some(ZoneId.of("Europe/Warsaw")),
        Set(datasetA, datasetM)
      )
    )
  )

  private val positionsFeed = feed(
    "positions",
    FeedKind.VehiclePositions,
    Set(datasetA),
    Vector(capability(TransitCapability.VehiclePositions))
  )
  private val tripUpdatesFeed = feed(
    "trip-updates",
    FeedKind.TripUpdates,
    Set(datasetA),
    Vector(capability(TransitCapability.TripUpdates))
  )
  private val combinedFeed = feed(
    "combined",
    FeedKind.CombinedRealtime,
    Set(datasetA, datasetM, datasetT),
    Vector(
      capability(TransitCapability.VehiclePositions),
      capability(TransitCapability.TripUpdates)
    )
  )

  private def metadata(
      feeds: Vector[FeedDescriptor] =
        Vector(positionsFeed, tripUpdatesFeed, combinedFeed),
      certification: ProviderCertification = ProviderCertification.Proposed,
      operationalState: ProviderOperationalState =
        ProviderOperationalState.NotMeasured
  ): ProviderMetadata =
    right(
      ProviderMetadata.from(
        providerId,
        Some("Synthetic provider fixture"),
        right(
          ProviderCoverage.from(
            right(DeclaredCoverage.subset(Set(regionA))),
            right(DeclaredCoverage.subset(Set(networkId)))
          )
        ),
        datasets,
        feeds,
        certification,
        operationalState
      )
    )

  private def snapshotScope(
      selectedFeed: FeedDescriptor,
      datasetId: DatasetId,
      capability: TransitCapability,
      additionalFeeds: Vector[FeedDescriptor] = Vector.empty
  ): FeedSnapshotScope =
    val allFeeds =
      (Vector(
        positionsFeed,
        tripUpdatesFeed,
        combinedFeed
      ) ++ additionalFeeds :+ selectedFeed)
        .groupBy(_.id)
        .values
        .map(_.head)
        .toVector
    val provider = metadata(feeds = allFeeds)
    val admitted = right(
      provider.admitSourceScope(
        selectedFeed.id,
        datasetId,
        sharedNamespace,
        capability,
        region = Some(regionA),
        network = Some(networkId),
        mode = Some(TransportMode.Tram)
      )
    )
    right(FeedSnapshotScope.from(admitted))

  test(
    "provider metadata keeps datasets, feeds and shared identity scopes distinct"
  ) {
    val descriptor = metadata()
    val positionsScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val tripScope = snapshotScope(
      tripUpdatesFeed,
      datasetA,
      TransitCapability.TripUpdates
    )
    val combinedScope = snapshotScope(
      combinedFeed,
      datasetM,
      TransitCapability.VehiclePositions
    )
    val positionsId =
      right(FeedEntityId.from(positionsScope.feedId, "entity-1"))
    val combinedId = right(FeedEntityId.from(combinedScope.feedId, "entity-1"))

    assertNotEquals(positionsId, combinedId)
    assertEquals(
      descriptor.datasets.map(_.id).toSet,
      Set(datasetA, datasetM, datasetT)
    )
    assertEquals(
      descriptor.feeds.map(_.id).toSet,
      Set(positionsFeed.id, tripUpdatesFeed.id, combinedFeed.id)
    )
    assertEquals(positionsScope.datasetId, datasetA)
    assertEquals(tripScope.capability, TransitCapability.TripUpdates)
    assertEquals(combinedScope.identityNamespace, sharedNamespace)
  }

  test(
    "capabilities distinguish supported, unsupported and unknown at feed scope"
  ) {
    val unavailableMode = right(
      DeclaredCoverage.subset(Set(TransportMode.Tram, TransportMode.Bus))
    )
    val scopedFeed = feed(
      "scoped",
      FeedKind.VehiclePositions,
      Set(datasetA),
      Vector(
        capability(
          TransitCapability.VehiclePositions,
          regions = right(DeclaredCoverage.subset(Set(regionA))),
          modes = unavailableMode
        ),
        capability(
          TransitCapability.ServiceAlerts,
          CapabilitySupport.Unsupported
        ),
        capability(TransitCapability.StopDepartures, CapabilitySupport.Unknown)
      )
    )
    val descriptor = metadata(feeds = Vector(scopedFeed))

    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        region = Some(regionA),
        network = Some(networkId),
        mode = Some(TransportMode.Tram)
      ),
      CapabilitySupport.Supported
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        region = Some(regionA),
        mode = Some(TransportMode.Ferry)
      ),
      CapabilitySupport.Unsupported
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        region = Some(right(RegionId.from("outside-region")))
      ),
      CapabilitySupport.Unsupported
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.ServiceAlerts
      ),
      CapabilitySupport.Unsupported
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.StopDepartures
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      descriptor.capabilitySupport(
        scopedFeed.id,
        datasetM,
        sharedNamespace,
        TransitCapability.VehiclePositions
      ),
      CapabilitySupport.Unknown
    )
  }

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
        mode = Some(TransportMode.Tram)
      )
    )
    val snapshotScope = right(FeedSnapshotScope.from(authorized))
    val source = right(RealtimeSourceContext.from(sharedNamespace, feedId))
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

  test("network alert selectors require declared network coverage") {
    val feedId = right(FeedId.from(providerId, "network-alerts"))
    val alertRoles = right(
      FeedIdentityScope.from(
        sharedNamespace,
        Set(datasetA),
        Set(SourceReferenceRole.Alert)
      )
    )
    val alertFeed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.ServiceAlerts,
        SourceFormat.GtfsRealtime,
        Vector(alertRoles),
        Vector(capability(TransitCapability.ServiceAlerts)),
        FeedUpdateSemantics.FullOnly
      )
    )
    val provider = metadata(feeds = Vector(alertFeed))
    val authorized = right(
      provider.admitSourceScope(
        feedId,
        datasetA,
        sharedNamespace,
        TransitCapability.ServiceAlerts,
        region = Some(regionA),
        network = Some(networkId)
      )
    )
    val snapshotScope = right(FeedSnapshotScope.from(authorized))
    val source = right(RealtimeSourceContext.from(sharedNamespace, feedId))
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val alertObservationId = right(
      SourceObservationId.from(feedId, "alert-observation-1")
    )
    val alertRecordMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.AuthoritativeSourceId(alertObservationId),
        None,
        None,
        None,
        receivedAt
      )
    )
    val text = right(LocalizedText.from(Some("en"), "Service update"))
    val alertId = right(AlertId.from(sharedNamespace, "alert-1"))
    val allowedSelector = right(
      AlertSelector.from(Vector(AlertTarget.Network(networkId)))
    )
    val outsideNetwork = right(NetworkId.from("outside-network"))
    val rejectedSelector = right(
      AlertSelector.from(Vector(AlertTarget.Network(outsideNetwork)))
    )
    val unrelatedDataset = right(
      DatasetId.from(providerId, "unrelated-alert-target")
    )
    val unrelatedNamespace = SourceNamespace.forDataset(unrelatedDataset)
    val unrelatedTrip = right(TripId.from(unrelatedNamespace, "trip-1"))
    val unrelatedRoute = right(RouteId.from(unrelatedNamespace, "route-1"))
    val unrelatedTripHints = right(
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
    val unrelatedTripReference = right(
      TripReference.unresolved(
        unrelatedTripHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val unrelatedTripSelector = right(
      AlertSelector.from(Vector(AlertTarget.Trip(unrelatedTripReference)))
    )
    val allowedAlert = right(
      ServiceAlert.from(
        alertRecordMetadata,
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(allowedSelector))
      )
    )
    val rejectedAlert = right(
      ServiceAlert.from(
        alertMetadata(source, receivedAt),
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(rejectedSelector))
      )
    )
    val unauthorizedTargetAlert = right(
      ServiceAlert.from(
        alertMetadata(source, receivedAt),
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(unrelatedTripSelector))
      )
    )
    val alertEntityKey = right(
      FeedEntityKey.from(
        snapshotScope,
        right(FeedEntityId.from(feedId, "alert-entity-1"))
      )
    )
    val allowedAlertRecord = right(
      FeedRecord.from(Some(alertEntityKey), allowedAlert)
    )
    val allowedRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(allowedAlertRecord)
      )
    )
    val rejectedRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(rejectedAlert))
      )
    )
    val unauthorizedTargetRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(unauthorizedTargetAlert))
      )
    )
    val acceptedAlertSnapshot = right(
      FeedSnapshot.serviceAlerts(
        snapshotScope,
        allowedRecords,
        None,
        receivedAt
      )
    )
    val acceptedAlertRecord = acceptedAlertSnapshot.result
      .asInstanceOf[FeedSnapshotResult.Records[ServiceAlert]]
      .upserts
      .head
    assertEquals(acceptedAlertRecord.entityKey, Some(alertEntityKey))
    assertEquals(
      acceptedAlertRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(alertObservationId)
    )
    assertEquals(acceptedAlertRecord.value.metadata.observedAt, None)
    assert(
      FeedSnapshot
        .serviceAlerts(
          snapshotScope,
          rejectedRecords,
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .serviceAlerts(
          snapshotScope,
          unauthorizedTargetRecords,
          None,
          receivedAt
        )
        .isLeft
    )
  }

  test("a declared vehicle identity authority can span realtime feeds") {
    val positionsScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val combinedScope = snapshotScope(
      combinedFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val vehicleId = right(VehicleId.from(sharedNamespace, "shared-vehicle-1"))
    val position = right(
      GeoPosition.from(0.0, 0.0).toEither.left.map(_.head)
    )
    val received = Instant.parse("2026-12-07T10:00:15Z")

    def snapshotFor(
        scope: FeedSnapshotScope
    ): Either[DomainError, FeedSnapshot[VehicleObservation]] =
      val source =
        right(RealtimeSourceContext.from(scope.identityNamespace, scope.feedId))
      val observationMetadata = right(
        ObservationMetadata.from(
          source,
          ObservationIdentityEvidence.NoStableId,
          Some(Instant.parse("2026-12-07T10:00:00Z")),
          None,
          None,
          received
        )
      )
      val observation = right(
        PositionedVehicleObservation.from(
          observationMetadata,
          position,
          PositionEvidence.Observed,
          Some(vehicleId),
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          None
        )
      )
      val records = right(
        FeedSnapshotResult.records(
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector(unkeyed(observation))
        )
      )
      FeedSnapshot.vehiclePositions(scope, records, None, received)

    assert(snapshotFor(positionsScope).isRight)
    assert(snapshotFor(combinedScope).isRight)
  }

  test(
    "request admission keeps invalid, unknown, unsupported and unavailable distinct"
  ) {
    val provider = metadata()
    val supported = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val missingCoverageSelector = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      mode = Some(TransportMode.Tram)
    )
    val unknownFeed = provider.admitSourceScope(
      right(FeedId.from(providerId, "not-declared")),
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val unknownCapability = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.TripUpdates,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val outsideCoverage = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(right(RegionId.from("outside-region"))),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val unavailableProvider = metadata(
      operationalState = ProviderOperationalState.Unavailable
    )
    val unavailable = unavailableProvider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )

    assert(supported.isRight)
    assertEquals(
      missingCoverageSelector.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      unknownFeed.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      unknownCapability.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.UnknownCapability)
    )
    assertEquals(
      outsideCoverage.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.OutOfDeclaredCoverage)
    )
    assertEquals(
      unavailable.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.ProviderUnavailable)
    )
  }

  test("feed descriptors validate known semantics and retain unknown formats") {
    val scope = feedScope(Set(datasetA))
    val supportedPositions = capability(TransitCapability.VehiclePositions)
    val incompatible = FeedDescriptor.from(
      right(FeedId.from(providerId, "incompatible-format")),
      FeedKind.VehiclePositions,
      SourceFormat.GtfsSchedule,
      Vector(scope),
      Vector(supportedPositions),
      FeedUpdateSemantics.FullOnly
    )
    val repeatedScope = FeedDescriptor.from(
      right(FeedId.from(providerId, "repeated-scope")),
      FeedKind.VehiclePositions,
      SourceFormat.GtfsRealtime,
      Vector(scope, scope),
      Vector(supportedPositions),
      FeedUpdateSemantics.FullOnly
    )
    val unknownFormat = right(
      FeedDescriptor.from(
        right(FeedId.from(providerId, "future-format")),
        FeedKind.Other("CITY_SPECIFIC"),
        SourceFormat.Other("CITY_REALTIME"),
        Vector(scope),
        Vector(supportedPositions),
        FeedUpdateSemantics.FullOnly
      )
    )
    val unknownMetadata = metadata(feeds = Vector(unknownFormat))

    assert(incompatible.isLeft)
    assert(repeatedScope.isLeft)
    assertEquals(unknownFormat.format, SourceFormat.Other("CITY_REALTIME"))
    assertEquals(
      unknownMetadata.capabilitySupport(
        unknownFormat.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      unknownMetadata
        .admitSourceScope(
          unknownFormat.id,
          datasetA,
          sharedNamespace,
          TransitCapability.VehiclePositions,
          region = Some(regionA),
          network = Some(networkId),
          mode = Some(TransportMode.Tram)
        )
        .left
        .toOption
        .map(_.problem),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
  }

  test("certification is independent from operational state") {
    assertEquals(
      metadata(
        certification = ProviderCertification.Proposed,
        operationalState = ProviderOperationalState.Healthy
      ).certification,
      ProviderCertification.Proposed
    )
    assertEquals(
      metadata(
        certification = ProviderCertification.Rejected,
        operationalState = ProviderOperationalState.Healthy
      ).operationalState,
      ProviderOperationalState.Healthy
    )
    assertEquals(
      metadata(
        certification = ProviderCertification.Verified,
        operationalState = ProviderOperationalState.Unavailable
      ).certification,
      ProviderCertification.Verified
    )
  }

  test(
    "provider metadata rejects duplicate IDs and invalid ownership relationships"
  ) {
    assert(
      ProviderMetadata
        .from(
          providerId,
          None,
          right(
            ProviderCoverage
              .from(DeclaredCoverage.Unspecified, DeclaredCoverage.Unspecified)
          ),
          datasets,
          Vector(positionsFeed, positionsFeed),
          ProviderCertification.Proposed,
          ProviderOperationalState.NotMeasured
        )
        .isLeft
    )
    assert(
      ProviderMetadata
        .from(
          providerId,
          None,
          right(
            ProviderCoverage
              .from(DeclaredCoverage.Unspecified, DeclaredCoverage.Unspecified)
          ),
          datasets :+ datasets.head,
          Vector.empty,
          ProviderCertification.Proposed,
          ProviderOperationalState.NotMeasured
        )
        .isLeft
    )
    assert(
      FeedIdentityScope
        .from(
          sharedNamespace,
          Set(
            right(
              DatasetId
                .from(right(ProviderId.from("other-provider")), "foreign")
            )
          )
        )
        .isLeft
    )
    assert(DeclaredCoverage.subset(Set.empty[RegionId]).isLeft)
  }

  test(
    "typed snapshots preserve full, partial, delta, empty and unchanged outcomes"
  ) {
    val deltaCapableFeed = feed(
      "delta-capable-test-feed",
      FeedKind.VehiclePositions,
      Set(datasetA),
      Vector(capability(TransitCapability.VehiclePositions)),
      FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
    )
    val deltaUnsupportedFeed = feed(
      "delta-without-removals-test-feed",
      FeedKind.VehiclePositions,
      Set(datasetA),
      Vector(capability(TransitCapability.VehiclePositions)),
      FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Unsupported)
    )
    val fullScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val deltaScope = snapshotScope(
      deltaCapableFeed,
      datasetA,
      TransitCapability.VehiclePositions,
      Vector(deltaCapableFeed)
    )
    val unsupportedRemovalScope = snapshotScope(
      deltaUnsupportedFeed,
      datasetA,
      TransitCapability.VehiclePositions,
      Vector(deltaUnsupportedFeed)
    )
    val fullEmpty = right(
      FeedSnapshotResult.records[PositionedVehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector.empty
      )
    )
    val partialEmpty = right(
      FeedSnapshotResult.records[PositionedVehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Partial,
        Vector.empty,
        diagnostics = Some(
          right(
            SnapshotDiagnostics.from(
              None,
              None,
              Set(SnapshotDiagnosticCategory.IncompleteCoverage)
            )
          )
        )
      )
    )
    val fullSnapshot = right(
      FeedSnapshot.vehiclePositions(
        fullScope,
        fullEmpty,
        None,
        Instant.parse("2026-12-07T10:00:00Z")
      )
    )
    val partialSnapshot = right(
      FeedSnapshot.vehiclePositions(
        fullScope,
        partialEmpty,
        None,
        Instant.parse("2026-12-07T10:00:00Z")
      )
    )
    val unchanged = right(
      FeedSnapshot.vehiclePositions(
        fullScope,
        FeedSnapshotResult.Unchanged,
        None,
        Instant.parse("2026-12-07T10:01:00Z")
      )
    )
    val removal = right(
      FeedEntityKey.from(
        deltaScope,
        right(FeedEntityId.from(deltaCapableFeed.id, "deleted-entity"))
      )
    )
    val delta = right(
      FeedSnapshotResult.records[PositionedVehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector.empty,
        Vector(removal),
        Some(
          right(
            SnapshotDiagnostics.from(
              None,
              None,
              Set(SnapshotDiagnosticCategory.IncompleteCoverage)
            )
          )
        )
      )
    )

    assert(fullSnapshot.result.isInstanceOf[FeedSnapshotResult.Records[?]])
    assert(partialSnapshot.result.isInstanceOf[FeedSnapshotResult.Records[?]])
    assertEquals(unchanged.result, FeedSnapshotResult.Unchanged)
    assert(
      FeedSnapshot
        .vehiclePositions(
          deltaScope,
          delta,
          None,
          Instant.parse("2026-12-07T10:02:00Z")
        )
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          unsupportedRemovalScope,
          delta,
          None,
          Instant.parse("2026-12-07T10:02:00Z")
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          fullScope,
          FeedSnapshotResult.Unchanged,
          Some(Instant.parse("2026-12-07T10:02:00Z")),
          Instant.parse("2026-12-07T10:02:00Z")
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[PositionedVehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector.empty,
          Vector(removal)
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          fullScope,
          right(
            FeedSnapshotResult.records[PositionedVehicleObservation](
              SnapshotUpdateMode.Delta,
              SnapshotCompleteness.Complete,
              Vector.empty
            )
          ),
          None,
          Instant.parse("2026-12-07T10:03:00Z")
        )
        .isLeft
    )
  }

  test("delta entity keys bind feed, dataset, capability and independent IDs") {
    val deltaFeed = feed(
      "partitioned-delta-feed",
      FeedKind.CombinedRealtime,
      Set(datasetA, datasetM),
      Vector(
        capability(TransitCapability.VehiclePositions),
        capability(TransitCapability.TripUpdates)
      ),
      FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
    )
    val feedList = Vector(deltaFeed)
    val scopeA = snapshotScope(
      deltaFeed,
      datasetA,
      TransitCapability.VehiclePositions,
      feedList
    )
    val scopeM = snapshotScope(
      deltaFeed,
      datasetM,
      TransitCapability.VehiclePositions,
      feedList
    )
    val tripScope = snapshotScope(
      deltaFeed,
      datasetA,
      TransitCapability.TripUpdates,
      feedList
    )
    val otherFeedScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val feedEntityId = right(FeedEntityId.from(deltaFeed.id, "entity-17"))
    val key = right(FeedEntityKey.from(scopeA, feedEntityId))
    val sameKey = right(FeedEntityKey.from(scopeA, feedEntityId))
    val source =
      right(RealtimeSourceContext.from(sharedNamespace, deltaFeed.id))
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val observationId = right(
      SourceObservationId.from(deltaFeed.id, "observation-42")
    )
    val observationMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.AuthoritativeSourceId(observationId),
        Some(Instant.parse("2026-12-07T10:00:00Z")),
        None,
        None,
        receivedAt
      )
    )
    val observation = right(
      PositionlessVehicleUpdate.from(
        observationMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val keyedRecord: FeedRecord[VehicleObservation] = right(
      FeedRecord.from[VehicleObservation](Some(key), observation)
    )
    val anonymousRecord: FeedRecord[VehicleObservation] = right(
      FeedRecord.from[VehicleObservation](None, observation)
    )
    val diagnostic = right(
      SnapshotDiagnostics.from(
        None,
        None,
        Set(SnapshotDiagnosticCategory.IncompleteCoverage)
      )
    )
    val partialDiagnostics = Some(diagnostic)
    val deltaUpsert = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector(keyedRecord),
        diagnostics = partialDiagnostics
      )
    )
    val deltaRemoval = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector.empty,
        Vector(sameKey),
        partialDiagnostics
      )
    )
    val fullAnonymous = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(anonymousRecord)
      )
    )
    val deltaAnonymous = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector(anonymousRecord),
        diagnostics = partialDiagnostics
      )
    )
    val deltaRecord =
      deltaUpsert.asInstanceOf[FeedSnapshotResult.Records[VehicleObservation]]
    val tripUpdate = right(
      TripUpdate.from(
        observationMetadata,
        None,
        None,
        Vector.empty,
        SourceTripRelationship.Unknown(None),
        Some(Instant.parse("2026-12-07T10:00:05Z"))
      )
    )
    val tripEntityKey = right(FeedEntityKey.from(tripScope, feedEntityId))
    val tripRecord = right(
      FeedRecord.from(Some(tripEntityKey), tripUpdate)
    )
    val tripRecords = right(
      FeedSnapshotResult.records[TripUpdate](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(tripRecord)
      )
    )
    val tripSnapshot = right(
      FeedSnapshot.tripUpdates(tripScope, tripRecords, None, receivedAt)
    )

    assertEquals(key.entityId, feedEntityId)
    assertEquals(
      keyedRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(observationId)
    )
    assertEquals(deltaRecord.upserts.head.entityKey, Some(sameKey))
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaUpsert, None, receivedAt)
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaRemoval, None, receivedAt)
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, fullAnonymous, None, receivedAt)
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaAnonymous, None, receivedAt)
        .isLeft
    )
    val tripSnapshotRecord = tripSnapshot.result
      .asInstanceOf[FeedSnapshotResult.Records[TripUpdate]]
      .upserts
      .head
    assertEquals(tripSnapshotRecord.entityKey, Some(tripEntityKey))
    assertEquals(
      tripSnapshotRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(observationId)
    )
    assertEquals(
      tripSnapshotRecord.value.calculatedAt,
      Some(Instant.parse("2026-12-07T10:00:05Z"))
    )

    val wrongDatasetKey = right(FeedEntityKey.from(scopeM, feedEntityId))
    val wrongCapabilityKey = right(FeedEntityKey.from(tripScope, feedEntityId))
    val wrongFeedKey = right(
      FeedEntityKey.from(
        otherFeedScope,
        right(FeedEntityId.from(positionsFeed.id, "entity-17"))
      )
    )
    def removalResult(entityKey: FeedEntityKey) =
      right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector.empty,
          Vector(entityKey),
          partialDiagnostics
        )
      )

    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          removalResult(wrongDatasetKey),
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          removalResult(wrongCapabilityKey),
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, removalResult(wrongFeedKey), None, receivedAt)
        .isLeft
    )
    val unrelatedSource = right(
      RealtimeSourceContext.from(sharedNamespace, positionsFeed.id)
    )
    val mismatchedSourceMetadata = right(
      ObservationMetadata.from(
        unrelatedSource,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )
    val mismatchedSourceValue = right(
      PositionlessVehicleUpdate.from(
        mismatchedSourceMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val mismatchedSourceRecord = right(
      FeedRecord.from[VehicleObservation](Some(key), mismatchedSourceValue)
    )
    val mismatchedSourceRecords = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(mismatchedSourceRecord)
      )
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          mismatchedSourceRecords,
          None,
          receivedAt
        )
        .isLeft
    )
    val stalePublicationMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        Some(Instant.parse("2026-12-07T10:00:00Z")),
        receivedAt
      )
    )
    val stalePublicationValue = right(
      PositionlessVehicleUpdate.from(
        stalePublicationMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val stalePublicationRecord = right(
      FeedRecord.from[VehicleObservation](Some(key), stalePublicationValue)
    )
    val stalePublicationRecords = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(stalePublicationRecord)
      )
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          stalePublicationRecords,
          Some(Instant.parse("2026-12-07T10:00:01Z")),
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector(keyedRecord, keyedRecord),
          diagnostics = partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector.empty,
          Vector(key, sameKey),
          partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector(keyedRecord),
          Vector(sameKey),
          partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector.empty,
          Vector(key)
        )
        .isLeft
    )
  }

  test("partial snapshot diagnostics stay bounded and distinct from complete") {
    val feedScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val incomplete = right(
      SnapshotDiagnostics.from(
        None,
        None,
        Set(SnapshotDiagnosticCategory.IncompleteCoverage)
      )
    )
    val rejected = right(
      SnapshotDiagnostics.from(
        Some(3L),
        None,
        Set(SnapshotDiagnosticCategory.MalformedRecords)
      )
    )

    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Partial,
          Vector.empty,
          diagnostics = Some(incomplete)
        )
        .isRight
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Partial,
          Vector.empty,
          diagnostics = Some(rejected)
        )
        .isRight
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Partial,
          Vector.empty
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector.empty,
          diagnostics = Some(rejected)
        )
        .isLeft
    )
    assert(SnapshotDiagnostics.from(Some(-1L), None, Set.empty).isLeft)
    assert(
      SnapshotDiagnostics
        .from(Some(SnapshotDiagnostics.MaxCount + 1), None, Set.empty)
        .isLeft
    )
    val unchanged = FeedSnapshot.vehiclePositions(
      feedScope,
      FeedSnapshotResult.Unchanged,
      None,
      receivedAt
    )
    assert(unchanged.isRight)
  }

  test(
    "snapshot scope does not imply other datasets or capabilities complete"
  ) {
    val scope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val unknownDataset = right(DatasetId.from(providerId, "unlisted-dataset"))
    val unknownFeedCapability = metadata().admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.TripUpdates,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val unknownDatasetAdmission = metadata().admitSourceScope(
      positionsFeed.id,
      unknownDataset,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )

    assertEquals(scope.datasetId, datasetA)
    assertEquals(scope.capability, TransitCapability.VehiclePositions)
    assert(
      unknownDatasetAdmission.isLeft
    )
    assert(unknownFeedCapability.isLeft)
    assert(
      !typeChecks("""
        import toolycity.domain.*
        val scope: FeedSnapshotScope = ???
        val updates: FeedSnapshotResult[TripUpdate] = ???
        FeedSnapshot.vehiclePositions(scope, updates, None, ???)
      """)
    )
  }
