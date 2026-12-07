package toolycity.domain

import java.time.Instant
import java.time.ZoneId
import munit.FunSuite
import scala.compiletime.testing.typeChecks

final class ProviderMetadataSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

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
    right(FeedIdentityScope.from(sharedNamespace, datasets))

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

  test(
    "provider metadata keeps datasets, feeds and shared identity scopes distinct"
  ) {
    val descriptor = metadata()
    val positionsScope = right(
      FeedSnapshotScope.from(
        positionsFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
    )
    val tripScope = right(
      FeedSnapshotScope.from(
        tripUpdatesFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.TripUpdates
      )
    )
    val combinedScope = right(
      FeedSnapshotScope.from(
        combinedFeed,
        datasetM,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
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
        mode = Some(TransportMode.Tram)
      ),
      CapabilitySupport.Supported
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
    val fullScope = right(
      FeedSnapshotScope.from(
        positionsFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
    )
    val deltaScope = right(
      FeedSnapshotScope.from(
        deltaCapableFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
    )
    val unsupportedRemovalScope = right(
      FeedSnapshotScope.from(
        deltaUnsupportedFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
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
        Vector.empty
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
    val removal =
      right(FeedEntityId.from(deltaCapableFeed.id, "deleted-entity"))
    val delta = right(
      FeedSnapshotResult.records[PositionedVehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector.empty,
        Vector(removal)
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

  test(
    "snapshot scope does not imply other datasets or capabilities complete"
  ) {
    val scope = right(
      FeedSnapshotScope.from(
        positionsFeed,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions
      )
    )
    val unknownDataset = right(DatasetId.from(providerId, "unlisted-dataset"))
    val unknownFeedCapability = FeedSnapshotScope.from(
      positionsFeed,
      datasetA,
      sharedNamespace,
      TransitCapability.TripUpdates
    )

    assertEquals(scope.datasetId, datasetA)
    assertEquals(scope.capability, TransitCapability.VehiclePositions)
    assert(
      FeedSnapshotScope
        .from(
          positionsFeed,
          unknownDataset,
          sharedNamespace,
          TransitCapability.VehiclePositions
        )
        .isLeft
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
