package toolycity.domain

import java.time.Duration
import java.time.Instant
import munit.FunSuite
import ProviderMetadataFixtures.*
import scala.compiletime.testing.typeChecks

final class ProviderSnapshotCompletenessSuite extends FunSuite:
  test("snapshot completeness scope preserves filters and dataset provenance") {
    val regionB = right(RegionId.from("test-region-b"))
    val networkB = right(NetworkId.from("test-network-b"))
    val providerWide = right(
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
        Vector(combinedFeed),
        ProviderCertification.Proposed,
        ProviderOperationalState.Healthy
      )
    )
    def selectedScope(
        datasetId: DatasetId = datasetA,
        region: Option[RegionId] = None,
        network: Option[NetworkId] = None,
        mode: Option[TransportMode] = None
    ): FeedSnapshotScope =
      right(
        FeedSnapshotScope.from(
          right(
            providerWide.admitSourceScope(
              combinedFeed.id,
              datasetId,
              sharedNamespace,
              TransitCapability.VehiclePositions,
              region,
              network,
              mode,
              AdmissionPurpose.ControlledValidation
            )
          )
        )
      )

    val busScope = selectedScope(
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Bus)
    )
    val equivalentBusScope = selectedScope(
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Bus)
    )
    val tramScope = selectedScope(
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val otherRegionScope = selectedScope(
      region = Some(regionB),
      network = Some(networkId),
      mode = Some(TransportMode.Bus)
    )
    val otherNetworkScope = selectedScope(
      region = Some(regionA),
      network = Some(networkB),
      mode = Some(TransportMode.Bus)
    )
    val unfilteredScope = selectedScope()
    val feedEntityId = right(FeedEntityId.from(combinedFeed.id, "shared-id"))
    val busEntityKey = right(FeedEntityKey.from(busScope, feedEntityId))
    val tramEntityKey = right(FeedEntityKey.from(tramScope, feedEntityId))

    assertEquals(busScope.region, Some(regionA))
    assertEquals(busScope.network, Some(networkId))
    assertEquals(busScope.mode, Some(TransportMode.Bus))
    assertEquals(unfilteredScope.region, None)
    assertEquals(unfilteredScope.network, None)
    assertEquals(unfilteredScope.mode, None)
    assertEquals(busScope, equivalentBusScope)
    assertEquals(busScope.hashCode, equivalentBusScope.hashCode)
    assertNotEquals(busScope, tramScope)
    assertNotEquals(busScope, otherRegionScope)
    assertNotEquals(busScope, otherNetworkScope)
    assertNotEquals(busScope, unfilteredScope)
    assertEquals(busEntityKey, tramEntityKey)

    val sourceA = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, combinedFeed.id)
    )
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val observationMetadata = right(
      ObservationMetadata.from(
        sourceA,
        ObservationIdentityEvidence.NoStableId,
        Some(Instant.parse("2026-12-07T10:00:00Z")),
        None,
        None,
        receivedAt
      )
    )
    val stableVehicleId = right(
      VehicleId.from(sharedNamespace, "shared-vehicle-id")
    )
    val observation = right(
      PositionlessVehicleUpdate.from(
        observationMetadata,
        Some(stableVehicleId),
        None,
        None,
        None,
        None
      )
    )
    val candidates = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(observation))
      )
    )
    val snapshotA = right(
      FeedSnapshot.vehiclePositions(busScope, candidates, None, receivedAt)
    )
    val scopeB = selectedScope(
      datasetId = datasetM,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Bus)
    )
    val admittedRecords = snapshotA.result
      .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]

    assertEquals(admittedRecords.scope, busScope)
    assertEquals(admittedRecords.upserts.head.scope, busScope)
    assertEquals(
      admittedRecords.upserts.head.value.vehicleId,
      Some(stableVehicleId)
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeB, candidates, None, receivedAt)
        .isLeft
    )
    assertEquals(
      admittedRecords.upserts.head.value.vehicleId,
      Some(stableVehicleId)
    )
    assert(!typeChecks("""
      val candidate: FeedRecord[VehicleObservation] = ???
      val admitted: AdmittedFeedRecord[VehicleObservation] = candidate
    """))
  }

  test("snapshot receipt bounds preserve each record's source timestamps") {
    val scope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val source = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, positionsFeed.id)
    )
    val completion = Instant.parse("2026-12-07T10:00:15Z")
    def candidate(
        recordReceivedAt: Instant,
        measuredAt: Option[Instant]
    ): FeedSnapshotResult[VehicleObservation] =
      val observationMetadata = right(
        ObservationMetadata.from(
          source,
          ObservationIdentityEvidence.NoStableId,
          measuredAt,
          None,
          None,
          recordReceivedAt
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
      right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector(unkeyed(observation))
        )
      )

    val equalReceipt = right(
      FeedSnapshot.vehiclePositions(
        scope,
        candidate(completion, Some(completion.plusSeconds(30))),
        None,
        completion
      )
    )
    val earlierReceipt = right(
      FeedSnapshot.vehiclePositions(
        scope,
        candidate(
          completion.minusSeconds(5),
          Some(completion.minusSeconds(10))
        ),
        None,
        completion
      )
    )
    val laterReceipt = FeedSnapshot.vehiclePositions(
      scope,
      candidate(completion.plusSeconds(1), Some(completion.minusSeconds(10))),
      None,
      completion
    )
    val laterAcquisition = right(
      FeedSnapshot.vehiclePositions(
        scope,
        candidate(
          completion.minusSeconds(10),
          Some(Instant.parse("2026-12-07T09:00:00Z"))
        ),
        None,
        completion.plus(Duration.ofMinutes(10))
      )
    )
    val stalePolicy = right(
      FreshnessPolicy.from(Duration.ofMinutes(5), Duration.ofSeconds(30))
    )
    val staleRecord = laterAcquisition.result
      .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
      .upserts
      .head
      .value
    val futureMeasuredAt = equalReceipt.result
      .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
      .upserts
      .head
      .value
      .metadata
      .observedAt

    assertEquals(equalReceipt.receivedAt, completion)
    assertEquals(earlierReceipt.receivedAt, completion)
    assert(laterReceipt.isLeft)
    assertEquals(
      staleRecord.metadata.observedAt,
      Some(Instant.parse("2026-12-07T09:00:00Z"))
    )
    assertEquals(
      staleRecord.metadata.receivedAt,
      completion.minusSeconds(10)
    )
    assertEquals(
      right(
        Freshness.evaluate(
          staleRecord.metadata.observedAt,
          laterAcquisition.receivedAt,
          stalePolicy
        )
      ),
      FreshnessStatus.Stale(Duration.ofMinutes(70).plusSeconds(15))
    )
    assertEquals(
      equalReceipt.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        .upserts
        .head
        .value
        .metadata
        .observedAt,
      Some(completion.plusSeconds(30))
    )
    assertEquals(
      right(Freshness.evaluate(futureMeasuredAt, completion, stalePolicy)),
      FreshnessStatus.FutureWithinTolerance(Duration.ofSeconds(30))
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scope,
          candidate(completion, None),
          None,
          null
        )
        .isLeft
    )
    assert(
      ObservationMetadata
        .from(
          source,
          ObservationIdentityEvidence.NoStableId,
          None,
          None,
          None,
          null
        )
        .isLeft
    )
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
    val emptyAlertCandidates = right(
      FeedSnapshotResult.records[ServiceAlert](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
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

    assert(
      fullSnapshot.result
        .isInstanceOf[AdmittedFeedSnapshotResult.Records[?]]
    )
    assert(
      partialSnapshot.result
        .isInstanceOf[AdmittedFeedSnapshotResult.Records[?]]
    )
    assertEquals(unchanged.result, AdmittedFeedSnapshotResult.Unchanged)
    assertEquals(fullSnapshot.scope, fullScope)
    assertEquals(partialSnapshot.scope, fullScope)
    assertEquals(unchanged.scope, fullScope)
    assertEquals(unchanged.publishedAt, None)
    assertEquals(unchanged.sourceScheduleVersionHint, None)
    assert(
      FeedSnapshot
        .serviceAlerts(
          fullScope,
          emptyAlertCandidates,
          None,
          Instant.parse("2026-12-07T10:00:00Z")
        )
        .isLeft
    )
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
