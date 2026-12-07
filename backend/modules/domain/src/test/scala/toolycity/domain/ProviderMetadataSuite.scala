package toolycity.domain

import munit.FunSuite
import ProviderMetadataFixtures.*

final class ProviderMetadataSuite extends FunSuite:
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
      FeedKind.CombinedRealtime,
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
