package toolycity.api.catalog

import java.time.Instant
import munit.FunSuite
import scala.concurrent.duration.*
import toolycity.domain.*

final class PublicCatalogSuite extends FunSuite:
  private val now = Instant.parse("2026-12-30T12:00:00Z")
  private val gzmRegion = right(RegionId.from("gzm"))
  private val gzmNetwork = right(NetworkId.from("gzm-metropolitan"))

  test("the product catalog has five stable regions and GZM membership") {
    val snapshot =
      project(Vector.empty, PublicReadPolicy.disabled, Vector.empty)
    val regions = snapshot.regions.regions
    assertEquals(
      regions.map(_.id),
      Vector("warsaw", "krakow", "gdansk", "poznan", "gzm")
    )
    assertEquals(
      regions.find(_.id == "gdansk").map(_.status),
      Some("unsupported")
    )
    assertEquals(
      regions.find(_.id == "poznan").map(_.status),
      Some("unsupported")
    )
    val gzm = regions.find(_.id == "gzm").get
    assertEquals(gzm.kind, "metropolitan")
    assertEquals(gzm.status, "unsupported")
    assertEquals(gzm.cities.size, 41)
    assertEquals(gzm.networks.size, 1)
    assertEquals(gzm.networks.head.id, "gzm-metropolitan")
    assertEquals(gzm.networks.head.cityIds.size, 41)
  }

  test("read scope parsing is canonical and includes the full identity scope") {
    val scope =
      vehicleProvider("scope-provider", "scope-region", "scope-network").scope
    val token = scope.key
    assertEquals(PublicReadScope.parse(token), Right(scope))
    assert(
      PublicReadScope.parse(token.toUpperCase(java.util.Locale.ROOT)).isLeft
    )
    assert(PublicReadPolicy.parse(s"$token;$token").isLeft)
    assert(PublicReadPolicy.parse("provider|dataset").isLeft)
  }

  test("two authorized regions remain independent with duplicate source IDs") {
    val first = vehicleProvider("provider-one", "region-one", "network-one")
    val second = vehicleProvider("provider-two", "region-two", "network-two")
    val entries = Vector(first.entry, second.entry)
    val policy = policyFor(first.scope, second.scope)
    val runtime = Vector(first, second).map(value =>
      healthy(value, Instant.parse("2026-12-30T11:59:50Z"))
    )
    val regions = Vector(
      productRegion(first.region, first.network),
      productRegion(second.region, second.network)
    )
    val snapshot = project(entries, policy, runtime, regions)

    assertEquals(
      snapshot.capabilitiesByRegion("region-one").status,
      "available"
    )
    assertEquals(
      snapshot.capabilitiesByRegion("region-two").status,
      "available"
    )
    assertEquals(
      snapshot
        .capabilitiesByRegion("region-one")
        .capabilities
        .find(_.capability == "vehicle_positions")
        .map(_.providerIds),
      Some(Vector("provider-one"))
    )
    assertEquals(
      snapshot.providers.providers.map(_.providerId),
      Vector("provider-one", "provider-two")
    )
    assert(
      snapshot.providers.providers.forall(
        _.feeds.head.publicationStatus == "authorized"
      )
    )
  }

  test(
    "GZM can expose multiple providers and capabilities without city conflation"
  ) {
    val vehicles = vehicleProvider(
      "gzm-vehicles",
      "gzm",
      "gzm-metropolitan",
      feedName = "positions"
    )
    val alerts = provider(
      providerName = "gzm-alerts",
      regionName = "gzm",
      networkName = "gzm-metropolitan",
      feedName = "alerts",
      datasetName = "alerts",
      capability = TransitCapability.ServiceAlerts,
      feedKind = FeedKind.ServiceAlerts,
      format = SourceFormat.GtfsRealtime,
      updateSemantics = FeedUpdateSemantics.FullOnly
    )
    val entries = Vector(
      vehicles.entry.copy(
        citiesByNetwork = Map(gzmNetwork -> Vector.empty)
      ),
      alerts.entry.copy(
        citiesByNetwork = Map(gzmNetwork -> Vector.empty)
      )
    )
    val snapshot = project(
      entries,
      policyFor(vehicles.scope, alerts.scope),
      Vector(
        healthy(vehicles, now.minusSeconds(5)),
        healthy(alerts, now.minusSeconds(4))
      )
    )

    val gzm = snapshot.regions.regions.find(_.id == "gzm").get
    assertEquals(gzm.status, "available")
    assertEquals(gzm.cities.size, 41)
    assert(gzm.cities.exists(_.id == "katowice"))
    assert(gzm.cities.forall(_.networkIds == Vector("gzm-metropolitan")))
    assertEquals(
      snapshot.providers.providers.map(_.providerId),
      Vector("gzm-alerts", "gzm-vehicles")
    )
    assertEquals(
      snapshot
        .capabilitiesByRegion("gzm")
        .capabilities
        .find(_.capability == "vehicle_positions")
        .map(_.availability),
      Some("available")
    )
    assertEquals(
      snapshot
        .capabilitiesByRegion("gzm")
        .capabilities
        .find(_.capability == "service_alerts")
        .map(_.availability),
      Some("available")
    )
  }

  test(
    "publication authorization is verified, production-only and feed-scoped"
  ) {
    val provider = twoFeedProvider()
    val policy = right(PublicReadPolicy.from(Vector(provider.firstScope)))
    assert(
      policy.authorizes(
        provider.metadata,
        provider.firstScope,
        AdmissionPurpose.Production
      )
    )
    assert(
      !policy.authorizes(
        provider.metadata,
        provider.firstScope,
        AdmissionPurpose.ControlledValidation
      )
    )

    val entry = ProviderCatalogEntry(
      provider.metadata,
      registered = true,
      Vector(provider.network),
      Map(provider.network.id -> Vector(provider.city))
    )
    val runtime = Vector(
      ProviderRuntimeEvidence(
        provider.metadata.providerId,
        provider.firstFeed,
        ProviderRuntimeState.Healthy,
        available = true,
        None,
        Some(now.minusSeconds(10)),
        Some(now.minusSeconds(12)),
        1.minute
      ),
      ProviderRuntimeEvidence(
        provider.metadata.providerId,
        provider.secondFeed,
        ProviderRuntimeState.Healthy,
        available = true,
        None,
        Some(now.minusSeconds(8)),
        Some(now.minusSeconds(9)),
        1.minute
      )
    )
    val snapshot = project(
      Vector(entry),
      policy,
      runtime,
      Vector(productRegion(provider.region, provider.network))
    )
    val feeds = snapshot.providers.providers.head.feeds
    assertEquals(feeds.map(_.id), Vector("feed-one", "feed-two"))
    assertEquals(
      feeds.map(_.publicationStatus),
      Vector("authorized", "awaiting_authorization")
    )
    assertEquals(
      feeds.head.lastSuccessfulAt,
      Some(now.minusSeconds(10).toString)
    )
    assertEquals(feeds(1).lastSuccessfulAt, None)
  }

  test(
    "disabled, degraded and stale states preserve actual source timestamps"
  ) {
    val provider =
      vehicleProvider("status-provider", "status-region", "status-network")
    val entry = provider.entry
    val policy = policyFor(provider.scope)
    val disabled = ProviderRuntimeEvidence(
      provider.metadata.providerId,
      provider.feed,
      ProviderRuntimeState.Disabled,
      available = false,
      None,
      Some(now.minusSeconds(10)),
      Some(now.minusSeconds(11)),
      1.minute
    )
    val snapshot = project(
      Vector(entry),
      policy,
      Vector(disabled),
      Vector(productRegion(provider.region, provider.network))
    )
    assertEquals(
      snapshot.capabilitiesByRegion("status-region").status,
      "disabled"
    )
    assertEquals(
      snapshot.providers.providers.head.operationalStatus,
      "disabled"
    )
    assertEquals(
      snapshot.providers.providers.head.feeds.head.lastSuccessfulAt,
      Some(now.minusSeconds(10).toString)
    )

    val degraded = disabled.copy(
      state = ProviderRuntimeState.Degraded,
      available = true
    )
    val degradedSnapshot = project(
      Vector(entry),
      policy,
      Vector(degraded),
      Vector(productRegion(provider.region, provider.network))
    )
    assertEquals(
      degradedSnapshot.capabilitiesByRegion("status-region").status,
      "degraded"
    )

    val stale = disabled.copy(
      state = ProviderRuntimeState.Healthy,
      available = true,
      lastSuccessfulAt = Some(now.minusSeconds(120)),
      sourceObservedAt = Some(now.minusSeconds(121))
    )
    val staleSnapshot = project(
      Vector(entry),
      policy,
      Vector(stale),
      Vector(productRegion(provider.region, provider.network))
    )
    val feed = staleSnapshot.providers.providers.head.feeds.head
    assertEquals(
      staleSnapshot.capabilitiesByRegion("status-region").status,
      "stale"
    )
    assertEquals(feed.lastSuccessfulAt, Some(now.minusSeconds(120).toString))
    assertEquals(feed.sourceObservedAt, Some(now.minusSeconds(121).toString))
    assertEquals(feed.lastAttemptAt, None)
  }

  private final case class SyntheticProvider(
      entry: ProviderCatalogEntry,
      metadata: ProviderMetadata,
      region: Region,
      network: Network,
      city: City,
      feed: FeedId,
      scope: PublicReadScope
  )

  private final case class SyntheticTwoFeedProvider(
      metadata: ProviderMetadata,
      region: Region,
      network: Network,
      city: City,
      firstFeed: FeedId,
      secondFeed: FeedId,
      firstScope: PublicReadScope
  )

  private def vehicleProvider(
      providerName: String,
      regionName: String,
      networkName: String,
      feedName: String = "positions"
  ): SyntheticProvider =
    provider(
      providerName,
      regionName,
      networkName,
      feedName,
      "positions",
      TransitCapability.VehiclePositions,
      FeedKind.VehiclePositions,
      SourceFormat.Json,
      FeedUpdateSemantics.FullOnly
    )

  private def provider(
      providerName: String,
      regionName: String,
      networkName: String,
      feedName: String,
      datasetName: String,
      capability: TransitCapability,
      feedKind: FeedKind,
      format: SourceFormat,
      updateSemantics: FeedUpdateSemantics
  ): SyntheticProvider =
    val providerId = right(ProviderId.from(providerName))
    val regionId = right(RegionId.from(regionName))
    val networkId = right(NetworkId.from(networkName))
    val datasetId = right(DatasetId.from(providerId, datasetName))
    val feedId = right(FeedId.from(providerId, feedName))
    val namespace = SourceNamespace.forDataset(datasetId)
    val cityId = right(CityId.from(s"city-$providerName"))
    val region = right(Region.from(regionId, Some(regionName)))
    val network = right(Network.from(networkId, Some(networkName)))
    val city = right(City.from(cityId, regionId, Some(s"City $providerName")))
    val coverage = right(
      ProviderCoverage.from(
        right(DeclaredCoverage.subset(Set(regionId))),
        right(DeclaredCoverage.subset(Set(networkId)))
      )
    )
    val modeCoverage = DeclaredCoverage.ProviderWide
    val capabilityDeclaration = right(
      CapabilityDeclaration.from(
        capability,
        CapabilitySupport.Supported,
        right(DeclaredCoverage.subset(Set(regionId))),
        modeCoverage
      )
    )
    val feedScope = right(
      FeedIdentityScope.from(namespace, Set(datasetId), Set.empty)
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        feedKind,
        format,
        Vector(feedScope),
        Vector(capabilityDeclaration),
        updateSemantics
      )
    )
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some(datasetName),
        format,
        None,
        Set.empty
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some(s"Provider $providerName"),
        coverage,
        Vector(dataset),
        Vector(feed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val scope = right(
      PublicReadScope.from(
        providerId,
        datasetId,
        feedId,
        namespace,
        capability,
        regionId,
        networkId
      )
    )
    SyntheticProvider(
      ProviderCatalogEntry(
        metadata,
        registered = true,
        Vector(network),
        Map(networkId -> Vector(city))
      ),
      metadata,
      region,
      network,
      city,
      feedId,
      scope
    )

  private def twoFeedProvider(): SyntheticTwoFeedProvider =
    val first = provider(
      "two-feed-provider",
      "two-feed-region",
      "two-feed-network",
      "feed-one",
      "dataset-one",
      TransitCapability.VehiclePositions,
      FeedKind.VehiclePositions,
      SourceFormat.Json,
      FeedUpdateSemantics.FullOnly
    )
    val secondProvider = provider(
      "two-feed-provider",
      "two-feed-region",
      "two-feed-network",
      "feed-two",
      "dataset-two",
      TransitCapability.VehiclePositions,
      FeedKind.VehiclePositions,
      SourceFormat.Json,
      FeedUpdateSemantics.FullOnly
    )
    val metadata = right(
      ProviderMetadata.from(
        first.metadata.providerId,
        first.metadata.name,
        first.metadata.coverage,
        first.metadata.datasets ++ secondProvider.metadata.datasets,
        first.metadata.feeds ++ secondProvider.metadata.feeds,
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val firstScope = right(
      PublicReadScope.from(
        first.scope.providerId,
        first.scope.datasetId,
        first.scope.feedId,
        first.scope.namespace,
        first.scope.capability,
        first.scope.regionId,
        first.scope.networkId
      )
    )
    SyntheticTwoFeedProvider(
      metadata,
      first.region,
      first.network,
      first.city,
      first.feed,
      secondProvider.feed,
      firstScope
    )

  private def healthy(
      value: SyntheticProvider,
      lastSuccess: Instant
  ): ProviderRuntimeEvidence =
    ProviderRuntimeEvidence(
      value.metadata.providerId,
      value.feed,
      ProviderRuntimeState.Healthy,
      available = true,
      None,
      Some(lastSuccess),
      Some(lastSuccess.minusSeconds(1)),
      1.minute
    )

  private def productRegion(region: Region, network: Network): ProductRegion =
    ProductRegion(
      region.id,
      region.name.getOrElse(region.id.value),
      "city",
      "implemented",
      Vector(
        ProductNetwork(
          network.id,
          network.name.getOrElse(network.id.value),
          "catalogued",
          Vector.empty
        )
      )
    )

  private def policyFor(scopes: PublicReadScope*): PublicReadPolicy =
    right(PublicReadPolicy.from(scopes.toVector))

  private def project(
      providers: Vector[ProviderCatalogEntry],
      policy: PublicReadPolicy,
      runtime: Vector[ProviderRuntimeEvidence],
      regions: Vector[ProductRegion] = ProductRegionCatalog.all
  ): PublicCatalogSnapshot =
    PublicCatalogProjector.project(regions, providers, policy, runtime, now)

  private def right[A](value: Either[?, A]): A =
    value.fold(error => fail(s"unexpected error: $error"), identity)
