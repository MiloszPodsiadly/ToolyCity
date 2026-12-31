package toolycity.api.catalog

import java.time.Instant
import munit.FunSuite
import scala.concurrent.duration.*
import toolycity.api.mobility.PublicMobilityReader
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
    assert(
      PublicMobilityReader.alertScopesAreUnambiguous(
        snapshot.readScopesByRegion("region-one")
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
    "polling and backoff retain fresh complete publication evidence independently"
  ) {
    val provider =
      vehicleProvider("polling-provider", "polling-region", "polling-network")
    val validatedAt = now.minusSeconds(10)
    val sourceObservedAt = now.minusSeconds(12)
    val runtime = healthy(provider, validatedAt).copy(
      state = ProviderRuntimeState.Starting,
      sourceObservedAt = Some(sourceObservedAt)
    )
    val snapshot = project(
      Vector(provider.entry),
      policyFor(provider.scope),
      Vector(runtime),
      Vector(productRegion(provider.region, provider.network))
    )
    val status = snapshot.providers.providers.head
    val feed = status.feeds.head
    val capability = snapshot
      .capabilitiesByRegion("polling-region")
      .capabilities
      .find(_.capability == "vehicle_positions")
      .get

    assertEquals(capability.availability, "available")
    assertEquals(status.operationalStatus, "starting")
    assertEquals(feed.operationalStatus, "starting")
    assertEquals(feed.lastSuccessfulAt, Some(validatedAt.toString))
    assertEquals(feed.sourceObservedAt, Some(sourceObservedAt.toString))
  }

  test(
    "authorized expected coverage retains an unavailable feed beside an available peer"
  ) {
    val provider = twoFeedProvider()
    val firstScope = provider.firstScope
    val secondScope = right(
      PublicReadScope.from(
        provider.metadata.providerId,
        provider.metadata.datasets(1).id,
        provider.secondFeed,
        provider.metadata.feeds(1).scopes.head.namespace,
        TransitCapability.VehiclePositions,
        provider.region.id,
        provider.network.id
      )
    )
    val entry = ProviderCatalogEntry(
      provider.metadata,
      registered = true,
      Vector(provider.network),
      Map(provider.network.id -> Vector(provider.city))
    )
    val snapshot = project(
      Vector(entry),
      policyFor(firstScope, secondScope),
      Vector(
        ProviderRuntimeEvidence(
          provider.metadata.providerId,
          provider.firstFeed,
          ProviderRuntimeState.Healthy,
          available = true,
          None,
          Some(now.minusSeconds(10)),
          Some(now.minusSeconds(11)),
          1.minute
        ),
        ProviderRuntimeEvidence(
          provider.metadata.providerId,
          provider.secondFeed,
          ProviderRuntimeState.Unavailable,
          available = false,
          None,
          None,
          None,
          1.minute
        )
      ),
      Vector(productRegion(provider.region, provider.network))
    )
    val scopes = snapshot
      .readScopesByRegion(provider.region.id.value)
      .filter(_.scope.capability == TransitCapability.VehiclePositions)

    assertEquals(
      scopes.filter(_.availability == "available").map(_.scope.key),
      Vector(firstScope.key)
    )
    assertEquals(
      scopes.map(_.scope.key).sorted,
      Vector(firstScope.key, secondScope.key).sorted
    )
    assert(scopes.forall(_.requiredForCompleteness))
    assertEquals(
      snapshot
        .capabilitiesByRegion(provider.region.id.value)
        .capabilities
        .find(_.capability == "vehicle_positions")
        .map(_.availability),
      Some("degraded")
    )
    val capability = snapshot
      .capabilitiesByRegion(provider.region.id.value)
      .capabilities
      .find(_.capability == "vehicle_positions")
      .get
    val coverage = PublicCapabilityScopeSnapshot(
      capability,
      scopes.filter(_.availability == "available"),
      scopes.filter(_.requiredForCompleteness),
      1L
    )
    assert(!coverage.hasCompleteCoverage)

    val allHealthy =
      Vector(provider.firstFeed, provider.secondFeed).map(feedId =>
        ProviderRuntimeEvidence(
          provider.metadata.providerId,
          feedId,
          ProviderRuntimeState.Healthy,
          available = true,
          None,
          Some(now.minusSeconds(10)),
          Some(now.minusSeconds(11)),
          1.minute
        )
      )
    val completeSnapshot = project(
      Vector(entry),
      policyFor(firstScope, secondScope),
      allHealthy,
      Vector(productRegion(provider.region, provider.network))
    )
    val completeScopes = completeSnapshot
      .readScopesByRegion(provider.region.id.value)
      .filter(_.scope.capability == TransitCapability.VehiclePositions)
    val completeCapability = completeSnapshot
      .capabilitiesByRegion(provider.region.id.value)
      .capabilities
      .find(_.capability == "vehicle_positions")
      .get
    val completeCoverage = PublicCapabilityScopeSnapshot(
      completeCapability,
      completeScopes.filter(_.availability == "available"),
      completeScopes.filter(_.requiredForCompleteness),
      2L
    )

    assertEquals(completeCapability.availability, "available")
    assert(completeCoverage.hasCompleteCoverage)
  }

  test("unauthorized candidate scopes do not block authorized coverage") {
    val provider = twoFeedProvider()
    val secondScope = right(
      PublicReadScope.from(
        provider.metadata.providerId,
        provider.metadata.datasets(1).id,
        provider.secondFeed,
        provider.metadata.feeds(1).scopes.head.namespace,
        TransitCapability.VehiclePositions,
        provider.region.id,
        provider.network.id
      )
    )
    val entry = ProviderCatalogEntry(
      provider.metadata,
      registered = true,
      Vector(provider.network),
      Map(provider.network.id -> Vector(provider.city))
    )
    val runtimes = Vector(provider.firstFeed, provider.secondFeed).map(feedId =>
      ProviderRuntimeEvidence(
        provider.metadata.providerId,
        feedId,
        ProviderRuntimeState.Healthy,
        available = true,
        None,
        Some(now.minusSeconds(10)),
        Some(now.minusSeconds(11)),
        1.minute
      )
    )
    val snapshot = project(
      Vector(entry),
      policyFor(provider.firstScope),
      runtimes,
      Vector(productRegion(provider.region, provider.network))
    )
    val scopes = snapshot
      .readScopesByRegion(provider.region.id.value)
      .filter(_.scope.capability == TransitCapability.VehiclePositions)

    assertEquals(
      scopes.map(_.scope.key).sorted,
      Vector(provider.firstScope.key, secondScope.key).sorted
    )
    assertEquals(
      scopes.filter(_.requiredForCompleteness).map(_.scope.key),
      Vector(provider.firstScope.key)
    )
    assertEquals(
      snapshot
        .capabilitiesByRegion(provider.region.id.value)
        .capabilities
        .find(_.capability == "vehicle_positions")
        .map(_.availability),
      Some("available")
    )
  }

  test(
    "a shared static dataset across regional networks is retained and marked ambiguous"
  ) {
    val base = provider(
      "shared-schedule-provider",
      "shared-schedule-region-one",
      "shared-schedule-network-one",
      "static-feed",
      "shared-static-dataset",
      TransitCapability.StaticSchedule,
      FeedKind.StaticSchedule,
      SourceFormat.GtfsSchedule,
      FeedUpdateSemantics.NotApplicable
    )
    val secondRegionId = right(RegionId.from("shared-schedule-region-two"))
    val secondNetworkId = right(NetworkId.from("shared-schedule-network-two"))
    val secondCityId = right(CityId.from("shared-schedule-city-two"))
    val secondRegion = right(Region.from(secondRegionId, Some("Region two")))
    val secondNetwork = right(
      Network.from(secondNetworkId, Some("Network two"))
    )
    val secondCity = right(
      City.from(secondCityId, secondRegionId, Some("City two"))
    )
    val coverage = right(
      ProviderCoverage.from(
        right(
          DeclaredCoverage.subset(Set(base.region.id, secondRegionId))
        ),
        right(
          DeclaredCoverage.subset(Set(base.network.id, secondNetworkId))
        )
      )
    )
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        right(
          DeclaredCoverage.subset(Set(base.region.id, secondRegionId))
        ),
        DeclaredCoverage.ProviderWide
      )
    )
    val identityScope = right(
      FeedIdentityScope.from(
        base.scope.namespace,
        Set(base.scope.datasetId)
      )
    )
    val feed = right(
      FeedDescriptor.from(
        base.feed,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(identityScope),
        Vector(capability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        base.metadata.providerId,
        base.metadata.name,
        coverage,
        base.metadata.datasets,
        Vector(feed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val entry = base.entry.copy(
      metadata = metadata,
      networks = Vector(base.network, secondNetwork),
      citiesByNetwork = Map(
        base.network.id -> Vector(base.city),
        secondNetwork.id -> Vector(secondCity)
      )
    )
    val secondScope = right(
      PublicReadScope.from(
        base.scope.providerId,
        base.scope.datasetId,
        base.scope.feedId,
        base.scope.namespace,
        TransitCapability.StaticSchedule,
        secondRegionId,
        secondNetworkId
      )
    )
    val runtime = ProviderRuntimeEvidence(
      base.metadata.providerId,
      base.feed,
      ProviderRuntimeState.Healthy,
      available = true,
      None,
      Some(now.minusSeconds(5)),
      Some(now.minusSeconds(6)),
      1.minute
    )
    val snapshot = project(
      Vector(entry),
      policyFor(base.scope),
      Vector(runtime),
      Vector(
        productRegion(base.region, base.network),
        productRegion(secondRegion, secondNetwork)
      )
    )
    val scopes = Vector(base.region.id, secondRegionId).flatMap(regionId =>
      snapshot.readScopesByRegion(regionId.value)
    )

    assertEquals(
      scopes.map(_.scope.datasetId).distinct,
      Vector(base.scope.datasetId)
    )
    assertEquals(
      scopes.map(_.scope.key).toSet,
      Set(base.scope.key, secondScope.key)
    )
    assertEquals(
      scopes.map(_.availability).toSet,
      Set("available", "awaiting_authorization")
    )
    assert(scopes.forall(scope => !scope.exclusiveDatasetCapabilityScope))
    assert(!PublicMobilityReader.alertScopesAreUnambiguous(scopes))

    val firstRegion = snapshot.regions.regions
      .find(_.id == base.region.id.value)
      .get
    val secondRegionSummary = snapshot.regions.regions
      .find(_.id == secondRegionId.value)
      .get
    assertEquals(
      firstRegion.networks.map(_.id),
      Vector(base.network.id.value)
    )
    assertEquals(
      secondRegionSummary.networks.map(_.id),
      Vector(secondNetworkId.value)
    )
    assertEquals(firstRegion.cities.map(_.id), Vector(base.city.id.value))
    assertEquals(
      secondRegionSummary.cities.map(_.id),
      Vector(secondCityId.value)
    )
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
      "available"
    )
    assertEquals(
      degradedSnapshot.providers.providers.head.operationalStatus,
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

    val sourceStale = healthy(provider, now.minusSeconds(1)).copy(
      sourceObservedAt = Some(now.minusSeconds(120))
    )
    val sourceStaleSnapshot = project(
      Vector(entry),
      policy,
      Vector(sourceStale),
      Vector(productRegion(provider.region, provider.network))
    )
    assertEquals(
      sourceStaleSnapshot.capabilitiesByRegion("status-region").status,
      "stale"
    )

    val authorizationBlocked = sourceStale.copy(
      state = ProviderRuntimeState.AuthorizationBlocked,
      available = true,
      lastSuccessfulAt = Some(now.minusSeconds(10)),
      sourceObservedAt = Some(now.minusSeconds(11))
    )
    val blockedSnapshot = project(
      Vector(entry),
      policy,
      Vector(authorizationBlocked),
      Vector(productRegion(provider.region, provider.network))
    )
    assertEquals(
      blockedSnapshot.capabilitiesByRegion("status-region").status,
      "unavailable"
    )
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
