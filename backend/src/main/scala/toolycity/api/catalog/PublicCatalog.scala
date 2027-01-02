package toolycity.api.catalog

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import io.circe.{Decoder, Encoder, Json}
import java.time.Instant
import scala.concurrent.duration.*
import toolycity.Database
import toolycity.domain.*
import toolycity.RuntimeMetrics
import toolycity.persistence.ProviderCatalogSnapshot

final case class ApiCity(id: String, name: String, networkIds: Vector[String])
    derives sttp.tapir.Schema

object ApiCity:
  given Encoder[ApiCity] = Encoder.forProduct3("id", "name", "networkIds")(v =>
    (v.id, v.name, v.networkIds)
  )
  given Decoder[ApiCity] = Decoder.forProduct3("id", "name", "networkIds")(
    ApiCity.apply
  )

final case class ApiNetwork(
    id: String,
    name: String,
    membershipStatus: String,
    cityIds: Vector[String]
) derives sttp.tapir.Schema

object ApiNetwork:
  given Encoder[ApiNetwork] =
    Encoder.forProduct4("id", "name", "membershipStatus", "cityIds")(v =>
      (v.id, v.name, v.membershipStatus, v.cityIds)
    )
  given Decoder[ApiNetwork] =
    Decoder.forProduct4("id", "name", "membershipStatus", "cityIds")(
      ApiNetwork.apply
    )

final case class ApiCapabilityStatus(
    capability: String,
    declared: String,
    availability: String,
    providerIds: Vector[String]
) derives sttp.tapir.Schema

object ApiCapabilityStatus:
  given Encoder[ApiCapabilityStatus] = Encoder.forProduct4(
    "capability",
    "declared",
    "availability",
    "providerIds"
  )(v => (v.capability, v.declared, v.availability, v.providerIds))
  given Decoder[ApiCapabilityStatus] = Decoder.forProduct4(
    "capability",
    "declared",
    "availability",
    "providerIds"
  )(ApiCapabilityStatus.apply)

final case class ApiRegionSummary(
    id: String,
    name: String,
    kind: String,
    implementationStatus: String,
    status: String,
    networks: Vector[ApiNetwork],
    cities: Vector[ApiCity],
    capabilities: Vector[ApiCapabilityStatus]
) derives sttp.tapir.Schema

object ApiRegionSummary:
  given Encoder[ApiRegionSummary] = Encoder.forProduct8(
    "id",
    "name",
    "kind",
    "implementationStatus",
    "status",
    "networks",
    "cities",
    "capabilities"
  )(v =>
    (
      v.id,
      v.name,
      v.kind,
      v.implementationStatus,
      v.status,
      v.networks,
      v.cities,
      v.capabilities
    )
  )
  given Decoder[ApiRegionSummary] = Decoder.forProduct8(
    "id",
    "name",
    "kind",
    "implementationStatus",
    "status",
    "networks",
    "cities",
    "capabilities"
  )(ApiRegionSummary.apply)

final case class ApiRegionCatalog(regions: Vector[ApiRegionSummary])
    derives sttp.tapir.Schema

object ApiRegionCatalog:
  given Encoder[ApiRegionCatalog] = Encoder.forProduct1("regions")(_.regions)
  given Decoder[ApiRegionCatalog] = Decoder.forProduct1("regions")(
    ApiRegionCatalog.apply
  )

final case class ApiRegionCapabilities(
    regionId: String,
    regionName: String,
    status: String,
    capabilities: Vector[ApiCapabilityStatus]
) derives sttp.tapir.Schema

object ApiRegionCapabilities:
  given Encoder[ApiRegionCapabilities] = Encoder.forProduct4(
    "regionId",
    "regionName",
    "status",
    "capabilities"
  )(v => (v.regionId, v.regionName, v.status, v.capabilities))
  given Decoder[ApiRegionCapabilities] = Decoder.forProduct4(
    "regionId",
    "regionName",
    "status",
    "capabilities"
  )(ApiRegionCapabilities.apply)

final case class ApiProviderFeedStatus(
    id: String,
    datasetIds: Vector[String],
    capabilities: Vector[String],
    operationalStatus: String,
    publicationStatus: String,
    lastAttemptAt: Option[String],
    lastSuccessfulAt: Option[String],
    sourceObservedAt: Option[String]
) derives sttp.tapir.Schema

object ApiProviderFeedStatus:
  given Encoder[ApiProviderFeedStatus] = Encoder.forProduct8(
    "id",
    "datasetIds",
    "capabilities",
    "operationalStatus",
    "publicationStatus",
    "lastAttemptAt",
    "lastSuccessfulAt",
    "sourceObservedAt"
  )(v =>
    (
      v.id,
      v.datasetIds,
      v.capabilities,
      v.operationalStatus,
      v.publicationStatus,
      v.lastAttemptAt,
      v.lastSuccessfulAt,
      v.sourceObservedAt
    )
  )
  given Decoder[ApiProviderFeedStatus] = Decoder.forProduct8(
    "id",
    "datasetIds",
    "capabilities",
    "operationalStatus",
    "publicationStatus",
    "lastAttemptAt",
    "lastSuccessfulAt",
    "sourceObservedAt"
  )(ApiProviderFeedStatus.apply)

final case class ApiProviderStatus(
    providerId: String,
    name: String,
    certification: String,
    operationalStatus: String,
    publicationStatus: String,
    regionIds: Vector[String],
    networkIds: Vector[String],
    feeds: Vector[ApiProviderFeedStatus],
    attribution: Option[String]
) derives sttp.tapir.Schema

object ApiProviderStatus:
  given Encoder[ApiProviderStatus] = Encoder.forProduct9(
    "providerId",
    "name",
    "certification",
    "operationalStatus",
    "publicationStatus",
    "regionIds",
    "networkIds",
    "feeds",
    "attribution"
  )(v =>
    (
      v.providerId,
      v.name,
      v.certification,
      v.operationalStatus,
      v.publicationStatus,
      v.regionIds,
      v.networkIds,
      v.feeds,
      v.attribution
    )
  )
  given Decoder[ApiProviderStatus] = Decoder.forProduct9(
    "providerId",
    "name",
    "certification",
    "operationalStatus",
    "publicationStatus",
    "regionIds",
    "networkIds",
    "feeds",
    "attribution"
  )(ApiProviderStatus.apply)

final case class ApiProviderCatalog(providers: Vector[ApiProviderStatus])
    derives sttp.tapir.Schema

object ApiProviderCatalog:
  given Encoder[ApiProviderCatalog] = Encoder.forProduct1("providers")(
    _.providers
  )
  given Decoder[ApiProviderCatalog] = Decoder.forProduct1("providers")(
    ApiProviderCatalog.apply
  )

enum ProviderRuntimeState:
  case Starting, Healthy, Degraded, Unavailable, Disabled, AuthorizationBlocked,
    NotMeasured

final case class ProviderRuntimeEvidence(
    providerId: ProviderId,
    feedId: FeedId,
    state: ProviderRuntimeState,
    available: Boolean,
    lastAttemptAt: Option[Instant],
    lastSuccessfulAt: Option[Instant],
    sourceObservedAt: Option[Instant],
    staleAfter: FiniteDuration
)

final case class ProductCity(id: CityId, name: String)

final case class ProductNetwork(
    id: NetworkId,
    name: String,
    membershipStatus: String,
    cities: Vector[ProductCity]
)

final case class ProductRegion(
    id: RegionId,
    name: String,
    kind: String,
    implementationStatus: String,
    networks: Vector[ProductNetwork]
)

final case class ProviderCatalogEntry(
    metadata: ProviderMetadata,
    registered: Boolean,
    networks: Vector[Network],
    citiesByNetwork: Map[NetworkId, Vector[City]],
    attribution: Option[String] = None
)

final case class PublicCatalogSnapshot(
    regions: ApiRegionCatalog,
    capabilitiesByRegion: Map[String, ApiRegionCapabilities],
    providers: ApiProviderCatalog,
    readScopesByRegion: Map[String, Vector[PublicReadScopeEvidence]]
)

final case class PublicReadScopeEvidence(
    metadata: ProviderMetadata,
    scope: PublicReadScope,
    attribution: Option[String],
    availability: String,
    exclusiveDatasetCapabilityScope: Boolean = false,
    requiredForCompleteness: Boolean = false
)

final case class PublicCapabilityScopeSnapshot(
    status: ApiCapabilityStatus,
    scopes: Vector[PublicReadScopeEvidence],
    expectedScopes: Vector[PublicReadScopeEvidence],
    scopeGeneration: Long
):
  def hasCompleteCoverage: Boolean =
    val expectedKeys = expectedScopes.map(_.scope.key).sorted
    val availableKeys = scopes.map(_.scope.key).sorted
    expectedKeys.nonEmpty && expectedKeys.size == availableKeys.size &&
    expectedKeys == availableKeys

object ProductRegionCatalog:
  private val gzmCities =
    Vector(
      "Będzin" -> "bedzin",
      "Bieruń" -> "bierun",
      "Bobrowniki" -> "bobrowniki",
      "Bojszowy" -> "bojszowy",
      "Bytom" -> "bytom",
      "Chełm Śląski" -> "chelm-slaski",
      "Chorzów" -> "chorzow",
      "Czeladź" -> "czeladz",
      "Dąbrowa Górnicza" -> "dabrowa-gornicza",
      "Gierałtowice" -> "gieraltowice",
      "Gliwice" -> "gliwice",
      "Imielin" -> "imielin",
      "Katowice" -> "katowice",
      "Knurów" -> "knurow",
      "Kobiór" -> "kobior",
      "Lędziny" -> "ledziny",
      "Łaziska Górne" -> "laziska-gorne",
      "Mierzęcice" -> "mierzecice",
      "Mikołów" -> "mikolow",
      "Mysłowice" -> "myslowice",
      "Ożarowice" -> "ozarowice",
      "Piekary Śląskie" -> "piekary-slaskie",
      "Pilchowice" -> "pilchowice",
      "Psary" -> "psary",
      "Pyskowice" -> "pyskowice",
      "Radzionków" -> "radzionkow",
      "Ruda Śląska" -> "ruda-slaska",
      "Rudziniec" -> "rudziniec",
      "Siemianowice Śląskie" -> "siemianowice-slaskie",
      "Siewierz" -> "siewierz",
      "Sławków" -> "slawkow",
      "Sosnowiec" -> "sosnowiec",
      "Sośnicowice" -> "sosnicowice",
      "Świerklaniec" -> "swierklaniec",
      "Świętochłowice" -> "swietochlowice",
      "Tarnowskie Góry" -> "tarnowskie-gory",
      "Tychy" -> "tychy",
      "Wojkowice" -> "wojkowice",
      "Wyry" -> "wyry",
      "Zabrze" -> "zabrze",
      "Zbrosławice" -> "zbroslawice"
    ).map { (name, id) => ProductCity(checked(CityId.from(id)), name) }

  val all: Vector[ProductRegion] =
    val warsaw = toolycity.provider.warsaw.WarsawProviderCatalog
    val krakow = toolycity.provider.krakow.KrakowProviderCatalog
    val gzmRegion = checked(RegionId.from("gzm"))
    val gzmNetwork = checked(NetworkId.from("gzm-metropolitan"))

    Vector(
      ProductRegion(
        warsaw.regionId,
        "Warszawa",
        "city",
        "implemented",
        Vector(
          ProductNetwork(
            warsaw.networkId,
            "Warszawski Transport Publiczny",
            "catalogued",
            Vector(ProductCity(warsaw.cityId, "Warszawa"))
          )
        )
      ),
      ProductRegion(
        krakow.regionId,
        "Kraków",
        "city",
        "catalogued",
        Vector(
          ProductNetwork(
            krakow.networkId,
            "Komunikacja Miejska w Krakowie",
            "catalogued",
            Vector(ProductCity(krakow.cityId, "Kraków"))
          )
        )
      ),
      ProductRegion(
        checked(RegionId.from("gdansk")),
        "Gdańsk",
        "city",
        "planned",
        Vector.empty
      ),
      ProductRegion(
        checked(RegionId.from("poznan")),
        "Poznań",
        "city",
        "planned",
        Vector.empty
      ),
      ProductRegion(
        gzmRegion,
        "Górnośląsko-Zagłębiowska Metropolia",
        "metropolitan",
        "planned",
        Vector(
          ProductNetwork(
            gzmNetwork,
            "Górnośląsko-Zagłębiowska Metropolia",
            "product_membership",
            gzmCities
          )
        )
      )
    )

  private def checked[A](result: Either[DomainError, A]): A =
    result.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )

object PublicCatalogProjector:
  private val Capabilities = TransitCapability.values.toVector

  def project(
      productRegions: Vector[ProductRegion],
      providerEntries: Vector[ProviderCatalogEntry],
      policy: PublicReadPolicy,
      runtimeEvidence: Vector[ProviderRuntimeEvidence],
      now: Instant
  ): PublicCatalogSnapshot =
    require(productRegions != null && providerEntries != null && policy != null)
    require(runtimeEvidence != null && now != null)
    require(productRegions.map(_.id).distinct.size == productRegions.size)
    require(
      providerEntries.map(_.metadata.providerId).distinct.size ==
        providerEntries.size
    )
    require(
      runtimeEvidence
        .map(value => value.providerId -> value.feedId)
        .distinct
        .size ==
        runtimeEvidence.size
    )

    val runtimeByFeed = runtimeEvidence
      .map(value => (value.providerId, value.feedId) -> value)
      .toMap

    val candidatesByRegion = productRegions.map { region =>
      region.id.value -> providerEntries.flatMap { entry =>
        scopesFor(entry, region).map(entry -> _)
      }
    }.toMap
    val allCandidates = candidatesByRegion.valuesIterator.flatten.toVector
    def datasetCapabilityKey(
        datasetId: DatasetId,
        capability: TransitCapability
    ): (String, String, String) =
      (
        datasetId.providerId.value,
        datasetId.value,
        PublicReadScope.capabilityCode(capability)
      )
    val exclusiveDatasetCapabilityScopes = allCandidates
      .groupBy { case (_, evidence) =>
        datasetCapabilityKey(
          evidence.scope.datasetId,
          evidence.scope.capability
        )
      }
      .collect {
        case (key, values) if values.map(_._2.scope.key).distinct.size == 1 =>
          key
      }
      .toSet

    val providerStatuses = providerEntries
      .flatMap { entry =>
        val scopes = productRegions.flatMap(region =>
          candidatesByRegion
            .getOrElse(region.id.value, Vector.empty)
            .collect { case (`entry`, scope) => region.id -> scope }
        )
        Option.when(scopes.nonEmpty)(
          providerStatus(entry, scopes, policy, runtimeByFeed, now)
        )
      }
      .sortBy(_.providerId)

    val regionCapabilities = productRegions.map { region =>
      val candidates =
        candidatesByRegion.getOrElse(region.id.value, Vector.empty)
      val capabilityStatuses = Capabilities.map(capability =>
        capabilityStatus(capability, candidates, policy, runtimeByFeed, now)
      )
      val publicReadScopes = candidates
        .collect { case (entry, evidence) =>
          PublicReadScopeEvidence(
            entry.metadata,
            evidence.scope,
            entry.attribution,
            scopeAvailability(entry, evidence, policy, runtimeByFeed, now),
            exclusiveDatasetCapabilityScopes.contains(
              datasetCapabilityKey(
                evidence.scope.datasetId,
                evidence.scope.capability
              )
            ),
            publicationAuthorized(entry, evidence, policy)
          )
        }
        .distinctBy(_.scope.key)
        .sortBy(_.scope.key)
      val candidateNetworksByProvider = candidates
        .groupBy(_._1.metadata.providerId)
        .view
        .mapValues(_.map(_._2.scope.networkId).toSet)
        .toMap
      val providerNetworks = providerEntries.flatMap { entry =>
        val evidencedNetworkIds = candidateNetworksByProvider
          .getOrElse(entry.metadata.providerId, Set.empty)
        entry.networks
          .filter(network => evidencedNetworkIds.contains(network.id))
          .map(network =>
            network.id.value -> network.name.getOrElse(network.id.value)
          )
      }
      val productNetworks =
        region.networks.map(network => network.id.value -> network.name)
      val networkNames = (productNetworks ++ providerNetworks).toMap
      val cityMemberships = region.networks.flatMap(network =>
        network.cities.map(city => (city.id.value, city.name, network.id.value))
      ) ++ providerEntries.flatMap { entry =>
        entry.citiesByNetwork.toVector.flatMap { (networkId, cities) =>
          if networkNames.contains(networkId.value) then
            cities
              .filter(_.regionId == region.id)
              .map(city =>
                (
                  city.id.value,
                  city.name.getOrElse(city.id.value),
                  networkId.value
                )
              )
          else Vector.empty
        }
      }
      val cities = cityMemberships
        .groupBy(_._1)
        .toVector
        .sortBy(_._1)
        .map { (id, memberships) =>
          ApiCity(
            id,
            memberships.head._2,
            memberships.map(_._3).distinct.sorted
          )
        }
      val networks = networkNames.toVector.sortBy(_._1).map { (id, name) =>
        val cityIds = cities.filter(_.networkIds.contains(id)).map(_.id)
        ApiNetwork(
          id,
          name,
          region.networks
            .find(_.id.value == id)
            .map(_.membershipStatus)
            .getOrElse("catalogued"),
          cityIds
        )
      }
      val status = regionStatus(
        candidates,
        capabilityStatuses,
        policy,
        runtimeByFeed,
        now
      )
      val capabilities = ApiRegionCapabilities(
        region.id.value,
        region.name,
        status,
        capabilityStatuses
      )
      region.id.value -> (
        capabilities,
        networks,
        cities,
        status,
        publicReadScopes
      )
    }.toMap

    val regionSummaries = productRegions.map { region =>
      val (capabilities, networks, cities, status, _) =
        regionCapabilities(region.id.value)
      ApiRegionSummary(
        region.id.value,
        region.name,
        region.kind,
        region.implementationStatus,
        status,
        networks,
        cities,
        capabilities.capabilities
      )
    }

    PublicCatalogSnapshot(
      ApiRegionCatalog(regionSummaries),
      regionCapabilities.view.mapValues(_._1).toMap,
      ApiProviderCatalog(providerStatuses),
      regionCapabilities.view.mapValues(_._5).toMap
    )

  private final case class ScopeEvidence(
      scope: PublicReadScope,
      support: CapabilitySupport
  )

  private def scopesFor(
      entry: ProviderCatalogEntry,
      region: ProductRegion
  ): Vector[ScopeEvidence] =
    val regionNetworkIds = region.networks.map(_.id).toSet ++
      entry.citiesByNetwork.collect {
        case (networkId, cities) if cities.exists(_.regionId == region.id) =>
          networkId
      }
    val regionCoverage = coverageIncludes(
      entry.metadata.coverage.regions,
      Some(region.id)
    )
    if regionCoverage.contains(false) then Vector.empty
    else
      for
        feed <- entry.metadata.feeds
        identityScope <- feed.scopes
        datasetId <- identityScope.datasetIds.toVector
        declaration <- feed.capabilities
        network <- entry.networks.filter(network =>
          regionNetworkIds.contains(network.id)
        )
        networkCoverage <- Vector(
          coverageIncludes(
            entry.metadata.coverage.networks,
            Some(network.id)
          )
        )
        if !networkCoverage.contains(false)
        mode <- modesFor(declaration)
        scope <- PublicReadScope
          .from(
            entry.metadata.providerId,
            datasetId,
            feed.id,
            identityScope.namespace,
            declaration.capability,
            region.id,
            network.id,
            mode
          )
          .toOption
      yield ScopeEvidence(
        scope,
        entry.metadata.capabilitySupport(
          feed.id,
          datasetId,
          identityScope.namespace,
          declaration.capability,
          Some(region.id),
          Some(network.id),
          mode
        )
      )

  private def modesFor(
      declaration: CapabilityDeclaration
  ): Vector[Option[TransportMode]] =
    declaration.modes match
      case subset: DeclaredCoverage.Subset[?] =>
        subset.values.toVector.collect { case mode: TransportMode =>
          Some(mode)
        }
      case DeclaredCoverage.ProviderWide | DeclaredCoverage.Unspecified =>
        Vector(None)

  private def capabilityStatus(
      capability: TransitCapability,
      candidates: Vector[(ProviderCatalogEntry, ScopeEvidence)],
      policy: PublicReadPolicy,
      runtimeByFeed: Map[(ProviderId, FeedId), ProviderRuntimeEvidence],
      now: Instant
  ): ApiCapabilityStatus =
    val relevant = candidates.filter { case (_, evidence) =>
      evidence.scope.capability == capability
    }
    val support = declarationStatus(relevant.map(_._2.support))
    val availability = availabilityStatus(relevant, policy, runtimeByFeed, now)
    ApiCapabilityStatus(
      PublicReadScope.capabilityCode(capability),
      support,
      availability,
      relevant.map(_._1.metadata.providerId.value).distinct.sorted
    )

  private def providerStatus(
      entry: ProviderCatalogEntry,
      scopes: Vector[(RegionId, ScopeEvidence)],
      policy: PublicReadPolicy,
      runtimeByFeed: Map[(ProviderId, FeedId), ProviderRuntimeEvidence],
      now: Instant
  ): ApiProviderStatus =
    val metadata = entry.metadata
    val feedStatuses = metadata.feeds
      .map { feed =>
        val feedScopes = scopes.collect {
          case (region, evidence) if evidence.scope.feedId == feed.id =>
            (region, evidence)
        }
        val authorized = feedScopes.filter { case (_, evidence) =>
          publicationAuthorized(entry, evidence, policy)
        }
        val runtime = runtimeByFeed.get(metadata.providerId -> feed.id)
        val operational = runtime.fold(
          operationalName(metadata.operationalState)
        )(value => runtimeName(value, now))
        ApiProviderFeedStatus(
          feed.id.value,
          feed.scopes.flatMap(_.datasetIds).map(_.value).distinct.sorted,
          feed.capabilities
            .map(value => PublicReadScope.capabilityCode(value.capability))
            .distinct
            .sorted,
          operational,
          if authorized.nonEmpty then "authorized"
          else publicationStatus(entry, feedScopes, policy),
          authorized
            .flatMap(_ => runtime.flatMap(_.lastAttemptAt))
            .headOption
            .map(_.toString),
          authorized
            .flatMap(_ => runtime.flatMap(_.lastSuccessfulAt))
            .headOption
            .map(_.toString),
          authorized
            .flatMap(_ => runtime.flatMap(_.sourceObservedAt))
            .headOption
            .map(_.toString)
        )
      }
      .sortBy(_.id)
    val eligibleFeeds = feedStatuses.filter(_.publicationStatus == "authorized")
    val runtimeStates = feedStatuses.map(_.operationalStatus)
    ApiProviderStatus(
      metadata.providerId.value,
      metadata.name.getOrElse(metadata.providerId.value),
      certificationName(metadata.certification),
      aggregateOperationalStatus(runtimeStates),
      if eligibleFeeds.nonEmpty then "authorized" else "awaiting_authorization",
      scopes.map(_._1.value).distinct.sorted,
      entry.networks.map(_.id.value).distinct.sorted,
      feedStatuses,
      Option.when(eligibleFeeds.nonEmpty)(entry.attribution).flatten
    )

  private def availabilityStatus(
      relevant: Vector[(ProviderCatalogEntry, ScopeEvidence)],
      policy: PublicReadPolicy,
      runtimeByFeed: Map[(ProviderId, FeedId), ProviderRuntimeEvidence],
      now: Instant
  ): String =
    if relevant.isEmpty then "unsupported"
    else
      val required = relevant.filter { case (entry, evidence) =>
        publicationAuthorized(entry, evidence, policy)
      }
      val states = relevant.map { (entry, evidence) =>
        scopeAvailability(entry, evidence, policy, runtimeByFeed, now)
      }
      val requiredStates = required.map { (entry, evidence) =>
        scopeAvailability(entry, evidence, policy, runtimeByFeed, now)
      }
      val priority = Vector(
        "available",
        "degraded",
        "stale",
        "starting",
        "unavailable",
        "disabled",
        "awaiting_authorization",
        "unknown",
        "unsupported"
      )
      if required.nonEmpty then
        if requiredStates.forall(_ == "available") then "available"
        else if requiredStates.contains("available") then "degraded"
        else priority.find(requiredStates.contains).getOrElse("unavailable")
      else priority.find(states.contains).getOrElse("unsupported")

  private def scopeAvailability(
      entry: ProviderCatalogEntry,
      evidence: ScopeEvidence,
      policy: PublicReadPolicy,
      runtimeByFeed: Map[(ProviderId, FeedId), ProviderRuntimeEvidence],
      now: Instant
  ): String =
    if evidence.support == CapabilitySupport.Unsupported then "unsupported"
    else if evidence.support == CapabilitySupport.Unknown then "unknown"
    else if !publicationAuthorized(entry, evidence, policy) then
      "awaiting_authorization"
    else
      runtimeByFeed.get(
        entry.metadata.providerId -> evidence.scope.feedId
      ) match
        case None          => operationalName(entry.metadata.operationalState)
        case Some(runtime) =>
          val stale = runtime.staleAfter > Duration.Zero &&
            (runtime.lastSuccessfulAt.exists(lastSuccess =>
              now.isAfter(lastSuccess.plusNanos(runtime.staleAfter.toNanos))
            ) || runtime.sourceObservedAt.exists(sourceObservedAt =>
              now.isAfter(
                sourceObservedAt.plusNanos(runtime.staleAfter.toNanos)
              )
            ))
          runtime.state match
            case ProviderRuntimeState.Disabled => "disabled"
            case ProviderRuntimeState.AuthorizationBlocked |
                ProviderRuntimeState.Unavailable =>
              "unavailable"
            case _ if stale => "stale"
            case _ if runtime.available && runtime.lastSuccessfulAt.nonEmpty =>
              "available"
            case _ => runtimeName(runtime, now)

  private def publicationAuthorized(
      entry: ProviderCatalogEntry,
      evidence: ScopeEvidence,
      policy: PublicReadPolicy
  ): Boolean =
    entry.registered &&
      evidence.support == CapabilitySupport.Supported &&
      policy.authorizes(
        entry.metadata,
        evidence.scope,
        AdmissionPurpose.Production
      )

  private def publicationStatus(
      entry: ProviderCatalogEntry,
      scopes: Vector[(RegionId, ScopeEvidence)],
      policy: PublicReadPolicy
  ): String =
    if !entry.registered then "unregistered"
    else if entry.metadata.certification != ProviderCertification.Verified then
      "unverified"
    else if scopes.exists { (_, evidence) =>
        publicationAuthorized(entry, evidence, policy)
      }
    then "authorized"
    else "awaiting_authorization"

  private def declarationStatus(values: Vector[CapabilitySupport]): String =
    if values.contains(CapabilitySupport.Supported) then "supported"
    else if values.contains(CapabilitySupport.Unknown) then "unknown"
    else "unsupported"

  private def regionStatus(
      candidates: Vector[(ProviderCatalogEntry, ScopeEvidence)],
      capabilities: Vector[ApiCapabilityStatus],
      policy: PublicReadPolicy,
      runtimeByFeed: Map[(ProviderId, FeedId), ProviderRuntimeEvidence],
      now: Instant
  ): String =
    if capabilities.exists(_.availability == "available") then "available"
    else if capabilities.exists(_.availability == "degraded") then "degraded"
    else if capabilities.exists(_.availability == "starting") then "starting"
    else if capabilities.exists(_.availability == "stale") then "stale"
    else
      val candidateAvailability = candidates.map { (entry, evidence) =>
        scopeAvailability(entry, evidence, policy, runtimeByFeed, now)
      }
      if candidateAvailability.contains("unavailable") then "unavailable"
      else if candidateAvailability.contains("disabled") then "disabled"
      else if candidateAvailability.contains("awaiting_authorization") then
        "awaiting_authorization"
      else if candidateAvailability.contains("unknown") then "unavailable"
      else "unsupported"

  private def runtimeName(
      value: ProviderRuntimeEvidence,
      now: Instant
  ): String =
    val stale = value.lastSuccessfulAt.exists { lastSuccess =>
      value.staleAfter > Duration.Zero &&
      now.isAfter(lastSuccess.plusNanos(value.staleAfter.toNanos))
    }
    if stale then "stale"
    else
      value.state match
        case ProviderRuntimeState.Starting                   => "starting"
        case ProviderRuntimeState.Healthy if value.available => "healthy"
        case ProviderRuntimeState.Healthy                    => "unavailable"
        case ProviderRuntimeState.Degraded                   => "degraded"
        case ProviderRuntimeState.Unavailable                => "unavailable"
        case ProviderRuntimeState.Disabled                   => "disabled"
        case ProviderRuntimeState.AuthorizationBlocked       =>
          "authorization_blocked"
        case ProviderRuntimeState.NotMeasured => "not_measured"

  private def aggregateOperationalStatus(values: Vector[String]): String =
    val order = Vector(
      "healthy",
      "degraded",
      "stale",
      "starting",
      "authorization_blocked",
      "disabled",
      "unavailable",
      "not_measured"
    )
    order.find(values.contains).getOrElse("not_measured")

  private def operationalName(value: ProviderOperationalState): String =
    value match
      case ProviderOperationalState.NotMeasured => "not_measured"
      case ProviderOperationalState.Healthy     => "healthy"
      case ProviderOperationalState.Degraded    => "degraded"
      case ProviderOperationalState.Unavailable => "unavailable"
      case ProviderOperationalState.Disabled    => "disabled"

  private def certificationName(value: ProviderCertification): String =
    value match
      case ProviderCertification.Proposed => "proposed"
      case ProviderCertification.Verified => "verified"
      case ProviderCertification.Rejected => "rejected"

  private def coverageIncludes[A](
      coverage: DeclaredCoverage[A],
      value: Option[A]
  ): Option[Boolean] =
    coverage match
      case DeclaredCoverage.ProviderWide      => Some(true)
      case DeclaredCoverage.Unspecified       => None
      case subset: DeclaredCoverage.Subset[?] =>
        value.map(candidate => subset.values.exists(_ == candidate))

final class PublicCatalogService private (
    state: Ref[IO, PublicCatalogService.State],
    metrics: Option[RuntimeMetrics]
):
  def snapshot: IO[Either[CatalogEvidenceFailure, PublicCatalogSnapshot]] =
    current
      .map { current =>
        val (result, age, _) = current
        result -> age
      }
      .flatMap { (result, age) =>
        metrics
          .traverse_(value =>
            IO.delay(value.apiCatalogValidationAge(age.toNanos))
          )
          .as(result)
      }

  private def current: IO[
    (
        Either[CatalogEvidenceFailure, PublicCatalogSnapshot],
        FiniteDuration,
        Map[String, Long]
    )
  ] =
    (state.get, IO.monotonic).mapN { (current, now) =>
      val PublicCatalogService.State(result, sampledAt, generations) = current
      val age = now - sampledAt
      val usable =
        if age > PublicCatalogService.MaximumSnapshotAge then
          Left(CatalogEvidenceFailure.Unavailable)
        else result
      (usable, age, generations)
    }

  def capabilityScopes(
      regionId: RegionId,
      capability: TransitCapability
  ): IO[Either[CatalogEvidenceFailure, Option[PublicCapabilityScopeSnapshot]]] =
    if regionId.asInstanceOf[AnyRef] == null || capability == null then
      IO.raiseError(
        new IllegalArgumentException("catalog scope lookup is invalid")
      )
    else
      current.map { (snapshot, _, generations) =>
        snapshot.map { current =>
          current.capabilitiesByRegion.get(regionId.value).map { region =>
            val capabilityCode = PublicReadScope.capabilityCode(capability)
            val status =
              region.capabilities.find(_.capability == capabilityCode)
            val candidates = current.readScopesByRegion
              .getOrElse(regionId.value, Vector.empty)
              .filter(_.scope.capability == capability)
            val expectedScopes = candidates.filter(_.requiredForCompleteness)
            val scopes = expectedScopes.filter(_.availability == "available")
            status
              .map(value =>
                PublicCapabilityScopeSnapshot(
                  value,
                  scopes,
                  expectedScopes,
                  generations.getOrElse(regionId.value, 0L)
                )
              )
              .getOrElse(
                throw new IllegalStateException(
                  "catalog capability status is missing"
                )
              )
          }
        }
      }

object PublicCatalogService:
  private[toolycity] val RefreshInterval = 2.seconds
  private[toolycity] val MaximumSnapshotAge = 5.seconds

  private final case class State(
      result: Either[CatalogEvidenceFailure, PublicCatalogSnapshot],
      sampledAt: FiniteDuration,
      scopeGenerations: Map[String, Long]
  )

  def resource(
      database: Database,
      candidateProviders: Vector[ProviderCatalogEntry],
      policy: PublicReadPolicy,
      runtimeEvidence: IO[Vector[ProviderRuntimeEvidence]],
      productRegions: Vector[ProductRegion] = ProductRegionCatalog.all,
      metrics: Option[RuntimeMetrics] = None
  ): Resource[IO, PublicCatalogService] =
    if database == null || candidateProviders == null || policy == null ||
      runtimeEvidence == null || productRegions == null || metrics == null
    then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("public catalog inputs must be present")
        )
      )
    else
      for
        state <- Resource.eval(
          Ref.of[IO, State](
            State(
              Left(CatalogEvidenceFailure.Unavailable),
              Duration.Zero,
              Map.empty
            )
          )
        )
        service = new PublicCatalogService(state, metrics)
        refresh =
          for
            started <- IO.monotonic
            sampled <- (
              database.catalog.providerCatalogSnapshotsWithQueryCount,
              runtimeEvidence
            ).tupled.flatMap { (registered, runtime) =>
              val entries = mergeProviderEntries(
                candidateProviders,
                registered.snapshots
              )
              IO.realTimeInstant.map(now =>
                PublicCatalogProjector.project(
                  productRegions,
                  entries,
                  policy,
                  runtime,
                  now
                ) -> registered.queryCount
              )
            }.attempt
            finished <- IO.monotonic
            _ <- sampled match
              case Right((snapshot, queryCount)) =>
                val expected =
                  snapshot.readScopesByRegion.valuesIterator.flatten
                    .count(_.requiredForCompleteness)
                val available =
                  snapshot.readScopesByRegion.valuesIterator.flatten
                    .count(scope =>
                      scope.requiredForCompleteness &&
                        scope.availability == "available"
                    )
                val outcome =
                  if expected > 0 && available == expected then "complete"
                  else if available == 0 then "unavailable"
                  else "partial"
                state.get.flatMap { previous =>
                  val generations = nextScopeGenerations(
                    previous.result.toOption,
                    previous.scopeGenerations,
                    snapshot,
                    productRegions
                  )
                  IO.monotonic.flatMap(now =>
                    state.set(State(Right(snapshot), now, generations)) *>
                      metrics.traverse_(value =>
                        IO.delay(
                          value.apiCatalogRefresh(
                            outcome,
                            (finished - started).toNanos,
                            available,
                            expected,
                            queryCount
                          )
                        )
                      )
                  )
                }
              case Left(_) =>
                IO.monotonic.flatMap(now =>
                  state.update(
                    _.copy(
                      result = Left(CatalogEvidenceFailure.Unavailable),
                      sampledAt = now
                    )
                  ) *>
                    metrics.traverse_(value =>
                      IO.delay(
                        value.apiCatalogRefresh(
                          "unavailable",
                          (finished - started).toNanos,
                          0,
                          0,
                          0
                        )
                      )
                    )
                )
          yield ()
        _ <- Resource.eval(refresh)
        _ <- Stream
          .fixedDelay[IO](RefreshInterval)
          .evalMap(_ => refresh)
          .compile
          .drain
          .background
      yield service

  private def nextScopeGenerations(
      previous: Option[PublicCatalogSnapshot],
      previousGenerations: Map[String, Long],
      current: PublicCatalogSnapshot,
      regions: Vector[ProductRegion]
  ): Map[String, Long] =
    regions.map { region =>
      val priorGeneration = previousGenerations.getOrElse(region.id.value, 0L)
      val changed = previous.forall(previousSnapshot =>
        scopeIdentity(previousSnapshot, region.id.value) !=
          scopeIdentity(current, region.id.value)
      )
      region.id.value ->
        (if changed then priorGeneration + 1L else priorGeneration)
    }.toMap

  private def scopeIdentity(
      snapshot: PublicCatalogSnapshot,
      regionId: String
  ): Vector[String] =
    val scopes = snapshot.readScopesByRegion
      .getOrElse(regionId, Vector.empty)
      .map(value =>
        s"${value.scope.key}|${value.availability}|${value.attribution.getOrElse("")}|${value.exclusiveDatasetCapabilityScope}"
      )
      .sorted
    val capabilities = snapshot.capabilitiesByRegion
      .get(regionId)
      .toVector
      .flatMap(_.capabilities)
      .map(value =>
        s"${value.capability}|${value.declared}|${value.availability}|${value.providerIds.sorted.mkString(",")}"
      )
      .sorted
    scopes ++ capabilities

  private def mergeProviderEntries(
      candidates: Vector[ProviderCatalogEntry],
      registered: Vector[ProviderCatalogSnapshot]
  ): Vector[ProviderCatalogEntry] =
    val registeredById =
      registered.map(value => value.metadata.providerId -> value).toMap
    val candidateIds = candidates.map(_.metadata.providerId).toSet
    val canonical = candidates.map { candidate =>
      registeredById.get(candidate.metadata.providerId) match
        case Some(actual) =>
          ProviderCatalogEntry(
            actual.metadata,
            registered = true,
            actual.networks,
            actual.citiesByNetwork,
            candidate.attribution
          )
        case None => candidate
    }
    canonical ++ registered.collect {
      case actual if !candidateIds.contains(actual.metadata.providerId) =>
        ProviderCatalogEntry(
          actual.metadata,
          registered = true,
          actual.networks,
          actual.citiesByNetwork
        )
    }

enum CatalogEvidenceFailure:
  case Unavailable
