package toolycity.provider.warsaw

import java.net.URI
import java.time.ZoneId
import toolycity.domain.*

/** Publicly listed static candidate. Terms are tracked as source references;
  * this declaration is not owner authorization to retrieve or activate it.
  */
final case class WarsawSourceTermsReference(
    uri: URI,
    appliesTo: String,
    publisherDeclared: Boolean
)

final class WarsawStaticSource private[warsaw] (
    val uri: URI,
    val operatorName: String,
    val publisherName: String,
    val publisherUri: URI,
    val terms: Vector[WarsawSourceTermsReference],
    val ownerApprovalRequired: Boolean
)

object WarsawProviderCatalog:
  val providerId: ProviderId = checked(ProviderId.from("warsaw-community-gtfs"))
  val regionId: RegionId = checked(RegionId.from("warsaw"))
  val cityId: CityId = checked(CityId.from("warsaw"))
  val networkId: NetworkId = checked(NetworkId.from("warsaw-public-transport"))
  val datasetId: DatasetId =
    checked(DatasetId.from(providerId, "public-transport"))
  val staticFeedId: FeedId = checked(FeedId.from(providerId, "static-gtfs"))
  val staticNamespace: SourceNamespace = SourceNamespace.forDataset(datasetId)
  val candidateStaticModes: Set[TransportMode] =
    Set(
      TransportMode.Bus,
      TransportMode.Tram,
      TransportMode.Metro,
      TransportMode.Rail
    )

  val region: Region = checked(Region.from(regionId, Some("Warszawa")))
  val city: City = checked(City.from(cityId, regionId, Some("Warszawa")))
  val network: Network = checked(
    Network.from(networkId, Some("Warszawski Transport Publiczny"))
  )
  val networkCity: NetworkCity = checked(NetworkCity.from(networkId, cityId))
  val providerNetwork: ProviderNetwork = checked(
    ProviderNetwork.from(providerId, networkId)
  )

  val staticSource: WarsawStaticSource =
    new WarsawStaticSource(
      checkedUri("https://mkuran.pl/gtfs/warsaw.zip"),
      "Zarząd Transportu Miejskiego w Warszawie",
      "Mikołaj Kuranowski",
      checkedUri("https://mkuran.pl/gtfs/"),
      Vector(
        WarsawSourceTermsReference(
          checkedUri("https://www.ztm.waw.pl/pliki-do-pobrania/"),
          "GTFS schedule data",
          publisherDeclared = true
        ),
        WarsawSourceTermsReference(
          checkedUri("https://opendatacommons.org/licenses/odbl/"),
          "bus shapes",
          publisherDeclared = true
        )
      ),
      ownerApprovalRequired = true
    )

  val sourceProvenance: ScheduleSourceProvenance = checked(
    ScheduleSourceProvenance.from(
      Some(staticSource.uri),
      None,
      staticSource.terms.map(term =>
        ScheduleSourceTermsReference(
          term.uri,
          term.appliesTo,
          None,
          term.publisherDeclared
        )
      ),
      Some(
        "Miasto Stołeczne Warszawa; Mikołaj Kuranowski; OpenStreetMap contributors"
      ),
      Some("ZTM Warszawa Data Usage Terms; ODbL for bus shapes")
    )
  )

  val dataset: DatasetDescriptor = checked(
    DatasetDescriptor.from(
      datasetId,
      Some("Warszawski Transport Publiczny static schedule candidate"),
      SourceFormat.GtfsSchedule,
      Some(ZoneId.of("Europe/Warsaw")),
      Set.empty
    )
  )

  val metadata: ProviderMetadata =
    val coverage = checked(
      ProviderCoverage.from(
        checked(DeclaredCoverage.subset(Set(regionId))),
        checked(DeclaredCoverage.subset(Set(networkId)))
      )
    )
    val scope = checked(
      FeedIdentityScope.from(
        staticNamespace,
        Set(datasetId),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        )
      )
    )
    val capability = checked(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        checked(DeclaredCoverage.subset(Set(regionId))),
        DeclaredCoverage.ProviderWide
      )
    )
    val feed = checked(
      FeedDescriptor.from(
        staticFeedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scope),
        Vector(capability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    checked(
      ProviderMetadata.from(
        providerId,
        Some("Warsaw community static GTFS"),
        coverage,
        Vector(dataset),
        Vector(feed),
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )

  private def checkedUri(value: String): URI =
    val uri = URI.create(value)
    if uri.getScheme != "https" || uri.getHost == null then
      throw new IllegalStateException("Warsaw source URI must use HTTPS")
    uri

  private def checked[A](result: Either[DomainError, A]): A =
    result.fold(
      error =>
        throw new IllegalStateException(
          s"invalid Warsaw catalog: ${error.message}"
        ),
      identity
    )
