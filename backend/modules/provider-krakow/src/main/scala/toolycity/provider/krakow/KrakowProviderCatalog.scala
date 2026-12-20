package toolycity.provider.krakow

import java.time.ZoneId
import java.util.Locale
import org.http4s.Uri
import toolycity.domain.*

enum KrakowDatasetCode(val value: String):
  case A extends KrakowDatasetCode("A")
  case M extends KrakowDatasetCode("M")
  case T extends KrakowDatasetCode("T")

  def key: String = value.toLowerCase(Locale.ROOT)

enum KrakowFeedKind(
    val key: String,
    val kind: FeedKind,
    val capability: TransitCapability,
    val identityRoles: Set[SourceReferenceRole],
    val updateSemantics: FeedUpdateSemantics
):
  case StaticSchedule
      extends KrakowFeedKind(
        "schedule",
        FeedKind.StaticSchedule,
        TransitCapability.StaticSchedule,
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        ),
        FeedUpdateSemantics.NotApplicable
      )
  case VehiclePositions
      extends KrakowFeedKind(
        "vehicle-positions",
        FeedKind.VehiclePositions,
        TransitCapability.VehiclePositions,
        Set.empty,
        FeedUpdateSemantics.FullOnly
      )
  case TripUpdates
      extends KrakowFeedKind(
        "trip-updates",
        FeedKind.TripUpdates,
        TransitCapability.TripUpdates,
        Set.empty,
        FeedUpdateSemantics.FullOnly
      )
  case ServiceAlerts
      extends KrakowFeedKind(
        "service-alerts",
        FeedKind.ServiceAlerts,
        TransitCapability.ServiceAlerts,
        Set.empty,
        FeedUpdateSemantics.FullOnly
      )

final class KrakowFeed private[krakow] (
    val datasetCode: KrakowDatasetCode,
    val datasetId: DatasetId,
    val id: FeedId,
    val feedKind: KrakowFeedKind,
    val endpoint: Uri,
    val identityNamespace: SourceNamespace
)

/** Fixed ZTP endpoint and authority catalog. Test transports are injected at
  * the client boundary; callers cannot replace production URLs here.
  */
object KrakowProviderCatalog:
  private val origin = "https://gtfs.ztp.krakow.pl"
  private val krakowTimeZone = ZoneId.of("Europe/Warsaw")

  val providerId: ProviderId = checked(ProviderId.from("ztp-krakow"))
  val regionId: RegionId = checked(RegionId.from("krakow"))
  val cityId: CityId = checked(CityId.from("krakow"))
  val networkId: NetworkId = checked(NetworkId.from("krakow-kmk"))

  val region: Region = checked(Region.from(regionId, Some("Kraków")))
  val city: City = checked(City.from(cityId, regionId, Some("Kraków")))
  val network: Network = checked(
    Network.from(networkId, Some("Komunikacja Miejska w Krakowie"))
  )
  val networkCity: NetworkCity = checked(NetworkCity.from(networkId, cityId))
  val providerNetwork: ProviderNetwork = checked(
    ProviderNetwork.from(providerId, networkId)
  )

  val datasetCodes: Vector[KrakowDatasetCode] =
    KrakowDatasetCode.values.toVector

  val datasets: Vector[DatasetDescriptor] = datasetCodes.map { code =>
    val datasetId = datasetIdFor(code)
    checked(
      DatasetDescriptor.from(
        datasetId,
        Some(s"ZTP Kraków dataset ${code.value}"),
        SourceFormat.GtfsSchedule,
        Some(krakowTimeZone),
        Set.empty
      )
    )
  }

  val feeds: Vector[KrakowFeed] =
    for
      code <- datasetCodes
      feedKind <- KrakowFeedKind.values.toVector
    yield createFeed(code, feedKind)

  val metadata: ProviderMetadata =
    val coverage = checked(
      ProviderCoverage.from(
        checked(DeclaredCoverage.subset(Set(regionId))),
        checked(DeclaredCoverage.subset(Set(networkId)))
      )
    )
    val descriptors = feeds.map { feed =>
      val scope = checked(
        FeedIdentityScope.from(
          feed.identityNamespace,
          Set(feed.datasetId),
          feed.feedKind.identityRoles
        )
      )
      val capability = checked(
        CapabilityDeclaration.from(
          feed.feedKind.capability,
          CapabilitySupport.Supported,
          checked(DeclaredCoverage.subset(Set(regionId))),
          DeclaredCoverage.ProviderWide
        )
      )
      checked(
        FeedDescriptor.from(
          feed.id,
          feed.feedKind.kind,
          if feed.feedKind == KrakowFeedKind.StaticSchedule then
            SourceFormat.GtfsSchedule
          else SourceFormat.GtfsRealtime,
          Vector(scope),
          Vector(capability),
          feed.feedKind.updateSemantics
        )
      )
    }
    checked(
      ProviderMetadata.from(
        providerId,
        Some("Zarząd Transportu Publicznego w Krakowie"),
        coverage,
        datasets,
        descriptors,
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )

  def datasetIdFor(code: KrakowDatasetCode): DatasetId =
    checked(DatasetId.from(providerId, code.key))

  def feed(
      datasetId: DatasetId,
      feedKind: KrakowFeedKind
  ): Option[KrakowFeed] =
    feeds.find(feed => feed.datasetId == datasetId && feed.feedKind == feedKind)

  def feed(feedId: FeedId, datasetId: DatasetId): Option[KrakowFeed] =
    feeds.find(feed => feed.id == feedId && feed.datasetId == datasetId)

  private def createFeed(
      datasetCode: KrakowDatasetCode,
      feedKind: KrakowFeedKind
  ): KrakowFeed =
    val datasetId = datasetIdFor(datasetCode)
    val isStatic = feedKind == KrakowFeedKind.StaticSchedule
    val fileName =
      if isStatic then s"GTFS_KRK_${datasetCode.value}.zip"
      else
        val prefix = feedKind match
          case KrakowFeedKind.VehiclePositions => "VehiclePositions"
          case KrakowFeedKind.TripUpdates      => "TripUpdates"
          case KrakowFeedKind.ServiceAlerts    => "ServiceAlerts"
          case KrakowFeedKind.StaticSchedule   =>
            throw new IllegalStateException("static feed file name is invalid")
        s"${prefix}_${datasetCode.value}.pb"
    val identityNamespace: SourceNamespace =
      if isStatic then SourceNamespace.forDataset(datasetId)
      else
        val authorityId = checked(
          IdentityAuthorityId.from(
            providerId,
            s"${datasetCode.key}-${feedKind.key}"
          )
        )
        SourceNamespace.forIdentityAuthority(authorityId)
    new KrakowFeed(
      datasetCode,
      datasetId,
      checked(FeedId.from(providerId, s"${datasetCode.key}-${feedKind.key}")),
      feedKind,
      checkedUri(s"$origin/$fileName"),
      identityNamespace
    )

  private def checkedUri(value: String): Uri =
    Uri
      .fromString(value)
      .fold(
        error =>
          throw new IllegalStateException(
            s"invalid fixed Kraków endpoint: $error"
          ),
        identity
      )

  private def checked[A](result: Either[DomainError, A]): A =
    result.fold(
      error =>
        throw new IllegalStateException(
          s"invalid Kraków catalog: ${error.message}"
        ),
      identity
    )
