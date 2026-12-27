package toolycity.provider.warsaw

import java.time.ZoneId
import toolycity.domain.*
import toolycity.provider.RealtimeFeedScope

enum WarsawGpsFeed(
    val mode: TransportMode,
    val typeCode: Int,
    val suffix: String
):
  case Bus extends WarsawGpsFeed(TransportMode.Bus, 1, "bus")
  case Tram extends WarsawGpsFeed(TransportMode.Tram, 2, "tram")

  def feedId: FeedId = WarsawGpsProviderCatalog.feedId(this)
  def datasetId: DatasetId = WarsawGpsProviderCatalog.datasetId(this)
  def namespace: SourceNamespace = SourceNamespace.forDataset(datasetId)

/** Identity and capability declarations for the city's current position API.
  * The catalog remains Proposed until the owner accepts the source terms and
  * verifies credentials and a bounded live sample.
  */
object WarsawGpsProviderCatalog:
  val providerId: ProviderId = checked(ProviderId.from("warsaw-open-data"))
  val regionId: RegionId = WarsawProviderCatalog.regionId
  val networkId: NetworkId = WarsawProviderCatalog.networkId
  val timeZone: ZoneId = ZoneId.of("Europe/Warsaw")
  val ownerApprovalRequired: Boolean = true
  val ownerApproved: Boolean = false

  val busDatasetId: DatasetId = datasetId(WarsawGpsFeed.Bus)
  val tramDatasetId: DatasetId = datasetId(WarsawGpsFeed.Tram)
  val busFeedId: FeedId = feedId(WarsawGpsFeed.Bus)
  val tramFeedId: FeedId = feedId(WarsawGpsFeed.Tram)

  val datasets: Vector[DatasetDescriptor] =
    Vector(WarsawGpsFeed.Bus, WarsawGpsFeed.Tram).map { feed =>
      checked(
        DatasetDescriptor.from(
          feed.datasetId,
          Some(s"Warsaw ${feed.suffix} vehicle positions"),
          SourceFormat.Json,
          Some(timeZone),
          Set.empty
        )
      )
    }

  val feeds: Vector[FeedDescriptor] =
    Vector(WarsawGpsFeed.Bus, WarsawGpsFeed.Tram).map { feed =>
      val scope = checked(
        FeedIdentityScope.from(
          feed.namespace,
          Set(feed.datasetId),
          Set(
            SourceReferenceRole.Route,
            SourceReferenceRole.Trip,
            SourceReferenceRole.Vehicle
          )
        )
      )
      val capability = checked(
        CapabilityDeclaration.from(
          TransitCapability.VehiclePositions,
          CapabilitySupport.Supported,
          checked(DeclaredCoverage.subset(Set(regionId))),
          checked(DeclaredCoverage.subset(Set(feed.mode)))
        )
      )
      checked(
        FeedDescriptor.from(
          feed.feedId,
          FeedKind.VehiclePositions,
          SourceFormat.Json,
          Vector(scope),
          Vector(capability),
          FeedUpdateSemantics.FullOnly
        )
      )
    }

  val metadata: ProviderMetadata = metadataFor(sourceApproved = false)

  /** Production certification is only constructed after explicit operator
    * acceptance of the source terms and verification of the current endpoint
    * contract. The checked-in candidate always remains Proposed.
    */
  def metadataFor(sourceApproved: Boolean): ProviderMetadata =
    checked(
      ProviderMetadata.from(
        providerId,
        Some("Warsaw Open Data vehicle positions"),
        checked(
          ProviderCoverage.from(
            checked(DeclaredCoverage.subset(Set(regionId))),
            checked(DeclaredCoverage.subset(Set(networkId)))
          )
        ),
        datasets,
        feeds,
        if sourceApproved then ProviderCertification.Verified
        else ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )

  def feedId(feed: WarsawGpsFeed): FeedId =
    checked(FeedId.from(providerId, s"vehicle-positions-${feed.suffix}"))

  def datasetId(feed: WarsawGpsFeed): DatasetId =
    checked(DatasetId.from(providerId, s"vehicle-positions-${feed.suffix}"))

  def scope(
      feed: WarsawGpsFeed,
      purpose: AdmissionPurpose = AdmissionPurpose.Production,
      sourceApproved: Boolean = false
  ): Either[DomainError, RealtimeFeedScope] =
    if feed == null then Left(InvalidProviderMetadata("Warsaw GPS feed"))
    else
      RealtimeFeedScope.from(
        metadataFor(sourceApproved),
        feed.feedId,
        feed.datasetId,
        feed.namespace,
        TransitCapability.VehiclePositions,
        region = Some(regionId),
        network = Some(networkId),
        mode = Some(feed.mode),
        purpose = purpose
      )

  private def checked[A](result: Either[DomainError, A]): A =
    result.fold(
      error =>
        throw new IllegalStateException(
          s"invalid Warsaw GPS catalog: ${error.message}"
        ),
      identity
    )
