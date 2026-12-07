package toolycity.domain

import java.time.Instant
import java.time.ZoneId

private[domain] object ProviderMetadataFixtures:
  def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )

  def unkeyed[A <: RealtimeCandidate](value: A): FeedRecord[A] =
    right(FeedRecord.from(None, value))

  def alertMetadata(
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

  val providerId = right(ProviderId.from("metadata-test-provider"))
  val regionA = right(RegionId.from("test-region-a"))
  val networkId = right(NetworkId.from("test-network"))
  val datasetA = right(DatasetId.from(providerId, "test-dataset-A"))
  val datasetM = right(DatasetId.from(providerId, "test-dataset-M"))
  val datasetT = right(DatasetId.from(providerId, "test-dataset-T"))
  val sharedAuthority = right(
    IdentityAuthorityId.from(providerId, "test-shared-identity-scope")
  )
  val sharedNamespace = SourceNamespace.forIdentityAuthority(sharedAuthority)

  def capability(
      kind: TransitCapability,
      support: CapabilitySupport = CapabilitySupport.Supported,
      regions: DeclaredCoverage[RegionId] = DeclaredCoverage.ProviderWide,
      modes: DeclaredCoverage[TransportMode] = DeclaredCoverage.ProviderWide
  ): CapabilityDeclaration =
    right(CapabilityDeclaration.from(kind, support, regions, modes))

  def feedScope(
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

  def feed(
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

  val datasets = Vector(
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

  val positionsFeed = feed(
    "positions",
    FeedKind.VehiclePositions,
    Set(datasetA),
    Vector(capability(TransitCapability.VehiclePositions))
  )
  val tripUpdatesFeed = feed(
    "trip-updates",
    FeedKind.TripUpdates,
    Set(datasetA),
    Vector(capability(TransitCapability.TripUpdates))
  )
  val combinedFeed = feed(
    "combined",
    FeedKind.CombinedRealtime,
    Set(datasetA, datasetM, datasetT),
    Vector(
      capability(TransitCapability.VehiclePositions),
      capability(TransitCapability.TripUpdates)
    )
  )

  def metadata(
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

  def snapshotScope(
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
        mode = Some(TransportMode.Tram),
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    right(FeedSnapshotScope.from(admitted))
