package toolycity.realtime

import java.time.Instant
import toolycity.domain.*

object RealtimePublisherFixtures:
  private[realtime] final case class PerformanceRegion(
      id: RegionId,
      networkId: NetworkId,
      name: String,
      latitude: Double,
      longitude: Double
  )

  private[realtime] val performanceRegions = Vector(
    PerformanceRegion(
      right(RegionId.from("warsaw")),
      right(NetworkId.from("performance-warsaw")),
      "Warszawa",
      52.2297,
      21.0122
    ),
    PerformanceRegion(
      right(RegionId.from("krakow")),
      right(NetworkId.from("performance-krakow")),
      "Kraków",
      50.0647,
      19.9450
    ),
    PerformanceRegion(
      right(RegionId.from("gdansk")),
      right(NetworkId.from("performance-gdansk")),
      "Gdańsk",
      54.3520,
      18.6466
    ),
    PerformanceRegion(
      right(RegionId.from("poznan")),
      right(NetworkId.from("performance-poznan")),
      "Poznań",
      52.4064,
      16.9252
    ),
    PerformanceRegion(
      right(RegionId.from("gzm")),
      right(NetworkId.from("performance-gzm")),
      "Katowice / GZM",
      50.2649,
      19.0238
    )
  )

  private val publishedAt = Instant.parse("2026-12-20T10:00:00Z")
  private val receivedAt = Instant.parse("2026-12-20T10:00:01Z")

  val providerId: ProviderId = right(ProviderId.from("publisher-fixture"))
  val datasetId: DatasetId =
    right(DatasetId.from(providerId, "publisher-dataset"))
  val namespace: SourceNamespace = SourceNamespace.forDataset(datasetId)
  val vehicleFeed: FeedId = right(FeedId.from(providerId, "publisher-vehicles"))
  val tripFeed: FeedId = right(FeedId.from(providerId, "publisher-trips"))
  val alertFeed: FeedId = right(FeedId.from(providerId, "publisher-alerts"))

  private val identityScope = right(
    FeedIdentityScope.from(
      namespace,
      Set(datasetId),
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

  private val dataset = right(
    DatasetDescriptor.from(
      datasetId,
      Some("Realtime publisher fixture"),
      SourceFormat.GtfsSchedule,
      None,
      Set.empty
    )
  )

  private def feed(
      id: FeedId,
      kind: FeedKind,
      capability: TransitCapability
  ): FeedDescriptor =
    val updateSemantics = capability match
      case TransitCapability.TripUpdates | TransitCapability.ServiceAlerts =>
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Unknown)
      case TransitCapability.VehiclePositions => FeedUpdateSemantics.FullOnly
      case other                              =>
        throw new IllegalArgumentException(s"unsupported $other")
    val declaration = right(
      CapabilityDeclaration.from(
        capability,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    right(
      FeedDescriptor.from(
        id,
        kind,
        SourceFormat.GtfsRealtime,
        Vector(identityScope),
        Vector(declaration),
        updateSemantics
      )
    )

  val metadata: ProviderMetadata = right(
    ProviderMetadata.from(
      providerId,
      Some("Realtime publisher fixture"),
      right(
        ProviderCoverage.from(
          DeclaredCoverage.ProviderWide,
          DeclaredCoverage.ProviderWide
        )
      ),
      Vector(dataset),
      Vector(
        feed(
          vehicleFeed,
          FeedKind.VehiclePositions,
          TransitCapability.VehiclePositions
        ),
        feed(tripFeed, FeedKind.TripUpdates, TransitCapability.TripUpdates),
        feed(
          alertFeed,
          FeedKind.ServiceAlerts,
          TransitCapability.ServiceAlerts
        )
      ),
      ProviderCertification.Verified,
      ProviderOperationalState.Healthy
    )
  )

  private def scope(
      capability: TransitCapability,
      mode: Option[TransportMode] = None,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None
  ): FeedSnapshotScope =
    val feedId = capability match
      case TransitCapability.VehiclePositions => vehicleFeed
      case TransitCapability.TripUpdates      => tripFeed
      case TransitCapability.ServiceAlerts    => alertFeed
      case other => throw new IllegalArgumentException(s"unsupported $other")
    val admitted = right(
      metadata.admitSourceScope(
        feedId,
        datasetId,
        namespace,
        capability,
        region = region,
        network = network,
        mode = mode,
        purpose = AdmissionPurpose.Production
      )
    )
    right(FeedSnapshotScope.from(admitted))

  private def source(feed: FeedId): RealtimeSourceContext =
    right(RealtimeSourceContext.from(datasetId, namespace, feed))

  private def observationMetadata(
      feed: FeedId,
      publishedAt: Instant = RealtimePublisherFixtures.publishedAt,
      receivedAt: Instant = RealtimePublisherFixtures.receivedAt,
      observedAt: Instant = Instant.parse("2026-12-20T09:59:55Z")
  ): ObservationMetadata =
    right(
      ObservationMetadata.from(
        source(feed),
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        Some(publishedAt),
        receivedAt
      )
    )

  private def feedEntity(
      scope: FeedSnapshotScope,
      value: String
  ): FeedEntityKey =
    right(
      FeedEntityKey.from(
        scope,
        right(FeedEntityId.from(scope.feedId, value))
      )
    )

  val vehicleSnapshot: FeedSnapshot[VehicleObservation] =
    val currentScope = scope(TransitCapability.VehiclePositions)
    val position = GeoPosition
      .from(52.25, 21.01)
      .toEither
      .fold(
        errors => throw new IllegalArgumentException(errors.head.message),
        identity
      )
    val observation = right(
      PositionedVehicleObservation.from(
        observationMetadata(vehicleFeed),
        position,
        PositionEvidence.Observed,
        Some(right(VehicleId.from(namespace, "vehicle-001"))),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val record = right(
      FeedRecord.from(
        Some(feedEntity(currentScope, "vehicle-entity-001")),
        observation
      )
    )
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.vehiclePositions(
        currentScope,
        result,
        Some(publishedAt),
        receivedAt
      )
    )

  def vehicleSnapshotAt(
      observedAt: Instant,
      receivedAt: Instant,
      mode: Option[TransportMode] = None,
      vehicleValue: String = "vehicle-001",
      entityValue: String = "vehicle-entity-001",
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None
  ): FeedSnapshot[VehicleObservation] =
    val currentScope = scope(
      TransitCapability.VehiclePositions,
      mode,
      region,
      network
    )
    val observationInfo = right(
      ObservationMetadata.from(
        source(vehicleFeed),
        ObservationIdentityEvidence.NoStableId,
        Some(observedAt),
        None,
        Some(observedAt),
        receivedAt
      )
    )
    val (latitude, longitude) = region
      .flatMap(id => performanceRegions.find(_.id == id))
      .map(value => value.latitude -> value.longitude)
      .getOrElse(52.25 -> 21.01)
    val position = GeoPosition
      .from(latitude, longitude)
      .toEither
      .fold(
        errors => throw new IllegalArgumentException(errors.head.message),
        identity
      )
    val observation = right(
      PositionedVehicleObservation.from(
        observationInfo,
        position,
        PositionEvidence.Observed,
        Some(right(VehicleId.from(namespace, vehicleValue))),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val record = right(
      FeedRecord.from(
        Some(feedEntity(currentScope, entityValue)),
        observation
      )
    )
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.vehiclePositions(
        currentScope,
        result,
        Some(observedAt),
        receivedAt
      )
    )

  val tripSnapshot: FeedSnapshot[TripUpdate] =
    tripSnapshotAt(publishedAt, receivedAt)

  def tripSnapshotAt(
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant,
      entityValue: String = "trip-entity-001",
      updateMode: SnapshotUpdateMode = SnapshotUpdateMode.Full,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None
  ): FeedSnapshot[TripUpdate] =
    val currentScope = scope(
      TransitCapability.TripUpdates,
      region = region,
      network = network
    )
    val sourceReference = right(
      SourceTripReference.from(
        namespace,
        Some(right(TripId.from(namespace, "trip-001"))),
        None,
        None,
        Some(
          right(
            ServiceDate.from(
              snapshotReceivedAt.atZone(java.time.ZoneOffset.UTC).toLocalDate
            )
          )
        ),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    val reference = right(
      TripReference.unresolved(
        sourceReference,
        TripResolutionReason.MissingScheduleEvidence
      )
    )
    val update = right(
      TripUpdate.from(
        observationMetadata(
          tripFeed,
          snapshotPublishedAt,
          snapshotReceivedAt,
          snapshotReceivedAt.minusSeconds(5L)
        ),
        Some(reference),
        None,
        Vector.empty,
        SourceTripRelationship.Scheduled
      )
    )
    val record = right(
      FeedRecord.from(Some(feedEntity(currentScope, entityValue)), update)
    )
    val result = right(
      FeedSnapshotResult.records(
        updateMode,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.tripUpdates(
        currentScope,
        result,
        Some(snapshotPublishedAt),
        snapshotReceivedAt
      )
    )

  def republishedTripSnapshot(
      snapshot: FeedSnapshot[TripUpdate],
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant
  ): FeedSnapshot[TripUpdate] =
    val result = snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[TripUpdate] @unchecked =>
        right(
          FeedSnapshotResult.records(
            records.mode,
            records.completeness,
            records.upserts.map(record =>
              val update = record.value
              val republished = right(
                TripUpdate.from(
                  right(
                    ObservationMetadata.from(
                      update.metadata.source,
                      update.metadata.identity,
                      update.metadata.observedAt,
                      update.metadata.unresolvedObservedAt,
                      Some(snapshotPublishedAt),
                      snapshotReceivedAt
                    )
                  ),
                  update.tripReference,
                  update.vehicleId,
                  update.stopUpdates,
                  update.relationship,
                  update.calculatedAt,
                  update.tripDelay
                )
              )
              right(FeedRecord.from(record.entityKey, republished))
            ),
            records.removals,
            records.diagnostics
          )
        )
      case AdmittedFeedSnapshotResult.Unchanged =>
        FeedSnapshotResult.Unchanged
    right(
      FeedSnapshot.tripUpdates(
        snapshot.scope,
        result,
        Some(snapshotPublishedAt),
        snapshotReceivedAt,
        snapshot.sourceScheduleVersionHint
      )
    )

  val alertSnapshot: FeedSnapshot[ServiceAlert] =
    alertSnapshotAt(publishedAt, receivedAt)

  def alertSnapshotAt(
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant,
      entityValue: String = "alert-entity-001",
      updateMode: SnapshotUpdateMode = SnapshotUpdateMode.Full
  ): FeedSnapshot[ServiceAlert] =
    alertSnapshotForScopeAt(
      scope(TransitCapability.ServiceAlerts),
      snapshotPublishedAt,
      snapshotReceivedAt,
      entityValue,
      "Stop disruption",
      updateMode
    )

  def alertScope(
      region: RegionId,
      network: NetworkId,
      mode: Option[TransportMode]
  ): FeedSnapshotScope =
    alertScope(region, Some(network), mode)

  def alertScope(
      region: RegionId,
      network: Option[NetworkId],
      mode: Option[TransportMode]
  ): FeedSnapshotScope =
    val admitted = right(
      metadata.admitSourceScope(
        alertFeed,
        datasetId,
        namespace,
        TransitCapability.ServiceAlerts,
        region = Some(region),
        network = network,
        mode = mode,
        purpose = AdmissionPurpose.Production
      )
    )
    right(FeedSnapshotScope.from(admitted))

  def alertSnapshotForScopeAt(
      currentScope: FeedSnapshotScope,
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant,
      entityValue: String = "alert-entity-001",
      text: String = "Stop disruption",
      updateMode: SnapshotUpdateMode = SnapshotUpdateMode.Full
  ): FeedSnapshot[ServiceAlert] =
    val alert = right(
      ServiceAlert.from(
        observationMetadata(
          alertFeed,
          snapshotPublishedAt,
          snapshotReceivedAt,
          snapshotReceivedAt.minusSeconds(5L)
        ),
        Some(right(AlertId.from(namespace, "alert-001"))),
        Vector(
          right(
            AlertActivePeriod.from(
              Some(snapshotReceivedAt.minusSeconds(60L)),
              Some(snapshotReceivedAt.plusSeconds(60L * 60L))
            )
          )
        ),
        Vector(right(LocalizedText.from(Some("en"), text))),
        Some(AlertCause.Other("fixture")),
        Some(AlertEffect.StopMoved),
        None,
        Vector.empty,
        Vector.empty
      )
    )
    val record = right(
      FeedRecord.from(Some(feedEntity(currentScope, entityValue)), alert)
    )
    val result = right(
      FeedSnapshotResult.records(
        updateMode,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.serviceAlerts(
        currentScope,
        result,
        Some(snapshotPublishedAt),
        snapshotReceivedAt
      )
    )

  def emptyVehicleSnapshot: FeedSnapshot[VehicleObservation] =
    val currentScope = scope(TransitCapability.VehiclePositions)
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector.empty
      )
    )
    right(
      FeedSnapshot.vehiclePositions(
        currentScope,
        result,
        Some(publishedAt),
        receivedAt
      )
    )

  def emptyTripSnapshotAt(
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant,
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete
  ): FeedSnapshot[TripUpdate] =
    val diagnostics =
      if completeness == SnapshotCompleteness.Partial then
        Some(
          right(
            SnapshotDiagnostics.from(
              None,
              Some(1L),
              Set(SnapshotDiagnosticCategory.IncompleteCoverage)
            )
          )
        )
      else None
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        completeness,
        Vector.empty,
        diagnostics = diagnostics
      )
    )
    right(
      FeedSnapshot.tripUpdates(
        scope(TransitCapability.TripUpdates),
        result,
        Some(snapshotPublishedAt),
        snapshotReceivedAt
      )
    )

  def emptyAlertSnapshotAt(
      snapshotPublishedAt: Instant,
      snapshotReceivedAt: Instant,
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete
  ): FeedSnapshot[ServiceAlert] =
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        completeness,
        Vector.empty
      )
    )
    right(
      FeedSnapshot.serviceAlerts(
        scope(TransitCapability.ServiceAlerts),
        result,
        Some(snapshotPublishedAt),
        snapshotReceivedAt
      )
    )
  def unchangedTripSnapshot: FeedSnapshot[TripUpdate] =
    right(
      FeedSnapshot.tripUpdates(
        scope(TransitCapability.TripUpdates),
        FeedSnapshotResult.Unchanged,
        None,
        receivedAt
      )
    )

  def multiVehicleSnapshot: FeedSnapshot[VehicleObservation] =
    val currentScope = vehicleSnapshot.scope
    val original = vehicleSnapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[
            VehicleObservation
          ] @unchecked =>
        records.upserts.head.value
      case AdmittedFeedSnapshotResult.Unchanged =>
        throw new IllegalStateException("vehicle fixture is unchanged")
    val secondPosition = GeoPosition
      .from(52.26, 21.02)
      .toEither
      .fold(
        errors => throw new IllegalArgumentException(errors.head.message),
        identity
      )
    val second = right(
      PositionedVehicleObservation.from(
        observationMetadata(vehicleFeed),
        secondPosition,
        PositionEvidence.Observed,
        Some(right(VehicleId.from(namespace, "vehicle-002"))),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
    )
    val records = Vector(
      right(
        FeedRecord.from(
          Some(feedEntity(currentScope, "vehicle-entity-001")),
          original
        )
      ),
      right(
        FeedRecord.from(
          Some(feedEntity(currentScope, "vehicle-entity-002")),
          second
        )
      )
    )
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        records
      )
    )
    right(
      FeedSnapshot.vehiclePositions(
        currentScope,
        result,
        Some(publishedAt),
        receivedAt
      )
    )

  private def right[A](value: Either[? <: DomainError, A]): A =
    value.fold(
      error => throw new IllegalArgumentException(error.message),
      identity
    )
