package toolycity.domain

import java.time.ZoneId

sealed trait DeclaredCoverage[+A]

object DeclaredCoverage:
  case object ProviderWide extends DeclaredCoverage[Nothing]
  case object Unspecified extends DeclaredCoverage[Nothing]

  final class Subset[A] private[DeclaredCoverage] (val values: Set[A])
      extends DeclaredCoverage[A]:
    override def equals(other: Any): Boolean =
      other match
        case that: Subset[?] => values == that.values
        case _               => false

    override def hashCode(): Int = values.hashCode()

  def subset[A](values: Set[A]): Either[DomainError, DeclaredCoverage[A]] =
    if values == null || values.isEmpty then
      Left(
        InvalidProviderMetadata("a declared coverage subset must not be empty")
      )
    else if values.exists(IdentifierValidation.isNull) then
      Left(InvalidProviderMetadata("declared coverage values must not be null"))
    else Right(new Subset(values))

  private[domain] def includes[A](
      coverage: DeclaredCoverage[A],
      value: Option[A]
  ): Option[Boolean] =
    coverage match
      case ProviderWide      => Some(true)
      case Unspecified       => None
      case subset: Subset[?] =>
        value match
          case None            => Some(subset.values.nonEmpty)
          case Some(candidate) => Some(subset.values.exists(_ == candidate))

final class ProviderCoverage private (
    val regions: DeclaredCoverage[RegionId],
    val networks: DeclaredCoverage[NetworkId]
)

object ProviderCoverage:
  def from(
      regions: DeclaredCoverage[RegionId],
      networks: DeclaredCoverage[NetworkId]
  ): Either[DomainError, ProviderCoverage] =
    if regions == null || networks == null then
      Left(InvalidProviderMetadata("provider coverage fields must be present"))
    else Right(new ProviderCoverage(regions, networks))

enum SourceFormat:
  case GtfsSchedule
  case GtfsRealtime
  case Json
  case Other(sourceCode: String)
  case Unknown

object SourceFormat:
  private[domain] def containsNullValue(value: SourceFormat): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

enum FeedKind:
  case StaticSchedule
  case VehiclePositions
  case TripUpdates
  case ServiceAlerts
  case CombinedRealtime
  case StopDepartures
  case VehicleOccupancy
  case Other(sourceCode: String)

object FeedKind:
  private[domain] def containsNullValue(value: FeedKind): Boolean =
    value match
      case Other(sourceCode) => sourceCode == null
      case _                 => false

enum TransitCapability:
  case StaticSchedule
  case VehiclePositions
  case TripUpdates
  case ServiceAlerts
  case RouteGeometry
  case StopDepartures
  case VehicleOccupancy

enum CapabilitySupport:
  case Supported
  case Unsupported
  case Unknown

final class CapabilityDeclaration private (
    val capability: TransitCapability,
    val support: CapabilitySupport,
    val regions: DeclaredCoverage[RegionId],
    val modes: DeclaredCoverage[TransportMode]
):
  private[domain] def lookup(
      region: Option[RegionId],
      mode: Option[TransportMode]
  ): CapabilitySupport =
    if support != CapabilitySupport.Supported then support
    else
      val regionMatch = region match
        case None        => Some(true)
        case Some(value) => DeclaredCoverage.includes(regions, Some(value))
      val modeMatch = mode match
        case None        => Some(true)
        case Some(value) => DeclaredCoverage.includes(modes, Some(value))
      if regionMatch.contains(false) || modeMatch.contains(false) then
        CapabilitySupport.Unsupported
      else if regionMatch.isEmpty || modeMatch.isEmpty then
        CapabilitySupport.Unknown
      else CapabilitySupport.Supported

object CapabilityDeclaration:
  def from(
      capability: TransitCapability,
      support: CapabilitySupport,
      regions: DeclaredCoverage[RegionId],
      modes: DeclaredCoverage[TransportMode]
  ): Either[DomainError, CapabilityDeclaration] =
    if capability == null || support == null || regions == null || modes == null
    then
      Left(
        InvalidProviderMetadata("capability declaration fields must be present")
      )
    else Right(new CapabilityDeclaration(capability, support, regions, modes))

final class DatasetDescriptor private (
    val id: DatasetId,
    val name: Option[String],
    val format: SourceFormat,
    val timeZone: Option[ZoneId],
    val companionDatasetIds: Set[DatasetId]
)

object DatasetDescriptor:
  def from(
      id: DatasetId,
      name: Option[String],
      format: SourceFormat,
      timeZone: Option[ZoneId],
      companionDatasetIds: Set[DatasetId]
  ): Either[DomainError, DatasetDescriptor] =
    if IdentifierValidation.isNull(
        id
      ) || name == null || format == null || timeZone == null || companionDatasetIds == null
    then
      Left(InvalidProviderMetadata("dataset descriptor fields must be present"))
    else if name.exists(_ == null) || SourceFormat.containsNullValue(
        format
      ) || timeZone.exists(
        IdentifierValidation.isNull
      ) ||
      companionDatasetIds.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidProviderMetadata("dataset descriptor values must not be null")
      )
    else
      Right(
        new DatasetDescriptor(id, name, format, timeZone, companionDatasetIds)
      )

final class FeedIdentityScope private (
    val namespace: SourceNamespace,
    val datasetIds: Set[DatasetId]
):
  override def equals(other: Any): Boolean =
    other match
      case that: FeedIdentityScope =>
        namespace == that.namespace && datasetIds == that.datasetIds
      case _ => false

  override def hashCode(): Int = (namespace, datasetIds).hashCode()

object FeedIdentityScope:
  def from(
      namespace: SourceNamespace,
      datasetIds: Set[DatasetId]
  ): Either[DomainError, FeedIdentityScope] =
    if IdentifierValidation.isNull(
        namespace
      ) || datasetIds == null || datasetIds.isEmpty
    then
      Left(
        InvalidProviderMetadata(
          "feed identity scope requires a namespace and dataset"
        )
      )
    else if datasetIds.exists(IdentifierValidation.isNull) then
      Left(
        InvalidProviderMetadata("feed identity scope datasets must not be null")
      )
    else if datasetIds.exists(_.providerId != namespace.providerId) then
      Left(InconsistentReference("feed identity scope provider"))
    else Right(new FeedIdentityScope(namespace, datasetIds))

enum DeltaRemovalSupport:
  case Supported
  case Unsupported
  case Unknown

enum FeedUpdateSemantics:
  case FullOnly
  case DeltaOnly(removals: DeltaRemovalSupport)
  case FullAndDelta(removals: DeltaRemovalSupport)
  case Unknown
  case NotApplicable

  def supports(mode: SnapshotUpdateMode): Boolean =
    (this, mode) match
      case (FullOnly | FullAndDelta(_), SnapshotUpdateMode.Full)      => true
      case (DeltaOnly(_) | FullAndDelta(_), SnapshotUpdateMode.Delta) => true
      case _                                                          => false

  def deltaRemovalSupport: DeltaRemovalSupport =
    this match
      case DeltaOnly(value)                   => value
      case FullAndDelta(value)                => value
      case FullOnly | Unknown | NotApplicable => DeltaRemovalSupport.Unsupported

final class FeedDescriptor private (
    val id: FeedId,
    val kind: FeedKind,
    val format: SourceFormat,
    val scopes: Vector[FeedIdentityScope],
    val capabilities: Vector[CapabilityDeclaration],
    val updateSemantics: FeedUpdateSemantics
):
  private[domain] def hasScope(
      namespace: SourceNamespace,
      datasetId: DatasetId
  ): Boolean =
    scopes.exists(scope =>
      scope.namespace == namespace && scope.datasetIds.contains(datasetId)
    )

  private[domain] def declaration(
      capability: TransitCapability
  ): Option[CapabilityDeclaration] =
    capabilities.find(_.capability == capability)

object FeedDescriptor:
  def from(
      id: FeedId,
      kind: FeedKind,
      format: SourceFormat,
      scopes: Vector[FeedIdentityScope],
      capabilities: Vector[CapabilityDeclaration],
      updateSemantics: FeedUpdateSemantics
  ): Either[DomainError, FeedDescriptor] =
    if id == null || kind == null || format == null || scopes == null || capabilities == null || updateSemantics == null
    then Left(InvalidProviderMetadata("feed descriptor fields must be present"))
    else if FeedKind.containsNullValue(kind) || SourceFormat.containsNullValue(
        format
      )
    then
      Left(
        InvalidProviderMetadata("feed descriptor source codes must not be null")
      )
    else if scopes.isEmpty || scopes.exists(
        IdentifierValidation.isNull
      ) || capabilities.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidProviderMetadata(
          "feed descriptor requires valid scopes and capability declarations"
        )
      )
    else if scopes.exists(_.namespace.providerId != id.providerId) then
      Left(InconsistentReference("feed descriptor provider"))
    else if scopes.flatMap(_.datasetIds).distinct.size != scopes
        .flatMap(_.datasetIds)
        .size
    then
      Left(
        InvalidProviderMetadata(
          "each feed dataset must have one identity scope"
        )
      )
    else if capabilities.map(_.capability).distinct.size != capabilities.size
    then
      Left(
        InvalidProviderMetadata("feed capability declarations must be unique")
      )
    else
      Right(
        new FeedDescriptor(
          id,
          kind,
          format,
          scopes,
          capabilities,
          updateSemantics
        )
      )

enum ProviderCertification:
  case Proposed
  case Verified
  case Rejected

enum ProviderOperationalState:
  case NotMeasured
  case Healthy
  case Degraded
  case Unavailable
  case Disabled

final class ProviderMetadata private (
    val providerId: ProviderId,
    val name: Option[String],
    val coverage: ProviderCoverage,
    val datasets: Vector[DatasetDescriptor],
    val feeds: Vector[FeedDescriptor],
    val certification: ProviderCertification,
    val operationalState: ProviderOperationalState
):
  def capabilitySupport(
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      capability: TransitCapability,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None
  ): CapabilitySupport =
    feeds.find(_.id == feedId) match
      case None => CapabilitySupport.Unknown
      case Some(feed) if !feed.hasScope(identityNamespace, datasetId) =>
        CapabilitySupport.Unknown
      case Some(feed) =>
        feed.declaration(capability) match
          case None => CapabilitySupport.Unknown
          case Some(declaration)
              if declaration.lookup(
                region,
                mode
              ) != CapabilitySupport.Supported =>
            declaration.lookup(region, mode)
          case Some(declaration) =>
            val providerRegion = region match
              case None        => Some(true)
              case Some(value) =>
                DeclaredCoverage.includes(coverage.regions, Some(value))
            val providerNetwork = network match
              case None        => Some(true)
              case Some(value) =>
                DeclaredCoverage.includes(coverage.networks, Some(value))
            if providerRegion.contains(false) || providerNetwork.contains(false)
            then CapabilitySupport.Unsupported
            else if providerRegion.isEmpty || providerNetwork.isEmpty then
              CapabilitySupport.Unknown
            else declaration.lookup(region, mode)

object ProviderMetadata:
  def from(
      providerId: ProviderId,
      name: Option[String],
      coverage: ProviderCoverage,
      datasets: Vector[DatasetDescriptor],
      feeds: Vector[FeedDescriptor],
      certification: ProviderCertification,
      operationalState: ProviderOperationalState
  ): Either[DomainError, ProviderMetadata] =
    if IdentifierValidation.isNull(
        providerId
      ) || name == null || coverage == null ||
      datasets == null || feeds == null || certification == null || operationalState == null
    then
      Left(InvalidProviderMetadata("provider metadata fields must be present"))
    else if name.exists(_ == null) || datasets.exists(
        IdentifierValidation.isNull
      ) || feeds.exists(IdentifierValidation.isNull)
    then
      Left(InvalidProviderMetadata("provider metadata values must not be null"))
    else
      val datasetIds = datasets.map(_.id)
      val feedIds = feeds.map(_.id)
      if datasets.exists(_.id.providerId != providerId) || feeds.exists(
          _.id.providerId != providerId
        )
      then Left(InconsistentReference("provider metadata ownership"))
      else if datasetIds.distinct.size != datasetIds.size || feedIds.distinct.size != feedIds.size
      then
        Left(
          InvalidProviderMetadata(
            "provider dataset and feed identifiers must be unique"
          )
        )
      else if datasets.exists(dataset =>
          dataset.companionDatasetIds.exists(companion =>
            companion == dataset.id || !datasetIds.contains(companion)
          )
        )
      then
        Left(
          InvalidProviderMetadata(
            "companion datasets must be distinct declared datasets"
          )
        )
      else if feeds.exists(feed =>
          feed.scopes.exists(
            _.datasetIds.exists(datasetId => !datasetIds.contains(datasetId))
          )
        )
      then
        Left(
          InvalidProviderMetadata(
            "feed scopes must reference declared provider datasets"
          )
        )
      else
        Right(
          new ProviderMetadata(
            providerId,
            name,
            coverage,
            datasets,
            feeds,
            certification,
            operationalState
          )
        )
