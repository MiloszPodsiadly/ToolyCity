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
          case None            => None
          case Some(candidate) => Some(subset.values.exists(_ == candidate))

  private[domain] def isEntireSelection[A](
      coverage: DeclaredCoverage[A],
      value: Option[A]
  ): Boolean =
    coverage match
      case ProviderWide      => value.isEmpty
      case Unspecified       => false
      case subset: Subset[?] =>
        subset.values.size == 1 && value.exists(candidate =>
          subset.values.exists(_ == candidate)
        )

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

enum SourceReferenceRole:
  case Agency
  case Alert
  case Direction
  case Route
  case Stop
  case Trip
  case Vehicle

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
      val regionMatch = DeclaredCoverage.includes(regions, region)
      val modeMatch = DeclaredCoverage.includes(modes, mode)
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
    else if invalidTransportMode(modes) then
      Left(
        InvalidProviderMetadata("capability modes must contain valid values")
      )
    else Right(new CapabilityDeclaration(capability, support, regions, modes))

  private def invalidTransportMode(
      modes: DeclaredCoverage[TransportMode]
  ): Boolean =
    modes match
      case subset: DeclaredCoverage.Subset[?] =>
        subset.values.exists {
          case mode: TransportMode => TransportMode.containsNullValue(mode)
          case null                => true
        }
      case _ => false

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
    val datasetIds: Set[DatasetId],
    val referenceRoles: Set[SourceReferenceRole]
):
  override def equals(other: Any): Boolean =
    other match
      case that: FeedIdentityScope =>
        namespace == that.namespace && datasetIds == that.datasetIds
        && referenceRoles == that.referenceRoles
      case _ => false

  override def hashCode(): Int =
    (namespace, datasetIds, referenceRoles).hashCode()

object FeedIdentityScope:
  def from(
      namespace: SourceNamespace,
      datasetIds: Set[DatasetId],
      referenceRoles: Set[SourceReferenceRole] = Set.empty
  ): Either[DomainError, FeedIdentityScope] =
    if IdentifierValidation.isNull(
        namespace
      ) || datasetIds == null || datasetIds.isEmpty || referenceRoles == null
    then
      Left(
        InvalidProviderMetadata(
          "feed identity scope requires a namespace and dataset"
        )
      )
    else if datasetIds.exists(IdentifierValidation.isNull) ||
      referenceRoles.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidProviderMetadata("feed identity scope values must not be null")
      )
    else if datasetIds.exists(_.providerId != namespace.providerId) then
      Left(InconsistentReference("feed identity scope provider"))
    else Right(new FeedIdentityScope(namespace, datasetIds, referenceRoles))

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

object FeedUpdateSemantics:
  private[domain] def containsNullValue(value: FeedUpdateSemantics): Boolean =
    value match
      case DeltaOnly(removals)    => removals == null
      case FullAndDelta(removals) => removals == null
      case _                      => false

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

  private[domain] def authorizesReference(
      namespace: SourceNamespace,
      datasetId: DatasetId,
      role: SourceReferenceRole
  ): Boolean =
    scopes.exists(scope =>
      scope.namespace == namespace && scope.datasetIds.contains(datasetId) &&
        scope.referenceRoles.contains(role)
    )

  private[domain] def compatibility(
      capability: TransitCapability
  ): Option[Boolean] =
    FeedDescriptor.compatibility(kind, format, capability, updateSemantics)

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
    else if scopes
        .flatMap(scope =>
          scope.datasetIds.map(datasetId => scope.namespace -> datasetId)
        )
        .distinct
        .size != scopes
        .flatMap(scope =>
          scope.datasetIds.map(datasetId => scope.namespace -> datasetId)
        )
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
    else if FeedUpdateSemantics.containsNullValue(updateSemantics) then
      Left(
        InvalidProviderMetadata("feed update semantics values must not be null")
      )
    else if capabilities.exists(declaration =>
        FeedDescriptor
          .compatibility(
            kind,
            format,
            declaration.capability,
            updateSemantics
          )
          .contains(false)
      )
    then
      Left(
        InvalidProviderMetadata(
          "feed kind, format, capability and update semantics are incompatible"
        )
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

  private[domain] def compatibility(
      kind: FeedKind,
      format: SourceFormat,
      capability: TransitCapability,
      updateSemantics: FeedUpdateSemantics
  ): Option[Boolean] =
    if kind.isInstanceOf[FeedKind.Other] ||
      format.isInstanceOf[SourceFormat.Other] ||
      format == SourceFormat.Unknown ||
      (kind != FeedKind.StaticSchedule &&
        updateSemantics == FeedUpdateSemantics.Unknown)
    then None
    else
      val kindMatches = capability match
        case TransitCapability.StaticSchedule =>
          kind == FeedKind.StaticSchedule
        case TransitCapability.RouteGeometry =>
          kind == FeedKind.StaticSchedule
        case TransitCapability.VehiclePositions =>
          kind == FeedKind.VehiclePositions || kind == FeedKind.CombinedRealtime
        case TransitCapability.TripUpdates =>
          kind == FeedKind.TripUpdates || kind == FeedKind.CombinedRealtime
        case TransitCapability.ServiceAlerts =>
          kind == FeedKind.ServiceAlerts || kind == FeedKind.CombinedRealtime
        case TransitCapability.StopDepartures =>
          kind == FeedKind.StopDepartures || kind == FeedKind.CombinedRealtime
        case TransitCapability.VehicleOccupancy =>
          kind == FeedKind.VehicleOccupancy ||
          kind == FeedKind.VehiclePositions ||
          kind == FeedKind.CombinedRealtime
      val formatMatches = capability match
        case TransitCapability.StaticSchedule |
            TransitCapability.RouteGeometry =>
          format == SourceFormat.GtfsSchedule || format == SourceFormat.Json
        case _ =>
          format == SourceFormat.GtfsRealtime || format == SourceFormat.Json
      val updateSemanticsMatch = kind match
        case FeedKind.StaticSchedule =>
          updateSemantics == FeedUpdateSemantics.NotApplicable
        case FeedKind.Other(_) => true
        case _ => updateSemantics != FeedUpdateSemantics.NotApplicable
      Some(kindMatches && formatMatches && updateSemanticsMatch)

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

enum AdmissionPurpose:
  case Production
  case ControlledValidation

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
              if declaration.support != CapabilitySupport.Supported =>
            declaration.support
          case Some(_) if feed.compatibility(capability).contains(false) =>
            CapabilitySupport.Unsupported
          case Some(_) if feed.compatibility(capability).isEmpty =>
            CapabilitySupport.Unknown
          case Some(declaration) =>
            val providerRegion =
              DeclaredCoverage.includes(coverage.regions, region)
            val providerNetwork =
              DeclaredCoverage.includes(coverage.networks, network)
            val declaredCapability = declaration.lookup(region, mode)
            if providerRegion.contains(false) || providerNetwork.contains(
                false
              ) ||
              declaredCapability == CapabilitySupport.Unsupported
            then CapabilitySupport.Unsupported
            else if providerRegion.isEmpty || providerNetwork.isEmpty ||
              declaredCapability == CapabilitySupport.Unknown
            then CapabilitySupport.Unknown
            else declaredCapability

  def admitSourceScope(
      feedId: FeedId,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      capability: TransitCapability,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None,
      purpose: AdmissionPurpose = AdmissionPurpose.Production
  ): Either[RequestNotAdmitted, AuthorizedSourceScope] =
    val selectors = Vector(region, network, mode)
    if feedId == null || datasetId == null || identityNamespace == null ||
      capability == null || purpose == null || selectors.exists(_ == null) ||
      selectors.exists(_.exists(IdentifierValidation.isNull)) ||
      mode.exists(TransportMode.containsNullValue)
    then Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else if feedId.providerId != providerId ||
      datasetId.providerId != providerId ||
      identityNamespace.providerId != providerId ||
      !datasets.exists(_.id == datasetId)
    then Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
    else
      feeds.find(_.id == feedId) match
        case None =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
        case Some(feed) if !feed.hasScope(identityNamespace, datasetId) =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
        case Some(_)
            if (capability == TransitCapability.StaticSchedule ||
              capability == TransitCapability.RouteGeometry) &&
              identityNamespace != SourceNamespace.forDataset(datasetId) =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
        case Some(feed) if feed.declaration(capability).isEmpty =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.UnknownCapability))
        case Some(feed)
            if feed
              .declaration(capability)
              .exists(_.support == CapabilitySupport.Unsupported) =>
          Left(
            RequestNotAdmitted(RequestAdmissionProblem.UnsupportedCapability)
          )
        case Some(feed)
            if feed
              .declaration(capability)
              .exists(_.support == CapabilitySupport.Unknown) ||
              feed.compatibility(capability).isEmpty =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.CapabilityUnverified))
        case Some(feed) if feed.compatibility(capability).contains(false) =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
        case Some(feed) =>
          val declaration = feed.declaration(capability).get
          val declarationSupport = declaration.lookup(region, mode)
          val providerRegion =
            DeclaredCoverage.includes(coverage.regions, region)
          val providerNetwork =
            DeclaredCoverage.includes(coverage.networks, network)
          if providerRegion.contains(false) || providerNetwork.contains(
              false
            ) ||
            declarationSupport == CapabilitySupport.Unsupported
          then
            Left(
              RequestNotAdmitted(
                RequestAdmissionProblem.OutOfDeclaredCoverage
              )
            )
          else if declarationSupport == CapabilitySupport.Unknown ||
            providerRegion.isEmpty || providerNetwork.isEmpty
          then
            Left(
              RequestNotAdmitted(RequestAdmissionProblem.CapabilityUnverified)
            )
          else if certification == ProviderCertification.Rejected then
            Left(
              RequestNotAdmitted(RequestAdmissionProblem.CertificationRejected)
            )
          else if certification == ProviderCertification.Proposed &&
            purpose == AdmissionPurpose.Production
          then
            Left(
              RequestNotAdmitted(RequestAdmissionProblem.CertificationRequired)
            )
          else if operationalState == ProviderOperationalState.Unavailable ||
            operationalState == ProviderOperationalState.Disabled
          then
            Left(
              RequestNotAdmitted(RequestAdmissionProblem.ProviderUnavailable)
            )
          else
            Right(
              new AuthorizedSourceScope(
                this,
                feed,
                datasetId,
                identityNamespace,
                capability,
                region,
                network,
                mode,
                purpose
              )
            )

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
      else if feeds.exists(feed =>
          feed.scopes.exists { scope =>
            scope.namespace match
              case sourceDataset: DatasetId =>
                scope.datasetIds.exists { consumerDatasetId =>
                  sourceDataset != consumerDatasetId &&
                  !datasets
                    .find(_.id == consumerDatasetId)
                    .exists(
                      _.companionDatasetIds.contains(sourceDataset)
                    )
                }
              case _: IdentityAuthorityId => false
          }
        )
      then
        Left(
          InvalidProviderMetadata(
            "feed references must target the dataset or a declared companion"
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

final class AuthorizedSourceScope private[domain] (
    private val metadata: ProviderMetadata,
    private val feed: FeedDescriptor,
    val datasetId: DatasetId,
    val identityNamespace: SourceNamespace,
    val capability: TransitCapability,
    val region: Option[RegionId],
    val network: Option[NetworkId],
    val mode: Option[TransportMode],
    val purpose: AdmissionPurpose
):
  def providerId: ProviderId = metadata.providerId
  def feedId: FeedId = feed.id
  def datasetTimeZone: Option[ZoneId] =
    metadata.datasets.find(_.id == datasetId).flatMap(_.timeZone)

  /** Whether the request selects the whole declared geographic/mode scope.
    * Parsers may carry such a scope as complete evidence; a narrower selector
    * cannot be claimed complete when the acquired bytes were not filtered.
    */
  def isEntireDeclaredCoverageSelection: Boolean =
    feed.declaration(capability).exists { declaration =>
      DeclaredCoverage.isEntireSelection(metadata.coverage.regions, region) &&
      DeclaredCoverage.isEntireSelection(metadata.coverage.networks, network) &&
      DeclaredCoverage.isEntireSelection(declaration.regions, region) &&
      DeclaredCoverage.isEntireSelection(declaration.modes, mode)
    }
  private[domain] def updateSemantics: FeedUpdateSemantics =
    feed.updateSemantics

  private[domain] def authorizes(
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean =
    namespace != null && role != null &&
      feed.authorizesReference(namespace, datasetId, role)

  def hasReferenceAuthority(
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean = authorizes(namespace, role)

  /** Whether this snapshot may retain the reference as unresolved, feed-local
    * diagnostic evidence. This grants no authority to read a schedule.
    */
  def mayCarryUnresolvedTripCandidate(reference: TripReference): Boolean =
    if reference == null then false
    else
      val source = reference.source
      reference.status match
        case TripReferenceStatus.Unresolved(_) =>
          source.namespace == identityNamespace &&
          source.tripId.forall(_.namespace == identityNamespace) &&
          source.routeId.forall(_.namespace == identityNamespace) &&
          source.directionId.forall(_.namespace == identityNamespace) &&
          source.newOccurrenceTripId.forall(
            _.namespace == identityNamespace
          )
        case _ => false

  /** Whether every reference that could participate in schedule resolution is
    * authorized for the exact dataset and role it names.
    */
  def authorizesTripReference(reference: TripReference): Boolean =
    if reference == null then false
    else
      val source = reference.source
      val hintsAuthorized =
        authorizes(source.namespace, SourceReferenceRole.Trip) &&
          source.tripId.forall(id =>
            authorizes(id.namespace, SourceReferenceRole.Trip)
          ) &&
          source.routeId.forall(id =>
            authorizes(id.namespace, SourceReferenceRole.Route)
          ) &&
          source.directionId.forall(id =>
            authorizes(id.namespace, SourceReferenceRole.Direction)
          ) &&
          source.newOccurrenceTripId.forall(id =>
            authorizes(id.namespace, SourceReferenceRole.Trip)
          )
      val keyAuthorized = reference.status match
        case TripReferenceStatus.Resolved(key) =>
          authorizes(
            SourceNamespace.forDataset(key.trip.datasetId),
            SourceReferenceRole.Trip
          )
        case TripReferenceStatus.Unresolved(_) |
            TripReferenceStatus.Ambiguous(_, _) =>
          true
      hintsAuthorized && keyAuthorized

  private[domain] def authorizesVehicle(id: VehicleId): Boolean =
    !IdentifierValidation.isNull(id) &&
      (id.namespace == identityNamespace ||
        authorizes(id.namespace, SourceReferenceRole.Vehicle))

  private[domain] def covers(network: NetworkId): Boolean =
    !IdentifierValidation
      .isNull(network) && this.network.forall(_ == network) &&
      DeclaredCoverage
        .includes(metadata.coverage.networks, Some(network))
        .contains(true)
