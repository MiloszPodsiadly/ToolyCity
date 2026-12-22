package toolycity.domain

import cats.syntax.all.*
import java.time.Instant

enum SnapshotUpdateMode:
  case Full
  case Delta

enum SnapshotCompleteness:
  case Complete
  case Partial

enum SnapshotDiagnosticCategory:
  case IncompleteCoverage
  case MalformedRecords
  case UnauthorizedReferences
  case UnsupportedSourceValues

final class SnapshotDiagnostics private (
    val rejectedRecordCount: Option[Long],
    val omittedRecordCount: Option[Long],
    val categories: Set[SnapshotDiagnosticCategory]
):
  private[domain] def hasIssues: Boolean =
    rejectedRecordCount.exists(_ > 0) || omittedRecordCount.exists(_ > 0) ||
      categories.nonEmpty

object SnapshotDiagnostics:
  val MaxCount: Long = 1000000000L

  def from(
      rejectedRecordCount: Option[Long],
      omittedRecordCount: Option[Long],
      categories: Set[SnapshotDiagnosticCategory]
  ): Either[DomainError, SnapshotDiagnostics] =
    if rejectedRecordCount == null || omittedRecordCount == null ||
      categories == null
    then
      Left(InvalidFeedSnapshot("snapshot diagnostics fields must be present"))
    else if rejectedRecordCount.exists(value =>
        value.asInstanceOf[AnyRef] == null || invalidCount(value)
      ) || omittedRecordCount.exists(value =>
        value.asInstanceOf[AnyRef] == null || invalidCount(value)
      ) || categories.exists(_ == null)
    then Left(InvalidFeedSnapshot("snapshot diagnostics values are invalid"))
    else
      Right(
        new SnapshotDiagnostics(
          rejectedRecordCount,
          omittedRecordCount,
          categories
        )
      )

  private def invalidCount(value: Long): Boolean =
    value < 0 || value > MaxCount

final class FeedEntityKey private (
    val feedId: FeedId,
    val datasetId: DatasetId,
    val identityNamespace: SourceNamespace,
    val capability: TransitCapability,
    val entityId: FeedEntityId
):
  override def equals(other: Any): Boolean =
    other match
      case that: FeedEntityKey =>
        feedId == that.feedId && datasetId == that.datasetId &&
        identityNamespace == that.identityNamespace &&
        capability == that.capability && entityId == that.entityId
      case _ => false

  override def hashCode(): Int =
    (feedId, datasetId, identityNamespace, capability, entityId).hashCode()

object FeedEntityKey:
  def from(
      scope: FeedSnapshotScope,
      entityId: FeedEntityId
  ): Either[DomainError, FeedEntityKey] =
    if scope == null || entityId == null then
      Left(InvalidFeedSnapshot("feed entity key fields must be present"))
    else if entityId.feedId != scope.feedId then
      Left(InconsistentReference("feed entity feed"))
    else
      Right(
        new FeedEntityKey(
          scope.feedId,
          scope.datasetId,
          scope.identityNamespace,
          scope.capability,
          entityId
        )
      )

/** A candidate feed entity before a FeedSnapshot admission check. */
final class FeedRecord[+A <: RealtimeCandidate] private (
    val entityKey: Option[FeedEntityKey],
    val value: A
)

object FeedRecord:
  def from[A <: RealtimeCandidate](
      entityKey: Option[FeedEntityKey],
      value: A
  ): Either[DomainError, FeedRecord[A]] =
    if entityKey == null || IdentifierValidation.isNull(value) then
      Left(InvalidFeedSnapshot("feed record fields must be present"))
    else if entityKey.exists(IdentifierValidation.isNull) then
      Left(InvalidFeedSnapshot("feed record key must not be null"))
    else Right(new FeedRecord(entityKey, value))

/** A record that has passed admission and remains bound to its feed scope. */
final class AdmittedFeedRecord[+A <: RealtimeCandidate] private[domain] (
    val scope: FeedSnapshotScope,
    val entityKey: Option[FeedEntityKey],
    val value: A
)

sealed trait AdmittedFeedSnapshotResult[+A <: RealtimeCandidate]

object AdmittedFeedSnapshotResult:
  final class Records[+A <: RealtimeCandidate] private[domain] (
      val scope: FeedSnapshotScope,
      val mode: SnapshotUpdateMode,
      val completeness: SnapshotCompleteness,
      val upserts: Vector[AdmittedFeedRecord[A]],
      val removals: Vector[FeedEntityKey],
      val diagnostics: Option[SnapshotDiagnostics]
  ) extends AdmittedFeedSnapshotResult[A]

  case object Unchanged extends AdmittedFeedSnapshotResult[Nothing]

  private[domain] def from[A <: RealtimeCandidate](
      scope: FeedSnapshotScope,
      candidates: FeedSnapshotResult[A]
  ): AdmittedFeedSnapshotResult[A] =
    candidates match
      case records: FeedSnapshotResult.Records[A] =>
        new Records(
          scope,
          records.mode,
          records.completeness,
          records.upserts.map(record =>
            new AdmittedFeedRecord(scope, record.entityKey, record.value)
          ),
          records.removals,
          records.diagnostics
        )
      case FeedSnapshotResult.Unchanged => Unchanged

sealed trait FeedSnapshotResult[+A <: RealtimeCandidate]

object FeedSnapshotResult:
  final class Records[+A <: RealtimeCandidate] private[FeedSnapshotResult] (
      val mode: SnapshotUpdateMode,
      val completeness: SnapshotCompleteness,
      val upserts: Vector[FeedRecord[A]],
      val removals: Vector[FeedEntityKey],
      val diagnostics: Option[SnapshotDiagnostics]
  ) extends FeedSnapshotResult[A]

  case object Unchanged extends FeedSnapshotResult[Nothing]

  def records[A <: RealtimeCandidate](
      mode: SnapshotUpdateMode,
      completeness: SnapshotCompleteness,
      upserts: Vector[FeedRecord[A]],
      removals: Vector[FeedEntityKey] = Vector.empty,
      diagnostics: Option[SnapshotDiagnostics] = None
  ): Either[DomainError, FeedSnapshotResult[A]] =
    if mode == null || completeness == null || upserts == null || removals == null ||
      diagnostics == null
    then Left(InvalidFeedSnapshot("snapshot result fields must be present"))
    else if upserts.exists(IdentifierValidation.isNull) || removals.exists(
        IdentifierValidation.isNull
      ) || diagnostics.exists(IdentifierValidation.isNull)
    then Left(InvalidFeedSnapshot("snapshot result values must not be null"))
    else if mode == SnapshotUpdateMode.Full && removals.nonEmpty then
      Left(InvalidFeedSnapshot("full snapshots cannot contain delta removals"))
    else if upserts.flatMap(_.entityKey).distinct.size != upserts
        .flatMap(
          _.entityKey
        )
        .size || removals.distinct.size != removals.size
    then Left(InvalidFeedSnapshot("snapshot entity operations must be unique"))
    else if upserts.flatMap(_.entityKey).exists(removals.contains) then
      Left(
        InvalidFeedSnapshot(
          "snapshot entity cannot be both updated and removed"
        )
      )
    else if completeness == SnapshotCompleteness.Complete &&
      diagnostics.exists(_.hasIssues)
    then
      Left(
        InvalidFeedSnapshot(
          "complete snapshots cannot report rejected or omitted records"
        )
      )
    else if completeness == SnapshotCompleteness.Partial &&
      diagnostics.forall(diagnostic => !diagnostic.hasIssues)
    then
      Left(InvalidFeedSnapshot("partial snapshots require bounded diagnostics"))
    else Right(new Records(mode, completeness, upserts, removals, diagnostics))

final class FeedSnapshotScope private (
    private[domain] val authorized: AuthorizedSourceScope
):
  def feedId: FeedId = authorized.feedId
  def datasetId: DatasetId = authorized.datasetId
  def identityNamespace: SourceNamespace = authorized.identityNamespace
  def capability: TransitCapability = authorized.capability

  /** None means unfiltered by region, subject to declared coverage. */
  def region: Option[RegionId] = authorized.region

  /** None means unfiltered by network, subject to declared coverage. */
  def network: Option[NetworkId] = authorized.network

  /** None means unfiltered by mode, subject to declared coverage. */
  def mode: Option[TransportMode] = authorized.mode
  def purpose: AdmissionPurpose = authorized.purpose

  override def equals(other: Any): Boolean =
    other match
      case that: FeedSnapshotScope =>
        feedId == that.feedId && datasetId == that.datasetId &&
        identityNamespace == that.identityNamespace &&
        capability == that.capability && region == that.region &&
        network == that.network && mode == that.mode && purpose == that.purpose
      case _ => false

  override def hashCode(): Int =
    (
      feedId,
      datasetId,
      identityNamespace,
      capability,
      region,
      network,
      mode,
      purpose
    ).hashCode()

  private[domain] def authorizes(
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean = authorized.authorizes(namespace, role)

  def hasReferenceAuthority(
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean = authorized.hasReferenceAuthority(namespace, role)

  def mayCarryUnresolvedTripCandidate(reference: TripReference): Boolean =
    authorized.mayCarryUnresolvedTripCandidate(reference)

  def authorizesTripReference(reference: TripReference): Boolean =
    authorized.authorizesTripReference(reference)

  private[domain] def covers(network: NetworkId): Boolean =
    authorized.covers(network)

  private[domain] def authorizedUpdateSemantics: FeedUpdateSemantics =
    authorized.updateSemantics

object FeedSnapshotScope:
  def from(
      authorized: AuthorizedSourceScope
  ): Either[DomainError, FeedSnapshotScope] =
    if authorized == null then
      Left(InvalidFeedSnapshot("snapshot scope must be admitted"))
    else Right(new FeedSnapshotScope(authorized))

final class FeedSnapshot[A <: RealtimeCandidate] private (
    val scope: FeedSnapshotScope,
    val result: AdmittedFeedSnapshotResult[A],
    val publishedAt: Option[Instant],
    /** Completion/receipt time for this finite feed acquisition. */
    val receivedAt: Instant,
    val sourceScheduleVersionHint: Option[SourceReferenceValue]
)

object FeedSnapshot:
  /** Rebuilds an acquired snapshot against the current provider catalog. */
  def reauthorize(
      snapshot: FeedSnapshot[?],
      metadata: ProviderMetadata
  ): Either[DomainError, FeedSnapshot[?]] =
    if snapshot == null || snapshot.scope == null || metadata == null then
      Left(
        InvalidFeedSnapshot("snapshot reauthorization fields must be present")
      )
    else
      val previousScope = snapshot.scope
      for
        authorized <- metadata.admitSourceScope(
          previousScope.feedId,
          previousScope.datasetId,
          previousScope.identityNamespace,
          previousScope.capability,
          previousScope.region,
          previousScope.network,
          previousScope.mode,
          previousScope.purpose
        )
        currentScope <- FeedSnapshotScope.from(authorized)
        result <- previousScope.capability match
          case TransitCapability.VehiclePositions =>
            reauthorizeTyped(
              snapshot.asInstanceOf[FeedSnapshot[VehicleObservation]],
              currentScope,
              (scope, value, publishedAt, receivedAt, scheduleHint) =>
                vehiclePositions(
                  scope,
                  value,
                  publishedAt,
                  receivedAt,
                  scheduleHint
                )
            )
          case TransitCapability.TripUpdates =>
            reauthorizeTyped(
              snapshot.asInstanceOf[FeedSnapshot[TripUpdate]],
              currentScope,
              (scope, value, publishedAt, receivedAt, scheduleHint) =>
                tripUpdates(scope, value, publishedAt, receivedAt, scheduleHint)
            )
          case TransitCapability.ServiceAlerts =>
            reauthorizeTyped(
              snapshot.asInstanceOf[FeedSnapshot[ServiceAlert]],
              currentScope,
              (scope, value, publishedAt, receivedAt, scheduleHint) =>
                serviceAlerts(
                  scope,
                  value,
                  publishedAt,
                  receivedAt,
                  scheduleHint
                )
            )
          case TransitCapability.StopDepartures =>
            reauthorizeTyped(
              snapshot.asInstanceOf[FeedSnapshot[DeparturePrediction]],
              currentScope,
              (scope, value, publishedAt, receivedAt, scheduleHint) =>
                stopDepartures(
                  scope,
                  value,
                  publishedAt,
                  receivedAt,
                  scheduleHint
                )
            )
          case TransitCapability.StaticSchedule |
              TransitCapability.RouteGeometry =>
            Left(InconsistentReference("realtime snapshot capability"))
          case TransitCapability.VehicleOccupancy =>
            Left(InconsistentReference("realtime snapshot capability"))
      yield result

  private def reauthorizeTyped[A <: RealtimeCandidate](
      snapshot: FeedSnapshot[A],
      scope: FeedSnapshotScope,
      create: (
          FeedSnapshotScope,
          FeedSnapshotResult[A],
          Option[Instant],
          Instant,
          Option[SourceReferenceValue]
      ) => Either[DomainError, FeedSnapshot[A]]
  ): Either[DomainError, FeedSnapshot[A]] =
    val result = snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[A] @unchecked =>
        for
          upserts <- records.upserts.traverse(record =>
            FeedRecord.from(record.entityKey, record.value)
          )
          removals = records.removals
          rebuilt <- FeedSnapshotResult.records(
            records.mode,
            records.completeness,
            upserts,
            removals,
            records.diagnostics
          )
        yield rebuilt
      case AdmittedFeedSnapshotResult.Unchanged =>
        Right(FeedSnapshotResult.Unchanged)
    result.flatMap(value =>
      create(
        scope,
        value,
        snapshot.publishedAt,
        snapshot.receivedAt,
        snapshot.sourceScheduleVersionHint
      )
    )

  def vehiclePositions(
      scope: FeedSnapshotScope,
      result: FeedSnapshotResult[VehicleObservation],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue] = None
  ): Either[DomainError, FeedSnapshot[VehicleObservation]] =
    create(
      scope,
      TransitCapability.VehiclePositions,
      result,
      publishedAt,
      receivedAt,
      sourceScheduleVersionHint
    ) {
      case observation: VehicleObservation =>
        matchesSource(observation.metadata.source, scope) &&
        validVehicleReferences(
          observation.vehicleId,
          observation.tripReference,
          observation.stopId,
          scope
        )
      case _ => false
    }

  def tripUpdates(
      scope: FeedSnapshotScope,
      result: FeedSnapshotResult[TripUpdate],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue] = None
  ): Either[DomainError, FeedSnapshot[TripUpdate]] =
    create(
      scope,
      TransitCapability.TripUpdates,
      result,
      publishedAt,
      receivedAt,
      sourceScheduleVersionHint
    ) {
      case update: TripUpdate =>
        matchesSource(update.metadata.source, scope) &&
        validTripUpdateReferences(update, scope)
      case _ => false
    }

  def serviceAlerts(
      scope: FeedSnapshotScope,
      result: FeedSnapshotResult[ServiceAlert],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue] = None
  ): Either[DomainError, FeedSnapshot[ServiceAlert]] =
    create(
      scope,
      TransitCapability.ServiceAlerts,
      result,
      publishedAt,
      receivedAt,
      sourceScheduleVersionHint
    ) {
      case alert: ServiceAlert =>
        matchesSource(alert.metadata.source, scope) &&
        validAlertReferences(alert, scope)
      case _ => false
    }

  def stopDepartures(
      scope: FeedSnapshotScope,
      result: FeedSnapshotResult[DeparturePrediction],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue] = None
  ): Either[DomainError, FeedSnapshot[DeparturePrediction]] =
    create(
      scope,
      TransitCapability.StopDepartures,
      result,
      publishedAt,
      receivedAt,
      sourceScheduleVersionHint
    ) {
      case prediction: DeparturePrediction =>
        matchesSource(prediction.metadata.source, scope) &&
        validDepartureReferences(prediction, scope)
      case _ => false
    }

  private def create[A <: RealtimeCandidate](
      scope: FeedSnapshotScope,
      expectedCapability: TransitCapability,
      result: FeedSnapshotResult[A],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue]
  )(
      matchesPayloadSource: Any => Boolean
  ): Either[DomainError, FeedSnapshot[A]] =
    if scope == null || result == null || publishedAt == null || receivedAt == null || sourceScheduleVersionHint == null
    then Left(InvalidFeedSnapshot("feed snapshot fields must be present"))
    else if scope.capability != expectedCapability then
      Left(InconsistentReference("snapshot capability and payload"))
    else if publishedAt.exists(IdentifierValidation.isNull) ||
      sourceScheduleVersionHint.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidFeedSnapshot("feed snapshot metadata values must not be null")
      )
    else
      result match
        case records: FeedSnapshotResult.Records[?] =>
          if records.upserts.exists(record =>
              !matchesPayloadSource(record.value) ||
                record.entityKey.exists(key => !matchesEntityScope(key, scope))
            )
          then Left(InconsistentReference("snapshot payload source scope"))
          else if records.mode == SnapshotUpdateMode.Delta &&
            records.upserts.exists(_.entityKey.isEmpty)
          then
            Left(
              InvalidFeedSnapshot(
                "delta upserts require a feed entity key"
              )
            )
          else if publishedAt.exists(feedTime =>
              records.upserts.exists(record =>
                recordMetadataPublishedAt(record.value).exists(_ != feedTime)
              )
            )
          then
            Left(
              InconsistentReference("snapshot and record publication time")
            )
          else if records.upserts.exists(record =>
              record.value.metadata.receivedAt.isAfter(receivedAt)
            )
          then
            Left(
              InvalidFeedSnapshot(
                "record receipt time is later than snapshot completion"
              )
            )
          else if !scope.authorizedUpdateSemantics.supports(records.mode) then
            Left(
              InvalidFeedSnapshot(
                "snapshot update mode is not supported for this feed"
              )
            )
          else if records.removals.exists(key =>
              !matchesEntityScope(key, scope)
            )
          then Left(InconsistentReference("snapshot tombstone scope"))
          else if records.removals.nonEmpty &&
            scope.authorizedUpdateSemantics.deltaRemovalSupport != DeltaRemovalSupport.Supported
          then
            Left(
              InvalidFeedSnapshot(
                "explicit removals are not supported for this feed"
              )
            )
          else
            Right(
              new FeedSnapshot(
                scope,
                AdmittedFeedSnapshotResult.from(scope, result),
                publishedAt,
                receivedAt,
                sourceScheduleVersionHint
              )
            )
        case FeedSnapshotResult.Unchanged =>
          if publishedAt.nonEmpty || sourceScheduleVersionHint.nonEmpty then
            Left(
              InvalidFeedSnapshot(
                "unchanged results cannot refresh publication or schedule version metadata"
              )
            )
          else
            Right(
              new FeedSnapshot(
                scope,
                AdmittedFeedSnapshotResult.Unchanged,
                None,
                receivedAt,
                None
              )
            )

  private def matchesSource(
      source: RealtimeSourceContext,
      scope: FeedSnapshotScope
  ): Boolean =
    source.datasetId == scope.datasetId && source.feedId == scope.feedId &&
      source.namespace == scope.identityNamespace

  private def matchesEntityScope(
      key: FeedEntityKey,
      scope: FeedSnapshotScope
  ): Boolean =
    key.feedId == scope.feedId && key.datasetId == scope.datasetId &&
      key.identityNamespace == scope.identityNamespace &&
      key.capability == scope.capability

  private def recordMetadataPublishedAt(value: Any): Option[Instant] =
    value match
      case observation: VehicleObservation => observation.metadata.publishedAt
      case update: TripUpdate              => update.metadata.publishedAt
      case alert: ServiceAlert             => alert.metadata.publishedAt
      case prediction: DeparturePrediction => prediction.metadata.publishedAt
      case _                               => None

  private def authorized(
      scope: FeedSnapshotScope,
      namespace: SourceNamespace,
      role: SourceReferenceRole
  ): Boolean = scope.authorizes(namespace, role)

  private def validTripReference(
      reference: TripReference,
      scope: FeedSnapshotScope
  ): Boolean =
    scope.authorized.mayCarryUnresolvedTripCandidate(reference) ||
      scope.authorized.authorizesTripReference(reference)

  private def validVehicleReferences(
      vehicleId: Option[VehicleId],
      tripReference: Option[TripReference],
      stopId: Option[StopId],
      scope: FeedSnapshotScope
  ): Boolean =
    vehicleId.forall(scope.authorized.authorizesVehicle) &&
      tripReference.forall(validTripReference(_, scope)) &&
      stopId.forall(id =>
        id.namespace == scope.identityNamespace ||
          authorized(scope, id.namespace, SourceReferenceRole.Stop)
      )

  private def validTripUpdateReferences(
      update: TripUpdate,
      scope: FeedSnapshotScope
  ): Boolean =
    update.relationship == update.tripReference
      .map(_.source.relationship)
      .getOrElse(update.relationship) &&
      validVehicleReferences(
        update.vehicleId,
        update.tripReference,
        None,
        scope
      ) &&
      update.stopUpdates.forall(
        _.stop.stopId.forall(id =>
          id.namespace == scope.identityNamespace ||
            authorized(scope, id.namespace, SourceReferenceRole.Stop)
        )
      ) &&
      update.stopUpdates.forall(stop =>
        Vector(stop.arrival, stop.departure).flatten.forall(event =>
          event.prediction.forall {
            case TimePrediction.DelayFromSchedule(_, occurrence) =>
              authorized(
                scope,
                SourceNamespace.forDataset(
                  occurrence.tripInstance.trip.datasetId
                ),
                SourceReferenceRole.Trip
              ) && authorized(
                scope,
                occurrence.stopId.namespace,
                SourceReferenceRole.Stop
              )
            case _ => true
          }
        )
      )

  private def validAlertReferences(
      alert: ServiceAlert,
      scope: FeedSnapshotScope
  ): Boolean =
    alert.id.forall(id =>
      id.namespace == scope.identityNamespace ||
        authorized(scope, id.namespace, SourceReferenceRole.Alert)
    ) && alert.selectors.toVector.flatten.forall(_.targets.forall {
      case AlertTarget.Network(network) => scope.covers(network)
      case AlertTarget.Agency(id)       =>
        id.namespace == scope.identityNamespace ||
        authorized(scope, id.namespace, SourceReferenceRole.Agency)
      case AlertTarget.Route(id) =>
        id.namespace == scope.identityNamespace ||
        authorized(scope, id.namespace, SourceReferenceRole.Route)
      case AlertTarget.Trip(reference) => validTripReference(reference, scope)
      case AlertTarget.Stop(id)        =>
        id.namespace == scope.identityNamespace ||
        authorized(scope, id.namespace, SourceReferenceRole.Stop)
    })

  private def validDepartureReferences(
      prediction: DeparturePrediction,
      scope: FeedSnapshotScope
  ): Boolean =
    authorized(scope, prediction.stopId.namespace, SourceReferenceRole.Stop) &&
      validVehicleReferences(
        prediction.vehicleId,
        prediction.tripReference,
        None,
        scope
      ) &&
      (prediction.estimate match
        case DepartureEstimate.DelayFromSchedule(_, occurrence) =>
          authorized(
            scope,
            SourceNamespace.forDataset(
              occurrence.tripInstance.trip.datasetId
            ),
            SourceReferenceRole.Trip
          )
        case _ => true)
