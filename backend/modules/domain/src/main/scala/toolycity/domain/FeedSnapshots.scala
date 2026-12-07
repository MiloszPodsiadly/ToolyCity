package toolycity.domain

import java.time.Instant

enum SnapshotUpdateMode:
  case Full
  case Delta

enum SnapshotCompleteness:
  case Complete
  case Partial

sealed trait FeedSnapshotResult[+A]

object FeedSnapshotResult:
  final class Records[A] private[FeedSnapshotResult] (
      val mode: SnapshotUpdateMode,
      val completeness: SnapshotCompleteness,
      val upserts: Vector[A],
      val removals: Vector[FeedEntityId]
  ) extends FeedSnapshotResult[A]

  case object Unchanged extends FeedSnapshotResult[Nothing]

  def records[A](
      mode: SnapshotUpdateMode,
      completeness: SnapshotCompleteness,
      upserts: Vector[A],
      removals: Vector[FeedEntityId] = Vector.empty
  ): Either[DomainError, FeedSnapshotResult[A]] =
    if mode == null || completeness == null || upserts == null || removals == null
    then Left(InvalidFeedSnapshot("snapshot result fields must be present"))
    else if upserts.exists(IdentifierValidation.isNull) || removals.exists(
        IdentifierValidation.isNull
      )
    then Left(InvalidFeedSnapshot("snapshot result values must not be null"))
    else if mode == SnapshotUpdateMode.Full && removals.nonEmpty then
      Left(InvalidFeedSnapshot("full snapshots cannot contain delta removals"))
    else Right(new Records(mode, completeness, upserts, removals))

final class FeedSnapshotScope private (
    val feedId: FeedId,
    val datasetId: DatasetId,
    val identityNamespace: SourceNamespace,
    val capability: TransitCapability,
    private[domain] val descriptor: FeedDescriptor
)

object FeedSnapshotScope:
  def from(
      descriptor: FeedDescriptor,
      datasetId: DatasetId,
      identityNamespace: SourceNamespace,
      capability: TransitCapability
  ): Either[DomainError, FeedSnapshotScope] =
    if descriptor == null || IdentifierValidation.isNull(datasetId) ||
      IdentifierValidation.isNull(identityNamespace) || capability == null
    then Left(InvalidFeedSnapshot("snapshot scope fields must be present"))
    else if datasetId.providerId != descriptor.id.providerId ||
      identityNamespace.providerId != descriptor.id.providerId
    then Left(InconsistentReference("snapshot scope provider"))
    else if !descriptor.hasScope(identityNamespace, datasetId) then
      Left(
        InvalidFeedSnapshot(
          "snapshot dataset and identity scope are not declared for the feed"
        )
      )
    else
      descriptor.declaration(capability) match
        case None =>
          Left(
            InvalidFeedSnapshot("snapshot capability is unknown for the feed")
          )
        case Some(declaration)
            if declaration.support == CapabilitySupport.Unsupported =>
          Left(
            InvalidFeedSnapshot("snapshot capability is declared unsupported")
          )
        case Some(declaration)
            if declaration.support == CapabilitySupport.Unknown =>
          Left(InvalidFeedSnapshot("snapshot capability has not been verified"))
        case Some(_) =>
          Right(
            new FeedSnapshotScope(
              descriptor.id,
              datasetId,
              identityNamespace,
              capability,
              descriptor
            )
          )

final class FeedSnapshot[A] private (
    val scope: FeedSnapshotScope,
    val result: FeedSnapshotResult[A],
    val publishedAt: Option[Instant],
    val receivedAt: Instant,
    val sourceScheduleVersionHint: Option[SourceReferenceValue]
)

object FeedSnapshot:
  def vehiclePositions(
      scope: FeedSnapshotScope,
      result: FeedSnapshotResult[PositionedVehicleObservation],
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue] = None
  ): Either[DomainError, FeedSnapshot[PositionedVehicleObservation]] =
    create(
      scope,
      TransitCapability.VehiclePositions,
      result,
      publishedAt,
      receivedAt,
      sourceScheduleVersionHint
    ) {
      case observation: PositionedVehicleObservation =>
        matchesSource(observation.metadata.source, scope)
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
      case update: TripUpdate => matchesSource(update.source, scope)
      case _                  => false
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
      case alert: ServiceAlert => matchesSource(alert.source, scope)
      case _                   => false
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
        matchesSource(prediction.metadata.source, scope)
      case _ => false
    }

  private def create[A](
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
          if records.upserts.exists(value => !matchesPayloadSource(value)) then
            Left(InconsistentReference("snapshot payload source scope"))
          else if !scope.descriptor.updateSemantics.supports(records.mode) then
            Left(
              InvalidFeedSnapshot(
                "snapshot update mode is not supported for this feed"
              )
            )
          else if records.removals.exists(_.feedId != scope.feedId) then
            Left(InconsistentReference("snapshot tombstone feed"))
          else if records.removals.nonEmpty &&
            scope.descriptor.updateSemantics.deltaRemovalSupport != DeltaRemovalSupport.Supported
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
                result,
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
          else Right(new FeedSnapshot(scope, result, None, receivedAt, None))

  private def matchesSource(
      source: RealtimeSourceContext,
      scope: FeedSnapshotScope
  ): Boolean =
    source.feedId == scope.feedId && source.namespace == scope.identityNamespace
