package toolycity.gtfs

import cats.effect.Async
import cats.syntax.all.*
import java.time.LocalDate
import toolycity.domain.*

/** Version-scoped, bounded reads needed to resolve one finite realtime feed. */
trait GtfsScheduleEvidenceReader[F[_]]:
  def activeVersion(
      datasetId: DatasetId,
      serviceDate: LocalDate
  ): F[Option[ScheduleVersionId]]
  def findVersion(versionId: ScheduleVersionId): F[Option[ScheduleVersion]]
  def findTrip(versionId: ScheduleVersionId, tripId: TripId): F[Option[Trip]]
  def findCalendar(
      versionId: ScheduleVersionId,
      serviceId: ServiceId
  ): F[Option[ServiceCalendar]]

enum GtfsTripResolutionError:
  case InvalidScope
  case ReadLimitExceeded
  case ScheduleReadFailed
  case SnapshotRebuildFailed

final case class GtfsResolvedTripReference(
    reference: TripReference,
    trip: Option[Trip]
)

/** Resolves source hints only against the active, date-eligible version for the
  * authorized dataset.
  */
final class GtfsTripResolver[F[_]: Async] private (
    reader: GtfsScheduleEvidenceReader[F],
    maxEvidenceReads: Int
):
  private final case class LookupKey(date: ServiceDate, tripId: TripId)
  private final case class ScheduleEvidence(
      version: ScheduleVersion,
      trip: Trip,
      calendar: ServiceCalendar
  )

  def resolveReferences(
      scope: FeedSnapshotScope,
      references: Vector[TripReference],
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): F[Either[GtfsTripResolutionError, Vector[TripReference]]] =
    resolveBatch(scope, references, sourceFeedVersionHint)
      .map(_.map(_.map(_.reference)))

  def resolveTripUpdates(
      snapshot: FeedSnapshot[TripUpdate]
  ): F[Either[GtfsTripResolutionError, FeedSnapshot[TripUpdate]]] =
    val F = summon[Async[F]]
    snapshot match
      case null => F.pure(Left(GtfsTripResolutionError.InvalidScope))
      case _    =>
        snapshot.result match
          case AdmittedFeedSnapshotResult.Unchanged => F.pure(Right(snapshot))
          case admitted: AdmittedFeedSnapshotResult.Records[TripUpdate] =>
            val references = admitted.upserts.flatMap(_.value.tripReference)
            resolveBatch(
              snapshot.scope,
              references,
              snapshot.sourceScheduleVersionHint
            ).map(_.flatMap { resolved =>
              val resolvedByRecord = admitted.upserts.zipWithIndex
                .flatMap { case (record, recordIndex) =>
                  record.value.tripReference.map(_ => recordIndex)
                }
                .zip(resolved)
                .toMap
              val rebuilt = admitted.upserts.zipWithIndex.traverse {
                case (record, recordIndex) =>
                  val update = record.value
                  val resolution = resolvedByRecord.get(recordIndex)
                  val mapped = resolution match
                    case Some(value) =>
                      val stopUpdates = resolveStopDelays(
                        update.stopUpdates,
                        value.reference,
                        value.trip
                      )
                      TripUpdate
                        .from(
                          update.metadata,
                          Some(value.reference),
                          update.vehicleId,
                          stopUpdates,
                          update.relationship,
                          update.calculatedAt
                        )
                    case None => Right(update)
                  mapped.left
                    .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                    .flatMap(value =>
                      FeedRecord
                        .from(record.entityKey, value)
                        .left
                        .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                    )
              }
              rebuilt.flatMap { records =>
                FeedSnapshotResult
                  .records(
                    admitted.mode,
                    admitted.completeness,
                    records,
                    admitted.removals,
                    admitted.diagnostics
                  )
                  .left
                  .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                  .flatMap(result =>
                    FeedSnapshot
                      .tripUpdates(
                        snapshot.scope,
                        result,
                        snapshot.publishedAt,
                        snapshot.receivedAt,
                        snapshot.sourceScheduleVersionHint
                      )
                      .left
                      .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                  )
              }
            })

  def resolveVehiclePositions(
      snapshot: FeedSnapshot[VehicleObservation]
  ): F[Either[GtfsTripResolutionError, FeedSnapshot[VehicleObservation]]] =
    val F = summon[Async[F]]
    snapshot match
      case null => F.pure(Left(GtfsTripResolutionError.InvalidScope))
      case _    =>
        snapshot.result match
          case AdmittedFeedSnapshotResult.Unchanged => F.pure(Right(snapshot))
          case admitted: AdmittedFeedSnapshotResult.Records[
                VehicleObservation
              ] =>
            val references = admitted.upserts.flatMap(_.value.tripReference)
            resolveBatch(
              snapshot.scope,
              references,
              snapshot.sourceScheduleVersionHint
            ).map(_.flatMap { resolved =>
              val resolvedByRecord = admitted.upserts.zipWithIndex
                .flatMap { case (record, recordIndex) =>
                  record.value.tripReference.map(_ => recordIndex)
                }
                .zip(resolved.map(_.reference))
                .toMap
              val rebuilt = admitted.upserts.zipWithIndex.traverse {
                case (record, recordIndex) =>
                  val value = resolvedByRecord
                    .get(recordIndex)
                    .fold[Either[GtfsTripResolutionError, VehicleObservation]](
                      Right(record.value)
                    )(reference =>
                      copyVehicleTripReference(record.value, reference).left
                        .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                    )
                  value.flatMap(value =>
                    FeedRecord
                      .from(record.entityKey, value)
                      .left
                      .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                  )
              }
              rebuilt.flatMap { records =>
                FeedSnapshotResult
                  .records(
                    admitted.mode,
                    admitted.completeness,
                    records,
                    admitted.removals,
                    admitted.diagnostics
                  )
                  .left
                  .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                  .flatMap(result =>
                    FeedSnapshot
                      .vehiclePositions(
                        snapshot.scope,
                        result,
                        snapshot.publishedAt,
                        snapshot.receivedAt,
                        snapshot.sourceScheduleVersionHint
                      )
                      .left
                      .map(_ => GtfsTripResolutionError.SnapshotRebuildFailed)
                  )
              }
            })

  private def resolveBatch(
      scope: FeedSnapshotScope,
      references: Vector[TripReference],
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): F[Either[GtfsTripResolutionError, Vector[GtfsResolvedTripReference]]] =
    val F = summon[Async[F]]
    if scope == null || references == null || sourceFeedVersionHint == null ||
      references.exists(_ == null) || sourceFeedVersionHint.exists(_ == null)
    then F.pure(Left(GtfsTripResolutionError.InvalidScope))
    else
      val expectedNamespace = SourceNamespace.forDataset(scope.datasetId)
      val referencesInScope = references.forall { reference =>
        val source = reference.source
        source.namespace == expectedNamespace &&
        source.tripId.forall(_.namespace == expectedNamespace) &&
        source.routeId.forall(_.namespace == expectedNamespace) &&
        source.directionId.forall(_.namespace == expectedNamespace) &&
        source.newOccurrenceTripId.forall(_.namespace == expectedNamespace)
      }
      if !referencesInScope then
        F.pure(Left(GtfsTripResolutionError.InvalidScope))
      else
        val lookupKeys = references.flatMap(lookupKey).distinct
        val dates = lookupKeys.map(_.date).distinct
        val requiredReads = 2L * dates.size.toLong + 2L * lookupKeys.size.toLong
        if requiredReads > maxEvidenceReads.toLong then
          F.pure(Left(GtfsTripResolutionError.ReadLimitExceeded))
        else
          loadVersions(scope.datasetId, dates).flatMap {
            case Left(error)     => F.pure(Left(error))
            case Right(versions) =>
              loadTripEvidence(
                versions,
                lookupKeys,
                sourceFeedVersionHint
              ).map(_.map { evidence =>
                references.map { reference =>
                  resolveOne(
                    reference,
                    versions,
                    evidence,
                    sourceFeedVersionHint
                  )
                }
              })
          }

  private def lookupKey(reference: TripReference): Option[LookupKey] =
    if reference == null then None
    else
      val source = reference.source
      (source.serviceDate, source.tripId) match
        case (Some(date), Some(tripId))
            if canUseSchedule(source.relationship) =>
          Some(LookupKey(date, tripId))
        case _ => None

  private def canUseSchedule(relationship: SourceTripRelationship): Boolean =
    relationship match
      case SourceTripRelationship.Scheduled |
          SourceTripRelationship.Unscheduled | SourceTripRelationship.Canceled |
          SourceTripRelationship.Deleted =>
        true
      case SourceTripRelationship.New | SourceTripRelationship.Added |
          SourceTripRelationship.Replacement |
          SourceTripRelationship.Duplicated |
          SourceTripRelationship.Unknown(_) =>
        false

  private def loadVersions(
      datasetId: DatasetId,
      dates: Vector[ServiceDate]
  ): F[
    Either[GtfsTripResolutionError, Map[ServiceDate, Option[ScheduleVersion]]]
  ] =
    val F = summon[Async[F]]
    F.tailRecM((0, Map.empty[ServiceDate, Option[ScheduleVersion]])) {
      case (index, versions) if index >= dates.size =>
        F.pure(Right(Right(versions)))
      case (index, versions) =>
        val date = dates(index)
        reader.activeVersion(datasetId, date.value).attempt.flatMap {
          case Left(_) =>
            F.pure(Right(Left(GtfsTripResolutionError.ScheduleReadFailed)))
          case Right(None) =>
            F.pure(Left((index + 1, versions.updated(date, None))))
          case Right(Some(versionId)) if versionId.datasetId != datasetId =>
            F.pure(Right(Left(GtfsTripResolutionError.ScheduleReadFailed)))
          case Right(Some(versionId)) =>
            reader.findVersion(versionId).attempt.map {
              case Left(_) =>
                Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
              case Right(None) =>
                Left((index + 1, versions.updated(date, None)))
              case Right(Some(version))
                  if version.id != versionId || version.datasetId != datasetId =>
                Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
              case Right(Some(version)) =>
                Left((index + 1, versions.updated(date, Some(version))))
            }
        }
    }

  private def loadTripEvidence(
      versions: Map[ServiceDate, Option[ScheduleVersion]],
      keys: Vector[LookupKey],
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): F[
    Either[GtfsTripResolutionError, Map[LookupKey, Option[ScheduleEvidence]]]
  ] =
    val F = summon[Async[F]]
    F.tailRecM((0, Map.empty[LookupKey, Option[ScheduleEvidence]])) {
      case (index, evidence) if index >= keys.size =>
        F.pure(Right(Right(evidence)))
      case (index, evidence) =>
        val key = keys(index)
        val eligibleVersion = versions.get(key.date).flatten.filter { version =>
          version.effectivePeriod.forall(period =>
            !key.date.value.isBefore(period.start) &&
              !key.date.value.isAfter(period.end)
          ) && sourceFeedVersionHint
            .forall(hint => version.sourceVersionLabel.contains(hint.value))
        }
        eligibleVersion match
          case None =>
            F.pure(Left((index + 1, evidence.updated(key, None))))
          case Some(version) =>
            reader.findTrip(version.id, key.tripId).attempt.flatMap {
              case Left(_) =>
                F.pure(Right(Left(GtfsTripResolutionError.ScheduleReadFailed)))
              case Right(None) =>
                F.pure(Left((index + 1, evidence.updated(key, None))))
              case Right(Some(trip))
                  if trip.id != key.tripId || trip.scheduleVersionId != version.id =>
                F.pure(Right(Left(GtfsTripResolutionError.ScheduleReadFailed)))
              case Right(Some(trip)) =>
                reader.findCalendar(version.id, trip.serviceId).attempt.map {
                  case Left(_) =>
                    Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
                  case Right(None) =>
                    Left((index + 1, evidence.updated(key, None)))
                  case Right(Some(calendar))
                      if calendar.scheduleVersionId != version.id ||
                        calendar.serviceId != trip.serviceId =>
                    Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
                  case Right(Some(calendar)) =>
                    Left(
                      (
                        index + 1,
                        evidence.updated(
                          key,
                          Some(ScheduleEvidence(version, trip, calendar))
                        )
                      )
                    )
                }
            }
    }

  private def resolveOne(
      reference: TripReference,
      versions: Map[ServiceDate, Option[ScheduleVersion]],
      evidence: Map[LookupKey, Option[ScheduleEvidence]],
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): GtfsResolvedTripReference =
    val source = reference.source
    val noTrip = (reason: TripResolutionReason) =>
      TripReference
        .unresolved(source, reason)
        .fold(_ => reference, identity)
    val relationshipCanResolve = canUseSchedule(source.relationship)
    if source.serviceDate.isEmpty then
      GtfsResolvedTripReference(
        noTrip(TripResolutionReason.MissingServiceDate),
        None
      )
    else if source.tripId.isEmpty then
      GtfsResolvedTripReference(
        noTrip(TripResolutionReason.InsufficientIdentity),
        None
      )
    else if !relationshipCanResolve then
      GtfsResolvedTripReference(
        noTrip(TripResolutionReason.RelationshipRequiresResolution),
        None
      )
    else
      val date = source.serviceDate.get
      val key = LookupKey(date, source.tripId.get)
      val selectedVersion = versions.get(date).flatten
      val hintConflicts = sourceFeedVersionHint.exists(hint =>
        !selectedVersion.exists(_.sourceVersionLabel.contains(hint.value))
      )
      if hintConflicts then
        GtfsResolvedTripReference(
          noTrip(TripResolutionReason.ConflictingHints),
          None
        )
      else
        evidence.get(key).flatten match
          case None =>
            GtfsResolvedTripReference(
              noTrip(TripResolutionReason.MissingScheduleEvidence),
              None
            )
          case Some(value) =>
            TripReference
              .resolved(
                source,
                value.trip,
                Some(value.version),
                Some(value.calendar)
              )
              .fold(
                _ =>
                  GtfsResolvedTripReference(
                    noTrip(TripResolutionReason.ConflictingHints),
                    None
                  ),
                resolved =>
                  val trip = resolved.status match
                    case TripReferenceStatus.Resolved(_) => Some(value.trip)
                    case _                               => None
                  GtfsResolvedTripReference(resolved, trip)
              )

  private def resolveStopDelays(
      updates: Vector[StopTimeUpdate],
      reference: TripReference,
      trip: Option[Trip]
  ): Vector[StopTimeUpdate] =
    updates.map { update =>
      if update.kind != StopUpdateKind.Timed then update
      else
        val arrival = update.arrival.map(event =>
          resolveDelayEvent(
            event,
            update.stop,
            ScheduledEventKind.Arrival,
            reference,
            trip
          )
        )
        val departure = update.departure.map(event =>
          resolveDelayEvent(
            event,
            update.stop,
            ScheduledEventKind.Departure,
            reference,
            trip
          )
        )
        StopTimeUpdate
          .timed(update.stop, arrival, departure)
          .fold(_ => update, identity)
    }

  private def resolveDelayEvent(
      event: StopTimeEvent,
      stop: SourceStopReference,
      kind: ScheduledEventKind,
      reference: TripReference,
      trip: Option[Trip]
  ): StopTimeEvent =
    event.prediction match
      case Some(TimePrediction.UnresolvedDelay(delay)) =>
        trip.flatMap(value =>
          ScheduledStopOccurrence
            .from(reference, value, stop, kind)
            .toOption
        ) match
          case None             => event
          case Some(occurrence) =>
            StopTimeEvent
              .from(
                Some(occurrence.scheduledAt),
                Some(TimePrediction.DelayFromSchedule(delay, occurrence)),
                event.uncertainty
              )
              .fold(_ => event, identity)
      case _ => event

  private def copyVehicleTripReference(
      value: VehicleObservation,
      reference: TripReference
  ): Either[DomainError, VehicleObservation] =
    value match
      case positioned: PositionedVehicleObservation =>
        PositionedVehicleObservation
          .from(
            positioned.metadata,
            positioned.position,
            positioned.positionEvidence,
            positioned.vehicleId,
            Some(reference),
            positioned.label,
            positioned.fleetNumber,
            positioned.speed,
            positioned.bearing,
            positioned.stopId,
            positioned.stopSequence,
            positioned.occupancy,
            positioned.stopStatus
          )
          .map(identity[VehicleObservation])
      case positionless: PositionlessVehicleUpdate =>
        PositionlessVehicleUpdate
          .from(
            positionless.metadata,
            positionless.vehicleId,
            Some(reference),
            positionless.stopId,
            positionless.stopSequence,
            positionless.occupancy,
            positionless.stopStatus
          )
          .map(identity[VehicleObservation])

object GtfsTripResolver:
  def apply[F[_]: Async](
      reader: GtfsScheduleEvidenceReader[F],
      limits: GtfsLimits = GtfsLimits.defaults
  ): Either[GtfsLimitError, GtfsTripResolver[F]] =
    if reader == null || limits == null then
      Left(GtfsLimitError.InvalidConfiguration)
    else Right(new GtfsTripResolver(reader, limits.maxScheduleEvidenceReads))
