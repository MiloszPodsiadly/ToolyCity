package toolycity.gtfs

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import java.time.LocalDate
import scala.concurrent.duration.*
import toolycity.domain.*

/** Version-scoped, bounded reads needed to resolve one finite realtime feed. */
trait GtfsScheduleEvidenceReader[F[_]]:
  def versionSelections(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionHint: Option[SourceReferenceValue],
      remaining: FiniteDuration
  ): F[Map[(LocalDate, TripId), ScheduleVersionSelection]]
  def findVersion(
      versionId: ScheduleVersionId,
      remaining: FiniteDuration
  ): F[Option[ScheduleVersion]]
  def findTrip(
      versionId: ScheduleVersionId,
      tripId: TripId,
      remaining: FiniteDuration
  ): F[Option[Trip]]
  def findCalendar(
      versionId: ScheduleVersionId,
      serviceId: ServiceId,
      remaining: FiniteDuration
  ): F[Option[ServiceCalendar]]

private[toolycity] final class GtfsEvidenceReadTimedOut
    extends RuntimeException("GTFS evidence read exceeded its deadline")

enum GtfsTripResolutionError:
  case InvalidScope
  case ReadLimitExceeded
  case ResolutionTimedOut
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
    maxEvidenceReads: Int,
    maxElapsed: FiniteDuration
):
  private final case class LookupKey(date: ServiceDate, tripId: TripId)
  private final case class VersionEvidence(
      selections: Map[LookupKey, ScheduleVersionSelection],
      versions: Map[LookupKey, Option[ScheduleVersion]]
  )
  private final case class ScheduleEvidence(
      version: ScheduleVersion,
      trip: Trip,
      calendar: ServiceCalendar
  )

  private enum HintDisposition:
    case NoHint
    case Accepted
    case Conflicting
    case Ambiguous

  private def withinDeadline[A](
      operation: FiniteDuration => F[Either[GtfsTripResolutionError, A]]
  ) =
    val F = summon[Async[F]]
    F.monotonic.flatMap { startedAt =>
      val deadline = startedAt + maxElapsed
      operation(deadline).timeoutTo(
        maxElapsed,
        F.pure(Left(GtfsTripResolutionError.ResolutionTimedOut))
      )
    }

  private def read[A](
      deadline: FiniteDuration
  )(operation: FiniteDuration => F[A]): F[Either[GtfsTripResolutionError, A]] =
    val F = summon[Async[F]]
    F.monotonic.flatMap { now =>
      val remaining = deadline - now
      if remaining <= Duration.Zero then
        F.pure(Left(GtfsTripResolutionError.ResolutionTimedOut))
      else
        operation(remaining).attempt.flatMap {
          case Left(_: GtfsEvidenceReadTimedOut) =>
            F.pure(Left(GtfsTripResolutionError.ResolutionTimedOut))
          case Left(_) =>
            F.monotonic.map { finishedAt =>
              Left(
                if finishedAt >= deadline then
                  GtfsTripResolutionError.ResolutionTimedOut
                else GtfsTripResolutionError.ScheduleReadFailed
              )
            }
          case Right(value) =>
            F.monotonic.map { finishedAt =>
              if finishedAt >= deadline then
                Left(GtfsTripResolutionError.ResolutionTimedOut)
              else Right(value)
            }
        }
    }

  def resolveReferences(
      scope: FeedSnapshotScope,
      references: Vector[TripReference],
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): F[Either[GtfsTripResolutionError, Vector[TripReference]]] =
    withinDeadline(deadline =>
      resolveBatch(scope, references, sourceFeedVersionHint, deadline)
        .map(_.map(_.map(_.reference)))
    )

  def resolveTripUpdates(
      snapshot: FeedSnapshot[TripUpdate]
  ): F[Either[GtfsTripResolutionError, FeedSnapshot[TripUpdate]]] =
    withinDeadline(deadline =>
      resolveTripUpdatesWithinDeadline(snapshot, deadline)
    )

  private def resolveTripUpdatesWithinDeadline(
      snapshot: FeedSnapshot[TripUpdate],
      deadline: FiniteDuration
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
              snapshot.sourceScheduleVersionHint,
              deadline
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
                        value.trip,
                        snapshot.scope
                      )
                      TripUpdate
                        .from(
                          update.metadata,
                          Some(value.reference),
                          update.vehicleId,
                          stopUpdates,
                          update.relationship,
                          update.calculatedAt,
                          update.tripDelay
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
    withinDeadline(deadline =>
      resolveVehiclePositionsWithinDeadline(snapshot, deadline)
    )

  private def resolveVehiclePositionsWithinDeadline(
      snapshot: FeedSnapshot[VehicleObservation],
      deadline: FiniteDuration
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
              snapshot.sourceScheduleVersionHint,
              deadline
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
      sourceFeedVersionHint: Option[SourceReferenceValue],
      deadline: FiniteDuration
  ): F[Either[GtfsTripResolutionError, Vector[GtfsResolvedTripReference]]] =
    val F = summon[Async[F]]
    if scope == null || references == null || sourceFeedVersionHint == null ||
      references.exists(_ == null) || sourceFeedVersionHint.exists(_ == null)
    then F.pure(Left(GtfsTripResolutionError.InvalidScope))
    else
      val expectedNamespace = SourceNamespace.forDataset(scope.datasetId)
      def usesNamespace(reference: TripReference, namespace: SourceNamespace) =
        val source = reference.source
        source.namespace == namespace &&
        source.tripId.forall(_.namespace == namespace) &&
        source.routeId.forall(_.namespace == namespace) &&
        source.directionId.forall(_.namespace == namespace) &&
        source.newOccurrenceTripId.forall(_.namespace == namespace)
      def hasDatasetAuthority(reference: TripReference): Boolean =
        usesNamespace(reference, expectedNamespace) &&
          scope.hasReferenceAuthority(
            expectedNamespace,
            SourceReferenceRole.Trip
          ) && scope.authorizesTripReference(reference)
      def isUnresolvedFeedCandidate(reference: TripReference): Boolean =
        scope.mayCarryUnresolvedTripCandidate(reference)
      val validEvidence = references.forall(reference =>
        hasDatasetAuthority(reference) || isUnresolvedFeedCandidate(reference)
      )
      if !validEvidence then F.pure(Left(GtfsTripResolutionError.InvalidScope))
      else
        val authorized = references.zipWithIndex.collect {
          case (reference, index) if hasDatasetAuthority(reference) =>
            index -> reference
        }
        if authorized.isEmpty then
          F.pure(
            Right(
              references.map(reference =>
                GtfsResolvedTripReference(reference, None)
              )
            )
          )
        else
          val authorizedReferences = authorized.map(_._2)
          val lookupKeys = authorizedReferences.flatMap(lookupKey).distinct
          val dates = lookupKeys.map(_.date).distinct
          val requiredReads =
            if dates.isEmpty then 0L
            else 1L + dates.size.toLong + 2L * lookupKeys.size.toLong
          if requiredReads > maxEvidenceReads.toLong then
            F.pure(Left(GtfsTripResolutionError.ReadLimitExceeded))
          else
            loadVersions(
              scope.datasetId,
              lookupKeys,
              sourceFeedVersionHint,
              deadline
            )
              .flatMap {
                case Left(error)     => F.pure(Left(error))
                case Right(versions) =>
                  loadTripEvidence(
                    versions,
                    lookupKeys,
                    sourceFeedVersionHint,
                    deadline
                  ).map(_.map { evidence =>
                    val resolved = authorizedReferences.map { reference =>
                      resolveOne(
                        reference,
                        versions,
                        evidence,
                        sourceFeedVersionHint
                      )
                    }
                    val resolvedByIndex =
                      authorized.map(_._1).zip(resolved).toMap
                    references.zipWithIndex.map { case (reference, index) =>
                      resolvedByIndex.getOrElse(
                        index,
                        GtfsResolvedTripReference(reference, None)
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
      keys: Vector[LookupKey],
      sourceFeedVersionHint: Option[SourceReferenceValue],
      deadline: FiniteDuration
  ): F[
    Either[GtfsTripResolutionError, VersionEvidence]
  ] =
    val F = summon[Async[F]]
    if keys.isEmpty then F.pure(Right(VersionEvidence(Map.empty, Map.empty)))
    else
      read(deadline)(remaining =>
        reader.versionSelections(
          datasetId,
          keys.map(key => key.date.value -> key.tripId),
          sourceFeedVersionHint,
          remaining
        )
      )
        .flatMap {
          case Left(error) => F.pure(Left(error))
          case Right(selections)
              if selections == null || keys.exists(key =>
                !selections.contains(key.date.value -> key.tripId)
              ) || selections.keys.exists(date =>
                !keys.exists(key => key.date.value -> key.tripId == date)
              ) || selections.values.exists(selection =>
                selection == null || selection.activeVersionId == null ||
                  selection.sourceLabelMatches == null ||
                  selection.sourceLabelMatches.size > 2 ||
                  selection.sourceLabelMatches.distinct.size !=
                  selection.sourceLabelMatches.size ||
                  selection.activeVersionId
                    .exists(_.datasetId != datasetId) ||
                  selection.sourceLabelMatches
                    .exists(_.datasetId != datasetId) ||
                  (sourceFeedVersionHint.isEmpty && selection.sourceLabelMatches.nonEmpty)
              ) =>
            F.pure(Left(GtfsTripResolutionError.ScheduleReadFailed))
          case Right(selections) =>
            val selectionsByKey = keys.map { key =>
              key -> selections(key.date.value -> key.tripId)
            }.toMap
            val activeSelections = selectionsByKey.map {
              case (key, selection) =>
                key -> selection.activeVersionId
            }
            val selectedIds = activeSelections.values.flatten.toVector.distinct
            F.tailRecM(
              (0, Map.empty[ScheduleVersionId, Option[ScheduleVersion]])
            ) {
              case (index, versions) if index >= selectedIds.size =>
                val byKey = activeSelections.map { case (key, id) =>
                  key -> id
                    .flatMap(versionId => versions.getOrElse(versionId, None))
                }
                val selectedLabelsAreConsistent = keys.forall { key =>
                  val matches = selectionsByKey(key).sourceLabelMatches
                  byKey(key).forall { version =>
                    !matches.contains(version.id) ||
                    sourceFeedVersionHint.forall(hint =>
                      version.sourceVersionLabel.contains(hint.value)
                    )
                  }
                }
                if selectedLabelsAreConsistent then
                  F.pure(
                    Right(
                      Right(
                        VersionEvidence(
                          selectionsByKey,
                          byKey
                        )
                      )
                    )
                  )
                else
                  F.pure(
                    Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
                  )
              case (index, versions) =>
                val versionId = selectedIds(index)
                read(deadline)(remaining =>
                  reader.findVersion(versionId, remaining)
                ).map {
                  case Left(error) => Right(Left(error))
                  case Right(None) =>
                    Left((index + 1, versions.updated(versionId, None)))
                  case Right(Some(version))
                      if version.id != versionId || version.datasetId != datasetId =>
                    Right(Left(GtfsTripResolutionError.ScheduleReadFailed))
                  case Right(Some(version)) =>
                    Left(
                      (index + 1, versions.updated(versionId, Some(version)))
                    )
                }
            }
        }

  private def loadTripEvidence(
      versions: VersionEvidence,
      keys: Vector[LookupKey],
      sourceFeedVersionHint: Option[SourceReferenceValue],
      deadline: FiniteDuration
  ): F[
    Either[GtfsTripResolutionError, Map[LookupKey, Option[ScheduleEvidence]]]
  ] =
    val F = summon[Async[F]]
    type EvidenceKey = (ScheduleVersionId, TripId)
    F.tailRecM(
      (
        0,
        Map.empty[LookupKey, Option[ScheduleEvidence]],
        Map.empty[EvidenceKey, Option[ScheduleEvidence]]
      )
    ) {
      case (index, evidence, _) if index >= keys.size =>
        F.pure(Right(Right(evidence)))
      case (index, evidence, cache) =>
        val key = keys(index)
        val selectedVersion = versions.versions.get(key).flatten
        val selection = versions.selections.get(key)
        val disposition = hintDisposition(
          selectedVersion,
          selection,
          key.date,
          sourceFeedVersionHint
        )
        val eligibleVersion = selectedVersion.filter(version =>
          version.effectivePeriod.forall(period =>
            !key.date.value.isBefore(period.start) &&
              !key.date.value.isAfter(period.end)
          )
        )
        disposition match
          case HintDisposition.Ambiguous | HintDisposition.Conflicting =>
            F.pure(Left((index + 1, evidence.updated(key, None), cache)))
          case _ =>
            eligibleVersion match
              case None =>
                F.pure(Left((index + 1, evidence.updated(key, None), cache)))
              case Some(version) =>
                val evidenceKey = (version.id, key.tripId)
                cache.get(evidenceKey) match
                  case Some(cached) =>
                    F.pure(
                      Left((index + 1, evidence.updated(key, cached), cache))
                    )
                  case None =>
                    readScheduleEvidence(version, key.tripId, deadline).map {
                      case Left(error)  => Right(Left(error))
                      case Right(found) =>
                        Left(
                          (
                            index + 1,
                            evidence.updated(key, found),
                            cache.updated(evidenceKey, found)
                          )
                        )
                    }
    }

  private def readScheduleEvidence(
      version: ScheduleVersion,
      tripId: TripId,
      deadline: FiniteDuration
  ): F[Either[GtfsTripResolutionError, Option[ScheduleEvidence]]] =
    val F = summon[Async[F]]
    read(deadline)(remaining => reader.findTrip(version.id, tripId, remaining))
      .flatMap {
        case Left(error) => F.pure(Left(error))
        case Right(None) => F.pure(Right(None))
        case Right(Some(trip))
            if trip.id != tripId || trip.scheduleVersionId != version.id =>
          F.pure(Left(GtfsTripResolutionError.ScheduleReadFailed))
        case Right(Some(trip)) =>
          read(deadline)(remaining =>
            reader.findCalendar(version.id, trip.serviceId, remaining)
          ).map {
            case Left(error) => Left(error)
            case Right(None) => Right(None)
            case Right(Some(calendar))
                if calendar.scheduleVersionId != version.id ||
                  calendar.serviceId != trip.serviceId =>
              Left(GtfsTripResolutionError.ScheduleReadFailed)
            case Right(Some(calendar)) =>
              Right(Some(ScheduleEvidence(version, trip, calendar)))
          }
      }

  private def hintDisposition(
      selectedVersion: Option[ScheduleVersion],
      selection: Option[ScheduleVersionSelection],
      date: ServiceDate,
      sourceFeedVersionHint: Option[SourceReferenceValue]
  ): HintDisposition =
    sourceFeedVersionHint match
      case None       => HintDisposition.NoHint
      case Some(hint) =>
        val candidates = selection.fold(Vector.empty[ScheduleVersionId])(
          _.sourceLabelMatches
        )
        if candidates.size >= 2 then HintDisposition.Ambiguous
        else
          val matchesSelected = for
            version <- selectedVersion
            candidate <- candidates.headOption
            if candidate == version.id &&
              version.sourceVersionLabel.contains(hint.value) &&
              version.effectivePeriod.forall(period =>
                !date.value.isBefore(period.start) &&
                  !date.value.isAfter(period.end)
              )
          yield true
          if matchesSelected.contains(true) then HintDisposition.Accepted
          else HintDisposition.Conflicting

  private def resolveOne(
      reference: TripReference,
      versions: VersionEvidence,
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
      val selectedVersion = versions.versions.get(key).flatten
      hintDisposition(
        selectedVersion,
        versions.selections.get(key),
        date,
        sourceFeedVersionHint
      ) match
        case HintDisposition.Ambiguous =>
          val ambiguous = TripReference
            .ambiguous(source, TripResolutionReason.MultipleMatchingVersions, 2)
            .fold(_ => reference, identity)
          GtfsResolvedTripReference(ambiguous, None)
        case HintDisposition.Conflicting =>
          GtfsResolvedTripReference(
            noTrip(TripResolutionReason.ConflictingHints),
            None
          )
        case _ =>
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
      trip: Option[Trip],
      scope: FeedSnapshotScope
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
            trip,
            scope
          )
        )
        val departure = update.departure.map(event =>
          resolveDelayEvent(
            event,
            update.stop,
            ScheduledEventKind.Departure,
            reference,
            trip,
            scope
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
      trip: Option[Trip],
      scope: FeedSnapshotScope
  ): StopTimeEvent =
    event.prediction match
      case Some(TimePrediction.UnresolvedDelay(delay)) =>
        trip
          .flatMap { value =>
            val scheduledStopNamespace =
              SourceNamespace.forDataset(value.scheduleVersionId.datasetId)
            val suppliedStopAuthorized = stop.stopId.forall(id =>
              scope
                .hasReferenceAuthority(id.namespace, SourceReferenceRole.Stop)
            )
            val scheduledStopAuthorized = scope.hasReferenceAuthority(
              scheduledStopNamespace,
              SourceReferenceRole.Stop
            )
            Option.when(suppliedStopAuthorized && scheduledStopAuthorized)(
              value
            )
          }
          .flatMap(value =>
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
    else
      Right(
        new GtfsTripResolver(
          reader,
          limits.maxScheduleEvidenceReads,
          limits.maxElapsed
        )
      )
