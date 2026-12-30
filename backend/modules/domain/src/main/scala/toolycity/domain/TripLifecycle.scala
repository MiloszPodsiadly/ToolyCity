package toolycity.domain

import java.time.{Duration, Instant}

enum TripLifecyclePhase:
  case Scheduled
  case Active
  case Stale
  case Terminal
  case Finalized
  case Purged

enum TripTerminalOutcome:
  case Completed
  case Cancelled
  case Expired

enum TripTerminalReason:
  case AuthoritativeSourceCompletion
  case OrderedTerminalStopProgression
  case AuthoritativeCancellation
  case InactiveExpiry

final class TripLifecyclePolicy private (
    val staleAfter: Duration,
    val unresolvedOrphanLifetime: Duration,
    val delayedServiceGrace: Duration,
    val maximumActiveAge: Duration,
    val detailRetentionGrace: Duration,
    val replayProtectionHorizon: Duration,
    val maximumFutureSkew: Duration
)

object TripLifecyclePolicy:
  val TerminalDataGrace: Duration = Duration.ofMinutes(30)
  val DefaultReplayProtectionHorizon: Duration = Duration.ofDays(8)
  val DefaultSummaryRetention: Duration = Duration.ofDays(7)

  def from(
      staleAfter: Duration,
      unresolvedOrphanLifetime: Duration,
      delayedServiceGrace: Duration,
      maximumActiveAge: Duration,
      detailRetentionGrace: Duration,
      replayProtectionHorizon: Duration,
      maximumFutureSkew: Duration
  ): Either[DomainError, TripLifecyclePolicy] =
    val durations = Vector(
      staleAfter,
      unresolvedOrphanLifetime,
      delayedServiceGrace,
      maximumActiveAge,
      detailRetentionGrace,
      replayProtectionHorizon,
      maximumFutureSkew
    )
    if durations.exists(_ == null) || durations.exists(_.isNegative) ||
      staleAfter.isZero || unresolvedOrphanLifetime.isZero ||
      delayedServiceGrace.isZero ||
      maximumActiveAge.compareTo(Duration.ofHours(24)) <= 0 ||
      detailRetentionGrace.isZero ||
      replayProtectionHorizon.compareTo(detailRetentionGrace) <= 0 ||
      durations.exists(_.compareTo(Duration.ofDays(3650)) > 0)
    then Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidPolicy))
    else
      Right(
        new TripLifecyclePolicy(
          staleAfter,
          unresolvedOrphanLifetime,
          delayedServiceGrace,
          maximumActiveAge,
          detailRetentionGrace,
          replayProtectionHorizon,
          maximumFutureSkew
        )
      )

final class TripLifecycleEvidenceId private (val value: String):
  override def equals(other: Any): Boolean =
    other match
      case that: TripLifecycleEvidenceId => value == that.value
      case _                             => false

  override def hashCode(): Int = value.hashCode

object TripLifecycleEvidenceId:
  def from(value: String): Either[DomainError, TripLifecycleEvidenceId] =
    IdentifierValidation
      .validate(value, "trip lifecycle evidence id")
      .flatMap { valid =>
        Either.cond(
          valid.length <= 256,
          new TripLifecycleEvidenceId(valid),
          InvalidObservation(
            "trip lifecycle evidence id exceeds 256 characters"
          )
        )
      }

/** Stop evidence has already been resolved against one schedule-version-bound
  * trip and occurrence. A repeated stop ID in a loop remains distinguishable by
  * its ordered stop sequence.
  */
final class TripStopProgress private (
    val tripInstance: TripInstanceKey,
    val stopSequence: StopSequence,
    val stopId: StopId,
    val observedAt: Instant,
    val acceptedAt: Instant,
    val atStop: Boolean,
    val terminalStop: Boolean
)

object TripStopProgress:
  def from(
      tripInstance: TripInstanceKey,
      trip: Trip,
      stopSequence: StopSequence,
      stopId: StopId,
      status: VehicleStopStatus,
      observedAt: Instant,
      acceptedAt: Instant
  ): Either[DomainError, TripStopProgress] =
    if tripInstance == null || trip == null || stopSequence == null ||
      IdentifierValidation.isNull(
        stopId
      ) || status == null || observedAt == null ||
      acceptedAt == null
    then Left(InvalidObservation("trip stop progress fields must be present"))
    else if VehicleStopStatus.containsNullValue(status) then
      Left(InvalidObservation("trip stop progress values must not be null"))
    else if tripInstance.trip.scheduleVersionId != trip.scheduleVersionId ||
      tripInstance.trip.tripId != trip.id
    then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else
      val matchingStops = trip.stopTimes.filter(stopTime =>
        stopTime.sequence == stopSequence && stopTime.stopId == stopId
      )
      if matchingStops.size != 1 then
        Left(InvalidObservation("trip stop progress is missing or ambiguous"))
      else
        Right(
          new TripStopProgress(
            tripInstance,
            stopSequence,
            stopId,
            observedAt,
            acceptedAt,
            status == VehicleStopStatus.At,
            trip.stopTimes.last.sequence == stopSequence
          )
        )

final class TripLifecycleObservation private (
    val tripInstance: TripInstanceKey,
    val evidenceId: TripLifecycleEvidenceId,
    val source: RealtimeSourceContext,
    val positionEvidence: PositionEvidence,
    val observedAt: Option[Instant],
    val acceptedAt: Instant,
    val stopProgress: Option[TripStopProgress]
)

object TripLifecycleObservation:
  /** acceptedAt must be read from the persistence clock in the transaction that
    * records this evidence. Feed-provided receive times are not trusted for
    * terminal grace or replay cutoffs.
    */
  def from(
      tripInstance: TripInstanceKey,
      evidenceId: TripLifecycleEvidenceId,
      source: RealtimeSourceContext,
      positionEvidence: PositionEvidence,
      observedAt: Option[Instant],
      acceptedAt: Instant,
      stopProgress: Option[TripStopProgress] = None
  ): Either[DomainError, TripLifecycleObservation] =
    if tripInstance == null || evidenceId == null || source == null ||
      positionEvidence == null || observedAt == null || acceptedAt == null ||
      stopProgress == null
    then
      Left(
        InvalidObservation("trip lifecycle observation fields must be present")
      )
    else if observedAt.exists(IdentifierValidation.isNull) ||
      stopProgress.exists(IdentifierValidation.isNull)
    then
      Left(
        InvalidObservation("trip lifecycle observation values must not be null")
      )
    else if positionEvidence != PositionEvidence.Observed then
      Left(InvalidTripLifecycle(TripLifecycleProblem.NotActualEvidence))
    else if stopProgress.exists(_.tripInstance != tripInstance) ||
      source.providerId != tripInstance.trip.tripId.namespace.providerId ||
      stopProgress.exists(progress =>
        !observedAt.contains(
          progress.observedAt
        ) || progress.acceptedAt != acceptedAt
      )
    then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else
      Right(
        new TripLifecycleObservation(
          tripInstance,
          evidenceId,
          source,
          positionEvidence,
          observedAt,
          acceptedAt,
          stopProgress
        )
      )

final class TripSourceCompletion private (
    val tripInstance: TripInstanceKey,
    val evidenceId: TripLifecycleEvidenceId,
    val source: RealtimeSourceContext,
    val completedAt: Instant,
    val acceptedAt: Instant
)

object TripSourceCompletion:
  /** Call after the normal feed capability and source-scope checks have
    * verified this terminal signal. acceptedAt must be the persistence clock
    * value recorded with the terminal evidence. This constructor also checks
    * that the source comes from the same provider as the resolved trip.
    */
  def fromAdmittedSource(
      tripInstance: TripInstanceKey,
      evidenceId: TripLifecycleEvidenceId,
      source: RealtimeSourceContext,
      completedAt: Instant,
      acceptedAt: Instant
  ): Either[DomainError, TripSourceCompletion] =
    if tripInstance == null || evidenceId == null || source == null ||
      completedAt == null || acceptedAt == null
    then
      Left(
        InvalidObservation("trip completion evidence fields must be present")
      )
    else if source.providerId != tripInstance.trip.tripId.namespace.providerId
    then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else
      Right(
        new TripSourceCompletion(
          tripInstance,
          evidenceId,
          source,
          completedAt,
          acceptedAt
        )
      )

final class TripCancellationEvidence private (
    val tripInstance: TripInstanceKey,
    val evidenceId: TripLifecycleEvidenceId,
    val source: RealtimeSourceContext,
    val cancelledAt: Instant,
    val acceptedAt: Instant
)

object TripCancellationEvidence:
  /** Call only after the normal feed capability, cancellation relationship, and
    * source-scope checks have verified this explicit cancellation. acceptedAt
    * must be the persistence clock value recorded with the evidence.
    */
  def fromAdmittedSource(
      tripInstance: TripInstanceKey,
      evidenceId: TripLifecycleEvidenceId,
      source: RealtimeSourceContext,
      cancelledAt: Instant,
      acceptedAt: Instant
  ): Either[DomainError, TripCancellationEvidence] =
    if tripInstance == null || evidenceId == null || source == null ||
      cancelledAt == null || acceptedAt == null
    then
      Left(
        InvalidObservation("trip cancellation evidence fields must be present")
      )
    else if source.providerId != tripInstance.trip.tripId.namespace.providerId
    then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else
      Right(
        new TripCancellationEvidence(
          tripInstance,
          evidenceId,
          source,
          cancelledAt,
          acceptedAt
        )
      )

final class TripLifecycleSummary private[domain] (
    val tripInstance: TripInstanceKey,
    val outcome: TripTerminalOutcome,
    val reason: TripTerminalReason,
    val plannedStartAt: Option[Instant],
    val plannedEndAt: Option[Instant],
    val firstActualAt: Option[Instant],
    val lastActualAt: Option[Instant],
    val acceptedObservationCount: Long,
    val observedSpan: Option[Duration],
    val terminalAt: Instant,
    val terminalEvidenceId: Option[TripLifecycleEvidenceId],
    val terminalSource: Option[RealtimeSourceContext]
)

final class TripLifecycleRecord private (
    val tripInstance: TripInstanceKey,
    val phase: TripLifecyclePhase,
    val trackingStartedAt: Instant,
    val plannedStartAt: Option[Instant],
    val plannedEndAt: Option[Instant],
    val firstActualAt: Option[Instant],
    val lastActualAt: Option[Instant],
    val acceptedObservationCount: Long,
    val lastSource: Option[RealtimeSourceContext],
    val lastEvidenceId: Option[TripLifecycleEvidenceId],
    val lastStopProgress: Option[TripStopProgress],
    val terminalOutcome: Option[TripTerminalOutcome],
    val terminalReason: Option[TripTerminalReason],
    val terminalAt: Option[Instant],
    val terminalEvidenceId: Option[TripLifecycleEvidenceId],
    val terminalSource: Option[RealtimeSourceContext],
    val terminalAcceptedAt: Option[Instant],
    val finalizedAt: Option[Instant],
    val summary: Option[TripLifecycleSummary],
    val replayProtectionUntil: Option[Instant],
    val detailsEligibleAt: Option[Instant]
)

enum TripLifecycleUpdate:
  case Applied(record: TripLifecycleRecord)
  case Duplicate(record: TripLifecycleRecord)

final class UnresolvedTripAnchor private (
    val evidenceId: TripLifecycleEvidenceId,
    val firstSeenAt: Instant
):
  def expiresAt(policy: TripLifecyclePolicy): Either[DomainError, Instant] =
    if policy == null then
      Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidPolicy))
    else TripLifecycleRecord.add(firstSeenAt, policy.unresolvedOrphanLifetime)

  def expiredAt(
      now: Instant,
      policy: TripLifecyclePolicy
  ): Either[DomainError, Boolean] =
    if now == null then
      Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
    else expiresAt(policy).map(deadline => !now.isBefore(deadline))

object UnresolvedTripAnchor:
  def from(
      evidenceId: TripLifecycleEvidenceId,
      firstSeenAt: Instant
  ): Either[DomainError, UnresolvedTripAnchor] =
    if evidenceId == null || firstSeenAt == null then
      Left(InvalidObservation("unresolved trip anchor fields must be present"))
    else Right(new UnresolvedTripAnchor(evidenceId, firstSeenAt))

object TripLifecycleRecord:
  /** Build a schedule-backed value only for a trip instance already selected
    * from accepted evidence. This API must not be used to materialize the full
    * timetable. The active lifetime anchor is reset to the first durable actual
    * evidence when that evidence is applied.
    */
  def scheduled(
      tripInstance: TripInstanceKey,
      trackingStartedAt: Instant,
      plannedStartAt: Option[Instant],
      plannedEndAt: Option[Instant]
  ): Either[DomainError, TripLifecycleRecord] =
    if tripInstance == null || trackingStartedAt == null ||
      plannedStartAt == null || plannedEndAt == null ||
      plannedStartAt.exists(IdentifierValidation.isNull) ||
      plannedEndAt.exists(IdentifierValidation.isNull)
    then
      Left(InvalidObservation("trip lifecycle record fields must be present"))
    else if plannedStartAt.exists(start =>
        plannedEndAt.exists(_.isBefore(start))
      )
    then Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
    else
      Right(
        new TripLifecycleRecord(
          tripInstance,
          TripLifecyclePhase.Scheduled,
          trackingStartedAt,
          plannedStartAt,
          plannedEndAt,
          None,
          None,
          0L,
          None,
          None,
          None,
          None,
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

  def observe(
      record: TripLifecycleRecord,
      observation: TripLifecycleObservation,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || observation == null || policy == null then
      Left(InvalidObservation("trip lifecycle update fields must be present"))
    else if record.tripInstance != observation.tripInstance then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else if observation.acceptedAt.isBefore(record.trackingStartedAt) then
      Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
    else if record.lastEvidenceId.contains(observation.evidenceId) then
      Right(TripLifecycleUpdate.Duplicate(record))
    else
      val maximumTimestamp =
        observation.observedAt.toVector ++ observation.stopProgress.toVector
          .map(_.observedAt)
      add(observation.acceptedAt, policy.maximumFutureSkew).flatMap {
        futureLimit =>
          if maximumTimestamp.exists(_.isAfter(futureLimit)) then
            Left(
              InvalidTripLifecycle(TripLifecycleProblem.EvidenceTooFarInFuture)
            )
          else
            record.phase match
              case TripLifecyclePhase.Purged | TripLifecyclePhase.Finalized =>
                Left(
                  InvalidTripLifecycle(
                    TripLifecycleProblem.LateEvidenceAfterCutoff
                  )
                )
              case TripLifecyclePhase.Terminal =>
                terminalCutoff(record) match
                  case None =>
                    Left(
                      InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline)
                    )
                  case Some(cutoff)
                      if !observation.acceptedAt.isBefore(cutoff) =>
                    Left(
                      InvalidTripLifecycle(
                        TripLifecycleProblem.LateEvidenceAfterCutoff
                      )
                    )
                  case Some(_)
                      if record.terminalOutcome.contains(
                        TripTerminalOutcome.Completed
                      ) &&
                        record.terminalAt.exists(terminalAt =>
                          observation.observedAt.exists(_.isAfter(terminalAt))
                        ) =>
                    Left(
                      InvalidTripLifecycle(
                        TripLifecycleProblem.ConflictingEvidence
                      )
                    )
                  case Some(_) =>
                    buildObservedRecord(
                      record,
                      observation,
                      TripLifecyclePhase.Terminal
                    )
              case phase =>
                val nextProgress = advanceProgress(
                  record.lastStopProgress,
                  observation.stopProgress
                )
                val terminalProgress = nextProgress.exists(progress =>
                  progress.terminalStop && progress.atStop &&
                    record.lastStopProgress.exists(previous =>
                      previous.tripInstance == progress.tripInstance &&
                        previous.stopSequence.value < progress.stopSequence.value &&
                        previous.observedAt.isBefore(progress.observedAt)
                    )
                )
                val latestKnownTime = record.lastActualAt.getOrElse(
                  record.trackingStartedAt
                )
                val freshProgress = observation.observedAt.exists(
                  _.isAfter(latestKnownTime)
                )
                val nextPhase =
                  if terminalProgress then TripLifecyclePhase.Terminal
                  else
                    phase match
                      case TripLifecyclePhase.Stale if !freshProgress =>
                        TripLifecyclePhase.Stale
                      case _ => TripLifecyclePhase.Active
                buildObservedRecord(
                  record,
                  observation,
                  nextPhase
                ).flatMap { update =>
                  update match
                    case TripLifecycleUpdate.Applied(next)
                        if terminalProgress =>
                      val progress = nextProgress.get
                      withTerminal(
                        next,
                        TripTerminalOutcome.Completed,
                        TripTerminalReason.OrderedTerminalStopProgression,
                        progress.observedAt,
                        progress.acceptedAt,
                        observation.evidenceId
                      ).map(TripLifecycleUpdate.Applied(_))
                    case other => Right(other)
                }
      }

  def complete(
      record: TripLifecycleRecord,
      evidence: TripSourceCompletion,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || evidence == null || policy == null then
      Left(InvalidObservation("trip completion update fields must be present"))
    else if record.tripInstance != evidence.tripInstance then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else if record.lastEvidenceId.contains(evidence.evidenceId) then
      Right(TripLifecycleUpdate.Duplicate(record))
    else
      add(evidence.acceptedAt, policy.maximumFutureSkew).flatMap {
        futureLimit =>
          if evidence.completedAt.isAfter(futureLimit) then
            Left(
              InvalidTripLifecycle(TripLifecycleProblem.EvidenceTooFarInFuture)
            )
          else
            terminalUpdate(
              record,
              evidence.evidenceId,
              TripTerminalOutcome.Completed,
              TripTerminalReason.AuthoritativeSourceCompletion,
              evidence.completedAt,
              evidence.acceptedAt,
              policy,
              Some(evidence.source)
            )
      }

  def cancel(
      record: TripLifecycleRecord,
      evidence: TripCancellationEvidence,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || evidence == null || policy == null then
      Left(
        InvalidObservation("trip cancellation update fields must be present")
      )
    else if record.tripInstance != evidence.tripInstance then
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.InconsistentTripIdentity)
      )
    else if record.lastEvidenceId.contains(evidence.evidenceId) then
      Right(TripLifecycleUpdate.Duplicate(record))
    else
      add(evidence.acceptedAt, policy.maximumFutureSkew).flatMap {
        futureLimit =>
          if evidence.cancelledAt.isAfter(futureLimit) then
            Left(
              InvalidTripLifecycle(TripLifecycleProblem.EvidenceTooFarInFuture)
            )
          else
            terminalUpdate(
              record,
              evidence.evidenceId,
              TripTerminalOutcome.Cancelled,
              TripTerminalReason.AuthoritativeCancellation,
              evidence.cancelledAt,
              evidence.acceptedAt,
              policy,
              Some(evidence.source)
            )
      }

  def expireIfDue(
      record: TripLifecycleRecord,
      now: Instant,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || now == null || policy == null then
      Left(InvalidObservation("trip expiry evaluation fields must be present"))
    else if record.phase == TripLifecyclePhase.Terminal ||
      record.phase == TripLifecyclePhase.Finalized ||
      record.phase == TripLifecyclePhase.Purged ||
      record.phase == TripLifecyclePhase.Scheduled
    then Right(TripLifecycleUpdate.Duplicate(record))
    else
      expiryDeadline(record, policy).flatMap { deadline =>
        val lastEvidenceAt =
          record.lastActualAt.getOrElse(record.trackingStartedAt)
        add(lastEvidenceAt, policy.staleAfter).flatMap { staleAt =>
          if now.isBefore(deadline) || now.isBefore(staleAt) then
            Right(TripLifecycleUpdate.Duplicate(record))
          else if record.phase != TripLifecyclePhase.Active &&
            record.phase != TripLifecyclePhase.Stale
          then Right(TripLifecycleUpdate.Duplicate(record))
          else
            add(now, TripLifecyclePolicy.TerminalDataGrace).map { _ =>
              TripLifecycleUpdate.Applied(
                copy(
                  record,
                  phase = TripLifecyclePhase.Terminal,
                  terminalOutcome = Some(TripTerminalOutcome.Expired),
                  terminalReason = Some(TripTerminalReason.InactiveExpiry),
                  terminalAt = Some(now),
                  terminalEvidenceId = Some(None),
                  terminalSource = Some(None),
                  terminalAcceptedAt = Some(now)
                )
              )
            }
        }
      }

  def evaluateFreshness(
      record: TripLifecycleRecord,
      now: Instant,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleRecord] =
    if record == null || now == null || policy == null then
      Left(InvalidObservation("trip freshness fields must be present"))
    else if record.phase != TripLifecyclePhase.Active &&
      record.phase != TripLifecyclePhase.Stale
    then Right(record)
    else
      val lastActual = record.lastActualAt.getOrElse(record.trackingStartedAt)
      val staleAt = add(lastActual, policy.staleAfter)
      staleAt.map { deadline =>
        val nextPhase =
          if !now.isBefore(deadline) then TripLifecyclePhase.Stale
          else TripLifecyclePhase.Active
        copy(record, phase = nextPhase)
      }

  def finalizeTerminal(
      record: TripLifecycleRecord,
      now: Instant,
      policy: TripLifecyclePolicy
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || now == null || policy == null then
      Left(InvalidObservation("trip finalization fields must be present"))
    else if record.phase == TripLifecyclePhase.Finalized ||
      record.phase == TripLifecyclePhase.Purged
    then Right(TripLifecycleUpdate.Duplicate(record))
    else if record.phase != TripLifecyclePhase.Terminal then
      Left(InvalidTripLifecycle(TripLifecycleProblem.FinalizationNotDue))
    else
      terminalCutoff(record) match
        case None =>
          Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
        case Some(cutoff) if now.isBefore(cutoff) =>
          Left(InvalidTripLifecycle(TripLifecycleProblem.FinalizationNotDue))
        case Some(_) =>
          for
            outcome <- record.terminalOutcome.toRight(
              InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline)
            )
            reason <- record.terminalReason.toRight(
              InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline)
            )
            terminalAt <- record.terminalAt.toRight(
              InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline)
            )
            purgeAfter <- add(now, policy.detailRetentionGrace)
            replayUntil <- add(now, policy.replayProtectionHorizon)
          yield
            val span = for
              first <- record.firstActualAt
              last <- record.lastActualAt
              if !last.isBefore(first)
            yield Duration.between(first, last)
            val summary = new TripLifecycleSummary(
              record.tripInstance,
              outcome,
              reason,
              record.plannedStartAt,
              record.plannedEndAt,
              record.firstActualAt,
              record.lastActualAt,
              record.acceptedObservationCount,
              span,
              terminalAt,
              record.terminalEvidenceId,
              record.terminalSource
            )
            TripLifecycleUpdate.Applied(
              copy(
                record,
                phase = TripLifecyclePhase.Finalized,
                finalizedAt = Some(now),
                summary = Some(summary),
                replayProtectionUntil = Some(replayUntil),
                detailsEligibleAt = Some(purgeAfter)
              )
            )

  def purgeDetails(
      record: TripLifecycleRecord,
      now: Instant
  ): Either[DomainError, TripLifecycleUpdate] =
    if record == null || now == null then
      Left(InvalidObservation("trip purge fields must be present"))
    else if record.phase == TripLifecyclePhase.Purged then
      Right(TripLifecycleUpdate.Duplicate(record))
    else if record.phase != TripLifecyclePhase.Finalized ||
      record.detailsEligibleAt.forall(now.isBefore)
    then Left(InvalidTripLifecycle(TripLifecycleProblem.PurgeNotDue))
    else
      Right(
        TripLifecycleUpdate.Applied(
          new TripLifecycleRecord(
            record.tripInstance,
            TripLifecyclePhase.Purged,
            record.trackingStartedAt,
            record.plannedStartAt,
            record.plannedEndAt,
            None,
            None,
            0L,
            None,
            None,
            None,
            record.terminalOutcome,
            record.terminalReason,
            record.terminalAt,
            record.terminalEvidenceId,
            record.terminalSource,
            None,
            record.finalizedAt,
            record.summary,
            record.replayProtectionUntil,
            record.detailsEligibleAt
          )
        )
      )

  private def terminalUpdate(
      record: TripLifecycleRecord,
      evidenceId: TripLifecycleEvidenceId,
      outcome: TripTerminalOutcome,
      reason: TripTerminalReason,
      terminalAt: Instant,
      acceptedAt: Instant,
      policy: TripLifecyclePolicy,
      terminalSource: Option[RealtimeSourceContext]
  ): Either[DomainError, TripLifecycleUpdate] =
    if record.phase == TripLifecyclePhase.Finalized ||
      record.phase == TripLifecyclePhase.Purged
    then
      Left(InvalidTripLifecycle(TripLifecycleProblem.LateEvidenceAfterCutoff))
    else if record.phase == TripLifecyclePhase.Terminal then
      Left(
        InvalidTripLifecycle(
          TripLifecycleProblem.TerminalOutcomeAlreadyChosen
        )
      )
    else
      add(acceptedAt, policy.maximumFutureSkew).flatMap { futureLimit =>
        if terminalAt.isAfter(futureLimit) ||
          record.lastActualAt.exists(_.isAfter(terminalAt))
        then
          Left(InvalidTripLifecycle(TripLifecycleProblem.ConflictingEvidence))
        else if acceptedAt.isBefore(record.trackingStartedAt) then
          Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
        else
          add(acceptedAt, TripLifecyclePolicy.TerminalDataGrace).map { _ =>
            TripLifecycleUpdate.Applied(
              copy(
                record,
                phase = TripLifecyclePhase.Terminal,
                lastEvidenceId = Some(evidenceId),
                terminalOutcome = Some(outcome),
                terminalReason = Some(reason),
                terminalAt = Some(terminalAt),
                terminalEvidenceId = Some(Some(evidenceId)),
                terminalSource = Some(terminalSource),
                terminalAcceptedAt = Some(acceptedAt)
              )
            )
          }
      }

  private def buildObservedRecord(
      record: TripLifecycleRecord,
      observation: TripLifecycleObservation,
      nextPhase: TripLifecyclePhase
  ): Either[DomainError, TripLifecycleUpdate] =
    val first = observation.observedAt.fold(record.firstActualAt) { value =>
      Some(
        record.firstActualAt.fold(value)(previous =>
          if value.isBefore(previous) then value else previous
        )
      )
    }
    val last = observation.observedAt.fold(record.lastActualAt) { value =>
      Some(
        record.lastActualAt.fold(value)(previous =>
          if value.isAfter(previous) then value else previous
        )
      )
    }
    val count =
      try Math.addExact(record.acceptedObservationCount, 1L)
      catch
        case _: ArithmeticException =>
          return Left(
            InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline)
          )
    Right(
      TripLifecycleUpdate.Applied(
        copy(
          record,
          phase = nextPhase,
          trackingStartedAt =
            if record.phase == TripLifecyclePhase.Scheduled then
              observation.acceptedAt
            else record.trackingStartedAt,
          firstActualAt = first,
          lastActualAt = last,
          acceptedObservationCount = count,
          lastSource = Some(observation.source),
          lastEvidenceId = Some(observation.evidenceId),
          lastStopProgress =
            advanceProgress(record.lastStopProgress, observation.stopProgress)
        )
      )
    )

  private def advanceProgress(
      current: Option[TripStopProgress],
      next: Option[TripStopProgress]
  ): Option[TripStopProgress] =
    next match
      case Some(progress) if current.isEmpty => Some(progress)
      case Some(progress)
          if current.exists(previous =>
            progress.stopSequence.value > previous.stopSequence.value &&
              progress.observedAt.isAfter(previous.observedAt)
          ) =>
        Some(progress)
      case _ => current

  private def withTerminal(
      record: TripLifecycleRecord,
      outcome: TripTerminalOutcome,
      reason: TripTerminalReason,
      terminalAt: Instant,
      acceptedAt: Instant,
      evidenceId: TripLifecycleEvidenceId
  ): Either[DomainError, TripLifecycleRecord] =
    add(acceptedAt, TripLifecyclePolicy.TerminalDataGrace).map { _ =>
      copy(
        record,
        phase = TripLifecyclePhase.Terminal,
        lastEvidenceId = Some(evidenceId),
        terminalOutcome = Some(outcome),
        terminalReason = Some(reason),
        terminalAt = Some(terminalAt),
        terminalEvidenceId = Some(Some(evidenceId)),
        terminalSource = Some(record.lastSource),
        terminalAcceptedAt = Some(acceptedAt)
      )
    }

  private def terminalCutoff(record: TripLifecycleRecord): Option[Instant] =
    record.terminalAcceptedAt.flatMap { acceptedAt =>
      add(acceptedAt, TripLifecyclePolicy.TerminalDataGrace).toOption
    }

  private def expiryDeadline(
      record: TripLifecycleRecord,
      policy: TripLifecyclePolicy
  ): Either[DomainError, Instant] =
    for
      activeDeadline <- add(record.trackingStartedAt, policy.maximumActiveAge)
      scheduleDeadline <- record.plannedEndAt match
        case Some(end) => add(end, policy.delayedServiceGrace)
        case None      => Right(activeDeadline)
    yield
      if scheduleDeadline.isAfter(activeDeadline) then scheduleDeadline
      else activeDeadline

  private def copy(
      record: TripLifecycleRecord,
      phase: TripLifecyclePhase = null,
      trackingStartedAt: Instant = null,
      firstActualAt: Option[Instant] = null,
      lastActualAt: Option[Instant] = null,
      acceptedObservationCount: Long = -1L,
      lastSource: Option[RealtimeSourceContext] = null,
      lastEvidenceId: Option[TripLifecycleEvidenceId] = null,
      lastStopProgress: Option[TripStopProgress] = null,
      terminalOutcome: Option[TripTerminalOutcome] = null,
      terminalReason: Option[TripTerminalReason] = null,
      terminalAt: Option[Instant] = null,
      terminalEvidenceId: Option[Option[TripLifecycleEvidenceId]] = null,
      terminalSource: Option[Option[RealtimeSourceContext]] = null,
      terminalAcceptedAt: Option[Instant] = null,
      finalizedAt: Option[Instant] = null,
      summary: Option[TripLifecycleSummary] = null,
      replayProtectionUntil: Option[Instant] = null,
      detailsEligibleAt: Option[Instant] = null
  ): TripLifecycleRecord =
    new TripLifecycleRecord(
      record.tripInstance,
      Option(phase).getOrElse(record.phase),
      Option(trackingStartedAt).getOrElse(record.trackingStartedAt),
      record.plannedStartAt,
      record.plannedEndAt,
      Option(firstActualAt).getOrElse(record.firstActualAt),
      Option(lastActualAt).getOrElse(record.lastActualAt),
      if acceptedObservationCount < 0 then record.acceptedObservationCount
      else acceptedObservationCount,
      Option(lastSource).getOrElse(record.lastSource),
      Option(lastEvidenceId).getOrElse(record.lastEvidenceId),
      Option(lastStopProgress).getOrElse(record.lastStopProgress),
      Option(terminalOutcome).getOrElse(record.terminalOutcome),
      Option(terminalReason).getOrElse(record.terminalReason),
      Option(terminalAt).getOrElse(record.terminalAt),
      if terminalEvidenceId == null then record.terminalEvidenceId
      else terminalEvidenceId.getOrElse(None),
      if terminalSource == null then record.terminalSource
      else terminalSource.getOrElse(None),
      Option(terminalAcceptedAt).getOrElse(record.terminalAcceptedAt),
      Option(finalizedAt).getOrElse(record.finalizedAt),
      Option(summary).getOrElse(record.summary),
      Option(replayProtectionUntil).getOrElse(record.replayProtectionUntil),
      Option(detailsEligibleAt).getOrElse(record.detailsEligibleAt)
    )

  private[domain] def add(
      instant: Instant,
      duration: Duration
  ): Either[DomainError, Instant] =
    if instant == null || duration == null then
      Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))
    else
      try Right(instant.plus(duration))
      catch
        case _: ArithmeticException | _: java.time.DateTimeException =>
          Left(InvalidTripLifecycle(TripLifecycleProblem.InvalidTimeline))

/** Schedule bounds for an already observed instance. This never creates an
  * instance from a timetable; its key must already have been resolved from
  * accepted realtime evidence.
  */
final class TripInstanceScheduleBounds private[domain] (
    val plannedStartAt: Option[Instant],
    val plannedEndAt: Option[Instant]
)

object TripInstanceScheduleBounds:
  def from(
      trip: Trip,
      key: TripInstanceKey
  ): Either[DomainError, Option[TripInstanceScheduleBounds]] =
    if trip == null || key == null then
      Left(InvalidSchedule("trip schedule bound fields must be present"))
    else if key.trip.tripId != trip.id ||
      key.trip.scheduleVersionId != trip.scheduleVersionId
    then Left(InconsistentReference("trip schedule bounds"))
    else
      trip.scheduleTimezone match
        case None       => Right(None)
        case Some(zone) =>
          val first = trip.stopTimes.headOption.flatMap(stopTime =>
            stopTime.departure.orElse(stopTime.arrival)
          )
          val last = trip.stopTimes.lastOption.flatMap(stopTime =>
            stopTime.arrival.orElse(stopTime.departure)
          )
          val supportedOccurrence = key.occurrence match
            case TripOccurrence.Scheduled =>
              if trip.frequencyWindows.isEmpty then Right(true)
              else Right(false)
            case TripOccurrence.Frequency(start) =>
              Right(
                trip.frequencyWindows.exists(window =>
                  window.semantics == FrequencySemantics.ExactHeadwaySchedule &&
                    window.containsOccurrence(start)
                )
              )
          supportedOccurrence.flatMap {
            case false => Right(None)
            case true  =>
              val firstDeparture =
                trip.stopTimes.headOption.flatMap(_.departure)
              def occurrenceTime(
                  template: Option[ServiceTime]
              ): Either[DomainError, Option[ServiceTime]] =
                (key.occurrence, template) match
                  case (_, None)                               => Right(None)
                  case (TripOccurrence.Scheduled, Some(value)) =>
                    Right(Some(value))
                  case (TripOccurrence.Frequency(start), Some(value)) =>
                    firstDeparture match
                      case None         => Right(None)
                      case Some(anchor) =>
                        try
                          val offset =
                            Math.subtractExact(value.seconds, anchor.seconds)
                          val seconds = Math.addExact(start.seconds, offset)
                          ServiceTime.fromSeconds(seconds).map(Some(_))
                        catch
                          case _: ArithmeticException =>
                            Left(
                              InvalidServiceDay(ServiceDayProblem.OutOfRange)
                            )
              for
                serviceDay <- ServiceDay.from(key.serviceDate, zone)
                startTime <- occurrenceTime(first)
                endTime <- occurrenceTime(last)
                plannedStart <- startTime match
                  case None        => Right(None)
                  case Some(value) => serviceDay.instantFor(value).map(Some(_))
                plannedEnd <- endTime match
                  case None        => Right(None)
                  case Some(value) => serviceDay.instantFor(value).map(Some(_))
              yield Some(
                new TripInstanceScheduleBounds(plannedStart, plannedEnd)
              )
          }

object TripLifecycleReplayEligibility:
  def acceptsUnseenInstance(
      key: TripInstanceKey,
      acceptedAt: Instant
  ): Boolean =
    if key == null || acceptedAt == null then false
    else
      try
        val absoluteDeadline =
          key.serviceDate.value
            .plusDays(TripLifecyclePolicy.DefaultReplayProtectionHorizon.toDays)
            .atStartOfDay(java.time.ZoneOffset.UTC)
            .toInstant
        acceptedAt.isBefore(absoluteDeadline)
      catch case _: java.time.DateTimeException => false
