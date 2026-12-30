package toolycity.domain

import java.time.{Duration, Instant, LocalDate, ZoneId, ZoneOffset}
import munit.FunSuite

final class TripLifecycleSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val provider = right(ProviderId.from("lifecycle-test-provider"))
  private val dataset = right(
    DatasetId.from(provider, "lifecycle-test-dataset")
  )
  private val namespace = SourceNamespace.forDataset(dataset)
  private val versionId = right(ScheduleVersionId.from(dataset, "schedule-v1"))
  private val serviceDate = right(
    ServiceDate.from(LocalDate.parse("2026-12-07"))
  )
  private val routeId = right(RouteId.from(namespace, "route-local-01"))
  private val serviceId = right(ServiceId.from(namespace, "service-01"))
  private val firstLoopStop = right(StopId.from(namespace, "loop-stop"))
  private val middleStop = right(StopId.from(namespace, "middle-stop"))
  private val lastLoopStop = right(StopId.from(namespace, "loop-stop"))
  private val terminalStop = right(StopId.from(namespace, "terminal-stop"))

  private def stopTime(
      sequence: Long,
      stopId: StopId,
      time: String
  ): StopTime =
    val serviceTime = right(ServiceTime.parse(time))
    right(
      StopTime.from(
        right(StopSequence.from(sequence)),
        stopId,
        Some(serviceTime),
        Some(serviceTime),
        None
      )
    )

  private val trip = right(
    Trip.from(
      right(TripId.from(namespace, "trip-local-01")),
      versionId,
      routeId,
      serviceId,
      None,
      None,
      None,
      Vector(
        stopTime(10, firstLoopStop, "23:30:00"),
        stopTime(20, middleStop, "24:10:00"),
        stopTime(30, lastLoopStop, "24:50:00"),
        stopTime(40, terminalStop, "25:10:00")
      ),
      Vector.empty,
      Some(ZoneId.of("Europe/Warsaw"))
    )
  )

  private val key = right(TripInstanceKey.from(trip, serviceDate, None))
  private val base = Instant.parse("2026-12-06T22:30:00Z")

  private val policy = right(
    TripLifecyclePolicy.from(
      staleAfter = Duration.ofMinutes(5),
      unresolvedOrphanLifetime = Duration.ofHours(2),
      delayedServiceGrace = Duration.ofHours(12),
      maximumActiveAge = Duration.ofHours(72),
      detailRetentionGrace = Duration.ofHours(1),
      replayProtectionHorizon = Duration.ofDays(8),
      maximumFutureSkew = Duration.ofMinutes(2)
    )
  )

  private def evidenceId(value: String): TripLifecycleEvidenceId =
    right(TripLifecycleEvidenceId.from(value))

  private def scheduled(
      tripInstance: TripInstanceKey = key,
      startedAt: Instant = base,
      plannedStart: Option[Instant] = Some(base.plusSeconds(1800)),
      plannedEnd: Option[Instant] = Some(base.plusSeconds(9000))
  ): TripLifecycleRecord =
    right(
      TripLifecycleRecord.scheduled(
        tripInstance,
        startedAt,
        plannedStart,
        plannedEnd
      )
    )

  private def observation(
      tripInstance: TripInstanceKey = key,
      id: String,
      observedAt: Option[Instant],
      acceptedAt: Instant,
      progress: Option[TripStopProgress] = None
  ): TripLifecycleObservation =
    right(
      TripLifecycleObservation.from(
        tripInstance,
        evidenceId(id),
        source,
        PositionEvidence.Observed,
        observedAt,
        acceptedAt,
        progress
      )
    )

  private def applyObservation(
      record: TripLifecycleRecord,
      event: TripLifecycleObservation
  ): TripLifecycleRecord =
    right(TripLifecycleRecord.observe(record, event, policy)) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next

  private def atStop(
      sequence: Long,
      stopId: StopId,
      at: Instant,
      acceptedAt: Instant
  ): TripStopProgress =
    right(
      TripStopProgress.from(
        key,
        trip,
        right(StopSequence.from(sequence)),
        stopId,
        VehicleStopStatus.At,
        at,
        acceptedAt
      )
    )

  private val source = right(
    RealtimeSourceContext.from(
      dataset,
      namespace,
      right(FeedId.from(provider, "lifecycle-feed"))
    )
  )

  private def sourceCompletion(
      tripInstance: TripInstanceKey = key,
      id: String = "source-completed",
      completedAt: Instant = base.plusSeconds(3600),
      acceptedAt: Instant = base.plusSeconds(3601)
  ): TripSourceCompletion =
    right(
      TripSourceCompletion.fromAdmittedSource(
        tripInstance,
        evidenceId(id),
        source,
        completedAt,
        acceptedAt
      )
    )

  private def cancellation(
      tripInstance: TripInstanceKey = key,
      id: String = "source-cancelled",
      cancelledAt: Instant = base.plusSeconds(3600),
      acceptedAt: Instant = base.plusSeconds(3601)
  ): TripCancellationEvidence =
    right(
      TripCancellationEvidence.fromAdmittedSource(
        tripInstance,
        evidenceId(id),
        source,
        cancelledAt,
        acceptedAt
      )
    )

  private def terminalRecord(
      record: TripLifecycleRecord,
      evidence: TripSourceCompletion = sourceCompletion()
  ): TripLifecycleRecord =
    right(TripLifecycleRecord.complete(record, evidence, policy)) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next

  test(
    "scheduled instances stay unmaterialized until accepted actual evidence"
  ) {
    val record = scheduled()

    assertEquals(record.phase, TripLifecyclePhase.Scheduled)
    assertEquals(record.acceptedObservationCount, 0L)
    assertEquals(record.firstActualAt, None)
    assertEquals(record.terminalOutcome, None)

    val accepted = applyObservation(
      record,
      observation(
        id = "first-position",
        observedAt = Some(base.plusSeconds(60)),
        acceptedAt = base.plusSeconds(62)
      )
    )

    assertEquals(accepted.phase, TripLifecyclePhase.Active)
    assertEquals(accepted.trackingStartedAt, base.plusSeconds(62))
    assertEquals(accepted.acceptedObservationCount, 1L)
    assertEquals(accepted.firstActualAt, Some(base.plusSeconds(60)))
  }

  test(
    "freshness is separate from terminal outcome and older evidence cannot reactivate"
  ) {
    val active = applyObservation(
      scheduled(),
      observation(
        id = "fresh-position",
        observedAt = Some(base.plusSeconds(60)),
        acceptedAt = base.plusSeconds(61)
      )
    )
    val stale = right(
      TripLifecycleRecord.evaluateFreshness(
        active,
        base.plusSeconds(60).plus(policy.staleAfter).plusNanos(1),
        policy
      )
    )
    val stillStale = applyObservation(
      stale,
      observation(
        id = "replayed-old-position",
        observedAt = Some(base.plusSeconds(59)),
        acceptedAt = base.plusSeconds(400)
      )
    )
    val freshAgain = right(
      TripLifecycleRecord.evaluateFreshness(
        applyObservation(
          stillStale,
          observation(
            id = "new-position",
            observedAt = Some(base.plusSeconds(401)),
            acceptedAt = base.plusSeconds(402)
          )
        ),
        base.plusSeconds(402),
        policy
      )
    )

    assertEquals(stale.phase, TripLifecyclePhase.Stale)
    assertEquals(stale.terminalOutcome, None)
    assertEquals(stillStale.phase, TripLifecyclePhase.Stale)
    assertEquals(stillStale.lastActualAt, Some(base.plusSeconds(60)))
    assertEquals(freshAgain.phase, TripLifecyclePhase.Active)
    assertEquals(freshAgain.lastActualAt, Some(base.plusSeconds(401)))
  }

  test(
    "duplicate accepted evidence is idempotent and older observations do not move latest time"
  ) {
    val first = observation(
      id = "dedupe-1",
      observedAt = Some(base.plusSeconds(100)),
      acceptedAt = base.plusSeconds(101)
    )
    val once = applyObservation(scheduled(), first)
    val duplicate = right(TripLifecycleRecord.observe(once, first, policy))
    val outOfOrder = applyObservation(
      once,
      observation(
        id = "older-distinct",
        observedAt = Some(base.plusSeconds(90)),
        acceptedAt = base.plusSeconds(110)
      )
    )

    assertEquals(duplicate, TripLifecycleUpdate.Duplicate(once))
    assertEquals(outOfOrder.acceptedObservationCount, 2L)
    assertEquals(outOfOrder.firstActualAt, Some(base.plusSeconds(90)))
    assertEquals(outOfOrder.lastActualAt, Some(base.plusSeconds(100)))
  }

  test(
    "same trip and stop IDs in a loop complete only on ordered terminal progress"
  ) {
    val startAt = base.plusSeconds(600)
    val beforeTerminal = applyObservation(
      applyObservation(
        scheduled(),
        observation(
          id = "loop-first-visit",
          observedAt = Some(startAt),
          acceptedAt = startAt.plusSeconds(1),
          progress =
            Some(atStop(10, firstLoopStop, startAt, startAt.plusSeconds(1)))
        )
      ),
      observation(
        id = "loop-second-visit",
        observedAt = Some(startAt.plusSeconds(1200)),
        acceptedAt = startAt.plusSeconds(1201),
        progress = Some(
          atStop(
            30,
            lastLoopStop,
            startAt.plusSeconds(1200),
            startAt.plusSeconds(1201)
          )
        )
      )
    )
    val completed = applyObservation(
      beforeTerminal,
      observation(
        id = "terminal-stop",
        observedAt = Some(startAt.plusSeconds(2400)),
        acceptedAt = startAt.plusSeconds(2401),
        progress = Some(
          atStop(
            40,
            terminalStop,
            startAt.plusSeconds(2400),
            startAt.plusSeconds(2401)
          )
        )
      )
    )

    assertEquals(beforeTerminal.phase, TripLifecyclePhase.Active)
    assertEquals(completed.phase, TripLifecyclePhase.Terminal)
    assertEquals(completed.terminalOutcome, Some(TripTerminalOutcome.Completed))
    assertEquals(
      completed.terminalReason,
      Some(TripTerminalReason.OrderedTerminalStopProgression)
    )
  }

  test(
    "seeing only the terminal stop or schedule end never claims completion"
  ) {
    val terminalOnly = applyObservation(
      scheduled(),
      observation(
        id = "only-terminal",
        observedAt = Some(base.plusSeconds(2400)),
        acceptedAt = base.plusSeconds(2401),
        progress = Some(
          atStop(
            40,
            terminalStop,
            base.plusSeconds(2400),
            base.plusSeconds(2401)
          )
        )
      )
    )
    val afterScheduledEnd = applyObservation(
      terminalOnly,
      observation(
        id = "post-schedule-position",
        observedAt = Some(base.plusSeconds(9500)),
        acceptedAt = base.plusSeconds(9501)
      )
    )

    assertEquals(terminalOnly.phase, TripLifecyclePhase.Active)
    assertEquals(afterScheduledEnd.phase, TripLifecyclePhase.Active)
    assertEquals(afterScheduledEnd.terminalOutcome, None)
  }

  test(
    "scheduled and estimated position evidence cannot advance actual lifecycle"
  ) {
    val scheduledEvidence = TripLifecycleObservation.from(
      key,
      evidenceId("scheduled-position"),
      source,
      PositionEvidence.Scheduled,
      Some(base.plusSeconds(600)),
      base.plusSeconds(601)
    )
    val estimatedEvidence = TripLifecycleObservation.from(
      key,
      evidenceId("estimated-position"),
      source,
      PositionEvidence.Estimated,
      Some(base.plusSeconds(600)),
      base.plusSeconds(601)
    )

    assertEquals(
      scheduledEvidence,
      Left(InvalidTripLifecycle(TripLifecycleProblem.NotActualEvidence))
    )
    assertEquals(
      estimatedEvidence,
      Left(InvalidTripLifecycle(TripLifecycleProblem.NotActualEvidence))
    )
  }

  test(
    "authoritative completion stays immutable through the exact late-data boundary"
  ) {
    val initial = applyObservation(
      scheduled(),
      observation(
        id = "first-actual",
        observedAt = Some(base.plusSeconds(900)),
        acceptedAt = base.plusSeconds(901)
      )
    )
    val completion = sourceCompletion(
      completedAt = base.plusSeconds(1800),
      acceptedAt = base.plusSeconds(1810)
    )
    val terminal = terminalRecord(initial, completion)
    val cutoff =
      completion.acceptedAt.plus(TripLifecyclePolicy.TerminalDataGrace)
    val delayed = right(
      TripLifecycleRecord.observe(
        terminal,
        observation(
          id = "delayed-before-cutoff",
          observedAt = Some(completion.completedAt),
          acceptedAt = cutoff.minusNanos(1)
        ),
        policy
      )
    ) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next
    val atCutoff = TripLifecycleRecord.observe(
      delayed,
      observation(
        id = "exact-cutoff",
        observedAt = Some(completion.completedAt),
        acceptedAt = cutoff
      ),
      policy
    )

    assertEquals(delayed.terminalOutcome, Some(TripTerminalOutcome.Completed))
    assertEquals(delayed.acceptedObservationCount, 2L)
    assertEquals(delayed.terminalEvidenceId, Some(completion.evidenceId))
    assertEquals(
      atCutoff,
      Left(InvalidTripLifecycle(TripLifecycleProblem.LateEvidenceAfterCutoff))
    )
    assertEquals(
      TripLifecycleRecord
        .finalizeTerminal(delayed, cutoff.minusNanos(1), policy),
      Left(InvalidTripLifecycle(TripLifecycleProblem.FinalizationNotDue))
    )

    val finalized = right(
      TripLifecycleRecord.finalizeTerminal(delayed, cutoff, policy)
    ) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next
    val summary = finalized.summary.get
    val tooEarlyToPurge = TripLifecycleRecord.purgeDetails(
      finalized,
      finalized.detailsEligibleAt.get.minusNanos(1)
    )
    val purged = right(
      TripLifecycleRecord.purgeDetails(
        finalized,
        finalized.detailsEligibleAt.get
      )
    ) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next

    assertEquals(summary.outcome, TripTerminalOutcome.Completed)
    assertEquals(summary.terminalEvidenceId, Some(completion.evidenceId))
    assertEquals(summary.terminalSource, Some(source))
    assertEquals(summary.acceptedObservationCount, 2L)
    assertEquals(
      tooEarlyToPurge,
      Left(InvalidTripLifecycle(TripLifecycleProblem.PurgeNotDue))
    )
    assertEquals(purged.phase, TripLifecyclePhase.Purged)
    assertEquals(purged.summary, Some(summary))
    assert(
      purged.replayProtectionUntil.exists(
        _.isAfter(finalized.detailsEligibleAt.get)
      )
    )
    assert(
      TripLifecycleRecord
        .observe(
          purged,
          observation(
            id = "replayed-after-purge",
            observedAt = Some(completion.completedAt),
            acceptedAt = cutoff.plusSeconds(1)
          ),
          policy
        )
        .isLeft
    )
  }

  test("explicit cancellation cannot become successful completion") {
    val cancelled = right(
      TripLifecycleRecord.cancel(
        scheduled(),
        cancellation(),
        policy
      )
    ) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next
    val conflictingCompletion = TripLifecycleRecord.complete(
      cancelled,
      sourceCompletion(id = "conflicting-completion"),
      policy
    )

    assertEquals(cancelled.phase, TripLifecyclePhase.Terminal)
    assertEquals(cancelled.terminalOutcome, Some(TripTerminalOutcome.Cancelled))
    assertEquals(
      conflictingCompletion,
      Left(
        InvalidTripLifecycle(TripLifecycleProblem.TerminalOutcomeAlreadyChosen)
      )
    )
  }

  test("expiry honors the scheduled end and uses an immutable orphan anchor") {
    val longTripEnd = base.plus(Duration.ofDays(4))
    val active = applyObservation(
      scheduled(plannedEnd = Some(longTripEnd)),
      observation(
        id = "long-running-trip",
        observedAt = Some(base.plusSeconds(60)),
        acceptedAt = base.plusSeconds(61)
      )
    )
    val deadline = longTripEnd.plus(policy.delayedServiceGrace)
    val recentProgress = applyObservation(
      active,
      observation(
        id = "recent-before-expiry",
        observedAt = Some(deadline.minusSeconds(1)),
        acceptedAt = deadline.minusSeconds(1)
      )
    )
    val beforeDeadline = right(
      TripLifecycleRecord.expireIfDue(active, deadline.minusNanos(1), policy)
    )
    val recentProgressNotExpired = right(
      TripLifecycleRecord.expireIfDue(recentProgress, deadline, policy)
    )
    val expired = right(
      TripLifecycleRecord.expireIfDue(active, deadline, policy)
    ) match
      case TripLifecycleUpdate.Applied(next)   => next
      case TripLifecycleUpdate.Duplicate(next) => next
    val orphan = right(
      UnresolvedTripAnchor.from(evidenceId("unresolved-orphan"), base)
    )

    assertEquals(beforeDeadline, TripLifecycleUpdate.Duplicate(active))
    assertEquals(
      recentProgressNotExpired,
      TripLifecycleUpdate.Duplicate(recentProgress)
    )
    assertEquals(expired.terminalOutcome, Some(TripTerminalOutcome.Expired))
    assertEquals(
      expired.terminalReason,
      Some(TripTerminalReason.InactiveExpiry)
    )
    assertEquals(expired.terminalEvidenceId, None)
    assertEquals(expired.terminalSource, None)
    assertEquals(
      right(
        orphan.expiredAt(base.plus(policy.unresolvedOrphanLifetime), policy)
      ),
      true
    )
    assertEquals(
      right(orphan.expiresAt(policy)),
      base.plus(policy.unresolvedOrphanLifetime)
    )
  }

  test(
    "trip identity keeps equal local IDs separate across datasets and versions"
  ) {
    val otherDataset = right(DatasetId.from(provider, "another-region-dataset"))
    val otherNamespace = SourceNamespace.forDataset(otherDataset)
    val otherVersion =
      right(ScheduleVersionId.from(otherDataset, "schedule-v1"))
    val otherTrip = right(
      Trip.from(
        right(TripId.from(otherNamespace, "trip-local-01")),
        otherVersion,
        right(RouteId.from(otherNamespace, "route-local-01")),
        right(ServiceId.from(otherNamespace, "service-01")),
        None,
        None,
        None,
        Vector(
          stopTime(
            10,
            right(StopId.from(otherNamespace, "stop-1")),
            "08:00:00"
          ),
          stopTime(20, right(StopId.from(otherNamespace, "stop-2")), "09:00:00")
        ),
        Vector.empty
      )
    )
    val otherKey = right(TripInstanceKey.from(otherTrip, serviceDate, None))
    val rolledVersionTrip = right(
      Trip.from(
        trip.id,
        right(ScheduleVersionId.from(dataset, "schedule-v2")),
        routeId,
        serviceId,
        None,
        None,
        None,
        trip.stopTimes,
        trip.frequencyWindows,
        trip.scheduleTimezone
      )
    )

    assertNotEquals(key, otherKey)
    assertNotEquals(
      key,
      right(TripInstanceKey.from(rolledVersionTrip, serviceDate, None))
    )
  }

  test("frequency occurrences and service-day rollover remain distinct") {
    val frequencyTrip = right(
      Trip.from(
        trip.id,
        versionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        trip.stopTimes,
        Vector(
          right(
            FrequencyWindow.from(
              right(ServiceTime.parse("23:00:00")),
              right(ServiceTime.parse("26:00:00")),
              900,
              FrequencySemantics.ExactHeadwaySchedule
            )
          )
        ),
        trip.scheduleTimezone
      )
    )
    val firstOccurrence = right(
      TripInstanceKey.from(
        frequencyTrip,
        serviceDate,
        Some(right(ServiceTime.parse("23:00:00")))
      )
    )
    val secondOccurrence = right(
      TripInstanceKey.from(
        frequencyTrip,
        serviceDate,
        Some(right(ServiceTime.parse("23:15:00")))
      )
    )
    val serviceDay = right(
      ServiceDay.from(serviceDate, ZoneId.of("Europe/Warsaw"))
    )

    assertNotEquals(firstOccurrence, secondOccurrence)
    assertEquals(firstOccurrence.serviceDate, serviceDate)
    assert(
      right(serviceDay.instantFor(right(ServiceTime.parse("25:10:00"))))
        .isAfter(
          right(serviceDay.instantFor(right(ServiceTime.parse("23:30:00"))))
        )
    )
  }

  test("resolved lifecycle schedule bounds preserve service-day rollover") {
    val bounds = right(TripInstanceScheduleBounds.from(trip, key)).get

    assertEquals(
      bounds.plannedStartAt,
      Some(Instant.parse("2026-12-07T22:30:00Z"))
    )
    assertEquals(
      bounds.plannedEndAt,
      Some(Instant.parse("2026-12-08T00:10:00Z"))
    )
  }

  test("frequency schedule bounds shift from the occurrence start") {
    val window = right(
      FrequencyWindow.from(
        right(ServiceTime.parse("23:00:00")),
        right(ServiceTime.parse("26:00:00")),
        900,
        FrequencySemantics.ExactHeadwaySchedule
      )
    )
    val frequencyTrip = right(
      Trip.from(
        trip.id,
        versionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        trip.stopTimes,
        Vector(window),
        trip.scheduleTimezone
      )
    )
    val occurrence = right(
      TripInstanceKey.from(
        frequencyTrip,
        serviceDate,
        Some(right(ServiceTime.parse("23:15:00")))
      )
    )
    val bounds = right(
      TripInstanceScheduleBounds.from(frequencyTrip, occurrence)
    ).get

    assertEquals(
      bounds.plannedStartAt,
      Some(Instant.parse("2026-12-07T22:15:00Z"))
    )
    assertEquals(
      bounds.plannedEndAt,
      Some(Instant.parse("2026-12-07T23:55:00Z"))
    )
  }

  test(
    "an expired lifecycle marker cannot be recreated after the replay horizon"
  ) {
    val deadline =
      serviceDate.value
        .plusDays(TripLifecyclePolicy.DefaultReplayProtectionHorizon.toDays)
        .atStartOfDay(ZoneOffset.UTC)
        .toInstant

    assert(
      TripLifecycleReplayEligibility.acceptsUnseenInstance(
        key,
        deadline.minusNanos(1)
      )
    )
    assert(!TripLifecycleReplayEligibility.acceptsUnseenInstance(key, deadline))
    assert(
      !TripLifecycleReplayEligibility.acceptsUnseenInstance(
        key,
        deadline.plusSeconds(1)
      )
    )
  }

  test("invalid lifecycle policy and cross-provider completion are rejected") {
    val tooShortActiveLimit = TripLifecyclePolicy.from(
      Duration.ofMinutes(5),
      Duration.ofHours(2),
      Duration.ofHours(12),
      Duration.ofHours(24),
      Duration.ofHours(1),
      Duration.ofDays(8),
      Duration.ZERO
    )
    val otherProvider = right(ProviderId.from("other-provider"))
    val otherDataset = right(DatasetId.from(otherProvider, "other-dataset"))
    val otherContext = right(
      RealtimeSourceContext.from(
        otherDataset,
        SourceNamespace.forDataset(otherDataset),
        right(FeedId.from(otherProvider, "other-feed"))
      )
    )

    assert(tooShortActiveLimit.isLeft)
    assert(
      TripSourceCompletion
        .fromAdmittedSource(
          key,
          evidenceId("foreign-completion"),
          otherContext,
          base.plusSeconds(10),
          base.plusSeconds(11)
        )
        .isLeft
    )
    assert(
      TripLifecycleObservation
        .from(
          key,
          evidenceId("foreign-observation"),
          otherContext,
          PositionEvidence.Observed,
          Some(base.plusSeconds(10)),
          base.plusSeconds(11)
        )
        .isLeft
    )
  }
