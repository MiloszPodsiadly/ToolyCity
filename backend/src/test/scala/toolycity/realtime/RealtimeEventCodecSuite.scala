package toolycity.realtime

import java.time.{DayOfWeek, Instant, LocalDate, LocalDateTime, ZoneId}
import io.circe.{Json, JsonObject}
import io.circe.jawn.parse
import munit.FunSuite
import toolycity.domain.*

final class RealtimeEventCodecSuite extends FunSuite:
  private val fixture = new Fixture("codec-test")
  private val publishedAt = Instant.parse("2026-12-20T10:00:00Z")
  private val receivedAt = Instant.parse("2026-12-20T10:00:01Z")
  private val observedAt = Instant.parse("2026-12-20T09:59:55Z")

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def rightEvent[A](value: Either[RealtimeEventRejection, A]): A =
    value.fold(
      error => fail(s"unexpected realtime event rejection: $error"),
      identity
    )

  private def metadata(
      feed: FeedId,
      identity: ObservationIdentityEvidence =
        ObservationIdentityEvidence.NoStableId,
      observed: Option[Instant] = Some(observedAt),
      received: Instant = receivedAt
  ): ObservationMetadata =
    val source = right(
      RealtimeSourceContext.from(fixture.dataset, fixture.namespace, feed)
    )
    right(
      ObservationMetadata.from(
        source,
        identity,
        observed,
        None,
        Some(publishedAt),
        received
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

  private def position(
      latitude: Double,
      longitude: Double
  ): GeoPosition =
    GeoPosition
      .from(latitude, longitude)
      .toEither
      .fold(errors => fail(errors.head.message), identity)

  private def positioned(
      vehicle: Option[VehicleId],
      latitude: Double,
      observed: Option[Instant],
      feed: FeedId = fixture.vehicleFeed,
      sourceId: Option[String] = None,
      received: Instant = receivedAt
  ): PositionedVehicleObservation =
    val evidence = sourceId.fold[ObservationIdentityEvidence](
      ObservationIdentityEvidence.NoStableId
    )(id =>
      ObservationIdentityEvidence.AuthoritativeSourceId(
        right(SourceObservationId.from(feed, id))
      )
    )
    right(
      PositionedVehicleObservation.from(
        metadata(feed, evidence, observed, received),
        position(latitude, -1.0),
        PositionEvidence.Observed,
        vehicle,
        None,
        None,
        None,
        Some(right(Speed.fromMetresPerSecond(0.0))),
        Some(right(Bearing.from(359.5))),
        Some(right(StopId.from(fixture.namespace, "stop-001"))),
        Some(right(StopSequence.from(10L))),
        Some(OccupancyStatus.ManySeatsAvailable),
        Some(VehicleStopStatus.InTransitTo)
      )
    )

  private def positionless(
      feed: FeedId = fixture.vehicleFeed,
      received: Instant = receivedAt
  ): PositionlessVehicleUpdate =
    right(
      PositionlessVehicleUpdate.from(
        metadata(feed, ObservationIdentityEvidence.Unknown, None, received),
        None,
        None,
        Some(right(StopId.from(fixture.namespace, "stop-002"))),
        Some(right(StopSequence.from(20L))),
        Some(OccupancyStatus.Unknown(Some("vendor-code"))),
        Some(VehicleStopStatus.Unknown("custom-stop-state"))
      )
    )

  private def vehicleSnapshot(
      observations: Vector[VehicleObservation],
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete,
      diagnostics: Option[SnapshotDiagnostics] = None,
      received: Instant = receivedAt
  ): FeedSnapshot[VehicleObservation] =
    val scope = fixture.snapshotScope(TransitCapability.VehiclePositions)
    val records = observations.zipWithIndex.map { case (observation, index) =>
      right(
        FeedRecord.from(
          Some(feedEntity(scope, s"vehicle-entity-$index")),
          observation
        )
      )
    }
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        completeness,
        records,
        diagnostics = diagnostics
      )
    )
    right(
      FeedSnapshot.vehiclePositions(
        scope,
        result,
        Some(publishedAt),
        received,
        Some(right(SourceReferenceValue.from("schedule-2026-12")))
      )
    )

  private def tripReference(
      relationship: SourceTripRelationship = SourceTripRelationship.Scheduled
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        fixture.namespace,
        Some(right(TripId.from(fixture.namespace, "trip-001"))),
        Some(right(RouteId.from(fixture.namespace, "route-001"))),
        None,
        Some(right(ServiceDate.from(LocalDate.parse("2026-12-21")))),
        Some(right(ServiceTime.parse("25:15:00"))),
        None,
        None,
        relationship
      )
    )
    right(
      TripReference.unresolved(
        source,
        TripResolutionReason.MissingScheduleEvidence
      )
    )

  private def unresolvedTripUpdate(
      received: Instant = receivedAt
  ): TripUpdate =
    val reference = tripReference()
    val prediction = right(
      StopTimeEvent.from(
        None,
        Some(TimePrediction.Estimated(Instant.parse("2026-12-20T10:05:00Z"))),
        Some(right(PredictionUncertainty.fromSeconds(20)))
      )
    )
    val stop = right(
      SourceStopReference.from(
        Some(right(StopId.from(fixture.namespace, "stop-001"))),
        Some(right(StopSequence.from(10L)))
      )
    )
    right(
      TripUpdate.from(
        metadata(fixture.tripFeed, received = received),
        Some(reference),
        None,
        Vector(right(StopTimeUpdate.timed(stop, Some(prediction), None))),
        SourceTripRelationship.Scheduled,
        Some(Instant.parse("2026-12-20T10:00:00Z")),
        Some(SignedDelay.fromSeconds(-45))
      )
    )

  private def resolvedTripUpdate(): TripUpdate =
    val date = right(ServiceDate.from(LocalDate.parse("2026-12-21")))
    val versionId = right(
      ScheduleVersionId.from(fixture.dataset, "schedule-v1")
    )
    val stop = right(StopId.from(fixture.namespace, "stop-001"))
    val stopSequence = right(StopSequence.from(10L))
    val stopTime = right(
      StopTime.from(
        stopSequence,
        stop,
        Some(right(ServiceTime.parse("08:00:00"))),
        Some(right(ServiceTime.parse("08:00:00"))),
        None
      )
    )
    val trip = right(
      Trip.from(
        right(TripId.from(fixture.namespace, "trip-001")),
        versionId,
        right(RouteId.from(fixture.namespace, "route-001")),
        right(ServiceId.from(fixture.namespace, "weekday")),
        None,
        None,
        None,
        Vector(stopTime),
        Vector.empty,
        Some(ZoneId.of("UTC"))
      )
    )
    val scheduleVersion = right(
      ScheduleVersion.from(
        versionId,
        None,
        None,
        None,
        None,
        Some(ZoneId.of("UTC"))
      )
    )
    val weekly = right(
      WeeklyService.from(
        right(ServiceDate.from(LocalDate.parse("2026-01-01"))),
        right(ServiceDate.from(LocalDate.parse("2027-12-31"))),
        DayOfWeek.values().toSet
      )
    )
    val calendar = right(
      ServiceCalendar.from(
        versionId,
        trip.serviceId,
        Some(weekly),
        Vector.empty
      )
    )
    val source = right(
      SourceTripReference.from(
        fixture.namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(date),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    val reference = right(
      TripReference.resolved(
        source,
        trip,
        Some(scheduleVersion),
        Some(calendar)
      )
    )
    val sourceStop = right(
      SourceStopReference.from(Some(stop), Some(stopSequence))
    )
    val occurrence = right(
      ScheduledStopOccurrence.from(
        reference,
        trip,
        sourceStop,
        ScheduledEventKind.Departure
      )
    )
    val event = right(
      StopTimeEvent.from(
        Some(occurrence.scheduledAt),
        Some(
          TimePrediction
            .DelayFromSchedule(SignedDelay.fromSeconds(35), occurrence)
        ),
        None
      )
    )
    right(
      TripUpdate.from(
        metadata(fixture.tripFeed),
        Some(reference),
        Some(right(VehicleId.from(fixture.namespace, "vehicle-001"))),
        Vector(right(StopTimeUpdate.timed(sourceStop, None, Some(event)))),
        SourceTripRelationship.Scheduled
      )
    )

  private def tripSnapshot(
      updates: Vector[TripUpdate],
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete,
      diagnostics: Option[SnapshotDiagnostics] = None
  ): FeedSnapshot[TripUpdate] =
    val scope = fixture.snapshotScope(TransitCapability.TripUpdates)
    val records = updates.zipWithIndex.map { case (update, index) =>
      right(
        FeedRecord.from(
          Some(feedEntity(scope, s"trip-entity-$index")),
          update
        )
      )
    }
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        completeness,
        records,
        diagnostics = diagnostics
      )
    )
    right(
      FeedSnapshot.tripUpdates(scope, result, Some(publishedAt), receivedAt)
    )

  private def alertSnapshot(
      alerts: Vector[ServiceAlert],
      completeness: SnapshotCompleteness = SnapshotCompleteness.Complete,
      diagnostics: Option[SnapshotDiagnostics] = None
  ): FeedSnapshot[ServiceAlert] =
    val scope = fixture.snapshotScope(TransitCapability.ServiceAlerts)
    val records = alerts.zipWithIndex.map { case (alert, index) =>
      right(
        FeedRecord.from(
          Some(feedEntity(scope, s"alert-entity-$index")),
          alert
        )
      )
    }
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        completeness,
        records,
        diagnostics = diagnostics
      )
    )
    right(
      FeedSnapshot.serviceAlerts(scope, result, Some(publishedAt), receivedAt)
    )

  private def alert(value: String = "Service disruption"): ServiceAlert =
    val start = Instant.parse("2026-12-20T10:10:00Z")
    val end = Instant.parse("2026-12-20T11:00:00Z")
    val text = right(LocalizedText.from(Some("pl"), value))
    val english = right(LocalizedText.from(Some("en"), "Service disruption"))
    val stop = right(StopId.from(fixture.namespace, "stop-001"))
    val selector = right(AlertSelector.from(Vector(AlertTarget.Stop(stop))))
    right(
      ServiceAlert.from(
        metadata(fixture.alertFeed),
        Some(right(AlertId.from(fixture.namespace, "alert-001"))),
        Vector(right(AlertActivePeriod.from(Some(start), Some(end)))),
        Vector(text, english),
        Some(AlertCause.Other("operator-cause")),
        Some(AlertEffect.StopMoved),
        Some(Vector(selector)),
        Vector(text),
        Vector(english)
      )
    )

  private def roundTrip(event: RealtimeEventV1): RealtimeEventV1 =
    val encoded = rightEvent(RealtimeEventV1.encode(event))
    assert(encoded.serializedBytes <= RealtimeEventV1.MaxSerializedMessageBytes)
    val decoded = rightEvent(RealtimeEventV1.decode(encoded))
    assertEquals(
      rightEvent(RealtimeEventV1.encode(decoded)).value.toVector,
      encoded.value.toVector
    )
    decoded

  test(
    "round trips positioned, positionless, anonymous and missing-time vehicle observations"
  ) {
    val first = positioned(
      Some(right(VehicleId.from(fixture.namespace, "vehicle-001"))),
      52.25,
      Some(observedAt),
      sourceId = Some("source-observation-001")
    )
    val second = positionless()
    val events = rightEvent(
      RealtimeEventV1.fromSnapshot(vehicleSnapshot(Vector(first, second)))
    )
    assertEquals(events.size, 2)
    val decoded = events.map(roundTrip)
    assert(decoded.forall(_.family == RealtimeEventFamily.VehicleObserved))
    val positionedPayload = decoded.collectFirst {
      case event: RealtimeEventV1
          if event.payload.isInstanceOf[RealtimeEventPayload.VehicleObserved] =>
        event.payload
          .asInstanceOf[RealtimeEventPayload.VehicleObserved]
          .observation
    }.get
    assert(positionedPayload.isInstanceOf[PositionedVehicleObservation])
    val positionlessPayload = decoded
      .map(_.payload)
      .collectFirst {
        case payload: RealtimeEventPayload.VehicleObserved
            if payload.observation.isInstanceOf[PositionlessVehicleUpdate] =>
          payload.observation
      }
      .get
    assert(positionlessPayload.isInstanceOf[PositionlessVehicleUpdate])
  }

  test("rejects timestamp precision finer than persisted microseconds") {
    val preciseObservedAt = Instant.parse("2026-12-20T09:59:55.000000001Z")
    val preciseObservation = positioned(
      None,
      52.25,
      Some(preciseObservedAt)
    )
    assertEquals(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(Vector(preciseObservation))
      ),
      Left(RealtimeEventRejection.TimestampPrecision)
    )

    val preciseReceivedAt = Instant.parse("2026-12-20T10:00:01.000000001Z")
    val ordinaryObservation = positioned(None, 52.25, Some(observedAt))
    assertEquals(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(ordinaryObservation),
          received = preciseReceivedAt
        )
      ),
      Left(RealtimeEventRejection.TimestampPrecision)
    )
  }

  test("bounds nested payload arrays and strings on encode and decode") {
    val base = alert()
    val tooManyPeriods = right(
      ServiceAlert.from(
        base.metadata,
        base.id,
        Vector.fill(RealtimeEventV1.MaxSnapshotRecords + 1)(
          right(AlertActivePeriod.from(None, None))
        ),
        base.text,
        base.cause,
        base.effect,
        base.selectors,
        base.headerText,
        base.descriptionText
      )
    )
    assertEquals(
      RealtimeEventV1.fromSnapshot(alertSnapshot(Vector(tooManyPeriods))),
      Left(RealtimeEventRejection.PayloadLimitExceeded)
    )
    assertEquals(
      RealtimeEventV1.fromSnapshot(
        alertSnapshot(Vector(alert("x" * (16 * 1024 + 1))))
      ),
      Left(RealtimeEventRejection.PayloadLimitExceeded)
    )

    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(alertSnapshot(Vector(base)))
    ).head
    val encoded = rightEvent(RealtimeEventV1.encode(event))
    val root = parse(
      new String(encoded.value, java.nio.charset.StandardCharsets.UTF_8)
    ).toOption.get.asObject.get
    val payload = root("payload").get.asObject.get
    val records = payload("upserts").get.asArray.get
    val first = records.head.asObject.get
    val serializedAlert = first("value").get.asObject.get
    val oversizedPeriods = Json.fromValues(
      Vector.fill(RealtimeEventV1.MaxSnapshotRecords + 1)(
        Json.obj("start" -> Json.Null, "end" -> Json.Null)
      )
    )
    val changedAlert = Json.fromJsonObject(
      serializedAlert.add("activePeriods", oversizedPeriods)
    )
    val changedRecord = Json.fromJsonObject(first.add("value", changedAlert))
    val changedPayload = Json.fromJsonObject(
      payload.add("upserts", Json.fromValues(Vector(changedRecord)))
    )
    val changedEnvelope = Json.fromJsonObject(
      root.add("payload", changedPayload)
    )
    val changedBytes = changedEnvelope.noSpaces.getBytes(
      java.nio.charset.StandardCharsets.UTF_8
    )
    val headerBytes = encoded.headers.foldLeft(0L) { (total, header) =>
      total + header.name
        .getBytes(java.nio.charset.StandardCharsets.UTF_8)
        .length + header.value.length + 8L
    }
    assertEquals(
      RealtimeEventV1.decode(
        new RealtimeWireRecord(
          encoded.key,
          encoded.headers,
          changedBytes,
          changedBytes.length.toLong + encoded.key.length + headerBytes + 64L
        )
      ),
      Left(RealtimeEventRejection.PayloadLimitExceeded)
    )
  }

  test(
    "preserves unresolved overnight trip references and absolute predictions"
  ) {
    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(tripSnapshot(Vector(unresolvedTripUpdate())))
    ).head
    val decoded = roundTrip(event)
    val payload = decoded.payload.asInstanceOf[RealtimeEventPayload.TripUpdated]
    val records =
      payload.snapshot.asInstanceOf[RealtimeSnapshotPayload.Records[TripUpdate]]
    val update = records.upserts.head.value
    assertEquals(update.tripReference.get.source.startTime.get.seconds, 90900L)
    assert(
      update.tripReference.get.status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assertEquals(
      update.stopUpdates.head.arrival.get.prediction,
      Some(TimePrediction.Estimated(Instant.parse("2026-12-20T10:05:00Z")))
    )
  }

  test("preserves resolved schedule-derived prediction evidence") {
    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(tripSnapshot(Vector(resolvedTripUpdate())))
    ).head
    val decoded = roundTrip(event)
    val records = decoded.payload
      .asInstanceOf[RealtimeEventPayload.TripUpdated]
      .snapshot
      .asInstanceOf[RealtimeSnapshotPayload.Records[TripUpdate]]
    val prediction =
      records.upserts.head.value.stopUpdates.head.departure.get.prediction.get
    assert(prediction.isInstanceOf[TimePrediction.DelayFromSchedule])
    val delay = prediction.asInstanceOf[TimePrediction.DelayFromSchedule]
    assertEquals(delay.value.seconds, 35L)
    assertEquals(delay.occurrence.stopId.value, "stop-001")
  }

  test(
    "round trips alerts with periods, translations, selectors and source codes"
  ) {
    val decoded = roundTrip(
      rightEvent(
        RealtimeEventV1.fromSnapshot(alertSnapshot(Vector(alert())))
      ).head
    )
    val payload =
      decoded.payload.asInstanceOf[RealtimeEventPayload.ServiceAlertUpdated]
    val records = payload.snapshot
      .asInstanceOf[RealtimeSnapshotPayload.Records[ServiceAlert]]
    val result = records.upserts.head.value
    assertEquals(
      result.activePeriods.head.start,
      Some(Instant.parse("2026-12-20T10:10:00Z"))
    )
    assertEquals(result.headerText.head.language, Some("pl"))
    assertEquals(result.cause, Some(AlertCause.Other("operator-cause")))
    assertEquals(result.selectors.get.head.targets.size, 1)
  }

  test("preserves partial, unchanged and valid-empty feed-scoped generations") {
    val diagnostics = right(
      SnapshotDiagnostics.from(
        Some(1L),
        Some(0L),
        Set(SnapshotDiagnosticCategory.MalformedRecords)
      )
    )
    val partial = rightEvent(
      RealtimeEventV1.fromSnapshot(
        tripSnapshot(
          Vector(unresolvedTripUpdate()),
          SnapshotCompleteness.Partial,
          Some(diagnostics)
        )
      )
    ).head
    val partialDecoded = roundTrip(partial)
    assertEquals(
      partialDecoded.snapshot.completeness,
      Some(SnapshotCompleteness.Partial)
    )
    assertEquals(
      partialDecoded.snapshot.diagnostics.map(_.rejectedRecordCount),
      Some(Some(1L))
    )

    val empty =
      rightEvent(RealtimeEventV1.fromSnapshot(alertSnapshot(Vector.empty))).head
    val emptyDecoded = roundTrip(empty)
    assertEquals(
      emptyDecoded.payload
        .asInstanceOf[RealtimeEventPayload.ServiceAlertUpdated]
        .snapshot
        .asInstanceOf[RealtimeSnapshotPayload.Records[ServiceAlert]]
        .upserts
        .size,
      0
    )

    val scope = fixture.snapshotScope(TransitCapability.TripUpdates)
    val unchanged = right(
      FeedSnapshot.tripUpdates(
        scope,
        FeedSnapshotResult.Unchanged,
        None,
        receivedAt
      )
    )
    val unchangedEvent =
      rightEvent(RealtimeEventV1.fromSnapshot(unchanged)).head
    val unchangedDecoded = roundTrip(unchangedEvent)
    assertEquals(unchangedDecoded.snapshot.mode, None)
    assertEquals(
      unchangedDecoded.payload
        .asInstanceOf[RealtimeEventPayload.TripUpdated]
        .snapshot,
      RealtimeSnapshotPayload.Unchanged
    )
  }

  test(
    "logical identity excludes receipt time but detects conflicting evidence"
  ) {
    val vehicleId = right(VehicleId.from(fixture.namespace, "vehicle-001"))
    val first = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(vehicleId),
              52.25,
              Some(observedAt),
              sourceId = Some("same-source-id")
            )
          )
        )
      )
    ).head
    val receiptChanged = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(vehicleId),
              52.25,
              Some(observedAt),
              sourceId = Some("same-source-id"),
              received = receivedAt.plusSeconds(5)
            )
          ),
          received = receivedAt.plusSeconds(5)
        )
      )
    ).head
    assertEquals(
      first.logicalMeasurementId,
      receiptChanged.logicalMeasurementId
    )
    assertEquals(
      first.logicalEvidenceFingerprint,
      receiptChanged.logicalEvidenceFingerprint
    )
    assertEquals(
      RealtimeEventIdentity.compareLogical(
        first.logicalMeasurementId,
        first.logicalEvidenceFingerprint,
        receiptChanged.logicalMeasurementId,
        receiptChanged.logicalEvidenceFingerprint
      ),
      LogicalIdentityDecision.Duplicate
    )

    val changedState = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(vehicleId),
              52.50,
              Some(observedAt),
              sourceId = Some("same-source-id")
            )
          )
        )
      )
    ).head
    assertEquals(first.logicalMeasurementId, changedState.logicalMeasurementId)
    assertEquals(
      RealtimeEventIdentity.compareLogical(
        first.logicalMeasurementId,
        first.logicalEvidenceFingerprint,
        changedState.logicalMeasurementId,
        changedState.logicalEvidenceFingerprint
      ),
      LogicalIdentityDecision.ConflictingEvidence
    )

    val laterMeasurement = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(vehicleId),
              52.25,
              Some(observedAt.plusSeconds(1)),
              sourceId = Some("new-source-id")
            )
          )
        )
      )
    ).head
    assertNotEquals(
      first.logicalMeasurementId,
      laterMeasurement.logicalMeasurementId
    )
  }

  test(
    "anonymous identical payload without source time is not made into a new measurement"
  ) {
    val first = rightEvent(
      RealtimeEventV1.fromSnapshot(vehicleSnapshot(Vector(positionless())))
    ).head
    val repeated = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(positionless(received = receivedAt.plusSeconds(10))),
          received = receivedAt.plusSeconds(10)
        )
      )
    ).head
    assertEquals(first.logicalMeasurementId, repeated.logicalMeasurementId)
    assertEquals(
      first.logicalEvidenceFingerprint,
      repeated.logicalEvidenceFingerprint
    )
    assertNotEquals(first.eventId, repeated.eventId)
  }

  test(
    "separates provider and family identities even when raw source IDs collide"
  ) {
    val other = new Fixture("codec-test-other")
    val thisVehicle = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(right(VehicleId.from(fixture.namespace, "same"))),
              52.25,
              Some(observedAt),
              sourceId = Some("same")
            )
          )
        )
      )
    ).head
    val otherObservation = right(
      PositionedVehicleObservation.from(
        right(
          ObservationMetadata.from(
            right(
              RealtimeSourceContext
                .from(other.dataset, other.namespace, other.vehicleFeed)
            ),
            ObservationIdentityEvidence.AuthoritativeSourceId(
              right(SourceObservationId.from(other.vehicleFeed, "same"))
            ),
            Some(observedAt),
            None,
            Some(publishedAt),
            receivedAt
          )
        ),
        position(52.25, -1.0),
        PositionEvidence.Observed,
        Some(right(VehicleId.from(other.namespace, "same"))),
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
    val otherScope = other.snapshotScope(TransitCapability.VehiclePositions)
    val otherSnapshot = right(
      FeedSnapshot.vehiclePositions(
        otherScope,
        right(
          FeedSnapshotResult.records(
            SnapshotUpdateMode.Full,
            SnapshotCompleteness.Complete,
            Vector(
              right(
                FeedRecord.from(
                  Some(feedEntity(otherScope, "same-entity")),
                  otherObservation
                )
              )
            )
          )
        ),
        Some(publishedAt),
        receivedAt
      )
    )
    val otherVehicle =
      rightEvent(RealtimeEventV1.fromSnapshot(otherSnapshot)).head
    assertNotEquals(
      thisVehicle.logicalMeasurementId,
      otherVehicle.logicalMeasurementId
    )
    assertNotEquals(thisVehicle.partitionKey, otherVehicle.partitionKey)

    val tripEvent = rightEvent(
      RealtimeEventV1.fromSnapshot(tripSnapshot(Vector(unresolvedTripUpdate())))
    ).head
    val alertEvent = rightEvent(
      RealtimeEventV1.fromSnapshot(alertSnapshot(Vector(alert())))
    ).head
    assertEquals(
      Set(thisVehicle.family, tripEvent.family, alertEvent.family).size,
      3
    )
    assertEquals(
      Set(
        thisVehicle.logicalMeasurementId,
        tripEvent.logicalMeasurementId,
        alertEvent.logicalMeasurementId
      ).size,
      3
    )
  }

  test(
    "rejects unknown versions, families, invalid enums, inconsistent keys and oversized messages"
  ) {
    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(right(VehicleId.from(fixture.namespace, "vehicle-001"))),
              52.25,
              Some(observedAt)
            )
          )
        )
      )
    ).head
    val encoded = rightEvent(RealtimeEventV1.encode(event))
    val source =
      new String(encoded.value, java.nio.charset.StandardCharsets.UTF_8)

    def altered(
        value: String,
        key: Array[Byte] = encoded.key
    ): RealtimeWireRecord =
      val bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      val headerBytes = encoded.headers.foldLeft(0L) { (total, header) =>
        total + header.name
          .getBytes(java.nio.charset.StandardCharsets.UTF_8)
          .length + header.value.length + 8L
      }
      new RealtimeWireRecord(
        key,
        encoded.headers,
        bytes,
        bytes.length.toLong + key.length + headerBytes + 64L
      )

    assertEquals(
      RealtimeEventV1.decode(
        altered(source.replace("\"schemaVersion\":1", "\"schemaVersion\":2"))
      ),
      Left(RealtimeEventRejection.UnsupportedVersion)
    )
    assertEquals(
      RealtimeEventV1.decode(
        altered(source.replace("VehicleObserved", "UnknownFamily"))
      ),
      Left(RealtimeEventRejection.UnsupportedFamily)
    )
    assert(
      RealtimeEventV1
        .decode(altered(source.replace("Observed", "Impossible")))
        .isLeft
    )
    assertEquals(
      RealtimeEventV1.decode(
        altered(source, Array.fill[Byte](encoded.key.length)('x'.toByte))
      ),
      Left(RealtimeEventRejection.InvalidIdentity)
    )
    assertEquals(
      RealtimeEventV1.decode(
        new RealtimeWireRecord(
          encoded.key,
          encoded.headers :+ new RealtimeWireHeader("extra", Array.empty[Byte]),
          encoded.value,
          encoded.serializedBytes
        )
      ),
      Left(RealtimeEventRejection.Malformed)
    )
    val oversized =
      new Array[Byte](RealtimeEventV1.MaxSerializedMessageBytes + 1)
    assertEquals(
      RealtimeEventV1.decode(
        new RealtimeWireRecord(
          encoded.key,
          encoded.headers,
          oversized,
          oversized.length.toLong
        )
      ),
      Left(RealtimeEventRejection.Oversized)
    )
    assertEquals(
      RealtimeEventV1.decode(
        new RealtimeWireRecord(
          encoded.key,
          encoded.headers,
          "{".getBytes(java.nio.charset.StandardCharsets.UTF_8),
          70L
        )
      ),
      Left(RealtimeEventRejection.Malformed)
    )
  }

  test("accepts reordered object fields while keeping deterministic identity") {
    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(right(VehicleId.from(fixture.namespace, "vehicle-001"))),
              52.25,
              Some(observedAt)
            )
          )
        )
      )
    ).head
    val encoded = rightEvent(RealtimeEventV1.encode(event))
    val json = parse(
      new String(encoded.value, java.nio.charset.StandardCharsets.UTF_8)
    ).toOption.get
    val reversed = Json.fromJsonObject(
      JsonObject.fromIterable(json.asObject.get.toIterable.toVector.reverse)
    )
    val reorderedBytes =
      reversed.noSpaces.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    val reordered = new RealtimeWireRecord(
      encoded.key,
      encoded.headers,
      reorderedBytes,
      encoded.serializedBytes
    )
    val decoded = rightEvent(RealtimeEventV1.decode(reordered))
    assertEquals(decoded.eventId, event.eventId)
    assertEquals(
      rightEvent(RealtimeEventV1.encode(decoded)).value.toVector,
      encoded.value.toVector
    )
  }

  test(
    "rejects contradictory scope, invalid domain payload, overflow and changed bytes under one event ID"
  ) {
    val event = rightEvent(
      RealtimeEventV1.fromSnapshot(
        vehicleSnapshot(
          Vector(
            positioned(
              Some(right(VehicleId.from(fixture.namespace, "vehicle-001"))),
              52.25,
              Some(observedAt)
            )
          )
        )
      )
    ).head
    val encoded = rightEvent(RealtimeEventV1.encode(event))
    val json = parse(
      new String(encoded.value, java.nio.charset.StandardCharsets.UTF_8)
    ).toOption.get
    val root = json.asObject.get

    def altered(value: Json): RealtimeWireRecord =
      val bytes =
        value.noSpaces.getBytes(java.nio.charset.StandardCharsets.UTF_8)
      val headerBytes = encoded.headers.foldLeft(0L) { (total, header) =>
        total + header.name
          .getBytes(java.nio.charset.StandardCharsets.UTF_8)
          .length + header.value.length + 8L
      }
      new RealtimeWireRecord(
        encoded.key,
        encoded.headers,
        bytes,
        bytes.length.toLong + encoded.key.length + headerBytes + 64L
      )

    val scope = root("scope").get.asObject.get
    val invalidScope = Json.fromJsonObject(
      scope.add("providerId", Json.fromString("other-provider"))
    )
    assertEquals(
      RealtimeEventV1.decode(
        altered(Json.fromJsonObject(root.add("scope", invalidScope)))
      ),
      Left(RealtimeEventRejection.InvalidScope)
    )

    val position = root("payload").get.asObject
      .get("observation")
      .get
      .asObject
      .get("position")
      .get
      .asObject
      .get
    val invalidPosition = Json.fromJsonObject(
      position.add("latitude", Json.fromDoubleOrNull(520.0))
    )
    val observation =
      root("payload").get.asObject.get("observation").get.asObject.get
    val invalidObservation =
      Json.fromJsonObject(observation.add("position", invalidPosition))
    val invalidPayload = Json.fromJsonObject(
      root.add(
        "payload",
        Json.fromJsonObject(
          root("payload").get.asObject.get
            .add("observation", invalidObservation)
        )
      )
    )
    assertEquals(
      RealtimeEventV1.decode(altered(invalidPayload)),
      Left(RealtimeEventRejection.InvalidPayload)
    )

    val changedPayload = Json.fromJsonObject(
      root.add(
        "payload",
        Json.fromJsonObject(
          root("payload").get.asObject.get.add(
            "observation",
            invalidObservation
          )
        )
      )
    )
    assertEquals(
      RealtimeEventV1.decode(altered(changedPayload)),
      Left(RealtimeEventRejection.InvalidPayload)
    )

    val overflowJson = parse(
      new String(encoded.value, java.nio.charset.StandardCharsets.UTF_8)
        .replace(
          "\"stopSequence\":10",
          "\"stopSequence\":999999999999999999999999999999"
        )
    ).toOption.get
    assertEquals(
      RealtimeEventV1.decode(altered(overflowJson)),
      Left(RealtimeEventRejection.Malformed)
    )

    val changedState =
      Json.fromJsonObject(position.add("latitude", Json.fromDoubleOrNull(52.5)))
    val changedObservation =
      Json.fromJsonObject(observation.add("position", changedState))
    val changedEnvelope = Json.fromJsonObject(
      root.add(
        "payload",
        Json.fromJsonObject(
          root("payload").get.asObject.get
            .add("observation", changedObservation)
        )
      )
    )
    assertEquals(
      RealtimeEventV1.decode(altered(changedEnvelope)),
      Left(RealtimeEventRejection.InvalidIdentity)
    )

    assertEquals(
      RealtimeEventV1.decode(
        altered(
          Json.fromJsonObject(root.add("unrecognized", Json.fromBoolean(true)))
        )
      ),
      Left(RealtimeEventRejection.Malformed)
    )
  }

  test(
    "preflights the complete payload, key and headers before returning a snapshot"
  ) {
    val largeText = "x" * (RealtimeEventV1.MaxSerializedMessageBytes - 1024)
    val large = alert(largeText)
    assertEquals(
      RealtimeEventV1.fromSnapshot(alertSnapshot(Vector(large))),
      Left(RealtimeEventRejection.Oversized)
    )
  }

  private final class Fixture(suffix: String):
    val providerId = right(ProviderId.from(suffix))
    val dataset = right(DatasetId.from(providerId, s"$suffix-dataset"))
    val namespace: SourceNamespace = SourceNamespace.forDataset(dataset)
    val vehicleFeed = right(FeedId.from(providerId, s"$suffix-vehicles"))
    val tripFeed = right(FeedId.from(providerId, s"$suffix-trips"))
    val alertFeed = right(FeedId.from(providerId, s"$suffix-alerts"))

    private val allRoles = Set(
      SourceReferenceRole.Agency,
      SourceReferenceRole.Alert,
      SourceReferenceRole.Direction,
      SourceReferenceRole.Route,
      SourceReferenceRole.Stop,
      SourceReferenceRole.Trip,
      SourceReferenceRole.Vehicle
    )
    private val identityScope = right(
      FeedIdentityScope.from(namespace, Set(dataset), allRoles)
    )
    private val datasetDescriptor = right(
      DatasetDescriptor.from(
        dataset,
        Some("test schedule"),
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
          FeedUpdateSemantics.FullOnly
        )
      )

    private val metadata = right(
      ProviderMetadata.from(
        providerId,
        None,
        right(
          ProviderCoverage
            .from(DeclaredCoverage.ProviderWide, DeclaredCoverage.ProviderWide)
        ),
        Vector(datasetDescriptor),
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
        ProviderCertification.Proposed,
        ProviderOperationalState.Healthy
      )
    )

    def snapshotScope(capability: TransitCapability): FeedSnapshotScope =
      val (feedId, expectedKind) = capability match
        case TransitCapability.VehiclePositions =>
          vehicleFeed -> FeedKind.VehiclePositions
        case TransitCapability.TripUpdates   => tripFeed -> FeedKind.TripUpdates
        case TransitCapability.ServiceAlerts =>
          alertFeed -> FeedKind.ServiceAlerts
        case _ => fail(s"unexpected test capability: $capability")
      val authorized = right(
        metadata.admitSourceScope(
          feedId,
          dataset,
          namespace,
          capability,
          purpose = AdmissionPurpose.ControlledValidation
        )
      )
      assertEquals(authorized.capability, capability)
      assertEquals(
        expectedKind,
        capability match
          case TransitCapability.VehiclePositions => FeedKind.VehiclePositions
          case TransitCapability.TripUpdates      => FeedKind.TripUpdates
          case _                                  => FeedKind.ServiceAlerts
      )
      right(FeedSnapshotScope.from(authorized))
