package toolycity.domain

import java.time.{DayOfWeek, Duration, Instant, LocalDate}
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import munit.FunSuite
import scala.compiletime.testing.typeChecks

final class RealtimeSuite extends FunSuite:
  private val providerId = right(ProviderId.from("realtime-test-provider"))
  private val datasetId = right(
    DatasetId.from(providerId, "realtime-test-dataset")
  )
  private val namespace = SourceNamespace.forDataset(datasetId)
  private val feedId = right(FeedId.from(providerId, "positions-feed"))
  private val source = right(RealtimeSourceContext.from(namespace, feedId))
  private val receivedAt = Instant.parse("2026-12-07T10:00:00Z")
  private val observedAt = Instant.parse("2026-12-07T09:50:00Z")
  private val stopId = right(StopId.from(namespace, "stop-001"))
  private val vehicleId = right(VehicleId.from(namespace, "vehicle-001"))

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def metadata(
      identity: ObservationIdentityEvidence =
        ObservationIdentityEvidence.NoStableId,
      observed: Option[Instant] = Some(observedAt),
      unresolved: Option[UnresolvedLocalTimestamp] = None,
      published: Option[Instant] = None,
      received: Instant = receivedAt
  ): ObservationMetadata =
    right(
      ObservationMetadata.from(
        source,
        identity,
        observed,
        unresolved,
        published,
        received
      )
    )

  private def position: GeoPosition =
    GeoPosition
      .from(0.0, 0.0)
      .toEither
      .fold(errors => fail(errors.head.message), identity)

  private lazy val authorizedScope: AuthorizedSourceScope =
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some("Realtime test schedule"),
        SourceFormat.GtfsSchedule,
        None,
        Set.empty
      )
    )
    val identityScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(datasetId),
        Set(
          SourceReferenceRole.Direction,
          SourceReferenceRole.Route,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Vehicle
        )
      )
    )
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(identityScope),
        Vector(capability),
        FeedUpdateSemantics.FullOnly
      )
    )
    val provider = right(
      ProviderMetadata.from(
        providerId,
        None,
        right(
          ProviderCoverage.from(
            DeclaredCoverage.ProviderWide,
            DeclaredCoverage.ProviderWide
          )
        ),
        Vector(dataset),
        Vector(feed),
        ProviderCertification.Proposed,
        ProviderOperationalState.Healthy
      )
    )
    right(
      provider.admitSourceScope(
        feedId,
        datasetId,
        namespace,
        TransitCapability.VehiclePositions
      )
    )

  private lazy val scheduleDate =
    right(ServiceDate.from(LocalDate.parse("2026-12-07")))

  private lazy val staticTrip: Trip =
    val versionId = right(ScheduleVersionId.from(datasetId, "schedule-v1"))
    val scheduleStopTime = right(
      StopTime.from(
        right(StopSequence.from(10)),
        stopId,
        Some(right(ServiceTime.parse("08:00:00"))),
        Some(right(ServiceTime.parse("08:00:00"))),
        None
      )
    )
    right(
      Trip.from(
        right(TripId.from(namespace, "trip-001")),
        versionId,
        right(RouteId.from(namespace, "route-001")),
        right(ServiceId.from(namespace, "weekday")),
        None,
        None,
        None,
        Vector(scheduleStopTime),
        Vector.empty
      )
    )

  private lazy val resolvedTripReference: TripReference =
    val sourceReference = right(
      SourceTripReference.from(
        namespace,
        Some(staticTrip.id),
        Some(staticTrip.routeId),
        None,
        Some(scheduleDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    val scheduleVersion = right(
      ScheduleVersion.from(
        staticTrip.scheduleVersionId,
        None,
        None,
        None,
        None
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
      ServiceCalendar.from(staticTrip.serviceId, Some(weekly), Vector.empty)
    )
    right(
      TripReference.resolved(
        sourceReference,
        staticTrip,
        Some(scheduleVersion),
        Some(calendar)
      )
    )

  private lazy val versionedTrip =
    right(
      VersionedTripReference.from(
        staticTrip.scheduleVersionId,
        staticTrip.id
      )
    )

  test("feed entity IDs remain feed-scoped and are not vehicle IDs") {
    val otherFeed = right(FeedId.from(providerId, "combined-feed"))
    val first = right(FeedEntityId.from(feedId, "entity-001"))
    val second = right(FeedEntityId.from(otherFeed, "entity-001"))
    val authoritative =
      right(SourceObservationId.from(feedId, "observation-001"))

    assertNotEquals(first, second)
    assertNotEquals(first.asInstanceOf[Any], authoritative.asInstanceOf[Any])
    assert(!typeChecks("""
      import toolycity.domain.*
      val entity: FeedEntityId = ???
      val vehicle: VehicleId = entity
    """))
    assert(RealtimeSourceContext.from(namespace, otherFeed).isRight)
  }

  test(
    "observation metadata separates measurement, publication, receipt and unresolved time"
  ) {
    val published = Instant.parse("2026-12-07T09:59:30Z")
    val localTime = right(
      UnresolvedLocalTimestamp.from(
        LocalDateTime.parse("2026-10-25T02:30:00"),
        ZoneId.of("Europe/Warsaw")
      )
    )
    val feedEntity = right(FeedEntityId.from(feedId, "entity-002"))
    val withUnresolvedTime = metadata(
      identity = ObservationIdentityEvidence.NoStableId,
      observed = None,
      unresolved = Some(localTime),
      published = Some(published)
    )

    assertEquals(withUnresolvedTime.observedAt, None)
    assertEquals(withUnresolvedTime.unresolvedObservedAt, Some(localTime))
    assertEquals(withUnresolvedTime.publishedAt, Some(published))
    assertEquals(withUnresolvedTime.receivedAt, receivedAt)
    assert(
      ObservationMetadata
        .from(
          source,
          ObservationIdentityEvidence.NoStableId,
          Some(observedAt),
          Some(localTime),
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      ObservationMetadata
        .from(
          source,
          ObservationIdentityEvidence.AuthoritativeSourceId(
            right(
              SourceObservationId.from(
                right(FeedId.from(providerId, "other-feed")),
                "observation"
              )
            )
          ),
          None,
          None,
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      RealtimeSourceContext
        .from(
          namespace,
          right(FeedId.from(right(ProviderId.from("other-provider")), "feed"))
        )
        .isLeft
    )
  }

  test(
    "positioned and positionless updates have separate shapes and retain measured zero"
  ) {
    val zeroSpeed = right(Speed.fromMetresPerSecond(0.0))
    val positioned = right(
      PositionedVehicleObservation.from(
        metadata(),
        position,
        PositionEvidence.Observed,
        Some(vehicleId),
        None,
        None,
        None,
        Some(zeroSpeed),
        None,
        Some(stopId),
        Some(right(StopSequence.from(10))),
        Some(OccupancyStatus.Empty),
        Some(VehicleStopStatus.Incoming)
      )
    )
    val positionless = right(
      PositionlessVehicleUpdate.from(
        metadata(),
        Some(vehicleId),
        None,
        Some(stopId),
        None,
        Some(OccupancyStatus.Unknown(Some("vendor-code-7"))),
        Some(VehicleStopStatus.Unknown("provider-stop-code-7"))
      )
    )

    assertEquals(positioned.position.latitude.value, 0.0)
    assertEquals(positioned.speed.map(_.metresPerSecond), Some(0.0))
    assertEquals(positioned.occupancy, Some(OccupancyStatus.Empty))
    assertEquals(positioned.stopStatus, Some(VehicleStopStatus.Incoming))
    assertEquals(
      positionless.occupancy,
      Some(OccupancyStatus.Unknown(Some("vendor-code-7")))
    )
    assertEquals(positionless.tripReference, None)
    assertEquals(
      positionless.stopStatus,
      Some(VehicleStopStatus.Unknown("provider-stop-code-7"))
    )
    assert(!typeChecks("""
      import toolycity.domain.*
      val update: PositionlessVehicleUpdate = ???
      update.position
    """))
    assert(
      PositionlessVehicleUpdate
        .from(
          metadata(),
          None,
          None,
          None,
          None,
          None,
          Some(VehicleStopStatus.Unknown(null))
        )
        .isLeft
    )
    val sameEstimate = right(
      PositionedVehicleObservation.from(
        metadata(),
        position,
        PositionEvidence.Estimated,
        Some(vehicleId),
        None,
        None,
        None,
        Some(zeroSpeed),
        None,
        Some(stopId),
        Some(right(StopSequence.from(10))),
        Some(OccupancyStatus.Empty)
      )
    )
    assertEquals(positioned.position, sameEstimate.position)
    assertNotEquals(positioned.positionEvidence, sameEstimate.positionEvidence)
    assert(
      PositionedVehicleObservation
        .from(
          metadata(),
          null,
          PositionEvidence.Observed,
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
        .isLeft
    )
  }

  test(
    "trip updates preserve stop event states, repeated stop IDs and signed delays"
  ) {
    val sequence10 = right(StopSequence.from(10))
    val sequence20 = right(StopSequence.from(20))
    val sequence30 = right(StopSequence.from(30))
    val firstStop =
      right(SourceStopReference.from(Some(stopId), Some(sequence10)))
    val loopStop =
      right(SourceStopReference.from(Some(stopId), Some(sequence20)))
    val nextLoopStop =
      right(SourceStopReference.from(Some(stopId), Some(sequence30)))
    val noData = right(StopTimeUpdate.noData(firstStop))
    val skipped = right(StopTimeUpdate.skipped(loopStop))
    val uncertainty = right(PredictionUncertainty.fromSeconds(0))
    val estimated = right(
      StopTimeEvent.from(
        Some(Instant.parse("2026-12-07T10:05:00Z")),
        Some(TimePrediction.Estimated(Instant.parse("2026-12-07T10:04:30Z"))),
        Some(uncertainty)
      )
    )
    val timed = right(StopTimeUpdate.timed(nextLoopStop, Some(estimated), None))
    val update = right(
      TripUpdate.from(
        metadata(),
        None,
        Some(vehicleId),
        Vector(noData, skipped, timed),
        SourceTripRelationship.Unknown(None)
      )
    )

    assertEquals(noData.kind, StopUpdateKind.NoData)
    assertEquals(skipped.kind, StopUpdateKind.Skipped)
    assertEquals(
      update.stopUpdates.map(_.stop.sequence.map(_.value)),
      Vector(Some(10L), Some(20L), Some(30L))
    )
    assert(
      TripUpdate
        .from(
          metadata(),
          None,
          None,
          Vector(noData, right(StopTimeUpdate.noData(firstStop))),
          SourceTripRelationship.Scheduled
        )
        .isLeft
    )
    assert(SignedDelay.fromSeconds(-90).seconds < 0)
    assertEquals(SignedDelay.fromSeconds(0).seconds, 0L)
    assert(PredictionUncertainty.fromSeconds(-1).isLeft)
    assert(PredictionUncertainty.fromSeconds(0).isRight)
  }

  test("trip update keeps source metadata and calculation time distinct") {
    val calculatedAt = Instant.parse("2026-12-07T09:59:45Z")
    val recordMetadata = metadata(
      identity = ObservationIdentityEvidence.AuthoritativeSourceId(
        right(SourceObservationId.from(feedId, "trip-update-17"))
      ),
      observed = Some(observedAt),
      published = Some(Instant.parse("2026-12-07T09:59:30Z"))
    )
    val update = right(
      TripUpdate.from(
        recordMetadata,
        None,
        None,
        Vector.empty,
        SourceTripRelationship.Unknown(None),
        Some(calculatedAt)
      )
    )

    assertEquals(update.metadata, recordMetadata)
    assertEquals(update.metadata.observedAt, Some(observedAt))
    assertEquals(
      update.metadata.publishedAt,
      Some(Instant.parse("2026-12-07T09:59:30Z"))
    )
    assertEquals(update.metadata.receivedAt, receivedAt)
    assertEquals(update.calculatedAt, Some(calculatedAt))
    assertNotEquals(update.calculatedAt, update.metadata.observedAt)
  }

  test(
    "departure predictions can retain an unresolved delay without a trip match"
  ) {
    val prediction = right(
      DeparturePrediction.from(
        metadata(),
        stopId,
        DepartureEstimate.UnresolvedDelay(SignedDelay.fromSeconds(-120)),
        None,
        None
      )
    )
    val arrival = right(
      ArrivalObservation.from(
        authorizedScope,
        metadata(),
        stopId,
        None,
        None,
        Instant.parse("2026-12-07T09:55:00Z")
      )
    )

    assertEquals(prediction.tripReference, None)
    assertEquals(
      prediction.estimate,
      DepartureEstimate.UnresolvedDelay(SignedDelay.fromSeconds(-120))
    )
    assertEquals(arrival.arrivedAt, Instant.parse("2026-12-07T09:55:00Z"))
    val unrelatedDataset = right(
      DatasetId.from(providerId, "unrelated-schedule")
    )
    val unrelatedStop = right(
      StopId.from(SourceNamespace.forDataset(unrelatedDataset), "stop-001")
    )
    assert(
      ArrivalObservation
        .from(
          authorizedScope,
          metadata(),
          unrelatedStop,
          None,
          None,
          Instant.parse("2026-12-07T09:55:00Z")
        )
        .isLeft
    )
    assertEquals(Evidence.Unavailable, Evidence.Unavailable)
    assertNotEquals(Evidence.Unknown, Evidence.Unavailable)
    assertEquals(Evidence.Observed(0), Evidence.Observed(0))
    assertEquals(Evidence.Scheduled(0), Evidence.Scheduled(0))
    assertEquals(Evidence.Estimated(0), Evidence.Estimated(0))
  }

  test("resolved delays bind to one trip version and ordered stop occurrence") {
    val stopSequence = right(StopSequence.from(10))
    val stopReference =
      right(SourceStopReference.from(Some(stopId), Some(stopSequence)))
    val eventTime = Instant.parse("2026-12-07T08:00:00Z")
    val matchingDelay = right(
      StopTimeEvent.from(
        Some(eventTime),
        Some(
          TimePrediction.DelayFromSchedule(
            SignedDelay.fromSeconds(-30),
            versionedTrip
          )
        ),
        None
      )
    )
    val matchingUpdate = right(
      TripUpdate.from(
        metadata(),
        Some(resolvedTripReference),
        Some(vehicleId),
        Vector(
          right(
            StopTimeUpdate.timed(stopReference, Some(matchingDelay), None)
          )
        ),
        SourceTripRelationship.Scheduled
      )
    )
    val wrongTrip = right(
      VersionedTripReference.from(
        staticTrip.scheduleVersionId,
        right(TripId.from(namespace, "another-trip"))
      )
    )
    val mismatchedDelay = right(
      StopTimeEvent.from(
        Some(eventTime),
        Some(
          TimePrediction.DelayFromSchedule(
            SignedDelay.fromSeconds(0),
            wrongTrip
          )
        ),
        None
      )
    )
    val validStopTimeUpdate = right(
      StopTimeUpdate.timed(stopReference, Some(mismatchedDelay), None)
    )
    val missingBaseTime = right(
      StopTimeEvent.from(
        None,
        Some(
          TimePrediction.DelayFromSchedule(
            SignedDelay.fromSeconds(-30),
            versionedTrip
          )
        ),
        None
      )
    )
    val missingTimeUpdate = right(
      StopTimeUpdate.timed(stopReference, Some(missingBaseTime), None)
    )
    val departure = right(
      DeparturePrediction.from(
        metadata(),
        stopId,
        DepartureEstimate.DelayFromSchedule(
          SignedDelay.fromSeconds(-30),
          versionedTrip
        ),
        Some(vehicleId),
        Some(resolvedTripReference),
        Some(stopSequence)
      )
    )

    assertEquals(matchingUpdate.relationship, SourceTripRelationship.Scheduled)
    assert(
      TripUpdate
        .from(
          metadata(),
          Some(resolvedTripReference),
          Some(vehicleId),
          Vector(validStopTimeUpdate),
          SourceTripRelationship.Scheduled
        )
        .isLeft
    )
    assert(
      TripUpdate
        .from(
          metadata(),
          Some(resolvedTripReference),
          Some(vehicleId),
          Vector(missingTimeUpdate),
          SourceTripRelationship.Scheduled
        )
        .isLeft
    )
    assertEquals(
      departure.stopSequence,
      Some(stopSequence)
    )
    assertEquals(
      SignedDelay.fromSeconds(0).seconds,
      0L
    )
    assertNotEquals(
      SignedDelay.fromSeconds(-30),
      SignedDelay.fromSeconds(0)
    )
  }

  test("trip update relationship and stop sequence order must agree") {
    val sourceHints = right(
      SourceTripReference.from(
        namespace,
        Some(staticTrip.id),
        Some(staticTrip.routeId),
        None,
        Some(scheduleDate),
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    val unresolved = right(
      TripReference.unresolved(
        sourceHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val later = right(
      StopTimeUpdate.noData(
        right(
          SourceStopReference.from(None, Some(right(StopSequence.from(20))))
        )
      )
    )
    val earlier = right(
      StopTimeUpdate.skipped(
        right(
          SourceStopReference.from(None, Some(right(StopSequence.from(10))))
        )
      )
    )
    val repeatedStopLater = right(
      StopTimeUpdate.noData(
        right(
          SourceStopReference.from(
            Some(stopId),
            Some(right(StopSequence.from(20)))
          )
        )
      )
    )

    assert(
      TripUpdate
        .from(
          metadata(),
          Some(unresolved),
          None,
          Vector.empty,
          SourceTripRelationship.Scheduled
        )
        .isLeft
    )
    assert(
      TripUpdate
        .from(
          metadata(),
          None,
          None,
          Vector(later, earlier),
          SourceTripRelationship.Unknown(None)
        )
        .isLeft
    )
    assert(
      TripUpdate
        .from(
          metadata(),
          None,
          None,
          Vector(earlier, repeatedStopLater),
          SourceTripRelationship.Unknown(None)
        )
        .isRight
    )
  }

  test(
    "freshness uses source measurement time and reports future skew separately"
  ) {
    val policy =
      right(FreshnessPolicy.from(Duration.ofMinutes(5), Duration.ofSeconds(30)))
    val reference = Instant.parse("2026-12-07T10:00:00Z")
    val header = Instant.parse("2026-12-07T09:59:30Z")
    val oldMeasurement = metadata(published = Some(header))
    val receivedAgain = metadata(
      published = Some(header),
      received = Instant.parse("2026-12-07T10:04:00Z")
    )

    assertEquals(
      right(Freshness.evaluate(None, reference, policy)),
      FreshnessStatus.UnknownMeasurementTime
    )
    assertEquals(
      right(Freshness.evaluate(Some(observedAt), reference, policy)),
      FreshnessStatus.Stale(Duration.ofMinutes(10))
    )
    assertEquals(
      right(Freshness.evaluate(Some(header), reference, policy)),
      FreshnessStatus.Fresh(Duration.ofSeconds(30))
    )
    assertEquals(
      right(Freshness.evaluate(oldMeasurement.observedAt, reference, policy)),
      FreshnessStatus.Stale(Duration.ofMinutes(10))
    )
    assertEquals(
      right(Freshness.evaluate(oldMeasurement.publishedAt, reference, policy)),
      FreshnessStatus.Fresh(Duration.ofSeconds(30))
    )
    assertEquals(
      right(Freshness.evaluate(receivedAgain.observedAt, reference, policy)),
      FreshnessStatus.Stale(Duration.ofMinutes(10))
    )
    assertEquals(
      right(
        Freshness.evaluate(Some(reference.plusSeconds(15)), reference, policy)
      ),
      FreshnessStatus.FutureWithinTolerance(Duration.ofSeconds(15))
    )
    assertEquals(
      right(
        Freshness.evaluate(Some(reference.plusSeconds(31)), reference, policy)
      ),
      FreshnessStatus.ClockSkewBeyondTolerance(Duration.ofSeconds(31))
    )
    assert(FreshnessPolicy.from(Duration.ofSeconds(-1), Duration.ZERO).isLeft)
  }
