package toolycity.domain

import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneId
import munit.FunSuite
import scala.compiletime.testing.typeChecks

final class CrossSourceContractSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val providerId = right(ProviderId.from("cross-source-test-provider"))
  private val datasetA = right(DatasetId.from(providerId, "dataset-A"))
  private val datasetM = right(DatasetId.from(providerId, "dataset-M"))
  private val datasetT = right(DatasetId.from(providerId, "dataset-T"))
  private val authority = right(
    IdentityAuthorityId.from(providerId, "shared-test-authority")
  )
  private val realtimeNamespace =
    SourceNamespace.forIdentityAuthority(authority)
  private val observedAt = Instant.parse("2026-12-07T10:00:00Z")
  private val receivedAt = Instant.parse("2026-12-07T10:00:15Z")

  test(
    "companion Krakow datasets retain independent route trip and stop identity"
  ) {
    val namespaces =
      Vector(datasetA, datasetM, datasetT).map(SourceNamespace.forDataset)
    val routes =
      namespaces.map(namespace => right(RouteId.from(namespace, "001")))
    val trips =
      namespaces.map(namespace => right(TripId.from(namespace, "001")))
    val stops =
      namespaces.map(namespace => right(StopId.from(namespace, "001")))

    assertEquals(routes.map(_.value), Vector("001", "001", "001"))
    assertEquals(routes.distinct.size, 3)
    assertEquals(trips.distinct.size, 3)
    assertEquals(stops.distinct.size, 3)
    assertNotEquals(routes.head.asInstanceOf[Any], trips.head.asInstanceOf[Any])
  }

  test(
    "Warsaw style vehicle data preserves display references and unresolved time"
  ) {
    val feedId = right(FeedId.from(providerId, "json-gps"))
    val source = right(
      RealtimeSourceContext.from(datasetA, realtimeNamespace, feedId)
    )
    val localTime = right(
      UnresolvedLocalTimestamp.from(
        LocalDateTime.parse("2026-10-25T02:30:00"),
        ZoneId.of("Europe/Warsaw")
      )
    )
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        Some(localTime),
        None,
        receivedAt
      )
    )
    val routeLabel = right(SourceReferenceValue.from("17"))
    val fleetNumber = right(SourceReferenceValue.from("01758"))
    val vehicleLabel = right(SourceReferenceValue.from("vehicle-display-label"))
    val brigade = right(SourceReferenceValue.from("08"))
    val tripHints = right(
      SourceTripReference.from(
        realtimeNamespace,
        None,
        None,
        Some(routeLabel),
        None,
        None,
        None,
        Some(brigade),
        SourceTripRelationship.Unknown(None)
      )
    )
    val unresolvedTrip = right(
      TripReference.unresolved(
        tripHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val position = right(
      GeoPosition.from(52.2297, 21.0122).toEither.left.map(_.head)
    )
    val observation = right(
      PositionedVehicleObservation.from(
        metadata,
        position,
        PositionEvidence.Observed,
        None,
        Some(unresolvedTrip),
        Some(vehicleLabel),
        Some(fleetNumber),
        None,
        None,
        None,
        None,
        None
      )
    )

    assertEquals(observation.vehicleId, None)
    assertEquals(observation.label, Some(vehicleLabel))
    assertEquals(observation.fleetNumber, Some(fleetNumber))
    assertEquals(unresolvedTrip.source.routeLabel, Some(routeLabel))
    assertEquals(unresolvedTrip.source.blockOrBrigade, Some(brigade))
    assertEquals(
      unresolvedTrip.status,
      TripReferenceStatus.Unresolved(TripResolutionReason.InsufficientIdentity)
    )
    assertEquals(observation.metadata.observedAt, None)
    assertEquals(observation.metadata.unresolvedObservedAt, Some(localTime))
    assert(localTime.resolveWith(null).isLeft)
  }

  test(
    "stop departure estimates remain useful without a resolved trip or actual arrival"
  ) {
    val scheduleNamespace = SourceNamespace.forDataset(datasetA)
    val stopId = right(StopId.from(scheduleNamespace, "stop-1"))
    val feedId = right(FeedId.from(providerId, "estimated-departures"))
    val source =
      right(RealtimeSourceContext.from(datasetA, scheduleNamespace, feedId))
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )
    val prediction = right(
      DeparturePrediction.from(
        metadata,
        stopId,
        DepartureEstimate.UnresolvedDelay(SignedDelay.fromSeconds(-90)),
        None,
        None
      )
    )

    assertEquals(prediction.tripReference, None)
    assertEquals(prediction.metadata.observedAt, None)
    assertEquals(
      prediction.estimate,
      DepartureEstimate.UnresolvedDelay(SignedDelay.fromSeconds(-90))
    )
    assert(
      !typeChecks("""
        import toolycity.domain.*
        val prediction: DeparturePrediction = ???
        val actualArrival: ArrivalObservation = prediction
      """)
    )
  }

  test(
    "future Poznan schedule versions do not change existing trip occurrence bindings"
  ) {
    val currentVersionId = right(ScheduleVersionId.from(datasetA, "current"))
    val futureVersionId = right(ScheduleVersionId.from(datasetA, "future"))
    val currentPeriod = right(
      EffectivePeriod.from(
        LocalDate.parse("2026-01-01"),
        LocalDate.parse("2026-12-31")
      )
    )
    val futurePeriod = right(
      EffectivePeriod.from(
        LocalDate.parse("2027-01-01"),
        LocalDate.parse("2027-12-31")
      )
    )
    val currentVersion = right(
      ScheduleVersion.from(
        currentVersionId,
        Some("current"),
        None,
        Some(observedAt),
        Some(currentPeriod)
      )
    )
    val futureVersion = right(
      ScheduleVersion.from(
        futureVersionId,
        Some("future"),
        None,
        Some(receivedAt),
        Some(futurePeriod)
      )
    )
    val namespace = SourceNamespace.forDataset(datasetA)
    val routeId = right(RouteId.from(namespace, "route-1"))
    val serviceId = right(ServiceId.from(namespace, "weekday"))
    val tripId = right(TripId.from(namespace, "trip-1"))
    val stopId = right(StopId.from(namespace, "stop-1"))
    val scheduledTime = right(ServiceTime.parse("08:00:00"))
    val stopTime = right(
      StopTime.from(
        right(StopSequence.from(10)),
        stopId,
        Some(scheduledTime),
        Some(scheduledTime),
        None
      )
    )
    val currentTrip = right(
      Trip.from(
        tripId,
        currentVersion.id,
        routeId,
        serviceId,
        None,
        None,
        None,
        Vector(stopTime),
        Vector.empty
      )
    )
    val occurrence = right(
      TripInstanceKey.from(
        currentTrip,
        right(ServiceDate.from(LocalDate.parse("2026-12-07"))),
        None
      )
    )

    assert(
      futureVersion.effectivePeriod.exists(
        _.start.isAfter(currentVersion.effectivePeriod.get.end)
      )
    )
    assertEquals(occurrence.trip.scheduleVersionId, currentVersion.id)
    assertNotEquals(currentVersion.id, futureVersion.id)
  }

  test(
    "GZM style network spans cities while operators keep independent identities"
  ) {
    val regionId = right(RegionId.from("metropolitan-region"))
    val networkId = right(NetworkId.from("metropolitan-network"))
    val cityA = right(City.from(right(CityId.from("city-a")), regionId, None))
    val cityB = right(City.from(right(CityId.from("city-b")), regionId, None))
    val operatorA = right(OperatorId.from(realtimeNamespace, "operator-a"))
    val operatorB = right(OperatorId.from(realtimeNamespace, "operator-b"))
    val links = Vector(
      right(NetworkCity.from(networkId, cityA.id)),
      right(NetworkCity.from(networkId, cityB.id))
    )
    val operators = Vector(
      right(NetworkOperator.from(networkId, operatorA)),
      right(NetworkOperator.from(networkId, operatorB))
    )

    assertEquals(links.map(_.cityId).toSet, Set(cityA.id, cityB.id))
    assertEquals(operators.map(_.operatorId).toSet, Set(operatorA, operatorB))
  }
