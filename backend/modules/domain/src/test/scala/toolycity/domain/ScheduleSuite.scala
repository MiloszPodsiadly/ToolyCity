package toolycity.domain

import java.time.Instant
import java.time.LocalDate
import munit.FunSuite

final class ScheduleSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val providerId = right(ProviderId.from("test-provider"))
  private val datasetId = right(
    DatasetId.from(providerId, "test-static-dataset")
  )
  private val namespace = SourceNamespace.forDataset(datasetId)
  private val versionId = right(
    ScheduleVersionId.from(datasetId, "published-2028")
  )
  private val routeId = right(RouteId.from(namespace, "route-01"))
  private val serviceId = right(ServiceId.from(namespace, "weekday"))
  private val tripId = right(TripId.from(namespace, "trip-01"))

  private def stopTime(
      sequence: Long,
      stopValue: String,
      arrivalSeconds: Option[Long],
      departureSeconds: Option[Long]
  ): StopTime =
    val stopId = right(StopId.from(namespace, stopValue))
    val stopSequence = right(StopSequence.from(sequence))
    val arrival =
      arrivalSeconds.map(seconds => right(ServiceTime.fromSeconds(seconds)))
    val departure =
      departureSeconds.map(seconds => right(ServiceTime.fromSeconds(seconds)))
    right(StopTime.from(stopSequence, stopId, arrival, departure, None))

  private def trip(
      stopTimes: Vector[StopTime],
      windows: Vector[FrequencyWindow] = Vector.empty,
      route: RouteId = routeId,
      service: ServiceId = serviceId,
      version: ScheduleVersionId = versionId,
      shape: Option[ShapeId] = None
  ): Either[DomainError, Trip] =
    Trip.from(
      tripId,
      version,
      route,
      service,
      None,
      None,
      shape,
      stopTimes,
      windows
    )

  test("service time parses extended hours and renders a canonical value") {
    val time = right(ServiceTime.parse("025:10:30"))
    assertEquals(time.seconds, 90630L)
    assertEquals(time.render, "25:10:30")
    assertEquals(right(ServiceTime.parse("0:00:00")).render, "0:00:00")
    assert(right(ServiceTime.fromSeconds(Long.MaxValue)).render.nonEmpty)
    assert(ServiceTime.fromSeconds(-1).isLeft)
    assert(ServiceTime.parse("25:60:00").isLeft)
    assert(ServiceTime.parse("-1:00:00").isLeft)
    assert(ServiceTime.parse("1:02").isLeft)
    assert(ServiceTime.parse("1:2:3").isLeft)
    assert(ServiceTime.parse("1:02:03.5").isLeft)
    assert(ServiceTime.parse("2562047788015216:00:00").isLeft)
  }

  test(
    "sparse stop sequences, repeated stops and unknown intermediate times are valid"
  ) {
    val loop = Vector(
      stopTime(10, "stop-A", Some(85800L), Some(85860L)),
      stopTime(30, "stop-B", None, None),
      stopTime(80, "stop-A", Some(87000L), None)
    )

    assert(trip(loop).isRight)
  }

  test(
    "trip validation rejects repeated sequence values and reversed known times"
  ) {
    assert(
      trip(
        Vector(
          stopTime(10, "stop-A", None, None),
          stopTime(10, "stop-B", None, None)
        )
      ).isLeft
    )
    val reversedAtStop = StopTime.from(
      right(StopSequence.from(20)),
      right(StopId.from(namespace, "stop-A")),
      Some(right(ServiceTime.fromSeconds(100L))),
      Some(right(ServiceTime.fromSeconds(90L))),
      None
    )
    assert(reversedAtStop.isLeft)
    assert(
      trip(
        Vector(
          stopTime(10, "stop-A", None, Some(100L)),
          stopTime(20, "stop-B", Some(90L), None)
        )
      ).isLeft
    )
  }

  test("trip references must belong to the schedule version dataset") {
    val foreignDataset =
      right(DatasetId.from(providerId, "another-static-dataset"))
    val foreignNamespace = SourceNamespace.forDataset(foreignDataset)
    val foreignRoute = right(RouteId.from(foreignNamespace, "route-01"))
    val foreignShape = right(ShapeId.from(foreignNamespace, "shape-01"))

    assert(
      trip(
        Vector(stopTime(10, "stop-A", None, None)),
        route = foreignRoute
      ).isLeft
    )
    assert(
      trip(
        Vector(stopTime(10, "stop-A", None, None)),
        shape = Some(foreignShape)
      ).isLeft
    )
  }

  test(
    "frequency windows require positive headway and may touch without overlapping"
  ) {
    val first = right(
      FrequencyWindow.from(
        right(ServiceTime.fromSeconds(0)),
        right(ServiceTime.fromSeconds(1800)),
        600,
        FrequencySemantics.HeadwayBased
      )
    )
    val adjacent = right(
      FrequencyWindow.from(
        right(ServiceTime.fromSeconds(1800)),
        right(ServiceTime.fromSeconds(3600)),
        900,
        FrequencySemantics.ExactHeadwaySchedule
      )
    )
    val overlapping = right(
      FrequencyWindow.from(
        right(ServiceTime.fromSeconds(1700)),
        right(ServiceTime.fromSeconds(3600)),
        900,
        FrequencySemantics.HeadwayBased
      )
    )

    assert(
      trip(
        Vector(stopTime(10, "stop-A", None, None)),
        Vector(first, adjacent)
      ).isRight
    )
    assert(
      trip(
        Vector(stopTime(10, "stop-A", None, None)),
        Vector(first, overlapping)
      ).isLeft
    )
    assert(
      FrequencyWindow
        .from(
          right(ServiceTime.fromSeconds(0)),
          right(ServiceTime.fromSeconds(10)),
          0,
          FrequencySemantics.HeadwayBased
        )
        .isLeft
    )
  }

  test("effective period remains separate from retrieval time and activation") {
    val period = right(
      EffectivePeriod.from(
        LocalDate.parse("2028-01-01"),
        LocalDate.parse("2028-12-31")
      )
    )
    val retrieved = Instant.parse("2027-12-15T10:00:00Z")
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some("published label"),
        Some(Instant.parse("2027-12-10T10:00:00Z")),
        Some(retrieved),
        Some(period)
      )
    )

    assertEquals(version.datasetId, datasetId)
    assertEquals(
      version.effectivePeriod.map(_.start),
      Some(LocalDate.parse("2028-01-01"))
    )
    assertEquals(version.retrievedAt, Some(retrieved))
  }

  test(
    "network catalog keeps city, agency and operator relationships explicit"
  ) {
    val region = right(RegionId.from("test-region"))
    val cityA = right(CityId.from("test-city-a"))
    val cityB = right(CityId.from("test-city-b"))
    val network = right(NetworkId.from("test-network"))
    val operatorA = right(OperatorId.from(namespace, "test-operator-a"))
    val operatorB = right(OperatorId.from(namespace, "test-operator-b"))
    val agency = right(AgencyId.from(namespace, "test-agency"))

    val cities = Vector(
      right(City.from(cityA, region, Some("City A"))),
      right(City.from(cityB, region, Some("City B")))
    )
    val coverage = cities.map(city => right(NetworkCity.from(network, city.id)))
    val operators = Vector(
      right(Operator.from(operatorA, Some("Operator A"))),
      right(Operator.from(operatorB, Some("Operator B")))
    )
    val participation =
      operators.map(operator =>
        right(NetworkOperator.from(network, operator.id))
      )

    assertEquals(coverage.map(_.cityId).toSet, Set(cityA, cityB))
    assertEquals(
      participation.map(_.operatorId).toSet,
      Set(operatorA, operatorB)
    )
    assertEquals(
      right(ProviderNetwork.from(providerId, network)).networkId,
      network
    )
    assert(Region.from(region, null).isLeft)
    assert(
      StopArea
        .from(right(StopAreaId.from(namespace, "area-1")), None, null)
        .isLeft
    )
  }
