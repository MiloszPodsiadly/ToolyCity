package toolycity.domain

import java.time.LocalDate
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

final class TripInstanceSuite extends ScalaCheckSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val providerId = right(ProviderId.from("trip-key-test-provider"))
  private val datasetId = right(
    DatasetId.from(providerId, "trip-key-test-dataset")
  )
  private val namespace = SourceNamespace.forDataset(datasetId)
  private val routeId = right(RouteId.from(namespace, "route-01"))
  private val serviceId = right(ServiceId.from(namespace, "service-01"))
  private val serviceDate = right(
    ServiceDate.from(LocalDate.parse("2026-12-07"))
  )
  private val scheduledStart = right(ServiceTime.parse("08:00:00"))

  private def makeTrip(
      tripName: String = "trip-01",
      versionName: String = "schedule-v1",
      dataset: DatasetId = datasetId,
      frequency: Boolean = false,
      firstDeparture: Option[ServiceTime] = Some(scheduledStart),
      secondArrival: Option[ServiceTime] = Some(
        right(ServiceTime.parse("09:00:00"))
      )
  ): Trip =
    val sourceNamespace = SourceNamespace.forDataset(dataset)
    val versionId = right(ScheduleVersionId.from(dataset, versionName))
    val tripId = right(TripId.from(sourceNamespace, tripName))
    val route = right(RouteId.from(sourceNamespace, "route-01"))
    val service = right(ServiceId.from(sourceNamespace, "service-01"))
    val firstStop = right(StopId.from(sourceNamespace, "stop-01"))
    val secondStop = right(StopId.from(sourceNamespace, "stop-02"))
    val firstTime = right(
      StopTime.from(
        right(StopSequence.from(10)),
        firstStop,
        firstDeparture,
        firstDeparture,
        None
      )
    )
    val secondTime = right(
      StopTime.from(
        right(StopSequence.from(40)),
        secondStop,
        secondArrival,
        secondArrival,
        None
      )
    )
    val windows =
      if frequency then
        Vector(
          right(
            FrequencyWindow.from(
              right(ServiceTime.parse("07:00:00")),
              right(ServiceTime.parse("10:00:00")),
              900,
              FrequencySemantics.HeadwayBased
            )
          )
        )
      else Vector.empty

    right(
      Trip.from(
        tripId,
        versionId,
        route,
        service,
        None,
        None,
        None,
        Vector(firstTime, secondTime),
        windows
      )
    )

  private def sourceReference(
      trip: Trip,
      date: Option[ServiceDate] = Some(serviceDate),
      start: Option[ServiceTime] = None,
      relationship: SourceTripRelationship = SourceTripRelationship.Scheduled
  ): SourceTripReference =
    right(
      SourceTripReference.from(
        trip.id.namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        date,
        start,
        None,
        None,
        relationship
      )
    )

  test("a confirmed fixed-trip start normalizes to its scheduled occurrence") {
    val trip = makeTrip()
    val withoutStart = right(TripInstanceKey.from(trip, serviceDate, None))
    val withMatchingStart =
      right(TripInstanceKey.from(trip, serviceDate, Some(scheduledStart)))
    val conflictingStart = right(ServiceTime.parse("08:05:00"))

    assertEquals(withoutStart, withMatchingStart)
    assert(
      TripInstanceKey.from(trip, serviceDate, Some(conflictingStart)).isLeft
    )
  }

  test(
    "frequency runs require a start within a declared window and distinguish occurrences"
  ) {
    val trip = makeTrip(frequency = true)
    val first = right(ServiceTime.parse("08:00:00"))
    val second = right(ServiceTime.parse("08:15:00"))
    val outside = right(ServiceTime.parse("10:00:00"))

    assert(TripInstanceKey.from(trip, serviceDate, None).isLeft)
    assert(TripInstanceKey.from(trip, serviceDate, Some(outside)).isLeft)
    assertNotEquals(
      right(TripInstanceKey.from(trip, serviceDate, Some(first))),
      right(TripInstanceKey.from(trip, serviceDate, Some(second)))
    )
  }

  test(
    "service date, dataset and schedule version distinguish trip instances"
  ) {
    val trip = makeTrip()
    val first = right(TripInstanceKey.from(trip, serviceDate, None))
    val anotherDate = right(ServiceDate.from(LocalDate.parse("2026-12-08")))
    val anotherVersionTrip = makeTrip(versionName = "schedule-v2")
    val anotherDataset = right(DatasetId.from(providerId, "other-dataset"))
    val otherDatasetTrip = makeTrip(dataset = anotherDataset)

    assertNotEquals(first, right(TripInstanceKey.from(trip, anotherDate, None)))
    assertNotEquals(
      first,
      right(TripInstanceKey.from(anotherVersionTrip, serviceDate, None))
    )
    assertNotEquals(
      first,
      right(TripInstanceKey.from(otherDatasetTrip, serviceDate, None))
    )
  }

  test("overnight stops retain the supplied service date") {
    val trip = makeTrip(
      firstDeparture = Some(right(ServiceTime.parse("23:30:00"))),
      secondArrival = Some(right(ServiceTime.parse("25:10:00")))
    )
    val key = right(TripInstanceKey.from(trip, serviceDate, None))

    assertEquals(key.serviceDate, serviceDate)
    assertEquals(key.occurrence, TripOccurrence.Scheduled)
  }

  test("source trip references keep partial and unscheduled states separate") {
    val trip = makeTrip()
    val missingDate = sourceReference(trip, date = None)
    val unknown = right(
      TripReference.unresolved(
        missingDate,
        TripResolutionReason.MissingServiceDate
      )
    )
    val unscheduled =
      sourceReference(trip, relationship = SourceTripRelationship.Unscheduled)
    val ambiguous = right(
      TripReference.ambiguous(
        sourceReference(trip),
        TripResolutionReason.MultipleMatchingTrips,
        candidatesAtLeast = 2
      )
    )

    assert(unknown.status.isInstanceOf[TripReferenceStatus.Unresolved])
    assert(TripReference.resolved(missingDate, trip).isLeft)
    assert(TripReference.resolved(unscheduled, trip).isLeft)
    assert(ambiguous.status.isInstanceOf[TripReferenceStatus.Ambiguous])
    assert(
      TripReference
        .resolved(
          sourceReference(trip, start = Some(scheduledStart)),
          trip
        )
        .isRight
    )
  }

  property("trip instance keys obey composite equality and hash contracts") {
    forAll(Gen.choose(7 * 3600L, 9 * 3600L)) { offset =>
      val trip = makeTrip(frequency = true)
      val time = right(ServiceTime.fromSeconds(offset))
      val first = right(TripInstanceKey.from(trip, serviceDate, Some(time)))
      val second = right(TripInstanceKey.from(trip, serviceDate, Some(time)))
      assertEquals(first, second)
      assertEquals(first.hashCode(), second.hashCode())
    }
  }
