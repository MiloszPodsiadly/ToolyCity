package toolycity.domain

import java.time.{DayOfWeek, LocalDate}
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
      semantics: FrequencySemantics = FrequencySemantics.HeadwayBased,
      frequencyStart: String = "07:00:00",
      frequencyEnd: String = "10:00:00",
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
              right(ServiceTime.parse(frequencyStart)),
              right(ServiceTime.parse(frequencyEnd)),
              900,
              semantics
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
      tripId: Option[TripId] = None,
      includeTripId: Boolean = true,
      date: Option[ServiceDate] = Some(serviceDate),
      start: Option[ServiceTime] = None,
      relationship: SourceTripRelationship = SourceTripRelationship.Scheduled
  ): SourceTripReference =
    right(
      SourceTripReference.from(
        trip.id.namespace,
        if includeTripId then tripId.orElse(Some(trip.id)) else None,
        Some(trip.routeId),
        None,
        date,
        start,
        None,
        None,
        relationship
      )
    )

  private def scheduleVersionFor(trip: Trip): ScheduleVersion =
    right(
      ScheduleVersion.from(
        trip.scheduleVersionId,
        None,
        None,
        None,
        None
      )
    )

  private def calendarFor(trip: Trip): ServiceCalendar =
    val start = right(ServiceDate.from(LocalDate.parse("2026-01-01")))
    val end = right(ServiceDate.from(LocalDate.parse("2027-12-31")))
    val weekly = right(
      WeeklyService.from(start, end, DayOfWeek.values().toSet)
    )
    right(
      ServiceCalendar.from(
        trip.scheduleVersionId,
        trip.serviceId,
        Some(weekly),
        Vector.empty
      )
    )

  private def resolve(
      source: SourceTripReference,
      trip: Trip,
      version: ScheduleVersion = null,
      calendar: ServiceCalendar = null
  ): TripReference =
    val selectedVersion =
      if version == null then scheduleVersionFor(trip) else version
    val selectedCalendar =
      if calendar == null then calendarFor(trip) else calendar
    right(
      TripReference.resolved(
        source,
        trip,
        Some(selectedVersion),
        Some(selectedCalendar)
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

  test("exact frequency occurrences must lie on the declared headway grid") {
    val trip = makeTrip(
      frequency = true,
      semantics = FrequencySemantics.ExactHeadwaySchedule,
      frequencyStart = "08:00:00",
      frequencyEnd = "09:00:00"
    )
    val valid = Vector("08:00:00", "08:15:00", "08:45:00").map(value =>
      right(ServiceTime.parse(value))
    )
    val invalid = Vector("07:59:59", "08:07:00", "09:00:00").map(value =>
      right(ServiceTime.parse(value))
    )

    assert(
      valid.forall(time =>
        TripInstanceKey.from(trip, serviceDate, Some(time)).isRight
      )
    )
    assert(
      invalid.forall(time =>
        TripInstanceKey.from(trip, serviceDate, Some(time)).isLeft
      )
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
    assertEquals(
      resolve(missingDate, trip).status,
      TripReferenceStatus.Unresolved(TripResolutionReason.MissingServiceDate)
    )
    assert(
      resolve(unscheduled, trip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(ambiguous.status.isInstanceOf[TripReferenceStatus.Ambiguous])
    assert(
      resolve(sourceReference(trip, start = Some(scheduledStart)), trip).status
        .isInstanceOf[TripReferenceStatus.Resolved]
    )
  }

  test("a date and route hint alone cannot confirm an arbitrary trip") {
    val trip = makeTrip()
    val indirect = sourceReference(
      trip,
      includeTripId = false,
      start = None
    )

    assert(
      resolve(indirect, trip).status == TripReferenceStatus.Unresolved(
        TripResolutionReason.InsufficientIdentity
      )
    )
  }

  test("resolution requires matching version, calendar and service date") {
    val trip = makeTrip()
    val source = sourceReference(trip)
    val wrongVersion = right(
      ScheduleVersion.from(
        right(ScheduleVersionId.from(datasetId, "schedule-v2")),
        None,
        None,
        None,
        None
      )
    )
    val missingService = right(
      ServiceCalendar.from(
        trip.scheduleVersionId,
        right(ServiceId.from(namespace, "different-service")),
        None,
        Vector.empty
      )
    )
    val inactiveService = right(
      ServiceCalendar.from(
        trip.scheduleVersionId,
        trip.serviceId,
        None,
        Vector.empty
      )
    )
    val outsidePeriod = right(
      ScheduleVersion.from(
        trip.scheduleVersionId,
        None,
        None,
        None,
        Some(
          right(
            EffectivePeriod.from(
              LocalDate.parse("2027-01-01"),
              LocalDate.parse("2027-12-31")
            )
          )
        )
      )
    )

    assert(
      resolve(source, trip, wrongVersion).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(source, trip, calendar = missingService).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(source, trip, calendar = inactiveService).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(source, trip, outsidePeriod).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assertEquals(
      right(TripReference.resolved(source, trip, None, None)).status,
      TripReferenceStatus.Unresolved(
        TripResolutionReason.MissingScheduleEvidence
      )
    )
  }

  test("service calendars are bound to their source schedule version") {
    val versionOneTrip = makeTrip(versionName = "schedule-v1")
    val versionTwoTrip = makeTrip(versionName = "schedule-v2")
    val monday = serviceDate
    val tuesday = right(ServiceDate.from(LocalDate.parse("2026-12-08")))
    val calendarRangeStart =
      right(ServiceDate.from(LocalDate.parse("2026-12-01")))
    val calendarRangeEnd =
      right(ServiceDate.from(LocalDate.parse("2026-12-31")))
    val mondayService = right(
      WeeklyService.from(
        calendarRangeStart,
        calendarRangeEnd,
        Set(DayOfWeek.MONDAY)
      )
    )
    val tuesdayService = right(
      WeeklyService.from(
        calendarRangeStart,
        calendarRangeEnd,
        Set(DayOfWeek.TUESDAY)
      )
    )
    val mondayAddition = right(
      ServiceExceptionDate.from(monday, ServiceException.Added)
    )
    val versionOneCalendar = right(
      ServiceCalendar.from(
        versionOneTrip.scheduleVersionId,
        versionOneTrip.serviceId,
        Some(mondayService),
        Vector.empty
      )
    )
    val versionTwoCalendar = right(
      ServiceCalendar.from(
        versionTwoTrip.scheduleVersionId,
        versionTwoTrip.serviceId,
        Some(tuesdayService),
        Vector(mondayAddition)
      )
    )
    val versionTwo = scheduleVersionFor(versionTwoTrip)
    val versionOne = scheduleVersionFor(versionOneTrip)
    val versionTwoSource = sourceReference(versionTwoTrip, date = Some(monday))
    val versionOneSource = sourceReference(versionOneTrip, date = Some(monday))
    val wrongDataset = right(DatasetId.from(providerId, "other-dataset"))
    val wrongDatasetService = right(
      ServiceId.from(SourceNamespace.forDataset(wrongDataset), "service-01")
    )

    assert(
      versionOneCalendar.runsOn(monday) &&
        !versionOneCalendar.runsOn(tuesday) &&
        versionTwoCalendar.runsOn(monday) &&
        versionTwoCalendar.runsOn(tuesday)
    )
    assert(
      resolve(
        versionTwoSource,
        versionTwoTrip,
        versionTwo,
        versionTwoCalendar
      ).status.isInstanceOf[TripReferenceStatus.Resolved]
    )
    assert(
      resolve(
        versionTwoSource,
        versionTwoTrip,
        versionTwo,
        versionOneCalendar
      ).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(
        versionOneSource,
        versionOneTrip,
        versionOne,
        versionTwoCalendar
      ).status.isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      ServiceCalendar
        .from(
          versionTwoTrip.scheduleVersionId,
          wrongDatasetService,
          None,
          Vector.empty
        )
        .isLeft
    )
    val removedMonday = right(
      ServiceExceptionDate.from(monday, ServiceException.Removed)
    )
    val removedCalendar = right(
      ServiceCalendar.from(
        versionTwoTrip.scheduleVersionId,
        versionTwoTrip.serviceId,
        Some(tuesdayService),
        Vector(removedMonday)
      )
    )
    assert(
      resolve(
        versionTwoSource,
        versionTwoTrip,
        versionTwo,
        removedCalendar
      ).status.isInstanceOf[TripReferenceStatus.Unresolved]
    )
    val exceptionOnlyCalendar = right(
      ServiceCalendar.from(
        versionTwoTrip.scheduleVersionId,
        versionTwoTrip.serviceId,
        None,
        Vector(mondayAddition)
      )
    )
    assert(
      resolve(
        versionTwoSource,
        versionTwoTrip,
        versionTwo,
        exceptionOnlyCalendar
      ).status.isInstanceOf[TripReferenceStatus.Resolved]
    )
  }

  test("scheduled and unscheduled relationships follow the matched window") {
    val headwayTrip = makeTrip(frequency = true)
    val occurrenceStart = right(ServiceTime.parse("08:07:00"))
    val scheduled = sourceReference(
      headwayTrip,
      start = Some(occurrenceStart),
      relationship = SourceTripRelationship.Scheduled
    )
    val unscheduled = sourceReference(
      headwayTrip,
      start = Some(occurrenceStart),
      relationship = SourceTripRelationship.Unscheduled
    )
    val exactTrip = makeTrip(
      frequency = true,
      semantics = FrequencySemantics.ExactHeadwaySchedule
    )
    val exactUnscheduled = sourceReference(
      exactTrip,
      start = Some(right(ServiceTime.parse("08:15:00"))),
      relationship = SourceTripRelationship.Unscheduled
    )

    assert(
      resolve(scheduled, headwayTrip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(unscheduled, headwayTrip).status
        .isInstanceOf[TripReferenceStatus.Resolved]
    )
    assert(
      resolve(exactUnscheduled, exactTrip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
  }

  test("new-trip relationships remain separate from their template identity") {
    val trip = makeTrip()
    val duplicateId = right(TripId.from(namespace, "duplicate-01"))
    val duplicate = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Duplicated,
        Some(duplicateId),
        Some(serviceDate),
        Some(right(ServiceTime.parse("10:15:00")))
      )
    )
    val replacement = sourceReference(
      trip,
      relationship = SourceTripRelationship.Replacement
    )
    val newTrip = sourceReference(
      trip,
      relationship = SourceTripRelationship.New
    )
    val addedTrip = sourceReference(
      trip,
      relationship = SourceTripRelationship.Added
    )
    val unknownRelationship = sourceReference(
      trip,
      relationship = SourceTripRelationship.Unknown(Some("FUTURE_CODE"))
    )
    val canceled = sourceReference(
      trip,
      relationship = SourceTripRelationship.Canceled
    )
    val deleted = sourceReference(
      trip,
      relationship = SourceTripRelationship.Deleted
    )

    assertEquals(duplicate.tripId, Some(trip.id))
    assertEquals(duplicate.newOccurrenceTripId, Some(duplicateId))
    assertEquals(duplicate.newOccurrenceServiceDate, Some(serviceDate))
    assert(
      resolve(duplicate, trip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(replacement, trip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(newTrip, trip).status.isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assert(
      resolve(addedTrip, trip).status
        .isInstanceOf[TripReferenceStatus.Unresolved]
    )
    assertEquals(
      unknownRelationship.relationship,
      SourceTripRelationship.Unknown(Some("FUTURE_CODE"))
    )
    assert(
      resolve(canceled, trip).status.isInstanceOf[TripReferenceStatus.Resolved]
    )
    assert(
      resolve(deleted, trip).status.isInstanceOf[TripReferenceStatus.Resolved]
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
