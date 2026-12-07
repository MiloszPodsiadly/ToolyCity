package toolycity.domain

import java.time.DayOfWeek
import java.time.Instant
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

final class ServiceCalendarSuite extends ScalaCheckSuite:
  private val warsaw = ZoneId.of("Europe/Warsaw")

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def serviceDate(value: String): ServiceDate =
    right(ServiceDate.from(LocalDate.parse(value)))

  private def scheduleVersionId(datasetId: DatasetId): ScheduleVersionId =
    right(ScheduleVersionId.from(datasetId, "calendar-test-v1"))

  private def instantFor(date: String, time: String): Instant =
    right(
      ServiceDay
        .from(serviceDate(date), warsaw)
        .flatMap(_.instantFor(right(ServiceTime.parse(time))))
    )

  test("Warsaw service day uses the local-noon anchor and elapsed offsets") {
    assertEquals(
      instantFor("2026-12-07", "00:00:00"),
      Instant.parse("2026-12-06T23:00:00Z")
    )
    assertEquals(
      instantFor("2026-12-07", "25:15:00"),
      Instant.parse("2026-12-08T00:15:00Z")
    )
    assertEquals(
      instantFor("2026-03-29", "00:00:00"),
      Instant.parse("2026-03-28T22:00:00Z")
    )
    assertEquals(
      instantFor("2026-03-29", "02:00:00"),
      Instant.parse("2026-03-29T00:00:00Z")
    )
    assertEquals(
      instantFor("2026-10-25", "00:00:00"),
      Instant.parse("2026-10-24T23:00:00Z")
    )
    assertEquals(
      instantFor("2026-10-25", "02:00:00"),
      Instant.parse("2026-10-25T01:00:00Z")
    )
  }

  test(
    "service offsets remain monotonic across Warsaw daylight-saving changes"
  ) {
    val offsets = Vector("00:00:00", "01:00:00", "02:00:00", "03:00:00")
    val spring = offsets.map(time => instantFor("2026-03-29", time))
    val autumn = offsets.map(time => instantFor("2026-10-25", time))

    assert(spring.sliding(2).forall {
      case Vector(first, second) => first.isBefore(second); case _ => true
    })
    assert(autumn.sliding(2).forall {
      case Vector(first, second) => first.isBefore(second); case _ => true
    })
  }

  test("UTC and Warsaw service days use explicit time zones") {
    val date = serviceDate("2026-12-07")
    val midnight = right(ServiceTime.fromSeconds(0))
    val utc = right(ServiceDay.from(date, ZoneOffset.UTC)).instantFor(midnight)
    val warsawInstant =
      right(ServiceDay.from(date, warsaw)).instantFor(midnight)

    assertEquals(utc, Right(Instant.parse("2026-12-07T00:00:00Z")))
    assertEquals(warsawInstant, Right(Instant.parse("2026-12-06T23:00:00Z")))
    assert(ServiceDay.from(date, null).isLeft)
    assert(
      right(ServiceDay.from(date, ZoneOffset.UTC))
        .instantFor(right(ServiceTime.fromSeconds(Long.MaxValue)))
        .isLeft
    )
  }

  test("service dates validate calendar dates including leap days") {
    assertEquals(
      right(ServiceDate.from(2024, 2, 29)).value,
      LocalDate.parse("2024-02-29")
    )
    assert(ServiceDate.from(2025, 2, 29).isLeft)
    assert(ServiceDate.from(null).isLeft)
  }

  test("unresolved local timestamps require an explicit valid offset") {
    val gap = right(
      UnresolvedLocalTimestamp.from(
        LocalDateTime.parse("2026-03-29T02:30:00"),
        warsaw
      )
    )
    val overlap = right(
      UnresolvedLocalTimestamp.from(
        LocalDateTime.parse("2026-10-25T02:30:00"),
        warsaw
      )
    )

    assertEquals(
      gap.resolveWith(ZoneOffset.ofHours(1)),
      Left(
        InvalidLocalWallClockTime(LocalWallClockProblem.NonexistentLocalTime)
      )
    )
    assert(overlap.resolveWith(ZoneOffset.ofHours(3)).isLeft)
    val summerOffset = right(overlap.resolveWith(ZoneOffset.ofHours(2)))
    val winterOffset = right(overlap.resolveWith(ZoneOffset.ofHours(1)))
    assertNotEquals(summerOffset, winterOffset)
  }

  test(
    "weekly calendars use inclusive bounds and exceptions override the base"
  ) {
    val provider = right(ProviderId.from("calendar-test-provider"))
    val dataset = right(DatasetId.from(provider, "calendar-test-dataset"))
    val serviceId =
      right(ServiceId.from(SourceNamespace.forDataset(dataset), "service-1"))
    val weekly = right(
      WeeklyService.from(
        serviceDate("2026-12-07"),
        serviceDate("2026-12-11"),
        Set(
          DayOfWeek.MONDAY,
          DayOfWeek.TUESDAY,
          DayOfWeek.WEDNESDAY,
          DayOfWeek.THURSDAY,
          DayOfWeek.FRIDAY
        )
      )
    )
    val additions = right(
      ServiceExceptionDate.from(
        serviceDate("2026-12-13"),
        ServiceException.Added
      )
    )
    val removal = right(
      ServiceExceptionDate.from(
        serviceDate("2026-12-08"),
        ServiceException.Removed
      )
    )
    val calendar = right(
      ServiceCalendar.from(
        scheduleVersionId(dataset),
        serviceId,
        Some(weekly),
        Vector(additions, removal)
      )
    )

    assert(calendar.runsOn(serviceDate("2026-12-07")))
    assert(!calendar.runsOn(serviceDate("2026-12-08")))
    assert(calendar.runsOn(serviceDate("2026-12-13")))
    assert(!calendar.runsOn(serviceDate("2026-12-12")))
    assert(!calendar.runsOn(serviceDate("2026-12-14")))
    assertEquals(
      calendar.exceptions.map(value => value.date -> value.exception),
      Vector(
        serviceDate("2026-12-13") -> ServiceException.Added,
        serviceDate("2026-12-08") -> ServiceException.Removed
      )
    )
  }

  test(
    "calendar-dates-only service supports additions outside a weekly range"
  ) {
    val provider = right(ProviderId.from("calendar-only-provider"))
    val dataset = right(DatasetId.from(provider, "calendar-only-dataset"))
    val serviceId =
      right(ServiceId.from(SourceNamespace.forDataset(dataset), "service-only"))
    val added = right(
      ServiceExceptionDate.from(
        serviceDate("2030-01-01"),
        ServiceException.Added
      )
    )
    val calendar = right(
      ServiceCalendar.from(
        scheduleVersionId(dataset),
        serviceId,
        None,
        Vector(added)
      )
    )

    assert(calendar.runsOn(serviceDate("2030-01-01")))
    assert(!calendar.runsOn(serviceDate("2030-01-02")))
    assertEquals(
      calendar.exceptions.map(value => value.date -> value.exception),
      Vector(serviceDate("2030-01-01") -> ServiceException.Added)
    )
  }

  test("duplicate service exceptions are rejected") {
    val provider = right(ProviderId.from("duplicate-test-provider"))
    val dataset = right(DatasetId.from(provider, "duplicate-test-dataset"))
    val serviceId = right(
      ServiceId.from(SourceNamespace.forDataset(dataset), "service-duplicate")
    )
    val date = serviceDate("2026-12-07")
    val added = right(ServiceExceptionDate.from(date, ServiceException.Added))
    val removed =
      right(ServiceExceptionDate.from(date, ServiceException.Removed))

    assert(
      ServiceCalendar
        .from(
          scheduleVersionId(dataset),
          serviceId,
          None,
          Vector(added, removed)
        )
        .isLeft
    )
    assert(
      ServiceCalendar
        .from(scheduleVersionId(dataset), serviceId, None, Vector(added, added))
        .isLeft
    )
  }

  property(
    "service times round-trip through canonical rendering and retain numeric order"
  ) {
    val seconds = Gen.choose(0L, Long.MaxValue)
    forAll(seconds, seconds) { (firstValue, secondValue) =>
      val first = right(ServiceTime.fromSeconds(firstValue))
      val second = right(ServiceTime.fromSeconds(secondValue))
      assertEquals(right(ServiceTime.parse(first.render)), first)
      assertEquals(
        Integer.signum(first.compare(second)),
        Integer.signum(java.lang.Long.compare(firstValue, secondValue))
      )
    }
  }

  property("bounded epoch dates retain their local date") {
    forAll(Gen.choose(-100000L, 100000L)) { epochDay =>
      val date = LocalDate.ofEpochDay(epochDay)
      assertEquals(right(ServiceDate.from(date)).value, date)
    }
  }
