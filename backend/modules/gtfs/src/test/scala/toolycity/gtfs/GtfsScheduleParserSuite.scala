package toolycity.gtfs

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.zip.{ZipEntry, ZipOutputStream}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.provider.*

final class GtfsScheduleParserSuite extends CatsEffectSuite:
  private final case class ParsedScheduleForTest(
      metadata: GtfsScheduleMetadata,
      records: Vector[ScheduleRecord]
  )

  private def right[E, A](value: Either[E, A]): A =
    value.fold(error => fail(String.valueOf(error)), identity)

  private val providerId = right(ProviderId.from("gtfs-parser-tests"))
  private val datasetId = right(DatasetId.from(providerId, "synthetic-feed"))
  private val feedId = right(FeedId.from(providerId, "static"))
  private val namespace = SourceNamespace.forDataset(datasetId)
  private val capability = right(
    CapabilityDeclaration.from(
      TransitCapability.StaticSchedule,
      CapabilitySupport.Supported,
      DeclaredCoverage.ProviderWide,
      DeclaredCoverage.ProviderWide
    )
  )
  private val feedScope = right(
    FeedIdentityScope.from(namespace, Set(datasetId))
  )
  private val feed = right(
    FeedDescriptor.from(
      feedId,
      FeedKind.StaticSchedule,
      SourceFormat.GtfsSchedule,
      Vector(feedScope),
      Vector(capability),
      FeedUpdateSemantics.NotApplicable
    )
  )
  private val coverage = right(
    ProviderCoverage.from(
      DeclaredCoverage.ProviderWide,
      DeclaredCoverage.ProviderWide
    )
  )
  private val metadata = right(
    ProviderMetadata.from(
      providerId,
      Some("Synthetic test provider"),
      coverage,
      Vector(
        right(
          DatasetDescriptor.from(
            datasetId,
            Some("Synthetic dataset"),
            SourceFormat.GtfsSchedule,
            None,
            Set.empty
          )
        )
      ),
      Vector(feed),
      ProviderCertification.Proposed,
      ProviderOperationalState.NotMeasured
    )
  )
  private val request = right(
    ScheduleRequest.from(
      metadata,
      feedId,
      datasetId,
      namespace,
      AdmissionPurpose.ControlledValidation
    )
  )
  private val version = right(
    ScheduleVersion.from(
      right(ScheduleVersionId.from(datasetId, "fixture-version")),
      None,
      None,
      Some(Instant.parse("2026-01-01T00:00:00Z")),
      None
    )
  )

  private val validTables = Vector(
    (
      "agency.txt",
      "agency_id,agency_name,agency_url,agency_timezone\n" +
        "agency,Example Transit,https://example.test,Europe/Warsaw\n"
    ),
    (
      "stops.txt",
      "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,wheelchair_boarding\n" +
        "station,Central station,52.2200,21.0000,1,,1\n" +
        "platform-a,Platform A,52.2300,21.0100,0,station,1\n" +
        "platform-b,Platform B,52.2400,21.0200,0,station,0\n"
    ),
    (
      "routes.txt",
      "route_id,route_type,agency_id,route_short_name,route_long_name\n" +
        "tram,0,agency,T,Tram line\n" +
        "bus,3,agency,7,Bus line\n"
    ),
    (
      "trips.txt",
      "route_id,service_id,trip_id,trip_headsign,direction_id,shape_id\n" +
        "tram,service-tram,trip-tram,Northbound,0,shape-main\n" +
        "bus,service-bus,trip-bus,Central,1,shape-main\n"
    ),
    (
      "stop_times.txt",
      "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n" +
        "trip-bus,25:10:00,25:10:00,platform-b,2,1\n" +
        "trip-tram,08:05:00,08:05:00,platform-b,2,1\n" +
        "trip-bus,25:15:00,25:15:00,platform-a,3,0\n" +
        "trip-bus,25:05:00,25:05:00,platform-a,1,1\n" +
        "trip-tram,08:00:00,08:00:00,platform-a,1,1\n"
    ),
    (
      "calendar_dates.txt",
      "service_id,date,exception_type\n" +
        "service-bus,20261217,1\n" +
        "service-tram,20261217,1\n"
    ),
    (
      "shapes.txt",
      "shape_id,shape_pt_lat,shape_pt_lon,shape_pt_sequence,shape_dist_traveled\n" +
        "shape-main,52.2400,21.0200,2,2.0\n" +
        "shape-main,52.2300,21.0100,1,1.0\n"
    ),
    (
      "frequencies.txt",
      "trip_id,start_time,end_time,headway_secs,exact_times\n" +
        "trip-tram,09:00:00,10:00:00,600,0\n" +
        "trip-bus,06:00:00,07:00:00,300,1\n"
    ),
    (
      "feed_info.txt",
      "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_version\n" +
        "Example Transit,https://example.test,en,20261201,20261231,fixture-2026-12\n"
    )
  )

  private def archive(tables: Vector[(String, String)]): Array[Byte] =
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    tables.foreach { case (name, content) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(content.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def calendarRow(
      serviceId: String,
      weekdays: Vector[Int],
      startDate: String,
      endDate: String
  ): String =
    s"$serviceId,${weekdays.mkString(",")},$startDate,$endDate"

  private def periodArchive(
      trips: Vector[(String, String)],
      calendars: Vector[String],
      exceptions: Vector[String],
      publisherStart: Option[String],
      publisherEnd: Option[String],
      includeCalendar: Boolean = true
  ): Array[Byte] =
    val tripRows = trips.map { (tripId, serviceId) =>
      s"bus,$serviceId,$tripId,${tripId.replace(',', '-')},"
    }
    val stopTimeRows = trips.map { (tripId, _) =>
      s"$tripId,09:00:00,09:00:00,platform-a,1,1"
    }
    val staticTables = validTables.filterNot { case (name, _) =>
      Set(
        "trips.txt",
        "stop_times.txt",
        "frequencies.txt",
        "calendar.txt",
        "calendar_dates.txt",
        "feed_info.txt"
      ).contains(name)
    }
    val calendarTables = Option
      .when(includeCalendar) {
        Vector(
          "calendar.txt" ->
            ("service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
              calendars.mkString("\n") + (if calendars.nonEmpty then "\n"
                                          else ""))
        )
      }
      .getOrElse(Vector.empty)
    val feedInfo = Vector(
      "feed_info.txt" ->
        ("feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_version\n" +
          s"Example Transit,https://example.test,en,${publisherStart.getOrElse("")},${publisherEnd.getOrElse("")},period-test\n")
    )
    archive(
      staticTables ++
        Vector(
          "trips.txt" ->
            ("route_id,service_id,trip_id,trip_headsign,shape_id\n" +
              tripRows.mkString("\n") + "\n"),
          "stop_times.txt" ->
            ("trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n" +
              stopTimeRows.mkString("\n") + "\n")
        ) ++
        calendarTables ++
        Vector(
          "calendar_dates.txt" ->
            ("service_id,date,exception_type\n" +
              exceptions.mkString("\n") + (if exceptions.nonEmpty then "\n"
                                           else ""))
        ) ++
        feedInfo
    )

  private def tripIdInPartition(prefix: String, partition: Int): String =
    (1 to 1000).iterator
      .map(index => s"$prefix-$index")
      .find(id => Math.floorMod(id.hashCode, 4) == partition)
      .get

  private def appendColumn(
      tables: Vector[(String, String)],
      tableName: String,
      columnName: String,
      selectedRow: String,
      value: String
  ): Vector[(String, String)] =
    tables.map {
      case (`tableName`, content) =>
        val rows = content.stripSuffix("\n").split("\n").toVector
        val updated = rows.head + "," + columnName + "\n" +
          rows.tail
            .map(row =>
              row + (if row.startsWith(selectedRow) then "," + value else ",")
            )
            .mkString("\n") + "\n"
        tableName -> updated
      case entry => entry
    }

  private def parse(
      bytes: Array[Byte],
      limits: GtfsLimits = GtfsLimits.defaults
  ): IO[Either[GtfsParseFailure, ParsedScheduleForTest]] =
    val source = right(
      ReplayableZipInput.from[IO](() =>
        Resource.pure(
          Stream.emits[IO, Byte](bytes.toVector)
        )
      )
    )
    val input = right(GtfsScheduleInput.from(request, source))
    GtfsScheduleParser
      .metadataFromBytes[IO](request, version, bytes, limits)
      .flatMap {
        case Left(error)           => IO.pure(Left(error))
        case Right(parsedMetadata) =>
          GtfsScheduleParser
            .acquisition(input, version, limits)
            .flatMap {
              case Left(error)        => IO.pure(Left(parseFailure(error)))
              case Right(acquisition) =>
                acquisition.chunks.compile.toVector.map { chunks =>
                  chunks.collectFirst { case Left(error) => error } match
                    case Some(error) => Left(parseFailure(error))
                    case None        =>
                      Right(
                        ParsedScheduleForTest(
                          parsedMetadata,
                          chunks
                            .flatMap(_.toOption.toVector)
                            .flatMap(_.records)
                        )
                      )
                }
            }
      }

  private def parseFailure(error: ProviderError): GtfsParseFailure =
    val category = error match
      case ProviderError.InvalidPayload(
            _,
            _,
            PayloadProblem.UnsupportedEncoding
          ) =>
        GtfsFailureCategory.UnsupportedEncoding
      case ProviderError.InvalidPayload(
            _,
            _,
            PayloadProblem.InvalidReference
          ) =>
        GtfsFailureCategory.InvalidReference
      case ProviderError.InvalidPayload(_, _, PayloadProblem.Malformed) =>
        GtfsFailureCategory.Malformed
      case ProviderError.UnsupportedFeedSemantics(_, _) =>
        GtfsFailureCategory.UnsupportedSemantics
      case ProviderError.Timeout(_, _) => GtfsFailureCategory.DeadlineExceeded
      case _                           => GtfsFailureCategory.Malformed
    GtfsParseFailure(
      right(GtfsDiagnostic.from(None, None, None, category))
    )

  test("derives feed coverage globally across trip partitions") {
    val daily = Vector.fill(7)(1)
    val calendars = Vector(
      calendarRow("in-window", daily, "20261201", "20261231"),
      calendarRow("out-window", daily, "20270101", "20270131")
    )
    val partition0 = tripIdInPartition("inside", 0)
    val partition3 = tripIdInPartition("outside", 3)
    val samePartition1 = tripIdInPartition("inside-together", 1)
    val samePartition2 = tripIdInPartition("outside-together", 1)
    val archives = Vector(
      periodArchive(
        Vector(partition0 -> "in-window", partition3 -> "out-window"),
        calendars,
        Vector.empty,
        Some("20261201"),
        Some("20261231")
      ),
      periodArchive(
        Vector(partition3 -> "in-window", partition0 -> "out-window"),
        calendars,
        Vector.empty,
        Some("20261201"),
        Some("20261231")
      ),
      periodArchive(
        Vector(
          samePartition1 -> "in-window",
          samePartition2 -> "out-window"
        ),
        calendars,
        Vector.empty,
        Some("20261201"),
        Some("20261231")
      )
    )
    val expected = right(
      EffectivePeriod.from(
        java.time.LocalDate.parse("2026-12-01"),
        java.time.LocalDate.parse("2026-12-31")
      )
    )

    for
      partitioned <- archives.traverse(bytes =>
        GtfsScheduleParser.metadataFromBytes[IO](request, version, bytes)
      )
      parsed <- archives.traverse(parse(_))
      chunks <- GtfsScheduleParser
        .acquisitionFromBytes[IO](request, version, archives.head)
        .use {
          case Left(error) => IO.raiseError(new AssertionError(error.toString))
          case Right(acquisition) => acquisition.chunks.compile.toVector
        }
    yield
      partitioned.foreach { result =>
        assertEquals(result.map(_.effectivePeriod), Right(Some(expected)))
      }
      parsed.foreach { result =>
        assertEquals(
          result.map(_.metadata.effectivePeriod),
          Right(Some(expected))
        )
      }
      val acquiredTrips = chunks
        .flatMap(_.toOption.toVector)
        .flatMap(
          _.records.collect { case ScheduleRecord.TripValue(trip) =>
            trip.id.value
          }
        )
      assertEquals(acquiredTrips.toSet, Set(partition0, partition3))
  }

  test("preserves scoped attribution and distinct feed and shapes licenses") {
    val attributions =
      "attribution_id,agency_id,route_id,trip_id,organization_name,is_producer,is_operator,is_authority,attribution_url\n" +
        "ztm,agency,,,Zarzad Transportu Miejskiego,1,1,1,https://ztm.example.test\n" +
        "publisher,,,,Community publisher,1,0,0,https://publisher.example.test\n"
    val licenses =
      "licensed_table_name,license_spdx_id,custom_license_url\n" +
        "shapes,ODbL-1.0,\n" +
        ",,https://publisher.example.test/schedule-terms\n"
    val warsawTables = validTables.map {
      case ("routes.txt", content) =>
        "routes.txt" ->
          (content +
            "metro,1,agency,M,Metro line\n" +
            "rail,2,agency,R,Rail line\n")
      case entry => entry
    }

    parse(
      archive(
        warsawTables ++ Vector(
          "attributions.txt" -> attributions,
          "licenses.txt" -> licenses
        )
      )
    ).map { result =>
      val parsed = right(result)
      assertEquals(parsed.metadata.attributionsCsv, Some(attributions))
      assertEquals(parsed.metadata.licensesCsv, Some(licenses))
      val modes = parsed.records.collect {
        case ScheduleRecord.RouteValue(route) =>
          route.mode
      }.toSet
      assertEquals(
        modes,
        Set(
          TransportMode.Bus,
          TransportMode.Tram,
          TransportMode.Metro,
          TransportMode.Rail
        )
      )
    }
  }

  test(
    "rejects malformed attribution roles and ambiguous license declarations"
  ) {
    val invalidAttribution =
      "organization_name,is_producer,is_operator,is_authority\n" +
        "Unverified organization,2,0,0\n"
    val invalidLicense =
      "licensed_table_name,license_spdx_id,custom_license_url\n" +
        "shapes,ODbL-1.0,https://license.example.test/terms\n"

    for
      attributionResult <- parse(
        archive(validTables :+ ("attributions.txt" -> invalidAttribution))
      )
      licenseResult <- parse(
        archive(validTables :+ ("licenses.txt" -> invalidLicense))
      )
    yield
      assertEquals(
        attributionResult.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        licenseResult.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
  }

  test("applies publisher bounds to archive-wide positive service evidence") {
    val daily = Vector.fill(7)(1)
    val singleTrip = Vector("period-trip" -> "service")
    val startOnly = periodArchive(
      singleTrip,
      Vector(calendarRow("service", daily, "20261201", "20261231")),
      Vector.empty,
      Some("20261215"),
      None
    )
    val endOnly = periodArchive(
      singleTrip,
      Vector(calendarRow("service", daily, "20261201", "20261231")),
      Vector.empty,
      None,
      Some("20261215")
    )
    val exceptionOnly = periodArchive(
      singleTrip,
      Vector.empty,
      Vector("service,20261215,1", "service,20270115,1"),
      Some("20261201"),
      Some("20261231"),
      includeCalendar = false
    )
    val removeOnlyInWindowDate = periodArchive(
      singleTrip,
      Vector(calendarRow("service", daily, "20261130", "20270102")),
      Vector("service,20261215,2"),
      Some("20261215"),
      Some("20261215")
    )
    val noMondayInWindow = periodArchive(
      singleTrip,
      Vector(
        calendarRow(
          "service",
          Vector(1, 0, 0, 0, 0, 0, 0),
          "20261130",
          "20261207"
        )
      ),
      Vector.empty,
      Some("20261201"),
      Some("20261206")
    )
    val allServicesOutOfWindow = periodArchive(
      singleTrip,
      Vector(calendarRow("service", daily, "20270101", "20270131")),
      Vector.empty,
      Some("20261201"),
      Some("20261231")
    )
    val reversedPublisherBounds = periodArchive(
      singleTrip,
      Vector(calendarRow("service", daily, "20261201", "20270131")),
      Vector.empty,
      Some("20261231"),
      Some("20261201")
    )
    val expectedStartOnly = right(
      EffectivePeriod.from(
        java.time.LocalDate.parse("2026-12-15"),
        java.time.LocalDate.parse("2026-12-31")
      )
    )
    val expectedEndOnly = right(
      EffectivePeriod.from(
        java.time.LocalDate.parse("2026-12-01"),
        java.time.LocalDate.parse("2026-12-15")
      )
    )
    val expectedExceptionOnly = right(
      EffectivePeriod.from(
        java.time.LocalDate.parse("2026-12-15"),
        java.time.LocalDate.parse("2026-12-31")
      )
    )

    for
      valid <- Vector(startOnly, endOnly, exceptionOnly).traverse(bytes =>
        GtfsScheduleParser.metadataFromBytes[IO](request, version, bytes)
      )
      invalid <- Vector(
        removeOnlyInWindowDate,
        noMondayInWindow,
        allServicesOutOfWindow,
        reversedPublisherBounds
      ).traverse(bytes =>
        GtfsScheduleParser.metadataFromBytes[IO](request, version, bytes)
      )
      fullParseOfGap <- parse(noMondayInWindow)
      directAcquisitionOfOutOfWindow <-
        GtfsScheduleParser
          .acquisitionFromBytes[IO](
            request,
            version,
            allServicesOutOfWindow
          )
          .use(IO.pure)
    yield
      assertEquals(
        valid(0).map(_.effectivePeriod),
        Right(Some(expectedStartOnly))
      )
      assertEquals(
        valid(1).map(_.effectivePeriod),
        Right(Some(expectedEndOnly))
      )
      assertEquals(
        valid(2).map(_.effectivePeriod),
        Right(Some(expectedExceptionOnly))
      )
      assertEquals(
        invalid.map(_.swap.toOption.map(_.diagnostic.category)),
        Vector(
          Some(GtfsFailureCategory.InvalidReference),
          Some(GtfsFailureCategory.InvalidReference),
          Some(GtfsFailureCategory.InvalidReference),
          Some(GtfsFailureCategory.Malformed)
        )
      )
      assertEquals(
        fullParseOfGap.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.InvalidReference)
      )
      assert(directAcquisitionOfOutOfWindow.isLeft)
  }

  test("rejects corrupted ZIP data before producing a complete schedule") {
    val corrupted = archive(validTables)
    val corruptAt = corrupted.length / 2
    corrupted(corruptAt) = (corrupted(corruptAt) ^ 0x40).toByte
    parse(corrupted).map(result => assert(result.isLeft))
  }

  test("normalizes shuffled GTFS tables, rows and columns into typed records") {
    parse(archive(validTables.reverse)).map { result =>
      val parsed = result.fold(error => fail(error.toString), identity)
      assertEquals(parsed.metadata.feedVersion, Some("fixture-2026-12"))
      assertEquals(
        parsed.metadata.effectivePeriod.map(_.start.toString),
        Some("2026-12-17")
      )
      assertEquals(
        parsed.metadata.effectivePeriod.map(_.end.toString),
        Some("2026-12-17")
      )
      assertEquals(parsed.metadata.timeZone.getId, "Europe/Warsaw")

      val agencies = parsed.records.collect {
        case ScheduleRecord.AgencyValue(value) => value
      }
      val areas = parsed.records.collect {
        case ScheduleRecord.StopAreaValue(value) => value
      }
      val stops = parsed.records.collect {
        case ScheduleRecord.StopValue(value) => value
      }
      val routes = parsed.records.collect {
        case ScheduleRecord.RouteValue(value) => value
      }
      val calendars = parsed.records.collect {
        case ScheduleRecord.CalendarValue(value) => value
      }
      val shapes = parsed.records.collect {
        case ScheduleRecord.ShapeValue(value) => value
      }
      val trips = parsed.records.collect {
        case ScheduleRecord.TripValue(value) => value
      }

      assertEquals(agencies.size, 1)
      assertEquals(areas.size, 1)
      assertEquals(
        areas.head.wheelchairBoarding,
        Some(AccessibilityStatus.Accessible)
      )
      assertEquals(stops.size, 2)
      assertEquals(
        stops.find(_.id.value == "platform-b").flatMap(_.wheelchairBoarding),
        Some(AccessibilityStatus.InheritedFromParent)
      )
      assertEquals(
        routes.map(_.mode).toSet,
        Set(TransportMode.Bus, TransportMode.Tram)
      )
      assertEquals(calendars.size, 2)
      assertEquals(shapes.size, 1)
      assertEquals(shapes.head.points.map(_.sequence.value), Vector(1L, 2L))
      assertEquals(trips.size, 2)

      val bus = trips.find(_.id.value == "trip-bus").get
      assertEquals(bus.stopTimes.map(_.sequence.value), Vector(1L, 2L, 3L))
      assertEquals(
        bus.stopTimes.map(_.stopId.value),
        Vector("platform-a", "platform-b", "platform-a")
      )
      assertEquals(
        bus.stopTimes.head.arrival.map(_.seconds),
        Some(25L * 3600L + 5L * 60L)
      )
      assertEquals(bus.stopTimes.head.precision, Some(TimepointPrecision.Exact))
      assertEquals(
        bus.stopTimes.head.pickupRule,
        Some(StopTimeAccessRule.Regular)
      )
      assertEquals(
        bus.stopTimes.head.dropOffRule,
        Some(StopTimeAccessRule.Regular)
      )
      assertEquals(
        bus.frequencyWindows.head.semantics,
        FrequencySemantics.ExactHeadwaySchedule
      )
      val tram = trips.find(_.id.value == "trip-tram").get
      assertEquals(
        tram.frequencyWindows.head.semantics,
        FrequencySemantics.HeadwayBased
      )
    }
  }

  test("preserves station accessibility and resolves stop inheritance") {
    val scenarios = Vector(
      ("1", AccessibilityStatus.Accessible),
      ("2", AccessibilityStatus.NotAccessible),
      ("0", AccessibilityStatus.Unknown),
      ("", AccessibilityStatus.Unknown)
    )
    scenarios.traverse { (stationValue, expectedParent) =>
      val stops =
        "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station,wheelchair_boarding\n" +
          s"station,Central station,52.2200,21.0000,1,,$stationValue\n" +
          "platform-a,Platform zero,52.2300,21.0100,0,station,0\n" +
          "platform-b,Platform empty,52.2400,21.0200,0,station,\n" +
          "platform-accessible,Accessible override,52.2450,21.0250,0,station,1\n" +
          "platform-inaccessible,Inaccessible override,52.2460,21.0260,0,station,2\n" +
          "standalone-unknown,Standalone unknown,52.2470,21.0270,0,,\n" +
          "standalone-accessible,Standalone accessible,52.2480,21.0280,0,,1\n" +
          "standalone-inaccessible,Standalone inaccessible,52.2490,21.0290,0,,2\n"
      val tables = validTables.map {
        case ("stops.txt", _) => "stops.txt" -> stops
        case entry            => entry
      }
      parse(archive(tables)).map { result =>
        val parsed = result.fold(error => fail(error.toString), identity)
        val areas = parsed.records.collect {
          case ScheduleRecord.StopAreaValue(value) => value
        }
        val stops = parsed.records.collect {
          case ScheduleRecord.StopValue(value) => value
        }
        val station = areas.find(_.id.value == "station").get
        assertEquals(station.wheelchairBoarding, Some(expectedParent))

        def findStop(id: String): Stop = stops.find(_.id.value == id).get
        def effectiveBoarding(stop: Stop): Option[AccessibilityStatus] =
          stop.wheelchairBoarding match
            case Some(AccessibilityStatus.InheritedFromParent) =>
              stop.parentAreaId
                .flatMap(parent => areas.find(_.id == parent))
                .flatMap(_.wheelchairBoarding)
            case explicit => explicit

        Vector("platform-a", "platform-b").foreach { id =>
          val child = findStop(id)
          assertEquals(
            child.wheelchairBoarding,
            Some(AccessibilityStatus.InheritedFromParent)
          )
          assertEquals(effectiveBoarding(child), Some(expectedParent))
        }
        assertEquals(
          findStop("platform-accessible").wheelchairBoarding,
          Some(AccessibilityStatus.Accessible)
        )
        assertEquals(
          findStop("platform-inaccessible").wheelchairBoarding,
          Some(AccessibilityStatus.NotAccessible)
        )
        assertEquals(
          findStop("standalone-unknown").wheelchairBoarding,
          Some(AccessibilityStatus.Unknown)
        )
        assertEquals(
          findStop("standalone-accessible").wheelchairBoarding,
          Some(AccessibilityStatus.Accessible)
        )
        assertEquals(
          findStop("standalone-inaccessible").wheelchairBoarding,
          Some(AccessibilityStatus.NotAccessible)
        )
      }
    }.void
  }

  test("rejects invalid station accessibility and parent hierarchy") {
    val invalidWheelchair = validTables.map {
      case ("stops.txt", content) =>
        "stops.txt" -> content.replace(
          "station,Central station,52.2200,21.0000,1,,1",
          "station,Central station,52.2200,21.0000,1,,3"
        )
      case entry => entry
    }
    val invalidParent = validTables.map {
      case ("stops.txt", content) =>
        "stops.txt" -> content.replace(
          "platform-a,Platform A,52.2300,21.0100,0,station,1",
          "platform-a,Platform A,52.2300,21.0100,0,missing-station,1"
        )
      case entry => entry
    }
    (parse(archive(invalidWheelchair)), parse(archive(invalidParent))).mapN {
      (invalidValue, invalidHierarchy) =>
        assert(invalidValue.isLeft)
        assert(invalidHierarchy.isLeft)
    }
  }

  test("accepts archives without optional shape and frequency columns") {
    val tables = validTables.map {
      case ("shapes.txt", content) =>
        "shapes.txt" -> content
          .replace(
            ",shape_dist_traveled\n",
            "\n"
          )
          .replace(",2,2.0\n", ",2\n")
          .replace(",1,1.0\n", ",1\n")
      case ("frequencies.txt", content) =>
        "frequencies.txt" -> content
          .replace(",exact_times\n", "\n")
          .replace(",600,0\n", ",600\n")
          .replace(",300,1\n", ",300\n")
      case entry => entry
    }

    parse(archive(tables)).map { result =>
      val parsed = result.fold(error => fail(error.toString), identity)
      val shapes = parsed.records.collect {
        case ScheduleRecord.ShapeValue(value) => value
      }
      val trips = parsed.records.collect {
        case ScheduleRecord.TripValue(value) => value
      }
      assertEquals(shapes.head.points.map(_.distance), Vector(None, None))
      assert(
        trips
          .flatMap(_.frequencyWindows)
          .forall(
            _.semantics == FrequencySemantics.HeadwayBased
          )
      )
    }
  }

  test(
    "derives bounded applicability from referenced weekly and exception service"
  ) {
    val withoutFeedInfo = validTables.filterNot(_._1 == "feed_info.txt")
    val calendarDatesOnly = parse(archive(withoutFeedInfo))
    val weeklyTables =
      withoutFeedInfo.filterNot(_._1 == "calendar_dates.txt") :+
        (
          "calendar.txt",
          "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
            "service-bus,1,1,1,1,1,0,0,20261201,20261231\n" +
            "service-tram,1,1,1,1,1,0,0,20261201,20261231\n"
        ) :+
        (
          "calendar_dates.txt",
          "service_id,date,exception_type\n" +
            "service-bus,20261130,2\n" +
            "service-tram,20270102,1\n"
        )

    for
      exceptionOnly <- calendarDatesOnly
      weeklyAndExceptions <- parse(archive(weeklyTables))
    yield
      val exceptionPeriod = exceptionOnly.toOption.get.metadata.effectivePeriod
      assertEquals(
        exceptionPeriod.map(_.start.toString),
        Some("2026-12-17")
      )
      assertEquals(
        exceptionPeriod.map(_.end.toString),
        Some("2026-12-17")
      )
      val weeklyPeriod =
        weeklyAndExceptions.toOption.get.metadata.effectivePeriod
      assertEquals(weeklyPeriod.map(_.start.toString), Some("2026-12-01"))
      assertEquals(weeklyPeriod.map(_.end.toString), Some("2027-01-02"))
  }

  test(
    "intersects independently optional feed coverage bounds with service evidence"
  ) {
    def feedBounds(start: String, end: String): Vector[(String, String)] =
      validTables.map {
        case ("feed_info.txt", content) =>
          "feed_info.txt" -> content.replace(
            "20261201,20261231",
            s"$start,$end"
          )
        case entry => entry
      }

    for
      startOnly <- parse(archive(feedBounds("20261201", "")))
      endOnly <- parse(archive(feedBounds("", "20261231")))
      contradictory <- parse(archive(feedBounds("20261220", "20261210")))
      disjoint <- parse(archive(feedBounds("20261218", "20261231")))
    yield
      assertEquals(
        startOnly.toOption
          .flatMap(_.metadata.effectivePeriod)
          .map(_.start.toString),
        Some("2026-12-17")
      )
      assertEquals(
        endOnly.toOption
          .flatMap(_.metadata.effectivePeriod)
          .map(_.end.toString),
        Some("2026-12-17")
      )
      assertEquals(
        contradictory.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        disjoint.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.InvalidReference)
      )
  }

  test("requires named supported stops with coordinates and valid hierarchy") {
    val invalidTables = Vector(
      validTables.map {
        case ("stops.txt", content) =>
          "stops.txt" -> content.replace(
            "platform-a,Platform A,52.2300,21.0100,0,station,1",
            "platform-a,  ,52.2300,21.0100,0,station,1"
          )
        case entry => entry
      },
      validTables.map {
        case ("stops.txt", content) =>
          "stops.txt" -> content.replace(
            "station,Central station,52.2200,21.0000,1,,1",
            "station,Central station,,,1,,1"
          )
        case entry => entry
      },
      validTables.map {
        case ("stops.txt", content) =>
          "stops.txt" -> content.replace(
            "platform-a,Platform A,52.2300,21.0100,0,station,1",
            "platform-a,Platform A,52.2300,21.0100,0,missing-station,1"
          )
        case entry => entry
      }
    )

    invalidTables.traverse(tables => parse(archive(tables))).map { results =>
      results.foreach { result =>
        assert(result.isLeft)
        assert(
          Set(
            GtfsFailureCategory.Malformed,
            GtfsFailureCategory.InvalidReference
          ).contains(result.swap.toOption.get.diagnostic.category)
        )
      }
    }
  }

  test("requires both times at exact points and endpoint arrivals") {
    val missingFirstArrival = validTables.map {
      case ("stop_times.txt", content) =>
        "stop_times.txt" -> content.replace(
          "trip-bus,25:05:00,25:05:00,platform-a,1,1",
          "trip-bus,,25:05:00,platform-a,1,1"
        )
      case entry => entry
    }
    val missingExactDeparture = validTables.map {
      case ("stop_times.txt", content) =>
        "stop_times.txt" -> content.replace(
          "trip-bus,25:10:00,25:10:00,platform-b,2,1",
          "trip-bus,25:10:00,,platform-b,2,1"
        )
      case entry => entry
    }
    val approximateIntermediate = validTables.map {
      case ("stop_times.txt", content) =>
        "stop_times.txt" -> content.replace(
          "trip-bus,25:10:00,25:10:00,platform-b,2,1",
          "trip-bus,,,platform-b,2,0"
        )
      case entry => entry
    }

    for
      first <- parse(archive(missingFirstArrival))
      exact <- parse(archive(missingExactDeparture))
      approximate <- parse(archive(approximateIntermediate))
    yield
      assert(first.isLeft)
      assert(exact.isLeft)
      val parsed = approximate.toOption.get
      val bus = parsed.records.collectFirst {
        case ScheduleRecord.TripValue(value) if value.id.value == "trip-bus" =>
          value
      }.get
      assertEquals(bus.stopTimes(1).arrival, None)
      assertEquals(bus.stopTimes(1).departure, None)
      assertEquals(
        bus.stopTimes(1).precision,
        Some(TimepointPrecision.Approximate)
      )
  }

  test("applies GTFS defaults and rejects unsupported stop-time semantics") {
    val withoutTimepoint = validTables.map {
      case ("stop_times.txt", content) =>
        "stop_times.txt" -> content
          .replace(",timepoint\n", "\n")
          .replace(",1\n", "\n")
          .replace(",0\n", "\n")
      case entry => entry
    }
    val fields = Vector(
      "location_group_id" -> "1",
      "location_id" -> "1",
      "pickup_booking_rule_id" -> "1",
      "drop_off_booking_rule_id" -> "1",
      "start_pickup_drop_off_window" -> "08:00:00",
      "end_pickup_drop_off_window" -> "08:10:00",
      "shape_dist_traveled" -> "1.25"
    )
    val unsupported = fields.map { case (field, value) =>
      appendColumn(
        validTables,
        "stop_times.txt",
        field,
        "trip-bus,25:05:00,25:05:00",
        value
      )
    }
    val continuousDefault = appendColumn(
      validTables,
      "stop_times.txt",
      "continuous_pickup",
      "trip-bus,25:05:00,25:05:00",
      "1"
    )
    val continuousUnsupported = appendColumn(
      validTables,
      "stop_times.txt",
      "continuous_drop_off",
      "trip-bus,25:05:00,25:05:00",
      "0"
    )

    for
      defaults <- parse(archive(withoutTimepoint))
      unsupportedResults <- unsupported.traverse(tables =>
        parse(archive(tables))
      )
      supportedNoncontinuous <- parse(archive(continuousDefault))
      unsupportedContinuous <- parse(archive(continuousUnsupported))
    yield
      val defaultTrip = defaults.toOption.get.records.collectFirst {
        case ScheduleRecord.TripValue(value) if value.id.value == "trip-bus" =>
          value
      }.get
      assert(
        defaultTrip.stopTimes.forall(
          _.precision.contains(TimepointPrecision.Exact)
        )
      )
      assert(
        defaultTrip.stopTimes.forall(
          _.pickupRule.contains(StopTimeAccessRule.Regular)
        )
      )
      unsupportedResults.foreach { result =>
        assertEquals(
          result.swap.toOption.map(_.diagnostic.category),
          Some(GtfsFailureCategory.UnsupportedSemantics)
        )
      }
      assert(supportedNoncontinuous.isRight)
      assertEquals(
        unsupportedContinuous.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.UnsupportedSemantics)
      )
  }

  test(
    "rejects late orphan stop references without returning a partial schedule"
  ) {
    val malformed = validTables.map {
      case ("stop_times.txt", content) =>
        "stop_times.txt" -> content.replace(
          "trip-bus,25:15:00,25:15:00,platform-a,3,0",
          "trip-bus,25:15:00,25:15:00,missing-stop,3,0"
        )
      case entry => entry
    }
    parse(archive(malformed)).map { result =>
      val error = result.swap.toOption.get
      assertEquals(
        error.diagnostic.category,
        GtfsFailureCategory.InvalidReference
      )
      assertEquals(error.diagnostic.file, Some("stop_times.txt"))
    }
  }

  test("enforces the compressed archive limit before parsing") {
    val limits = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxCompressedZipBytes = 32L)
      )
    )
    parse(archive(validTables), limits).map { result =>
      assertEquals(
        result.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
    }
  }

  test("rejects duplicate archive entry names") {
    parse(archive(Vector("agency.txt" -> "x\n", "AGENCY.TXT" -> "y\n"))).map {
      result =>
        assertEquals(
          result.swap.toOption.map(_.diagnostic.category),
          Some(GtfsFailureCategory.Malformed)
        )
    }
  }

  test("rejects unsafe archive names and invalid relational rows") {
    val unsafeName = archive(Vector("../agency.txt" -> "x\n"))
    val duplicateAgency = validTables.map {
      case ("agency.txt", content) =>
        "agency.txt" -> content.replace(
          "agency,Example Transit,https://example.test,Europe/Warsaw\n",
          "agency,Example Transit,https://example.test,Europe/Warsaw\n" +
            "agency,Duplicate Transit,https://duplicate.test,Europe/Warsaw\n"
        )
      case entry => entry
    }
    val missingHeader = validTables.map {
      case ("routes.txt", content) =>
        "routes.txt" -> content.replace(
          "route_id,route_type",
          "route_id2,route_type"
        )
      case entry => entry
    }

    for
      unsafe <- parse(unsafeName)
      duplicate <- parse(archive(duplicateAgency))
      header <- parse(archive(missingHeader))
    yield
      assertEquals(
        unsafe.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        duplicate.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.InvalidReference)
      )
      assertEquals(
        header.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
  }

  test("bounds aggregate, row and retained grouping data before completion") {
    val childLimited = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxChildrenPerAggregate = 2)
      )
    )
    val rowsLimited = right(
      GtfsLimits.create(GtfsLimits.DefaultValues.copy(maxLogicalRows = 5L))
    )
    val groupingLimited = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxGroupingBytes = 128L)
      )
    )
    for
      children <- parse(archive(validTables), childLimited)
      rows <- parse(archive(validTables), rowsLimited)
      grouping <- parse(archive(validTables), groupingLimited)
    yield Vector(children, rows, grouping).foreach { result =>
      assertEquals(
        result.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
    }
  }

  test("caps cumulative replay passes, decoded bytes and logical rows") {
    val bytes = archive(validTables)
    val tooFewPasses = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxReplayPasses = 3)
      )
    )
    val tooManyReplayBytes = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(
          maxTotalReplayBytes = bytes.length.toLong
        )
      )
    )
    val tooManyReplayRows = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxTotalReplayRows = 1L)
      )
    )

    for
      passResult <- GtfsScheduleParser.metadataFromBytes[IO](
        request,
        version,
        bytes,
        tooFewPasses
      )
      byteResult <- GtfsScheduleParser
        .acquisitionFromBytes[IO](request, version, bytes, tooManyReplayBytes)
        .use {
          case Left(error)        => IO.pure(Vector(Left(error)))
          case Right(acquisition) => acquisition.chunks.compile.toVector
        }
      rowResult <- GtfsScheduleParser
        .acquisitionFromBytes[IO](request, version, bytes, tooManyReplayRows)
        .use {
          case Left(error)        => IO.pure(Vector(Left(error)))
          case Right(acquisition) => acquisition.chunks.compile.toVector
        }
    yield
      assertEquals(
        passResult.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
      assert(byteResult.exists(_.isLeft))
      assert(rowResult.exists(_.isLeft))
  }

  test("enforces the configured parser deadline") {
    val deadline = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxElapsed = 1.nanosecond)
      )
    )
    for result <- parse(archive(validTables), deadline)
    yield assertEquals(
      result.swap.toOption.map(_.diagnostic.category),
      Some(GtfsFailureCategory.DeadlineExceeded)
    )
  }

  test(
    "late duplicate and orphan partition references are rejected before acquisition"
  ) {
    val tripIds = (1 to 80).map(index => s"partition-trip-$index")
    val lateTripId = tripIds.find(id => Math.floorMod(id.hashCode, 4) == 3).get
    val orphanTripId = (1 to 100)
      .map(index => s"orphan-trip-$index")
      .find(id => Math.floorMod(id.hashCode, 4) == 3)
      .get
    def tripRow(id: String): String = s"bus,service-bus,$id,Generated,"
    def stopTimeRow(id: String): String =
      s"$id,09:00:00,09:00:00,platform-a,1,1"
    val baseTables = validTables.filterNot { case (name, _) =>
      Set("trips.txt", "stop_times.txt", "frequencies.txt").contains(name)
    }
    val tripHeader = "route_id,service_id,trip_id,trip_headsign,shape_id\n"
    val stopTimeHeader =
      "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n"
    val duplicateTables = baseTables ++ Vector(
      "trips.txt" ->
        (tripHeader + (tripIds.map(tripRow) :+ tripRow(lateTripId))
          .mkString("\n")),
      "stop_times.txt" ->
        (stopTimeHeader + tripIds.map(stopTimeRow).mkString("\n"))
    )
    val orphanTables = baseTables ++ Vector(
      "trips.txt" ->
        (tripHeader + tripIds.map(tripRow).mkString("\n")),
      "stop_times.txt" ->
        (stopTimeHeader +
          (tripIds.map(stopTimeRow) :+ stopTimeRow(orphanTripId))
            .mkString("\n"))
    )

    def acquisitionFor(tables: Vector[(String, String)]) =
      GtfsScheduleParser.acquisitionFromBytes[IO](
        request,
        version,
        archive(tables),
        GtfsLimits.defaults
      )

    for
      duplicateAcquisition <- acquisitionFor(duplicateTables).use(IO.pure)
      orphanAcquisition <- acquisitionFor(orphanTables).use(IO.pure)
    yield
      def invalidReference(
          result: Either[ProviderError, ScheduleAcquisition[IO]]
      ): Boolean =
        result.left.toOption.exists {
          case ProviderError.InvalidPayload(
                _,
                _,
                PayloadProblem.InvalidReference
              ) =>
            true
          case _ => false
        }
      assert(invalidReference(duplicateAcquisition))
      assert(invalidReference(orphanAcquisition))
  }

  test("emits a bounded multi-chunk acquisition for generated schedule rows") {
    val tripCount = 1100
    val generatedTrips = (1 to tripCount)
      .map(index => s"bus,service-bus,generated-$index,Generated,")
      .mkString(
        "route_id,service_id,trip_id,trip_headsign,shape_id\n",
        "\n",
        "\n"
      )
    val generatedStopTimes = (1 to tripCount)
      .map(index =>
        Vector(
          s"generated-$index,09:00:00,09:00:00,platform-a,1,1",
          s"generated-$index,09:05:00,09:05:00,platform-b,2,1"
        ).mkString("\n")
      )
      .mkString(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n",
        "\n",
        "\n"
      )
    val reorderedTrips = (1 to tripCount).reverse
      .map(index => s"bus,service-bus,generated-$index,Generated,")
      .mkString(
        "route_id,service_id,trip_id,trip_headsign,shape_id\n",
        "\n",
        "\n"
      )
    val reorderedStopTimes = (1 to tripCount).reverse
      .map(index => s"generated-$index,09:00:00,09:00:00,platform-a,1,1")
      .mkString(
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence,timepoint\n",
        "\n",
        "\n"
      )
    val tables = validTables.filterNot { case (name, _) =>
      Set("trips.txt", "stop_times.txt", "frequencies.txt").contains(name)
    } ++ Vector(
      "trips.txt" -> generatedTrips,
      "stop_times.txt" -> generatedStopTimes
    )
    val limits = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(
          maxCsvBytes = 8L * 1024L * 1024L,
          maxLogicalRows = 4000L,
          maxChildrenPerAggregate = 8,
          maxGroupingBytes = 4L * 1024L * 1024L
        )
      )
    )
    val source = right(
      ReplayableZipInput.from[IO](() =>
        Resource.pure(Stream.emits[IO, Byte](archive(tables).toVector))
      )
    )
    val input = right(GtfsScheduleInput.from(request, source))
    val reorderedTables = tables.map {
      case ("trips.txt", _)      => "trips.txt" -> reorderedTrips
      case ("stop_times.txt", _) => "stop_times.txt" -> reorderedStopTimes
      case entry                 => entry
    }.reverse
    val reorderedSource = right(
      ReplayableZipInput.from[IO](() =>
        Resource.pure(
          Stream.emits[IO, Byte](archive(reorderedTables).toVector)
        )
      )
    )
    val reorderedInput = right(GtfsScheduleInput.from(request, reorderedSource))
    val observedBudget = GtfsScheduleParser.replayBudget(limits)
    val archiveBytes = archive(tables)

    for
      stats <- GtfsScheduleParser.partitionStatsFromBytes[IO](
        request,
        version,
        archiveBytes,
        limits
      )
      firstIncrementalChunk <- GtfsScheduleParser
        .acquisitionFromBytes[IO](
          request,
          version,
          archiveBytes,
          limits,
          Some(observedBudget)
        )
        .use {
          case Left(error) => IO.raiseError(new AssertionError(error.toString))
          case Right(acquisition) =>
            acquisition.chunks.take(1).compile.toVector
        }
      firstAcquisition <- GtfsScheduleParser.acquisition(input, version, limits)
      secondAcquisition <- GtfsScheduleParser.acquisition(
        reorderedInput,
        version,
        limits
      )
      firstChunks <- firstAcquisition.fold(
        error => fail(error.toString),
        _.chunks.compile.toVector
      )
      secondChunks <- secondAcquisition.fold(
        error => fail(error.toString),
        _.chunks.compile.toVector
      )
    yield
      val partitions = stats.fold(error => fail(error.toString), identity)
      assertEquals(partitions.map(_.retainedTripGroups).sum, tripCount)
      assertEquals(
        partitions.map(_.retainedStopTimeRows).sum,
        tripCount.toLong * 2L
      )
      assert(partitions.map(_.retainedTripGroups).max < tripCount)
      assert(partitions.forall(_.retainedBytes <= limits.maxGroupingBytes))
      assertEquals(observedBudget.stats.passes, 5)
      assert(observedBudget.stats.logicalRows > 2L * tripCount)
      assertEquals(firstIncrementalChunk.size, 1)
      assert(
        firstIncrementalChunk.head.toOption.exists(
          _.records.size < tripCount + 9
        )
      )
      val firstSuccessful =
        firstChunks.map(_.fold(error => fail(error.toString), identity))
      val secondSuccessful =
        secondChunks.map(_.fold(error => fail(error.toString), identity))
      assertEquals(firstSuccessful.size, 4)
      assert(firstSuccessful.forall(_.records.size <= ScheduleChunk.MaxRecords))
      assertEquals(firstSuccessful.map(_.records.size).sum, tripCount + 9)
      def tripIds(chunks: Vector[ScheduleChunk]): Vector[String] =
        chunks.flatMap(_.records.collect {
          case ScheduleRecord.TripValue(value) => value.id.value
        })
      assertEquals(tripIds(firstSuccessful), tripIds(secondSuccessful))
  }

  test("releases a replayable source when parsing is canceled") {
    for
      opened <- Deferred[IO, Unit]
      closed <- Ref.of[IO, Int](0)
      source <- IO.delay(
        ReplayableZipInput
          .from[IO](() =>
            Resource.make(
              opened.complete(()).as(Stream.eval(IO.never[Byte]))
            )(_ => closed.update(_ + 1))
          )
          .fold(error => fail(error.toString), identity)
      )
      input <- IO.delay(
        GtfsScheduleInput
          .from(request, source)
          .fold(
            error => fail(error.toString),
            identity
          )
      )
      fiber <- GtfsScheduleParser
        .acquisition(input, version)
        .flatMap {
          case Left(error) => IO.raiseError(new AssertionError(error.toString))
          case Right(acquisition) => acquisition.chunks.compile.drain
        }
        .start
      _ <- opened.get.timeout(5.seconds)
      _ <- fiber.cancel
      releases <- closed.get
    yield assertEquals(releases, 1)
  }

  test(
    "direct acquisition holds capacity through lazy chunks and cancellation"
  ) {
    val bytes = archive(validTables)
    val shortSingleLimit = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(
          maxElapsed = 100.millis,
          maxConcurrentAcquisitions = 1
        )
      )
    )
    val recoveryLimit = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(
          maxElapsed = 2.seconds,
          maxConcurrentAcquisitions = 1
        )
      )
    )

    for
      opened <- Deferred[IO, Unit]
      release <- Deferred[IO, Unit]
      closed <- Ref.of[IO, Int](0)
      opens <- Ref.of[IO, Int](0)
      source <- IO.delay(
        ReplayableZipInput
          .from[IO](() =>
            Resource.make(
              opens.update(_ + 1) *> opened
                .complete(())
                .as(
                  Stream
                    .eval(release.get.as(bytes))
                    .flatMap(value => Stream.emits[IO, Byte](value.toVector))
                )
            )(_ => closed.update(_ + 1))
          )
          .fold(error => fail(error.toString), identity)
      )
      input <- IO.delay(
        GtfsScheduleInput
          .from(request, source)
          .fold(error => fail(error.toString), identity)
      )
      acquisition <- GtfsScheduleParser.acquisition(input, version)
      firstChunk <- Deferred[IO, Unit]
      holdConsumer <- Deferred[IO, Unit]
      fiber <- acquisition
        .fold(
          error => IO.raiseError(new AssertionError(error.toString)),
          value =>
            value.chunks
              .evalMap(_ => firstChunk.complete(()).void *> holdConsumer.get)
              .compile
              .drain
        )
        .start
      _ <- opened.get.timeout(5.seconds)
      _ <- release.complete(()).void
      _ <- firstChunk.get.timeout(5.seconds)
      closedAfterRead <- closed.get
      waitingAcquisition <- GtfsScheduleParser.acquisition(
        input,
        version,
        shortSingleLimit
      )
      waitingResult <- waitingAcquisition.fold(
        error => IO.pure(Vector(Left(error))),
        _.chunks.compile.toVector
      )
      opensAfterWait <- opens.get
      _ <- fiber.cancel
      closedAfterCancel <- closed.get
      recovery <- GtfsScheduleParser.acquisition(input, version, recoveryLimit)
      recoveredChunks <- recovery.fold(
        error =>
          IO.raiseError[Vector[Either[ProviderError, ScheduleChunk]]](
            new AssertionError(error.toString)
          ),
        _.chunks.compile.toVector
      )
      totalCloses <- closed.get
      totalOpens <- opens.get
    yield
      assertEquals(closedAfterRead, 1)
      assertEquals(
        waitingResult.collect { case Left(_: ProviderError.Timeout) => 1 }.size,
        1
      )
      assertEquals(opensAfterWait, 1)
      assertEquals(closedAfterCancel, 1)
      assert(recoveredChunks.nonEmpty)
      assert(recoveredChunks.forall(_.isRight))
      assertEquals(totalCloses, 2)
      assertEquals(totalOpens, 2)
  }

  test("direct acquisition deadline closes a blocked source read") {
    val limits = right(
      GtfsLimits.create(
        GtfsLimits.DefaultValues.copy(maxElapsed = 100.millis)
      )
    )
    for
      opened <- Deferred[IO, Unit]
      closed <- Ref.of[IO, Int](0)
      source <- IO.delay(
        ReplayableZipInput
          .from[IO](() =>
            Resource.make(
              opened.complete(()).as(Stream.eval(IO.never[Byte]))
            )(_ => closed.update(_ + 1))
          )
          .fold(error => fail(error.toString), identity)
      )
      input <- IO.delay(
        GtfsScheduleInput
          .from(request, source)
          .fold(error => fail(error.toString), identity)
      )
      acquisition <- GtfsScheduleParser.acquisition(input, version, limits)
      chunks <- acquisition.fold(
        error => IO.pure(Vector(Left(error))),
        _.chunks.compile.toVector
      )
      wasOpened <- opened.tryGet
      releases <- closed.get
    yield
      assertEquals(wasOpened, Some(()))
      assertEquals(releases, 1)
      assertEquals(
        chunks.collect { case Left(_: ProviderError.Timeout) => 1 }.size,
        1
      )
  }
