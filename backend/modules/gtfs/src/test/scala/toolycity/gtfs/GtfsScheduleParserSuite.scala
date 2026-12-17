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
  ): IO[Either[GtfsParseFailure, GtfsParsedSchedule]] =
    val source = right(
      ReplayableZipInput.from[IO](() =>
        Resource.pure(
          Stream.emits[IO, Byte](bytes.toVector)
        )
      )
    )
    val input = right(GtfsScheduleInput.from(request, source))
    GtfsScheduleParser.parse(input, version, limits)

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
      byteAcquisition <- GtfsScheduleParser.acquisitionFromBytes[IO](
        request,
        version,
        bytes,
        tooManyReplayBytes
      )
      byteResult <- byteAcquisition.fold(
        error => IO.pure(Vector(Left(error))),
        _.chunks.compile.toVector
      )
      rowAcquisition <- GtfsScheduleParser.acquisitionFromBytes[IO](
        request,
        version,
        bytes,
        tooManyReplayRows
      )
      rowResult <- rowAcquisition.fold(
        error => IO.pure(Vector(Left(error))),
        _.chunks.compile.toVector
      )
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
    "late duplicate and orphan partitions terminate an emitted acquisition"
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
      duplicateAcquisition <- acquisitionFor(duplicateTables)
      duplicateChunks <- duplicateAcquisition.fold(
        error => fail(error.toString),
        _.chunks.compile.toVector
      )
      orphanAcquisition <- acquisitionFor(orphanTables)
      orphanChunks <- orphanAcquisition.fold(
        error => fail(error.toString),
        _.chunks.compile.toVector
      )
    yield
      assert(duplicateChunks.dropRight(1).exists(_.isRight))
      assert(duplicateChunks.last.isLeft)
      assert(orphanChunks.dropRight(1).exists(_.isRight))
      assert(orphanChunks.last.isLeft)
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
      incrementalAcquisition <- GtfsScheduleParser.acquisitionFromBytes[IO](
        request,
        version,
        archiveBytes,
        limits,
        Some(observedBudget)
      )
      firstIncrementalChunk <- incrementalAcquisition
        .fold(error => fail(error.toString), _.chunks.take(1).compile.toVector)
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
      assertEquals(observedBudget.stats.passes, 1)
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
      fiber <- GtfsScheduleParser.parse(input, version).start
      _ <- opened.get.timeout(5.seconds)
      _ <- fiber.cancel
      releases <- closed.get
    yield assertEquals(releases, 1)
  }
