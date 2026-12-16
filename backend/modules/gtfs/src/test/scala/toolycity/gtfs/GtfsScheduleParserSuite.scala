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
        "station,Central station,,,1,,1\n" +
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

  test("normalizes shuffled GTFS tables, rows and columns into typed records") {
    parse(archive(validTables.reverse)).map { result =>
      val parsed = result.fold(error => fail(error.toString), identity)
      assertEquals(parsed.metadata.feedVersion, Some("fixture-2026-12"))
      assertEquals(
        parsed.metadata.effectivePeriod.map(_.start.toString),
        Some("2026-12-01")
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
          maxLogicalRows = 3000L,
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

    GtfsScheduleParser.acquisition(input, version, limits).flatMap {
      case Left(error)        => fail(error.toString)
      case Right(acquisition) =>
        acquisition.chunks.compile.toVector.map { chunks =>
          val successful =
            chunks.map(_.fold(error => fail(error.toString), identity))
          assertEquals(successful.size, 2)
          assert(successful.forall(_.records.size <= ScheduleChunk.MaxRecords))
          assertEquals(successful.map(_.records.size).sum, tripCount + 9)
        }
    }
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
