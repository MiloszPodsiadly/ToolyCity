package toolycity.gtfs

import cats.effect.{Async, Resource}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import fs2.Stream
import java.net.URI
import java.time.{DayOfWeek, LocalDate, ZoneId}
import java.time.format.{DateTimeFormatter, ResolverStyle}
import java.nio.charset.StandardCharsets
import java.util.Locale
import scala.collection.mutable
import toolycity.domain.*
import toolycity.provider.*

final case class GtfsScheduleMetadata(
    feedVersion: Option[String],
    effectivePeriod: Option[EffectivePeriod],
    timeZone: ZoneId,
    ignoredOptionalTableCount: Int,
    attributionsCsv: Option[String] = None,
    licensesCsv: Option[String] = None
)

private[gtfs] final case class GtfsPartitionStats(
    retainedBytes: Long,
    retainedTripGroups: Int,
    retainedStopTimeRows: Long
)

private[gtfs] final case class GtfsPeriodEvidence(
    feedVersion: Option[String],
    timeZone: ZoneId,
    publisherStart: Option[LocalDate],
    publisherEnd: Option[LocalDate],
    firstServiceDate: Option[LocalDate],
    lastServiceDate: Option[LocalDate],
    hasBoundedServiceDate: Boolean,
    feedRecord: Option[Long],
    ignoredOptionalTableCount: Int,
    attributionsCsv: Option[String] = None,
    licensesCsv: Option[String] = None
)

final class GtfsParsedSchedule private[gtfs] (
    val metadata: GtfsScheduleMetadata,
    val records: Vector[ScheduleRecord],
    private[gtfs] val stats: GtfsPartitionStats,
    private[gtfs] val periodEvidence: GtfsPeriodEvidence
)

object GtfsScheduleParser:
  private val TripPartitionCount = 4
  private[toolycity] val ImportReplayPasses = TripPartitionCount * 3

  private[toolycity] def replayBudget(limits: GtfsLimits): GtfsReplayBudget =
    new GtfsReplayBudget(limits)

  private val DateFormat = DateTimeFormatter
    .ofPattern("uuuuMMdd", Locale.ROOT)
    .withResolverStyle(ResolverStyle.STRICT)

  private val AgencyHeaders = Set(
    "agency_id",
    "agency_name",
    "agency_url",
    "agency_timezone",
    "agency_lang",
    "agency_phone",
    "agency_fare_url",
    "agency_email"
  )
  private val AttributionHeaders = Set(
    "attribution_id",
    "agency_id",
    "route_id",
    "trip_id",
    "organization_name",
    "is_producer",
    "is_operator",
    "is_authority",
    "attribution_url",
    "attribution_email",
    "attribution_phone"
  )
  private val LicenseHeaders = Set(
    "licensed_table_name",
    "license_spdx_id",
    "custom_license_url"
  )
  private val StopHeaders = Set(
    "stop_id",
    "stop_code",
    "stop_name",
    "stop_desc",
    "stop_lat",
    "stop_lon",
    "zone_id",
    "stop_url",
    "location_type",
    "parent_station",
    "stop_timezone",
    "wheelchair_boarding",
    "level_id",
    "platform_code",
    "tts_stop_name"
  )
  private val RouteHeaders = Set(
    "route_id",
    "agency_id",
    "route_short_name",
    "route_long_name",
    "route_desc",
    "route_type",
    "route_url",
    "route_color",
    "route_text_color",
    "route_sort_order",
    "continuous_pickup",
    "continuous_drop_off",
    "network_id"
  )
  private val TripHeaders = Set(
    "route_id",
    "service_id",
    "trip_id",
    "trip_headsign",
    "trip_short_name",
    "direction_id",
    "block_id",
    "shape_id",
    "wheelchair_accessible",
    "bikes_allowed"
  )
  private val StopTimeHeaders = Set(
    "trip_id",
    "arrival_time",
    "departure_time",
    "stop_id",
    "stop_sequence",
    "stop_headsign",
    "pickup_type",
    "drop_off_type",
    "continuous_pickup",
    "continuous_drop_off",
    "shape_dist_traveled",
    "timepoint",
    "location_group_id",
    "location_id",
    "start_pickup_drop_off_window",
    "end_pickup_drop_off_window",
    "pickup_booking_rule_id",
    "drop_off_booking_rule_id"
  )
  private val CalendarHeaders = Set(
    "service_id",
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
    "start_date",
    "end_date"
  )
  private val CalendarDateHeaders = Set(
    "service_id",
    "date",
    "exception_type"
  )
  private val ShapeHeaders = Set(
    "shape_id",
    "shape_pt_lat",
    "shape_pt_lon",
    "shape_pt_sequence",
    "shape_dist_traveled"
  )
  private val FrequencyHeaders = Set(
    "trip_id",
    "start_time",
    "end_time",
    "headway_secs",
    "exact_times"
  )
  private val FeedInfoHeaders = Set(
    "feed_publisher_name",
    "feed_publisher_url",
    "feed_lang",
    "default_lang",
    "feed_start_date",
    "feed_end_date",
    "feed_version",
    "feed_contact_email",
    "feed_contact_url"
  )

  private final case class AgencyRow(
      id: Option[String],
      name: String,
      timeZone: ZoneId,
      record: Long
  )
  private final case class StopRow(
      id: String,
      name: Option[String],
      latitude: Option[Double],
      longitude: Option[Double],
      locationType: Int,
      parentStation: Option[String],
      wheelchairBoarding: Option[Int],
      record: Long
  )
  private final case class RouteRow(
      id: String,
      agencyId: Option[String],
      shortName: Option[String],
      longName: Option[String],
      routeType: Int,
      record: Long
  )
  private final case class TripRow(
      id: String,
      routeId: String,
      serviceId: String,
      direction: Option[String],
      headsign: Option[String],
      shapeId: Option[String],
      record: Long
  )
  private final case class StopTimeRow(
      tripId: String,
      stopId: String,
      sequence: Long,
      arrival: Option[ServiceTime],
      departure: Option[ServiceTime],
      timepoint: Option[Int],
      pickup: Option[String],
      dropOff: Option[String],
      record: Long
  )
  private final case class CalendarRow(
      serviceId: String,
      weekly: WeeklyService,
      record: Long
  )
  private final case class CalendarDateRow(
      serviceId: String,
      date: ServiceDate,
      exception: ServiceException,
      record: Long
  )
  private final case class ShapeRow(
      id: String,
      sequence: Long,
      position: GeoPosition,
      distance: Option[Double],
      record: Long
  )
  private final case class FrequencyRow(
      tripId: String,
      start: ServiceTime,
      end: ServiceTime,
      headwaySeconds: Long,
      exactTimes: Boolean,
      record: Long
  )
  private final case class FeedInfoRow(
      version: Option[String],
      startDate: Option[LocalDate],
      endDate: Option[LocalDate],
      record: Long
  )

  private final class State(
      val request: ScheduleRequest,
      val version: ScheduleVersion,
      val limits: GtfsLimits,
      tripPartition: Option[Int],
      partitionCount: Int,
      includeStaticRecords: Boolean,
      materializeRecords: Boolean,
      validateVersionPeriod: Boolean,
      budget: GtfsReplayBudget
  ):
    private val agencies = mutable.ArrayBuffer.empty[AgencyRow]
    private val stops = mutable.ArrayBuffer.empty[StopRow]
    private val routes = mutable.ArrayBuffer.empty[RouteRow]
    private val trips = mutable.ArrayBuffer.empty[TripRow]
    private val stopTimesByTrip =
      mutable.HashMap.empty[String, mutable.ArrayBuffer[StopTimeRow]]
    private val calendars = mutable.HashMap.empty[String, CalendarRow]
    private val calendarDatesByService =
      mutable.HashMap.empty[String, mutable.ArrayBuffer[CalendarDateRow]]
    private val shapesById =
      mutable.HashMap.empty[String, mutable.ArrayBuffer[ShapeRow]]
    private val frequenciesByTrip =
      mutable.HashMap.empty[String, mutable.ArrayBuffer[FrequencyRow]]
    private val feedInfo = mutable.ArrayBuffer.empty[FeedInfoRow]
    private val attributionReferences =
      mutable.ArrayBuffer.empty[(String, Long)]
    private val seenTables = mutable.HashSet.empty[String]
    private val stopSequences = mutable.HashSet.empty[(String, Long)]
    private val shapeSequences = mutable.HashSet.empty[(String, Long)]
    private val exceptionDates = mutable.HashSet.empty[(String, LocalDate)]
    private val agencyIds = mutable.HashSet.empty[String]
    private val stopIds = mutable.HashSet.empty[String]
    private val routeIds = mutable.HashSet.empty[String]
    private val tripIds = mutable.HashSet.empty[String]
    private var logicalRows = 0L
    private var retainedBytes = 0L
    private var ignoredOptionalTables = 0
    private var attributionsCsv = Option.empty[String]
    private var licensesCsv = Option.empty[String]
    private var hasTripRows = false

    private def shouldRetain(file: String, row: Map[String, String]): Boolean =
      if file == "trips.txt" then hasTripRows = true
      if !Set("trips.txt", "stop_times.txt", "frequencies.txt").contains(file)
      then true
      else
        optional(row, "trip_id") match
          case None         => true
          case Some(tripId) =>
            tripPartition.forall(partition =>
              Math.floorMod(tripId.hashCode, partitionCount) == partition
            )

    def accept[F[_]: Async](entry: GtfsZipEntry): F[Unit] =
      if GtfsZip.isProvenanceTable(entry.name) then
        if !seenTables.add(entry.name) then
          Async[F].raiseError(
            abort(entry.name, None, None, GtfsFailureCategory.Malformed)
          )
        else
          entry.bytes match
            case None =>
              Async[F].raiseError(
                abort(entry.name, None, None, GtfsFailureCategory.Malformed)
              )
            case Some(bytes) => parseProvenanceTable[F](entry.name, bytes)
      else if GtfsZip.isSupportedTable(entry.name) then
        if !seenTables.add(entry.name) then
          Async[F].raiseError(
            abort(entry.name, None, None, GtfsFailureCategory.Malformed)
          )
        else
          entry.bytes match
            case None =>
              Async[F].raiseError(
                abort(entry.name, None, None, GtfsFailureCategory.Malformed)
              )
            case Some(bytes) => parseTable[F](entry.name, bytes)
      else if entry.name.endsWith(".txt") then
        if GtfsZip.isHarmlessOptional(entry.name) then
          ignoredOptionalTables += 1
          Async[F].unit
        else
          Async[F].raiseError(
            abort(
              entry.name,
              None,
              None,
              GtfsFailureCategory.UnsupportedSemantics
            )
          )
      else Async[F].unit

    private def parseProvenanceTable[F[_]: Async](
        file: String,
        bytes: Array[Byte]
    ): F[Unit] =
      val supportedHeaders =
        if file == "attributions.txt" then AttributionHeaders
        else LicenseHeaders
      val requiredHeaders =
        if file == "attributions.txt" then Set("organization_name")
        else Set.empty[String]
      val rows = mutable.ArrayBuffer.empty[(Long, Map[String, String])]
      GtfsCsv
        .foreachRow[F](file, bytes, limits, requiredHeaders, supportedHeaders) {
          (record, row) =>
            if record > 512 then
              throw abort(
                file,
                Some(record),
                None,
                GtfsFailureCategory.LimitExceeded
              )
            rows += record -> row
        }
        .flatMap {
          case Left(error) => Async[F].raiseError(abort(error.diagnostic))
          case Right(_)    =>
            if file == "attributions.txt" then
              validateAttributions(rows.toVector)
              attributionsCsv = Some(new String(bytes, StandardCharsets.UTF_8))
            else
              validateLicenses(rows.toVector)
              licensesCsv = Some(new String(bytes, StandardCharsets.UTF_8))
            Async[F].unit
        }

    private def validateAttributions(
        rows: Vector[(Long, Map[String, String])]
    ): Unit =
      val ids = mutable.HashSet.empty[String]
      rows.foreach { case (record, row) =>
        val organization =
          required("attributions.txt", record, row, "organization_name")
        if organization.trim.isEmpty then
          throw abort(
            "attributions.txt",
            Some(record),
            Some("organization_name"),
            GtfsFailureCategory.Malformed
          )
        val agency = optional(row, "agency_id")
        val route = optional(row, "route_id")
        val trip = optional(row, "trip_id")
        if Vector(agency, route, trip).flatten.size > 1 then
          throw abort(
            "attributions.txt",
            Some(record),
            None,
            GtfsFailureCategory.InvalidReference
          )
        val roles = Vector("is_producer", "is_operator", "is_authority").map {
          field =>
            optional(row, field).getOrElse("") match
              case "" | "0" => false
              case "1"      => true
              case _        =>
                throw abort(
                  "attributions.txt",
                  Some(record),
                  Some(field),
                  GtfsFailureCategory.Malformed
                )
        }
        if !roles.contains(true) then
          throw abort(
            "attributions.txt",
            Some(record),
            None,
            GtfsFailureCategory.Malformed
          )
        optional(row, "attribution_id").foreach { id =>
          if !ids.add(id) then
            throw abort(
              "attributions.txt",
              Some(record),
              Some("attribution_id"),
              GtfsFailureCategory.InvalidReference
            )
        }
        optional(row, "attribution_url").foreach(url =>
          requireUrl("attributions.txt", record, "attribution_url", url)
        )
        agency.foreach(id => attributionReferences += s"agency:$id" -> record)
        route.foreach(id => attributionReferences += s"route:$id" -> record)
        trip.foreach(id => attributionReferences += s"trip:$id" -> record)
      }

    private def validateLicenses(
        rows: Vector[(Long, Map[String, String])]
    ): Unit =
      val tableNames = mutable.HashSet.empty[String]
      rows.foreach { case (record, row) =>
        val tableName = optional(row, "licensed_table_name").getOrElse("")
        if !tableNames.add(tableName) then
          throw abort(
            "licenses.txt",
            Some(record),
            Some("licensed_table_name"),
            GtfsFailureCategory.InvalidReference
          )
        val spdx = optional(row, "license_spdx_id")
        val customUrl = optional(row, "custom_license_url")
        if spdx.isDefined == customUrl.isDefined then
          throw abort(
            "licenses.txt",
            Some(record),
            None,
            GtfsFailureCategory.Malformed
          )
        if spdx.exists(value =>
            value.length > 128 || value.exists(_.isWhitespace)
          )
        then
          throw abort(
            "licenses.txt",
            Some(record),
            Some("license_spdx_id"),
            GtfsFailureCategory.Malformed
          )
        customUrl.foreach(url =>
          requireUrl("licenses.txt", record, "custom_license_url", url)
        )
      }

    private def parseTable[F[_]: Async](
        file: String,
        bytes: Array[Byte]
    ): F[Unit] =
      val specification = file match
        case "agency.txt" =>
          (Set("agency_name", "agency_url", "agency_timezone"), AgencyHeaders)
        case "stops.txt"  => (Set("stop_id"), StopHeaders)
        case "routes.txt" =>
          (Set("route_id", "route_type"), RouteHeaders)
        case "trips.txt" =>
          (Set("route_id", "service_id", "trip_id"), TripHeaders)
        case "stop_times.txt" =>
          (
            Set(
              "trip_id",
              "stop_id",
              "stop_sequence",
              "arrival_time",
              "departure_time"
            ),
            StopTimeHeaders
          )
        case "calendar.txt"       => (CalendarHeaders, CalendarHeaders)
        case "calendar_dates.txt" => (CalendarDateHeaders, CalendarDateHeaders)
        case "shapes.txt"         =>
          (
            Set(
              "shape_id",
              "shape_pt_lat",
              "shape_pt_lon",
              "shape_pt_sequence"
            ),
            ShapeHeaders
          )
        case "frequencies.txt" =>
          (
            Set("trip_id", "start_time", "end_time", "headway_secs"),
            FrequencyHeaders
          )
        case "feed_info.txt" =>
          (
            Set("feed_publisher_name", "feed_publisher_url", "feed_lang"),
            FeedInfoHeaders
          )

      val parsed = GtfsCsv.foreachRow[F](
        file,
        bytes,
        limits,
        specification._1,
        specification._2
      ) { (record, row) =>
        logicalRows += 1
        if logicalRows > limits.maxLogicalRows || !budget.addLogicalRow() then
          throw abort(
            file,
            Some(record),
            None,
            GtfsFailureCategory.LimitExceeded
          )
        if shouldRetain(file, row) then
          retainRow(file, record, row)
          parseRow(file, record, row)
      }
      parsed.flatMap {
        case Left(error) => Async[F].raiseError(abort(error.diagnostic))
        case Right(_)    => Async[F].unit
      }

    private def parseRow(
        file: String,
        record: Long,
        row: Map[String, String]
    ): Unit =
      file match
        case "agency.txt" =>
          val id = optional(row, "agency_id")
          val name = required(file, record, row, "agency_name")
          val url = required(file, record, row, "agency_url")
          requireUrl(file, record, "agency_url", url)
          val zoneText = required(file, record, row, "agency_timezone")
          val zone = parseZone(file, record, "agency_timezone", zoneText)
          id.foreach(value =>
            if !agencyIds.add(value) then duplicate(file, record, "agency_id")
          )
          agencies += AgencyRow(id, name, zone, record)
        case "stops.txt" =>
          val id = required(file, record, row, "stop_id")
          unique(stopIds, id, file, record, "stop_id")
          val locationType = integer(
            file,
            record,
            "location_type",
            optional(row, "location_type").getOrElse("0")
          )
          if locationType != 0 && locationType != 1 then
            throw abort(
              file,
              Some(record),
              Some("location_type"),
              GtfsFailureCategory.UnsupportedSemantics
            )
          val name = required(file, record, row, "stop_name")
          if name.trim.isEmpty then
            throw abort(
              file,
              Some(record),
              Some("stop_name"),
              GtfsFailureCategory.Malformed
            )
          val latitude = Some(
            number(
              file,
              record,
              "stop_lat",
              required(file, record, row, "stop_lat")
            )
          )
          val longitude = Some(
            number(
              file,
              record,
              "stop_lon",
              required(file, record, row, "stop_lon")
            )
          )
          geoPosition(
            file,
            record,
            "stop_lat",
            latitude.get,
            "stop_lon",
            longitude.get
          )
          val wheelchair = optional(row, "wheelchair_boarding").map { value =>
            val parsed = integer(file, record, "wheelchair_boarding", value)
            if parsed < 0 || parsed > 2 then
              throw abort(
                file,
                Some(record),
                Some("wheelchair_boarding"),
                GtfsFailureCategory.UnsupportedSemantics
              )
            parsed
          }
          val stopTimezone = optional(row, "stop_timezone")
          stopTimezone.foreach(value =>
            parseZone(file, record, "stop_timezone", value)
          )
          if optional(row, "level_id").nonEmpty then
            throw abort(
              file,
              Some(record),
              Some("level_id"),
              GtfsFailureCategory.UnsupportedSemantics
            )
          stops += StopRow(
            id,
            Some(name),
            latitude,
            longitude,
            locationType,
            optional(row, "parent_station"),
            wheelchair,
            record
          )
        case "routes.txt" =>
          val id = required(file, record, row, "route_id")
          unique(routeIds, id, file, record, "route_id")
          val shortName = optional(row, "route_short_name")
          val longName = optional(row, "route_long_name")
          if shortName.isEmpty && longName.isEmpty then
            throw abort(file, Some(record), None, GtfsFailureCategory.Malformed)
          val routeType = integer(
            file,
            record,
            "route_type",
            required(file, record, row, "route_type")
          )
          if routeType < 0 then
            throw abort(
              file,
              Some(record),
              Some("route_type"),
              GtfsFailureCategory.Malformed
            )
          Vector("continuous_pickup", "continuous_drop_off").foreach(field =>
            optional(row, field).foreach(value =>
              validateContinuousRule(file, record, field, value)
            )
          )
          optional(row, "network_id").foreach(_ =>
            throw abort(
              file,
              Some(record),
              Some("network_id"),
              GtfsFailureCategory.UnsupportedSemantics
            )
          )
          routes += RouteRow(
            id,
            optional(row, "agency_id"),
            shortName,
            longName,
            routeType,
            record
          )
        case "trips.txt" =>
          val id = required(file, record, row, "trip_id")
          unique(tripIds, id, file, record, "trip_id")
          val direction = optional(row, "direction_id")
          direction.foreach { value =>
            if value != "0" && value != "1" then
              throw abort(
                file,
                Some(record),
                Some("direction_id"),
                GtfsFailureCategory.Malformed
              )
          }
          Vector("wheelchair_accessible", "bikes_allowed").foreach { field =>
            optional(row, field).foreach { value =>
              val parsed = integer(file, record, field, value)
              if parsed != 0 then
                throw abort(
                  file,
                  Some(record),
                  Some(field),
                  GtfsFailureCategory.UnsupportedSemantics
                )
            }
          }
          optional(row, "block_id").foreach { value =>
            if value.nonEmpty then
              throw abort(
                file,
                Some(record),
                Some("block_id"),
                GtfsFailureCategory.UnsupportedSemantics
              )
          }
          trips += TripRow(
            id,
            required(file, record, row, "route_id"),
            required(file, record, row, "service_id"),
            direction,
            optional(row, "trip_headsign"),
            optional(row, "shape_id"),
            record
          )
        case "stop_times.txt" =>
          val tripId = required(file, record, row, "trip_id")
          val stopId = required(file, record, row, "stop_id")
          val sequence = long(
            file,
            record,
            "stop_sequence",
            required(file, record, row, "stop_sequence")
          )
          if sequence < 0 then
            throw abort(
              file,
              Some(record),
              Some("stop_sequence"),
              GtfsFailureCategory.Malformed
            )
          if !stopSequences.add(tripId -> sequence) then
            duplicate(file, record, "stop_sequence")
          Vector("continuous_pickup", "continuous_drop_off").foreach(field =>
            optional(row, field).foreach(value =>
              validateContinuousRule(file, record, field, value)
            )
          )
          optional(row, "shape_dist_traveled").foreach { value =>
            if number(file, record, "shape_dist_traveled", value) < 0.0 then
              throw abort(
                file,
                Some(record),
                Some("shape_dist_traveled"),
                GtfsFailureCategory.Malformed
              )
            throw abort(
              file,
              Some(record),
              Some("shape_dist_traveled"),
              GtfsFailureCategory.UnsupportedSemantics
            )
          }
          Vector(
            "location_group_id",
            "location_id",
            "start_pickup_drop_off_window",
            "end_pickup_drop_off_window",
            "pickup_booking_rule_id",
            "drop_off_booking_rule_id"
          ).foreach { field =>
            optional(row, field).foreach(_ =>
              throw abort(
                file,
                Some(record),
                Some(field),
                GtfsFailureCategory.UnsupportedSemantics
              )
            )
          }
          optional(row, "stop_headsign").foreach { value =>
            if value.nonEmpty then
              throw abort(
                file,
                Some(record),
                Some("stop_headsign"),
                GtfsFailureCategory.UnsupportedSemantics
              )
          }
          val timepoint = optional(row, "timepoint").map { value =>
            val parsed = integer(file, record, "timepoint", value)
            if parsed != 0 && parsed != 1 then
              throw abort(
                file,
                Some(record),
                Some("timepoint"),
                GtfsFailureCategory.Malformed
              )
            parsed
          }
          val pickup = optional(row, "pickup_type")
          val dropOff = optional(row, "drop_off_type")
          pickup.foreach(value =>
            validateAccessRule(file, record, "pickup_type", value)
          )
          dropOff.foreach(value =>
            validateAccessRule(file, record, "drop_off_type", value)
          )
          val arrival = optional(row, "arrival_time").map(
            parseServiceTime(file, record, "arrival_time", _)
          )
          val departure = optional(row, "departure_time").map(
            parseServiceTime(file, record, "departure_time", _)
          )
          stopTimesByTrip.getOrElseUpdate(
            tripId,
            mutable.ArrayBuffer.empty
          ) match
            case grouped if grouped.size >= limits.maxChildrenPerAggregate =>
              throw abort(
                file,
                Some(record),
                Some("trip_id"),
                GtfsFailureCategory.LimitExceeded
              )
            case grouped =>
              grouped += StopTimeRow(
                tripId,
                stopId,
                sequence,
                arrival,
                departure,
                timepoint,
                pickup,
                dropOff,
                record
              )
        case "calendar.txt" =>
          val serviceId = required(file, record, row, "service_id")
          val weekdays = Vector(
            "monday" -> DayOfWeek.MONDAY,
            "tuesday" -> DayOfWeek.TUESDAY,
            "wednesday" -> DayOfWeek.WEDNESDAY,
            "thursday" -> DayOfWeek.THURSDAY,
            "friday" -> DayOfWeek.FRIDAY,
            "saturday" -> DayOfWeek.SATURDAY,
            "sunday" -> DayOfWeek.SUNDAY
          ).collect {
            case (field, day) if boolean(file, record, field, row(field)) => day
          }.toSet
          val start = serviceDate(
            file,
            record,
            "start_date",
            required(file, record, row, "start_date")
          )
          val end = serviceDate(
            file,
            record,
            "end_date",
            required(file, record, row, "end_date")
          )
          val weekly = domain(
            file,
            record,
            Some("start_date"),
            WeeklyService.from(start, end, weekdays)
          )
          if calendars.contains(serviceId) then
            duplicate(file, record, "service_id")
          calendars.put(serviceId, CalendarRow(serviceId, weekly, record))
        case "calendar_dates.txt" =>
          val serviceId = required(file, record, row, "service_id")
          val date = serviceDate(
            file,
            record,
            "date",
            required(file, record, row, "date")
          )
          val kind = integer(
            file,
            record,
            "exception_type",
            required(file, record, row, "exception_type")
          )
          val exception = kind match
            case 1 => ServiceException.Added
            case 2 => ServiceException.Removed
            case _ =>
              throw abort(
                file,
                Some(record),
                Some("exception_type"),
                GtfsFailureCategory.Malformed
              )
          if !exceptionDates.add(serviceId -> date.value) then
            duplicate(file, record, "date")
          val grouped = calendarDatesByService.getOrElseUpdate(
            serviceId,
            mutable.ArrayBuffer.empty
          )
          if grouped.size >= limits.maxChildrenPerAggregate then
            throw abort(
              file,
              Some(record),
              Some("service_id"),
              GtfsFailureCategory.LimitExceeded
            )
          grouped += CalendarDateRow(serviceId, date, exception, record)
        case "shapes.txt" =>
          val id = required(file, record, row, "shape_id")
          val sequence = long(
            file,
            record,
            "shape_pt_sequence",
            required(file, record, row, "shape_pt_sequence")
          )
          if sequence < 0 then
            throw abort(
              file,
              Some(record),
              Some("shape_pt_sequence"),
              GtfsFailureCategory.Malformed
            )
          if !shapeSequences.add(id -> sequence) then
            duplicate(file, record, "shape_pt_sequence")
          val position = geoPosition(
            file,
            record,
            "shape_pt_lat",
            number(
              file,
              record,
              "shape_pt_lat",
              required(file, record, row, "shape_pt_lat")
            ),
            "shape_pt_lon",
            number(
              file,
              record,
              "shape_pt_lon",
              required(file, record, row, "shape_pt_lon")
            )
          )
          val distance = optional(row, "shape_dist_traveled").map(
            number(file, record, "shape_dist_traveled", _)
          )
          distance.foreach { value =>
            if value < 0.0 then
              throw abort(
                file,
                Some(record),
                Some("shape_dist_traveled"),
                GtfsFailureCategory.Malformed
              )
          }
          val grouped =
            shapesById.getOrElseUpdate(id, mutable.ArrayBuffer.empty)
          if grouped.size >= limits.maxChildrenPerAggregate then
            throw abort(
              file,
              Some(record),
              Some("shape_id"),
              GtfsFailureCategory.LimitExceeded
            )
          grouped += ShapeRow(id, sequence, position, distance, record)
        case "frequencies.txt" =>
          val tripId = required(file, record, row, "trip_id")
          val start = parseServiceTime(
            file,
            record,
            "start_time",
            required(file, record, row, "start_time")
          )
          val end = parseServiceTime(
            file,
            record,
            "end_time",
            required(file, record, row, "end_time")
          )
          val headway = long(
            file,
            record,
            "headway_secs",
            required(file, record, row, "headway_secs")
          )
          if headway <= 0 then
            throw abort(
              file,
              Some(record),
              Some("headway_secs"),
              GtfsFailureCategory.Malformed
            )
          val exact = optional(row, "exact_times") match
            case None | Some("0") => false
            case Some("1")        => true
            case Some(_)          =>
              throw abort(
                file,
                Some(record),
                Some("exact_times"),
                GtfsFailureCategory.UnsupportedSemantics
              )
          val grouped =
            frequenciesByTrip.getOrElseUpdate(tripId, mutable.ArrayBuffer.empty)
          if grouped.size >= limits.maxChildrenPerAggregate then
            throw abort(
              file,
              Some(record),
              Some("trip_id"),
              GtfsFailureCategory.LimitExceeded
            )
          grouped += FrequencyRow(tripId, start, end, headway, exact, record)
        case "feed_info.txt" =>
          if feedInfo.nonEmpty then duplicate(file, record, "feed_version")
          val start = optional(row, "feed_start_date").map(
            serviceDate(file, record, "feed_start_date", _).value
          )
          val end = optional(row, "feed_end_date").map(
            serviceDate(file, record, "feed_end_date", _).value
          )
          feedInfo += FeedInfoRow(
            optional(row, "feed_version"),
            start,
            end,
            record
          )
        case _ =>
          throw abort(
            file,
            Some(record),
            None,
            GtfsFailureCategory.UnsupportedSemantics
          )

    private def retainRow(
        file: String,
        record: Long,
        row: Map[String, String]
    ): Unit =
      val estimate = BigInt(128) + row.iterator.map { case (key, value) =>
        BigInt(key.length + value.length) * 2 + 24
      }.sum
      reserve(file, record, estimate)

    private def reserve(file: String, record: Long, bytes: BigInt): Unit =
      val next = BigInt(retainedBytes) + bytes
      if next > limits.maxGroupingBytes then
        throw abort(file, Some(record), None, GtfsFailureCategory.LimitExceeded)
      retainedBytes = next.toLong

    def finish(): GtfsParsedSchedule =
      val missing = Set(
        "agency.txt",
        "stops.txt",
        "routes.txt",
        "trips.txt",
        "stop_times.txt"
      ).diff(seenTables.toSet)
      if missing.nonEmpty then
        throw abort("archive.zip", None, None, GtfsFailureCategory.Malformed)
      if !seenTables.contains("calendar.txt") &&
        !seenTables.contains("calendar_dates.txt")
      then throw abort("archive.zip", None, None, GtfsFailureCategory.Malformed)
      if calendars.isEmpty && calendarDatesByService.isEmpty then
        throw abort("archive.zip", None, None, GtfsFailureCategory.Malformed)
      if agencies.isEmpty || stops.isEmpty || routes.isEmpty || !hasTripRows
      then throw abort("archive.zip", None, None, GtfsFailureCategory.Malformed)
      if !request.datasetId.equals(version.datasetId) then
        throw abort(
          "archive.zip",
          None,
          None,
          GtfsFailureCategory.InvalidReference
        )
      build()

    private def weeklyBoundary(
        start: LocalDate,
        end: LocalDate,
        weekdays: Set[DayOfWeek],
        removedDates: Set[LocalDate],
        first: Boolean
    ): Option[LocalDate] =
      if start.isAfter(end) || weekdays.isEmpty then None
      else
        val candidates = weekdays.toVector.map { weekday =>
          val offset =
            if first then
              Math.floorMod(
                weekday.getValue - start.getDayOfWeek.getValue,
                7
              )
            else
              Math.floorMod(
                end.getDayOfWeek.getValue - weekday.getValue,
                7
              )
          var candidate =
            if first then start.plusDays(offset.toLong)
            else end.minusDays(offset.toLong)
          while !candidate.isBefore(start) && !candidate.isAfter(end) &&
            removedDates.contains(candidate)
          do
            candidate =
              if first then candidate.plusWeeks(1L)
              else candidate.minusWeeks(1L)
          Option.when(!candidate.isBefore(start) && !candidate.isAfter(end))(
            candidate
          )
        }.flatten
        if first then candidates.minOption else candidates.maxOption

    private def serviceEvidenceDates(
        serviceId: String,
        lowerBound: Option[LocalDate],
        upperBound: Option[LocalDate]
    ): Vector[LocalDate] =
      val exceptionRows =
        calendarDatesByService.get(serviceId).fold(Vector.empty)(_.toVector)
      val removedDates = exceptionRows.collect {
        case row if row.exception == ServiceException.Removed => row.date.value
      }.toSet
      val weeklyDates = calendars
        .get(serviceId)
        .flatMap { row =>
          val start = lowerBound.fold(row.weekly.startDate.value) { lower =>
            if lower.isAfter(row.weekly.startDate.value) then lower
            else row.weekly.startDate.value
          }
          val end = upperBound.fold(row.weekly.endDate.value) { upper =>
            if upper.isBefore(row.weekly.endDate.value) then upper
            else row.weekly.endDate.value
          }
          val first = weeklyBoundary(
            start,
            end,
            row.weekly.daysOfWeek,
            removedDates,
            first = true
          )
          val last = weeklyBoundary(
            start,
            end,
            row.weekly.daysOfWeek,
            removedDates,
            first = false
          )
          Option.when(first.nonEmpty && last.nonEmpty)(
            Vector(first.get, last.get)
          )
        }
        .getOrElse(Vector.empty)
      val addedDates = exceptionRows
        .collect {
          case row if row.exception == ServiceException.Added => row.date.value
        }
        .filter { date =>
          lowerBound.forall(bound => !date.isBefore(bound)) &&
          upperBound.forall(bound => !date.isAfter(bound))
        }
      weeklyDates ++ addedDates

    private def periodEvidenceFor(
        referencedServiceIds: Set[String],
        sourceInfo: Option[FeedInfoRow],
        timeZone: ZoneId
    ): GtfsPeriodEvidence =
      sourceInfo.foreach { info =>
        if info.startDate.exists(start =>
            info.endDate.exists(_.isBefore(start))
          )
        then
          throw abort(
            "feed_info.txt",
            Some(info.record),
            None,
            GtfsFailureCategory.Malformed
          )
      }
      val evidence = referencedServiceIds.toVector.flatMap(serviceId =>
        serviceEvidenceDates(serviceId, None, None)
      )
      val boundedEvidence = referencedServiceIds.toVector.exists(serviceId =>
        serviceEvidenceDates(
          serviceId,
          sourceInfo.flatMap(_.startDate),
          sourceInfo.flatMap(_.endDate)
        ).nonEmpty
      )
      GtfsPeriodEvidence(
        sourceInfo.flatMap(_.version),
        timeZone,
        sourceInfo.flatMap(_.startDate),
        sourceInfo.flatMap(_.endDate),
        evidence.minOption,
        evidence.maxOption,
        boundedEvidence,
        sourceInfo.map(_.record),
        ignoredOptionalTables,
        attributionsCsv,
        licensesCsv
      )

    private def build(): GtfsParsedSchedule =
      val namespace = SourceNamespace.forDataset(request.datasetId)
      if agencies.exists(_.id.isEmpty) && agencies.size != 1 then
        throw abort(
          "agency.txt",
          agencies.find(_.id.isEmpty).map(_.record),
          Some("agency_id"),
          GtfsFailureCategory.InvalidReference
        )
      val resolvedAgencyRows = agencies.map { row =>
        val raw = row.id.getOrElse("__gtfs_single_agency__")
        if !agencyIds.add(raw) && row.id.isEmpty then
          throw abort(
            "agency.txt",
            Some(row.record),
            Some("agency_id"),
            GtfsFailureCategory.InvalidReference
          )
        raw -> row
      }.toMap
      if resolvedAgencyRows.size != agencies.size then
        throw abort(
          "agency.txt",
          None,
          Some("agency_id"),
          GtfsFailureCategory.InvalidReference
        )
      val zones = agencies.map(_.timeZone).distinct
      if zones.size != 1 then
        throw abort(
          "agency.txt",
          None,
          Some("agency_timezone"),
          GtfsFailureCategory.UnsupportedSemantics
        )
      val zone = zones.head
      version.timeZone.foreach { versionZone =>
        if versionZone != zone then
          throw abort(
            "agency.txt",
            None,
            Some("agency_timezone"),
            GtfsFailureCategory.InvalidReference
          )
      }

      val serviceIds = calendars.keySet.toSet ++ calendarDatesByService.keySet
      val referencedServiceIds = trips.iterator.map(_.serviceId).toSet
      val areaRows =
        stops.filter(_.locationType == 1).map(row => row.id -> row).toMap
      val stopRows =
        stops.filter(_.locationType == 0).map(row => row.id -> row).toMap
      stops.foreach { row =>
        row.parentStation.foreach { parent =>
          if row.locationType != 0 || !areaRows.contains(parent) then
            throw abort(
              "stops.txt",
              Some(row.record),
              Some("parent_station"),
              GtfsFailureCategory.InvalidReference
            )
        }
        if row.locationType == 0 && row.latitude.isEmpty then
          throw abort(
            "stops.txt",
            Some(row.record),
            Some("stop_lat"),
            GtfsFailureCategory.Malformed
          )
      }

      val shapeIds = shapesById.keySet.toSet
      trips.foreach { row =>
        if !routeIds.contains(row.routeId) then
          throw abort(
            "trips.txt",
            Some(row.record),
            Some("route_id"),
            GtfsFailureCategory.InvalidReference
          )
        if !serviceIds.contains(row.serviceId) then
          throw abort(
            "trips.txt",
            Some(row.record),
            Some("service_id"),
            GtfsFailureCategory.InvalidReference
          )
        row.shapeId.foreach { shapeId =>
          if !shapeIds.contains(shapeId) then
            throw abort(
              "trips.txt",
              Some(row.record),
              Some("shape_id"),
              GtfsFailureCategory.InvalidReference
            )
        }
      }
      stopTimesByTrip.foreach { case (tripId, grouped) =>
        if !tripIds.contains(tripId) then
          throw abort(
            "stop_times.txt",
            Some(grouped.head.record),
            Some("trip_id"),
            GtfsFailureCategory.InvalidReference
          )
      }
      frequenciesByTrip.foreach { case (tripId, grouped) =>
        if !tripIds.contains(tripId) then
          throw abort(
            "frequencies.txt",
            Some(grouped.head.record),
            Some("trip_id"),
            GtfsFailureCategory.InvalidReference
          )
      }
      stopTimesByTrip.valuesIterator.flatten.foreach { row =>
        if !stopRows.contains(row.stopId) then
          throw abort(
            "stop_times.txt",
            Some(row.record),
            Some("stop_id"),
            GtfsFailureCategory.InvalidReference
          )
      }
      routes.foreach { row =>
        row.agencyId.foreach { agencyId =>
          if !resolvedAgencyRows.contains(agencyId) then
            throw abort(
              "routes.txt",
              Some(row.record),
              Some("agency_id"),
              GtfsFailureCategory.InvalidReference
            )
        }
        if row.agencyId.isEmpty && resolvedAgencyRows.size != 1 then
          throw abort(
            "routes.txt",
            Some(row.record),
            Some("agency_id"),
            GtfsFailureCategory.InvalidReference
          )
      }
      if agencies.exists(_.id.isEmpty) && !resolvedAgencyRows.contains(
          "__gtfs_single_agency__"
        )
      then
        throw abort(
          "agency.txt",
          None,
          Some("agency_id"),
          GtfsFailureCategory.InvalidReference
        )

      val records = Vector.newBuilder[ScheduleRecord]
      def add[A](
          file: String,
          record: Long,
          value: Either[DomainError, A],
          static: Boolean = false
      )(
          wrap: A => ScheduleRecord
      ): Unit =
        if materializeRecords && (!static || includeStaticRecords) then
          reserve(file, record, BigInt(96))
          records += wrap(domain(file, record, None, value))

      resolvedAgencyRows.toVector.sortBy(_._1).foreach { case (rawId, row) =>
        val id = domain(
          "agency.txt",
          row.record,
          Some("agency_id"),
          AgencyId.from(namespace, rawId)
        )
        add(
          "agency.txt",
          row.record,
          Agency.from(id, Some(row.name), Some(row.timeZone)),
          static = true
        )(ScheduleRecord.AgencyValue.apply)
      }

      areaRows.toVector.sortBy(_._1).foreach { case (rawId, row) =>
        val position =
          positionOption("stops.txt", row.record, row.latitude, row.longitude)
        val id = domain(
          "stops.txt",
          row.record,
          Some("stop_id"),
          StopAreaId.from(namespace, rawId)
        )
        val wheelchairValue = row.wheelchairBoarding.getOrElse(0)
        val wheelchair = Some(
          wheelchairValue match
            case 0 => AccessibilityStatus.Unknown
            case 1 => AccessibilityStatus.Accessible
            case 2 => AccessibilityStatus.NotAccessible
            case _ =>
              throw abort(
                "stops.txt",
                Some(row.record),
                Some("wheelchair_boarding"),
                GtfsFailureCategory.Malformed
              )
        )
        add(
          "stops.txt",
          row.record,
          StopArea.from(id, row.name, position, wheelchair),
          static = true
        )(
          ScheduleRecord.StopAreaValue.apply
        )
      }

      stopRows.toVector.sortBy(_._1).foreach { case (rawId, row) =>
        val position =
          positionOption("stops.txt", row.record, row.latitude, row.longitude)
        val id = domain(
          "stops.txt",
          row.record,
          Some("stop_id"),
          StopId.from(namespace, rawId)
        )
        val parent = row.parentStation.map(value =>
          domain(
            "stops.txt",
            row.record,
            Some("parent_station"),
            StopAreaId.from(namespace, value)
          )
        )
        val wheelchairValue = row.wheelchairBoarding.getOrElse(0)
        val wheelchair = Some(
          if wheelchairValue == 0 && row.parentStation.nonEmpty then
            AccessibilityStatus.InheritedFromParent
          else
            wheelchairValue match
              case 0 => AccessibilityStatus.Unknown
              case 1 => AccessibilityStatus.Accessible
              case 2 => AccessibilityStatus.NotAccessible
              case _ =>
                throw abort(
                  "stops.txt",
                  Some(row.record),
                  Some("wheelchair_boarding"),
                  GtfsFailureCategory.Malformed
                )
        )
        add(
          "stops.txt",
          row.record,
          Stop.from(id, row.name, position, parent, wheelchair),
          static = true
        )(ScheduleRecord.StopValue.apply)
      }

      val builtRoutes = routes.toVector
        .sortBy(_.id)
        .iterator
        .map { row =>
          val id = domain(
            "routes.txt",
            row.record,
            Some("route_id"),
            RouteId.from(namespace, row.id)
          )
          val agencyRawId =
            row.agencyId.orElse(resolvedAgencyRows.keys.headOption)
          val agencyId = agencyRawId.map(value =>
            domain(
              "routes.txt",
              row.record,
              Some("agency_id"),
              AgencyId.from(namespace, value)
            )
          )
          val mode = routeMode(row.routeType)
          val route = domain(
            "routes.txt",
            row.record,
            Some("route_type"),
            Route.from(id, row.longName, row.shortName, mode, None, agencyId)
          )
          add("routes.txt", row.record, Right(route), static = true)(
            ScheduleRecord.RouteValue.apply
          )
          row.id -> id
        }
        .toMap

      (serviceIds.toVector.sorted).foreach { rawServiceId =>
        val serviceId = domain(
          "calendar.txt",
          calendars
            .get(rawServiceId)
            .map(_.record)
            .orElse(
              calendarDatesByService
                .get(rawServiceId)
                .flatMap(_.headOption.map(_.record))
            )
            .getOrElse(1L),
          Some("service_id"),
          ServiceId.from(namespace, rawServiceId)
        )
        val weekly = calendars.get(rawServiceId).map(_.weekly)
        val exceptionValues = calendarDatesByService
          .get(rawServiceId)
          .toVector
          .flatMap(_.toVector.sortBy(_.date.value))
          .map { row =>
            domain(
              "calendar_dates.txt",
              row.record,
              Some("date"),
              ServiceExceptionDate.from(row.date, row.exception)
            )
          }
        val calendar = domain(
          "calendar.txt",
          calendars.get(rawServiceId).map(_.record).getOrElse(1L),
          Some("service_id"),
          ServiceCalendar.from(version.id, serviceId, weekly, exceptionValues)
        )
        add(
          "calendar.txt",
          calendars.get(rawServiceId).map(_.record).getOrElse(1L),
          Right(calendar),
          static = true
        )(ScheduleRecord.CalendarValue.apply)
      }

      shapesById.toVector.sortBy(_._1).foreach { case (rawId, rawPoints) =>
        val sorted = rawPoints.toVector.sortBy(_.sequence)
        var previousDistance = Option.empty[Double]
        val points = sorted.map { point =>
          point.distance.foreach { current =>
            if previousDistance.exists(_ > current) then
              throw abort(
                "shapes.txt",
                Some(point.record),
                Some("shape_dist_traveled"),
                GtfsFailureCategory.Malformed
              )
            previousDistance = Some(current)
          }
          reserve("shapes.txt", point.record, BigInt(64))
          val sequence = domain(
            "shapes.txt",
            point.record,
            Some("shape_pt_sequence"),
            ShapeSequence.from(point.sequence)
          )
          val distance = point.distance.map(value =>
            domain(
              "shapes.txt",
              point.record,
              Some("shape_dist_traveled"),
              ShapeDistance.from(value, DistanceUnit.Unknown("gtfs"))
            )
          )
          domain(
            "shapes.txt",
            point.record,
            None,
            ShapePoint.from(sequence, point.position, distance)
          )
        }
        val id = domain(
          "shapes.txt",
          sorted.head.record,
          Some("shape_id"),
          ShapeId.from(namespace, rawId)
        )
        val shape = domain(
          "shapes.txt",
          sorted.head.record,
          Some("shape_id"),
          RouteShape.from(id, version.id, points)
        )
        add("shapes.txt", sorted.head.record, Right(shape), static = true)(
          ScheduleRecord.ShapeValue.apply
        )
      }

      trips.toVector.sortBy(_.id).foreach { row =>
        val routeId = builtRoutes.getOrElse(
          row.routeId,
          throw abort(
            "trips.txt",
            Some(row.record),
            Some("route_id"),
            GtfsFailureCategory.InvalidReference
          )
        )
        val serviceId = domain(
          "trips.txt",
          row.record,
          Some("service_id"),
          ServiceId.from(namespace, row.serviceId)
        )
        val tripId = domain(
          "trips.txt",
          row.record,
          Some("trip_id"),
          TripId.from(namespace, row.id)
        )
        val direction = row.direction.map(value =>
          domain(
            "trips.txt",
            row.record,
            Some("direction_id"),
            DirectionId.from(namespace, value)
          )
        )
        val shape = row.shapeId.map(value =>
          domain(
            "trips.txt",
            row.record,
            Some("shape_id"),
            ShapeId.from(namespace, value)
          )
        )
        val rawStops = stopTimesByTrip
          .getOrElse(row.id, mutable.ArrayBuffer.empty)
          .toVector
          .sortBy(_.sequence)
        if rawStops.isEmpty then
          throw abort(
            "trips.txt",
            Some(row.record),
            Some("trip_id"),
            GtfsFailureCategory.InvalidReference
          )
        if rawStops.head.arrival.isEmpty || rawStops.last.arrival.isEmpty
        then
          throw abort(
            "stop_times.txt",
            Some(rawStops.head.record),
            None,
            GtfsFailureCategory.Malformed
          )
        var previousSequence = Option.empty[Long]
        var previousDeparture = Option.empty[ServiceTime]
        val stopTimes = rawStops.map { stopTime =>
          if previousSequence.exists(_ >= stopTime.sequence) then
            throw abort(
              "stop_times.txt",
              Some(stopTime.record),
              Some("stop_sequence"),
              GtfsFailureCategory.Malformed
            )
          previousSequence = Some(stopTime.sequence)
          val timepoint = stopTime.timepoint.getOrElse(1)
          if timepoint == 1 &&
            (stopTime.arrival.isEmpty || stopTime.departure.isEmpty)
          then
            throw abort(
              "stop_times.txt",
              Some(stopTime.record),
              Some("timepoint"),
              GtfsFailureCategory.Malformed
            )
          if stopTime.arrival.isEmpty && stopTime.departure.isEmpty &&
            timepoint != 0
          then
            throw abort(
              "stop_times.txt",
              Some(stopTime.record),
              Some("timepoint"),
              GtfsFailureCategory.Malformed
            )
          if stopTime.arrival
              .exists(arrival => previousDeparture.exists(_ > arrival))
          then
            throw abort(
              "stop_times.txt",
              Some(stopTime.record),
              Some("arrival_time"),
              GtfsFailureCategory.Malformed
            )
          stopTime.departure.orElse(stopTime.arrival).foreach { time =>
            previousDeparture = Some(time)
          }
          val stopId = domain(
            "stop_times.txt",
            stopTime.record,
            Some("stop_id"),
            StopId.from(namespace, stopTime.stopId)
          )
          val sequence = domain(
            "stop_times.txt",
            stopTime.record,
            Some("stop_sequence"),
            StopSequence.from(stopTime.sequence)
          )
          val precision = Some(timepoint match {
            case 0 => TimepointPrecision.Approximate
            case 1 => TimepointPrecision.Exact
            case _ =>
              throw abort(
                "stop_times.txt",
                Some(stopTime.record),
                Some("timepoint"),
                GtfsFailureCategory.Malformed
              )
          })
          val pickup = Some(
            accessRule(
              "stop_times.txt",
              stopTime.record,
              "pickup_type",
              stopTime.pickup.getOrElse("0")
            )
          )
          val dropOff = Some(
            accessRule(
              "stop_times.txt",
              stopTime.record,
              "drop_off_type",
              stopTime.dropOff.getOrElse("0")
            )
          )
          reserve("stop_times.txt", stopTime.record, BigInt(64))
          domain(
            "stop_times.txt",
            stopTime.record,
            None,
            StopTime.from(
              sequence,
              stopId,
              stopTime.arrival,
              stopTime.departure,
              precision,
              pickup,
              dropOff
            )
          )
        }
        val windows = frequenciesByTrip
          .get(row.id)
          .toVector
          .flatMap(_.toVector)
          .sortBy(_.start.seconds)
          .map { frequency =>
            val semantics = if frequency.exactTimes then
              FrequencySemantics.ExactHeadwaySchedule
            else FrequencySemantics.HeadwayBased
            domain(
              "frequencies.txt",
              frequency.record,
              Some("start_time"),
              FrequencyWindow.from(
                frequency.start,
                frequency.end,
                frequency.headwaySeconds,
                semantics
              )
            )
          }
        val trip = domain(
          "trips.txt",
          row.record,
          Some("trip_id"),
          Trip.from(
            tripId,
            version.id,
            routeId,
            serviceId,
            direction,
            row.headsign,
            shape,
            stopTimes,
            windows,
            Some(zone)
          )
        )
        add("trips.txt", row.record, Right(trip))(
          ScheduleRecord.TripValue.apply
        )
      }

      val unreferencedTrips =
        (stopTimesByTrip.keySet ++ frequenciesByTrip.keySet).diff(tripIds.toSet)
      if unreferencedTrips.nonEmpty then
        throw abort(
          "stop_times.txt",
          None,
          Some("trip_id"),
          GtfsFailureCategory.InvalidReference
        )

      attributionReferences.foreach { case (reference, record) =>
        val exists = reference.split(":", 2) match
          case Array("agency", id) => agencyIds.contains(id)
          case Array("route", id)  => routeIds.contains(id)
          case Array("trip", id)   =>
            tripPartition.nonEmpty || tripIds.contains(id)
          case _ => false
        if !exists then
          throw abort(
            "attributions.txt",
            Some(record),
            None,
            GtfsFailureCategory.InvalidReference
          )
      }

      val sourceInfo = feedInfo.headOption
      val periodEvidence = periodEvidenceFor(
        referencedServiceIds,
        sourceInfo,
        zone
      )
      val effectivePeriod =
        if validateVersionPeriod then
          effectivePeriodFromEvidence(periodEvidence) match
            case Left(error)   => throw abort(error.diagnostic)
            case Right(period) => period
        else None
      if validateVersionPeriod then
        version.effectivePeriod.foreach { existing =>
          if !effectivePeriod.contains(existing) then
            throw abort(
              "feed_info.txt",
              sourceInfo.map(_.record),
              None,
              GtfsFailureCategory.InvalidReference
            )
        }
      val output = records.result()
      new GtfsParsedSchedule(
        GtfsScheduleMetadata(
          periodEvidence.feedVersion,
          effectivePeriod,
          zone,
          ignoredOptionalTables,
          attributionsCsv,
          licensesCsv
        ),
        output,
        GtfsPartitionStats(
          retainedBytes,
          trips.size,
          stopTimesByTrip.valuesIterator.map(_.size.toLong).sum
        ),
        periodEvidence
      )

  private[toolycity] def metadataFromBytes[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits = GtfsLimits.defaults,
      sharedBudget: Option[GtfsReplayBudget] = None
  ): F[Either[GtfsParseFailure, GtfsScheduleMetadata]] =
    GtfsParserConcurrency
      .permit[F](limits.maxConcurrentAcquisitions, limits.maxElapsed)
      .use(ownership =>
        metadataFromBytesOwned(
          request,
          version,
          bytes,
          limits,
          sharedBudget,
          ownership
        )
      )

  private[gtfs] def metadataFromBytesOwned[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits,
      sharedBudget: Option[GtfsReplayBudget],
      ownership: GtfsParserConcurrency.Ownership
  ): F[Either[GtfsParseFailure, GtfsScheduleMetadata]] =
    val F = Async[F]
    if request == null || version == null || limits == null || bytes == null
      || ownership == null
    then F.pure(Left(failure(None, None, None, GtfsFailureCategory.Malformed)))
    else if request.datasetId != version.datasetId then
      F.pure(
        Left(failure(None, None, None, GtfsFailureCategory.InvalidReference))
      )
    else if bytes.length.toLong > limits.maxCompressedZipBytes then
      F.pure(Left(failure(None, None, None, GtfsFailureCategory.LimitExceeded)))
    else if limits.maxReplayPasses < TripPartitionCount then
      F.pure(Left(failure(None, None, None, GtfsFailureCategory.LimitExceeded)))
    else
      val budget = sharedBudget.getOrElse(replayBudget(limits))
      def loop(
          partition: Int,
          accumulated: Option[GtfsPeriodEvidence]
      ): F[Either[GtfsParseFailure, GtfsScheduleMetadata]] =
        if partition >= TripPartitionCount then
          accumulated match
            case Some(evidence) =>
              F.pure(finalizeMetadata(evidence, version))
            case None =>
              F.pure(
                Left(failure(None, None, None, GtfsFailureCategory.Malformed))
              )
        else
          parsePartition[F](
            request,
            version,
            bytes,
            limits,
            partition,
            includeStaticRecords = false,
            materializeRecords = false,
            budget
          ).flatMap {
            case Left(error)   => F.pure(Left(error))
            case Right(parsed) =>
              accumulated match
                case None => loop(partition + 1, Some(parsed.periodEvidence))
                case Some(previous) =>
                  mergePeriodEvidence(previous, parsed.periodEvidence) match
                    case Left(error)   => F.pure(Left(error))
                    case Right(merged) => loop(partition + 1, Some(merged))
          }
      ownership
        .within(
          loop(0, None),
          F.pure(
            Left(
              failure(None, None, None, GtfsFailureCategory.DeadlineExceeded)
            )
          )
        )
        .handleErrorWith {
          case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
            F.pure(
              Left(
                failure(
                  None,
                  None,
                  None,
                  GtfsFailureCategory.DeadlineExceeded
                )
              )
            )
          case error => F.raiseError(error)
        }
        .timeoutTo(
          limits.maxElapsed,
          F.pure(
            Left(
              failure(None, None, None, GtfsFailureCategory.DeadlineExceeded)
            )
          )
        )

  private[toolycity] def acquisitionFromBytes[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits = GtfsLimits.defaults,
      sharedBudget: Option[GtfsReplayBudget] = None,
      validatedMetadata: Option[GtfsScheduleMetadata] = None
  ): Resource[F, Either[ProviderError, ScheduleAcquisition[F]]] =
    GtfsParserConcurrency
      .permit[F](limits.maxConcurrentAcquisitions, limits.maxElapsed)
      .evalMap(ownership =>
        acquisitionFromBytesOwned(
          request,
          version,
          bytes,
          limits,
          sharedBudget,
          validatedMetadata,
          ownership
        )
      )

  private[gtfs] def acquisitionFromBytesOwned[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits,
      sharedBudget: Option[GtfsReplayBudget],
      validatedMetadata: Option[GtfsScheduleMetadata],
      ownership: GtfsParserConcurrency.Ownership
  ): F[Either[ProviderError, ScheduleAcquisition[F]]] =
    val F = Async[F]
    if request == null then
      F.raiseError(
        new IllegalArgumentException("GTFS schedule request is missing")
      )
    else if version == null || limits == null || bytes == null || ownership == null
    then F.pure(Left(malformedProviderError(request)))
    else if request.datasetId != version.datasetId then
      F.pure(Left(malformedProviderError(request)))
    else if bytes.length.toLong > limits.maxCompressedZipBytes ||
      limits.maxReplayPasses <
        TripPartitionCount * (if validatedMetadata.isEmpty then 2 else 1)
    then F.pure(Left(limitProviderError(request)))
    else
      val budget = sharedBudget.getOrElse(replayBudget(limits))
      val metadataResult = validatedMetadata match
        case Some(metadata) =>
          if version.effectivePeriod == metadata.effectivePeriod &&
            version.timeZone.forall(_ == metadata.timeZone)
          then F.pure(Right(metadata))
          else
            F.pure(
              Left(
                failure(
                  Some("feed_info.txt"),
                  None,
                  None,
                  GtfsFailureCategory.InvalidReference
                )
              )
            )
        case None =>
          metadataFromBytesOwned[F](
            request,
            version,
            bytes,
            limits,
            Some(budget),
            ownership
          )
      metadataResult.map {
        case Left(error) =>
          Left(error.toProviderError(request.providerId, request.feedId))
        case Right(_) =>
          val rawChunks = Stream
            .range(0, TripPartitionCount)
            .covary[F]
            .flatMap { partition =>
              Stream
                .eval(
                  parsePartition[F](
                    request,
                    version,
                    bytes,
                    limits,
                    partition,
                    includeStaticRecords = partition == 0,
                    materializeRecords = true,
                    budget
                  )
                )
                .flatMap {
                  case Left(error) =>
                    Stream
                      .emit(
                        Left(
                          error.toProviderError(
                            request.providerId,
                            request.feedId
                          )
                        )
                      )
                      .covary[F]
                  case Right(parsed) =>
                    val chunkValues = parsed.records
                      .grouped(ScheduleChunk.MaxRecords)
                      .map { group =>
                        ScheduleChunk
                          .from(group.toVector)
                          .leftMap(_ => malformedProviderError(request))
                      }
                    Stream.fromIterator(chunkValues, chunkSize = 1).covary[F]
                }
            }
          val chunks = ownership.withinStream(
            rawChunks,
            Left(ProviderError.Timeout(request.providerId, request.feedId))
          )
          ScheduleAcquisition
            .from(request, version, chunks)
            .leftMap(_ => malformedProviderError(request))
      }

  private[gtfs] def partitionStatsFromBytes[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits = GtfsLimits.defaults
  ): F[Either[GtfsParseFailure, Vector[GtfsPartitionStats]]] =
    val F = Async[F]
    if request == null || version == null || bytes == null || limits == null
    then F.pure(Left(failure(None, None, None, GtfsFailureCategory.Malformed)))
    else
      val budget = replayBudget(limits)
      Stream
        .range(0, TripPartitionCount)
        .covary[F]
        .evalMap(partition =>
          parsePartition[F](
            request,
            version,
            bytes,
            limits,
            partition,
            includeStaticRecords = false,
            materializeRecords = false,
            budget = budget
          )
        )
        .compile
        .toVector
        .map { results =>
          results.collectFirst { case Left(error) => error } match
            case Some(error) => Left(error)
            case None        =>
              Right(results.collect { case Right(parsed) => parsed.stats })
        }

  private def parsePartition[F[_]: Async](
      request: ScheduleRequest,
      version: ScheduleVersion,
      bytes: Array[Byte],
      limits: GtfsLimits,
      partition: Int,
      includeStaticRecords: Boolean,
      materializeRecords: Boolean,
      budget: GtfsReplayBudget
  ): F[Either[GtfsParseFailure, GtfsParsedSchedule]] =
    val F = Async[F]
    if !budget.beginPass(bytes.length.toLong) then
      F.pure(Left(failure(None, None, None, GtfsFailureCategory.LimitExceeded)))
    else
      val state = new State(
        request,
        version,
        limits,
        Some(partition),
        TripPartitionCount,
        includeStaticRecords,
        materializeRecords,
        validateVersionPeriod = false,
        budget = budget
      )
      GtfsZip
        .entries[F](bytes, limits, budget)
        .evalMap {
          case Left(error)  => F.raiseError[Unit](abort(error.diagnostic))
          case Right(entry) => state.accept[F](entry)
        }
        .compile
        .drain
        .attempt
        .flatMap {
          case Left(abort: GtfsParseAbort) => F.pure(Left(abort.failure))
          case Left(_)                     =>
            F.pure(
              Left(failure(None, None, None, GtfsFailureCategory.Malformed))
            )
          case Right(_) =>
            F.blocking {
              try Right(state.finish())
              catch case abort: GtfsParseAbort => Left(abort.failure)
            }
        }

  private def mergePeriodEvidence(
      left: GtfsPeriodEvidence,
      right: GtfsPeriodEvidence
  ): Either[GtfsParseFailure, GtfsPeriodEvidence] =
    val metadataMatches =
      left.feedVersion == right.feedVersion &&
        left.timeZone == right.timeZone &&
        left.publisherStart == right.publisherStart &&
        left.publisherEnd == right.publisherEnd &&
        left.ignoredOptionalTableCount == right.ignoredOptionalTableCount &&
        left.attributionsCsv == right.attributionsCsv &&
        left.licensesCsv == right.licensesCsv
    if !metadataMatches then
      Left(failure(None, None, None, GtfsFailureCategory.InvalidReference))
    else
      val firstDates =
        Vector(left.firstServiceDate, right.firstServiceDate).flatten
      val lastDates =
        Vector(left.lastServiceDate, right.lastServiceDate).flatten
      Right(
        left.copy(
          firstServiceDate = firstDates.minOption,
          lastServiceDate = lastDates.maxOption,
          hasBoundedServiceDate =
            left.hasBoundedServiceDate || right.hasBoundedServiceDate
        )
      )

  private def effectivePeriodFromEvidence(
      evidence: GtfsPeriodEvidence
  ): Either[GtfsParseFailure, Option[EffectivePeriod]] =
    (evidence.firstServiceDate, evidence.lastServiceDate) match
      case (Some(first), Some(last)) =>
        val start = evidence.publisherStart.fold(first) { lower =>
          if lower.isAfter(first) then lower else first
        }
        val end = evidence.publisherEnd.fold(last) { upper =>
          if upper.isBefore(last) then upper else last
        }
        if start.isAfter(end) || !evidence.hasBoundedServiceDate then
          Left(
            failure(
              Some("feed_info.txt"),
              evidence.feedRecord,
              None,
              GtfsFailureCategory.InvalidReference
            )
          )
        else
          EffectivePeriod
            .from(start, end)
            .left
            .map(_ =>
              failure(
                Some("feed_info.txt"),
                evidence.feedRecord,
                None,
                GtfsFailureCategory.Malformed
              )
            )
            .map(Some(_))
      case _ =>
        Left(
          failure(
            Some("calendar.txt"),
            None,
            Some("service_id"),
            GtfsFailureCategory.Malformed
          )
        )

  private def finalizeMetadata(
      evidence: GtfsPeriodEvidence,
      version: ScheduleVersion
  ): Either[GtfsParseFailure, GtfsScheduleMetadata] =
    effectivePeriodFromEvidence(evidence).flatMap { effectivePeriod =>
      val versionMatches = version.effectivePeriod.forall(existing =>
        effectivePeriod.contains(existing)
      )
      if !versionMatches then
        Left(
          failure(
            Some("feed_info.txt"),
            evidence.feedRecord,
            None,
            GtfsFailureCategory.InvalidReference
          )
        )
      else
        Right(
          GtfsScheduleMetadata(
            evidence.feedVersion,
            effectivePeriod,
            evidence.timeZone,
            evidence.ignoredOptionalTableCount,
            evidence.attributionsCsv,
            evidence.licensesCsv
          )
        )
    }

  def acquisition[F[_]: Async](
      input: GtfsScheduleInput[F],
      version: ScheduleVersion,
      limits: GtfsLimits = GtfsLimits.defaults
  ): F[Either[ProviderError, ScheduleAcquisition[F]]] =
    val F = summon[Async[F]]
    if input == null then
      F.raiseError(
        new IllegalArgumentException("GTFS schedule input is missing")
      )
    else if version == null || limits == null then
      F.pure(Left(malformedProviderError(input.request)))
    else if input.request.datasetId != version.datasetId then
      F.pure(Left(malformedProviderError(input.request)))
    else
      val work = Stream
        .resource(
          GtfsParserConcurrency.permit[F](
            limits.maxConcurrentAcquisitions,
            limits.maxElapsed
          )
        )
        .flatMap { ownership =>
          val acquisition = Stream
            .eval {
              ownership.within(
                input.source.open
                  .use(source =>
                    source
                      .take(limits.maxCompressedZipBytes + 1L)
                      .compile
                      .to(Array)
                  )
                  .attempt
                  .flatMap {
                    case Left(_) =>
                      F.pure(Left(malformedProviderError(input.request)))
                    case Right(bytes) =>
                      acquisitionFromBytesOwned(
                        input.request,
                        version,
                        bytes,
                        limits,
                        None,
                        None,
                        ownership
                      )
                  },
                F.pure(
                  Left(
                    ProviderError.Timeout(
                      input.request.providerId,
                      input.request.feedId
                    )
                  )
                )
              )
            }
            .flatMap {
              case Left(error)  => Stream.emit(Left(error))
              case Right(value) => value.chunks
            }
          acquisition
        }
        .covary[F]
      val chunks = work.handleErrorWith {
        case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
          Stream.emit(
            Left(
              ProviderError.Timeout(
                input.request.providerId,
                input.request.feedId
              )
            )
          )
        case error => Stream.raiseError[F](error)
      }
      F.pure(
        ScheduleAcquisition
          .from(input.request, version, chunks)
          .leftMap(_ => malformedProviderError(input.request))
      )

  private def malformedProviderError(
      request: ScheduleRequest
  ): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )

  private def limitProviderError(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )

  private def routeMode(value: Int): TransportMode = value match
    case 0     => TransportMode.Tram
    case 1     => TransportMode.Metro
    case 2     => TransportMode.Rail
    case 3     => TransportMode.Bus
    case 4     => TransportMode.Ferry
    case 5     => TransportMode.CableCar
    case 6     => TransportMode.Gondola
    case 7     => TransportMode.Funicular
    case 11    => TransportMode.Trolleybus
    case other => TransportMode.Other(other.toString)

  private def accessRule(
      file: String,
      record: Long,
      field: String,
      value: String
  ): StopTimeAccessRule = integer(file, record, field, value) match
    case 0 => StopTimeAccessRule.Regular
    case 1 => StopTimeAccessRule.NotAvailable
    case 2 => StopTimeAccessRule.ArrangeByPhone
    case 3 => StopTimeAccessRule.CoordinateWithDriver
    case _ =>
      throw abort(
        file,
        Some(record),
        Some(field),
        GtfsFailureCategory.Malformed
      )

  private def validateAccessRule(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Unit =
    val parsed = integer(file, record, field, value)
    if parsed < 0 || parsed > 3 then
      throw abort(
        file,
        Some(record),
        Some(field),
        GtfsFailureCategory.Malformed
      )

  private def validateContinuousRule(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Unit =
    integer(file, record, field, value) match
      case 1         => ()
      case 0 | 2 | 3 =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.UnsupportedSemantics
        )
      case _ =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def optional(row: Map[String, String], name: String): Option[String] =
    row.get(name).filter(_.nonEmpty)

  private def required(
      file: String,
      record: Long,
      row: Map[String, String],
      name: String
  ): String =
    optional(row, name).getOrElse(
      throw abort(file, Some(record), Some(name), GtfsFailureCategory.Malformed)
    )

  private def unique(
      seen: mutable.Set[String],
      value: String,
      file: String,
      record: Long,
      field: String
  ): Unit =
    if !seen.add(value) then duplicate(file, record, field)

  private def duplicate(file: String, record: Long, field: String): Nothing =
    throw abort(
      file,
      Some(record),
      Some(field),
      GtfsFailureCategory.InvalidReference
    )

  private def boolean(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Boolean =
    value match
      case "0" => false
      case "1" => true
      case _   =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def integer(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Int =
    try
      if !value.matches("-?(0|[1-9][0-9]*)") then throw NumberFormatException()
      value.toInt
    catch
      case _: NumberFormatException =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def long(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Long =
    try
      if !value.matches("-?(0|[1-9][0-9]*)") then throw NumberFormatException()
      value.toLong
    catch
      case _: NumberFormatException =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def number(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Double =
    try
      if !value.matches("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?") then
        throw NumberFormatException()
      val parsed = value.toDouble
      if !parsed.isFinite then throw NumberFormatException()
      parsed
    catch
      case _: NumberFormatException =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def parseZone(
      file: String,
      record: Long,
      field: String,
      value: String
  ): ZoneId =
    try ZoneId.of(value)
    catch
      case _: Exception =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def parseServiceTime(
      file: String,
      record: Long,
      field: String,
      value: String
  ): ServiceTime =
    ServiceTime
      .parse(value)
      .fold(
        _ =>
          throw abort(
            file,
            Some(record),
            Some(field),
            GtfsFailureCategory.Malformed
          ),
        identity
      )

  private def serviceDate(
      file: String,
      record: Long,
      field: String,
      value: String
  ): ServiceDate =
    try
      if !value.matches("[0-9]{8}") then throw new IllegalArgumentException()
      val date = LocalDate.parse(value, DateFormat)
      ServiceDate
        .from(date)
        .fold(
          _ =>
            throw abort(
              file,
              Some(record),
              Some(field),
              GtfsFailureCategory.Malformed
            ),
          identity
        )
    catch
      case abort: GtfsParseAbort => throw abort
      case _: Exception          =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def requireUrl(
      file: String,
      record: Long,
      field: String,
      value: String
  ): Unit =
    try
      val uri = URI.create(value)
      if !uri.isAbsolute || !Set("http", "https").contains(
          uri.getScheme.toLowerCase(Locale.ROOT)
        ) || uri.getHost == null
      then throw new IllegalArgumentException()
    catch
      case _: Exception =>
        throw abort(
          file,
          Some(record),
          Some(field),
          GtfsFailureCategory.Malformed
        )

  private def geoPosition(
      file: String,
      record: Long,
      latitudeField: String,
      latitude: Double,
      longitudeField: String,
      longitude: Double
  ): GeoPosition =
    domain(
      file,
      record,
      Some(latitudeField),
      GeoPosition.from(latitude, longitude).toEither.swap.map(_.head).swap
    )

  private def positionOption(
      file: String,
      record: Long,
      latitude: Option[Double],
      longitude: Option[Double]
  ): Option[GeoPosition] =
    (latitude, longitude) match
      case (Some(lat), Some(lon)) =>
        Some(geoPosition(file, record, "stop_lat", lat, "stop_lon", lon))
      case (None, None) => None
      case _            =>
        throw abort(
          file,
          Some(record),
          Some("stop_lat"),
          GtfsFailureCategory.Malformed
        )

  private def domain[A](
      file: String,
      record: Long,
      field: Option[String],
      value: Either[DomainError, A]
  ): A = value.fold(
    _ =>
      throw abort(
        file,
        Some(record),
        field,
        GtfsFailureCategory.InvalidReference
      ),
    identity
  )

  private def abort(
      file: String,
      record: Option[Long],
      field: Option[String],
      category: GtfsFailureCategory
  ): GtfsParseAbort =
    GtfsParseAbort(
      GtfsParseFailure(GtfsDiagnostic(Some(file), record, field, category))
    )

  private def abort(diagnostic: GtfsDiagnostic): GtfsParseAbort =
    GtfsParseAbort(GtfsParseFailure(diagnostic))

  private def failure(
      file: Option[String],
      record: Option[Long],
      field: Option[String],
      category: GtfsFailureCategory
  ): GtfsParseFailure =
    GtfsParseFailure(GtfsDiagnostic(file, record, field, category))
