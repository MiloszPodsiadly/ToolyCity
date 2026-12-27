package toolycity.persistence

import cats.effect.IO
import java.sql.{Connection, PreparedStatement, ResultSet, Types}
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId, ZoneOffset}
import scala.concurrent.duration.FiniteDuration
import scala.util.Using
import toolycity.domain.*

final case class SpatialStopPage(
    stops: Vector[Stop],
    nextAfter: Option[StopId]
)

final class ScheduleRepository private (
    transactions: JdbcTransactionRunner,
    catalog: CatalogRepository
):
  private[persistence] def putVersion(version: ScheduleVersion): IO[Unit] =
    transactions.transaction(connection => putVersion(connection, version))

  private[persistence] def putVersion(
      connection: Connection,
      version: ScheduleVersion
  ): Unit =
    val datasetZone = validateVersion(connection, version)
    execute(
      connection,
      """INSERT INTO toolycity.schedule_version
        |  (provider_id, dataset_id, version_id, source_version_label, published_at,
        |   retrieved_at, effective_start, effective_end, time_zone_id,
        |   source_uri, source_archive_sha256, attributions_csv, licenses_csv)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, version.id)
      setOptionalString(statement, 4, version.sourceVersionLabel)
      setOptionalInstant(statement, 5, version.publishedAt)
      setOptionalInstant(statement, 6, version.retrievedAt)
      version.effectivePeriod match
        case Some(period) =>
          statement.setObject(7, period.start)
          statement.setObject(8, period.end)
        case None =>
          statement.setNull(7, Types.DATE)
          statement.setNull(8, Types.DATE)
      setOptionalString(statement, 9, datasetZone.map(_.getId))
      version.sourceProvenance match
        case Some(provenance) =>
          setOptionalString(statement, 10, provenance.sourceUri.map(_.toString))
          setOptionalString(statement, 11, provenance.archiveSha256)
          setOptionalString(statement, 12, provenance.attributionsCsv)
          setOptionalString(statement, 13, provenance.licensesCsv)
        case None =>
          (10 to 13).foreach(statement.setNull(_, Types.VARCHAR))
    }
    version.sourceProvenance.foreach(_.terms.zipWithIndex.foreach {
      case (term, index) =>
        execute(
          connection,
          """INSERT INTO toolycity.schedule_version_source_terms
          |  (provider_id, dataset_id, version_id, term_ordinal, terms_uri,
          |   applies_to, terms_version, publisher_declared)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
        ) { statement =>
          bindVersion(statement, version.id)
          statement.setInt(4, index)
          statement.setString(5, term.uri.toString)
          statement.setString(6, term.appliesTo)
          setOptionalString(statement, 7, term.version)
          statement.setBoolean(8, term.publisherDeclared)
        }
    })

  private[persistence] def validateVersion(
      connection: Connection,
      version: ScheduleVersion
  ): Option[ZoneId] =
    if version == null then throw ScheduleDataInvalid()
    requireVersion(version.id)
    val datasetZone = catalogZone(connection, version.datasetId)
    if version.timeZone.exists(_ != datasetZone.orNull) then
      throw ScheduleDataInvalid()
    requireMicrosecondPrecision(version.publishedAt)
    requireMicrosecondPrecision(version.retrievedAt)
    datasetZone

  def findVersion(id: ScheduleVersionId): IO[Option[ScheduleVersion]] =
    transactions.transaction(connection => findVersion(connection, id))

  def findVersion(
      id: ScheduleVersionId,
      timeout: FiniteDuration
  ): IO[Option[ScheduleVersion]] =
    transactions.readTransaction(timeout)(connection =>
      findVersion(connection, id)
    )

  def findVersion(
      connection: Connection,
      id: ScheduleVersionId
  ): Option[ScheduleVersion] =
    requireVersion(id)
    query(
      connection,
      """SELECT source_version_label, published_at, retrieved_at,
        |  effective_start, effective_end, time_zone_id, source_uri,
        |  source_archive_sha256, attributions_csv, licenses_csv
        |FROM toolycity.schedule_version_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
    )(statement => bindVersion(statement, id)) { result =>
      val storedZone = optional(result, 6).map(decodeZone)
      if storedZone != catalogZone(connection, id.datasetId) then
        throw ScheduleDataInvalid()
      val start = Option(result.getObject(4, classOf[LocalDate]))
      val end = Option(result.getObject(5, classOf[LocalDate]))
      val period = (start, end) match
        case (None, None)              => None
        case (Some(first), Some(last)) =>
          Some(valid(EffectivePeriod.from(first, last)))
        case _ => throw ScheduleDataInvalid()
      valid(
        ScheduleVersion.from(
          id,
          optional(result, 1),
          readInstant(result, 2),
          readInstant(result, 3),
          period,
          storedZone,
          readSourceProvenance(
            connection,
            id,
            optional(result, 7),
            optional(result, 8),
            optional(result, 9),
            optional(result, 10)
          )
        )
      )
    }.headOption

  private def readSourceProvenance(
      connection: Connection,
      id: ScheduleVersionId,
      sourceUri: Option[String],
      archiveSha256: Option[String],
      attributionsCsv: Option[String],
      licensesCsv: Option[String]
  ): Option[ScheduleSourceProvenance] =
    val terms = query(
      connection,
      """SELECT terms_uri, applies_to, terms_version, publisher_declared
        |FROM toolycity.schedule_version_source_terms_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
        |ORDER BY term_ordinal""".stripMargin
    )(statement => bindVersion(statement, id)) { result =>
      ScheduleSourceTermsReference(
        java.net.URI.create(result.getString(1)),
        result.getString(2),
        optional(result, 3),
        result.getBoolean(4)
      )
    }
    if sourceUri.isEmpty && archiveSha256.isEmpty && attributionsCsv.isEmpty &&
      licensesCsv.isEmpty && terms.isEmpty
    then None
    else
      Some(
        valid(
          ScheduleSourceProvenance.from(
            sourceUri.map(java.net.URI.create),
            archiveSha256,
            terms,
            attributionsCsv,
            licensesCsv
          )
        )
      )

  private[persistence] def putAgency(
      versionId: ScheduleVersionId,
      agency: Agency
  ): IO[Unit] = transactions.transaction(connection =>
    putAgency(connection, versionId, agency)
  )

  private[persistence] def putAgency(
      connection: Connection,
      versionId: ScheduleVersionId,
      agency: Agency
  ): Unit =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, agency.id.namespace)
    val versionZone = catalogZone(connection, versionId.datasetId)
    agency.timeZone.foreach { zone =>
      if versionZone
          .exists(_ != zone) || otherAgencyZones(connection, versionId)
          .exists(_ != zone)
      then throw ScheduleDataInvalid()
    }
    execute(
      connection,
      """INSERT INTO toolycity.schedule_agency
        |  (provider_id, dataset_id, version_id, agency_id, name, time_zone_id)
        |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, agency.id.value)
      setOptionalString(statement, 5, agency.name)
      setOptionalString(statement, 6, agency.timeZone.map(_.getId))
    }

  def findAgency(
      versionId: ScheduleVersionId,
      id: AgencyId
  ): IO[Option[Agency]] = transactions.transaction(connection =>
    findAgency(connection, versionId, id)
  )

  def findAgency(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: AgencyId
  ): Option[Agency] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT name, time_zone_id FROM toolycity.schedule_agency_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND agency_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    } { result =>
      val zone = optional(result, 2).map(decodeZone)
      zone.foreach { value =>
        if storedVersionZone(connection, versionId).exists(_ != value) ||
          otherAgencyZones(connection, versionId).exists(_ != value)
        then throw ScheduleDataInvalid()
      }
      valid(Agency.from(id, optional(result, 1), zone))
    }.headOption

  private[persistence] def putOperator(
      versionId: ScheduleVersionId,
      operator: Operator
  ): IO[Unit] = transactions.transaction(connection =>
    putOperator(connection, versionId, operator)
  )

  private[persistence] def putOperator(
      connection: Connection,
      versionId: ScheduleVersionId,
      operator: Operator
  ): Unit =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, operator.id.namespace)
    execute(
      connection,
      """INSERT INTO toolycity.schedule_operator
        |  (provider_id, dataset_id, version_id, operator_id, name)
        |VALUES (?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, operator.id.value)
      setOptionalString(statement, 5, operator.name)
    }

  def findOperator(
      versionId: ScheduleVersionId,
      id: OperatorId
  ): IO[Option[Operator]] = transactions.transaction(connection =>
    findOperator(connection, versionId, id)
  )

  def findOperator(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: OperatorId
  ): Option[Operator] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT name FROM toolycity.schedule_operator_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND operator_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    }(result => valid(Operator.from(id, optional(result, 1)))).headOption

  private[persistence] def putRoute(
      versionId: ScheduleVersionId,
      route: Route
  ): IO[Unit] =
    transactions.transaction(connection =>
      putRoute(connection, versionId, route)
    )

  private[persistence] def putRoute(
      connection: Connection,
      versionId: ScheduleVersionId,
      route: Route
  ): Unit =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, route.id.namespace)
    route.agencyId.foreach(id =>
      requireNamespace(versionId.datasetId, id.namespace)
    )
    route.directionId.foreach(id =>
      requireNamespace(versionId.datasetId, id.namespace)
    )
    val (mode, sourceCode) = encodeMode(route.mode)
    execute(
      connection,
      """INSERT INTO toolycity.schedule_route
        |  (provider_id, dataset_id, version_id, route_id, name, short_name,
        |   mode, mode_source_code, direction_id, agency_id)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, route.id.value)
      setOptionalString(statement, 5, route.name)
      setOptionalString(statement, 6, route.shortName)
      statement.setString(7, mode)
      setOptionalString(statement, 8, sourceCode)
      setOptionalString(statement, 9, route.directionId.map(_.value))
      setOptionalString(statement, 10, route.agencyId.map(_.value))
    }

  def findRoute(versionId: ScheduleVersionId, id: RouteId): IO[Option[Route]] =
    transactions.transaction(connection => findRoute(connection, versionId, id))

  def findRoute(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: RouteId
  ): Option[Route] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT name, short_name, mode, mode_source_code, direction_id, agency_id
        |FROM toolycity.schedule_route_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND route_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    } { result =>
      valid(
        Route.from(
          id,
          optional(result, 1),
          optional(result, 2),
          decodeMode(result.getString(3), optional(result, 4)),
          optional(result, 5).map(value =>
            valid(
              DirectionId.from(
                SourceNamespace.forDataset(versionId.datasetId),
                value
              )
            )
          ),
          optional(result, 6).map(value =>
            valid(
              AgencyId.from(
                SourceNamespace.forDataset(versionId.datasetId),
                value
              )
            )
          )
        )
      )
    }.headOption

  private[persistence] def putStopArea(
      versionId: ScheduleVersionId,
      stopArea: StopArea
  ): IO[Unit] = transactions.transaction(connection =>
    putStopArea(connection, versionId, stopArea)
  )

  private[persistence] def putStopArea(
      connection: Connection,
      versionId: ScheduleVersionId,
      stopArea: StopArea
  ): Unit =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, stopArea.id.namespace)
    execute(
      connection,
      """INSERT INTO toolycity.schedule_stop_area
        |  (provider_id, dataset_id, version_id, stop_area_id, name, latitude, longitude,
        |   wheelchair_boarding, wheelchair_boarding_code)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, stopArea.id.value)
      setOptionalString(statement, 5, stopArea.name)
      setPosition(statement, 6, 7, stopArea.position)
      val (boarding, code) = stopArea.wheelchairBoarding
        .map(encodeAccessibility)
        .getOrElse((None, None))
      setOptionalString(statement, 8, boarding)
      setOptionalString(statement, 9, code)
    }

  def findStopArea(
      versionId: ScheduleVersionId,
      id: StopAreaId
  ): IO[Option[StopArea]] = transactions.transaction(connection =>
    findStopArea(connection, versionId, id)
  )

  def findStopArea(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: StopAreaId
  ): Option[StopArea] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT name, latitude, longitude, wheelchair_boarding, wheelchair_boarding_code
        |FROM toolycity.schedule_stop_area_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND stop_area_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    } { result =>
      valid(
        StopArea.from(
          id,
          optional(result, 1),
          readPosition(result, 2, 3),
          decodeAccessibility(optional(result, 4), optional(result, 5))
        )
      )
    }.headOption

  private[persistence] def putStop(
      versionId: ScheduleVersionId,
      stop: Stop
  ): IO[Unit] =
    transactions.transaction(connection => putStop(connection, versionId, stop))

  private[persistence] def putStop(
      connection: Connection,
      versionId: ScheduleVersionId,
      stop: Stop
  ): Unit =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, stop.id.namespace)
    stop.parentAreaId.foreach(id =>
      requireNamespace(versionId.datasetId, id.namespace)
    )
    val (boarding, code) =
      stop.wheelchairBoarding.map(encodeAccessibility).getOrElse((None, None))
    execute(
      connection,
      """INSERT INTO toolycity.schedule_stop
        |  (provider_id, dataset_id, version_id, stop_id, name, latitude, longitude,
        |   parent_area_id, wheelchair_boarding, wheelchair_boarding_code)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, stop.id.value)
      setOptionalString(statement, 5, stop.name)
      setPosition(statement, 6, 7, stop.position)
      setOptionalString(statement, 8, stop.parentAreaId.map(_.value))
      setOptionalString(statement, 9, boarding)
      setOptionalString(statement, 10, code)
    }

  def findStop(versionId: ScheduleVersionId, id: StopId): IO[Option[Stop]] =
    transactions.transaction(connection => findStop(connection, versionId, id))

  def findStop(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: StopId
  ): Option[Stop] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT stop_id, name, latitude, longitude, parent_area_id,
        |  wheelchair_boarding, wheelchair_boarding_code
        |FROM toolycity.schedule_stop_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND stop_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    }(result => decodeStop(versionId, result)).headOption

  def stopsInViewport(
      versionId: ScheduleVersionId,
      viewport: BoundingBox,
      after: Option[StopId],
      limit: Int
  ): IO[SpatialStopPage] =
    if viewport == null then IO.raiseError(ScheduleDataInvalid())
    else
      spatialStopPage(
        versionId,
        after,
        limit,
        """position && ST_MakeEnvelope(?, ?, ?, ?, 4326)
          |AND ST_Intersects(position, ST_MakeEnvelope(?, ?, ?, ?, 4326))""".stripMargin,
        8
      ) { (statement, index) =>
        (0 until 2).foreach { offset =>
          statement.setDouble(index + offset * 4, viewport.west.value)
          statement.setDouble(index + offset * 4 + 1, viewport.south.value)
          statement.setDouble(index + offset * 4 + 2, viewport.east.value)
          statement.setDouble(index + offset * 4 + 3, viewport.north.value)
        }
      }

  def nearbyStops(
      versionId: ScheduleVersionId,
      center: GeoPosition,
      radius: NearbyRadius,
      after: Option[StopId],
      limit: Int
  ): IO[SpatialStopPage] =
    if center == null || radius == null then
      IO.raiseError(ScheduleDataInvalid())
    else
      spatialStopPage(
        versionId,
        after,
        limit,
        """position IS NOT NULL AND ST_DWithin(
          |  position::geography,
          |  ST_SetSRID(ST_MakePoint(?, ?), 4326)::geography,
          |  ?
          |)""".stripMargin,
        3
      ) { (statement, index) =>
        statement.setDouble(index, center.longitude.value)
        statement.setDouble(index + 1, center.latitude.value)
        statement.setDouble(index + 2, radius.metres)
      }

  private def spatialStopPage(
      versionId: ScheduleVersionId,
      after: Option[StopId],
      limit: Int,
      spatialPredicate: String,
      spatialParameterCount: Int
  )(bindSpatial: (PreparedStatement, Int) => Unit): IO[SpatialStopPage] =
    if versionId == null || after == null ||
      limit <= 0 || limit > ScheduleRepository.MaxSpatialResults
    then IO.raiseError(ScheduleDataInvalid())
    else if after.exists(
        _.namespace != SourceNamespace.forDataset(versionId.datasetId)
      )
    then IO.raiseError(ScheduleDataInvalid())
    else
      val sql =
        s"""SELECT stop.stop_id, stop.name, stop.latitude, stop.longitude,
           |  stop.parent_area_id, stop.wheelchair_boarding,
           |  stop.wheelchair_boarding_code
           |FROM toolycity.schedule_stop_readable AS stop
           |JOIN toolycity.schedule_version_readable AS version
           |  USING (provider_id, dataset_id, version_id)
           |WHERE version.provider_id = ? AND version.dataset_id = ? AND version.version_id = ?
           |  AND (?::text IS NULL OR stop.stop_id COLLATE "C" > ?::text COLLATE "C")
           |  AND $spatialPredicate
           |ORDER BY stop.stop_id COLLATE "C"
           |LIMIT ?""".stripMargin
      transactions.transaction { connection =>
        val rows = query(connection, sql) { statement =>
          bindVersion(statement, versionId)
          val afterValue = after.map(_.value).orNull
          statement.setString(4, afterValue)
          statement.setString(5, afterValue)
          bindSpatial(statement, 6)
          statement.setInt(
            6 + spatialParameterCount,
            limit + 1
          )
        }(result => decodeStop(versionId, result))
        val hasMore = rows.size > limit
        val stops = rows.take(limit)
        SpatialStopPage(
          stops,
          Option.when(hasMore)(stops.last.id)
        )
      }

  private[persistence] def putCalendar(calendar: ServiceCalendar): IO[Unit] =
    transactions.transaction(connection => putCalendar(connection, calendar))

  private[persistence] def putCalendar(
      connection: Connection,
      calendar: ServiceCalendar
  ): Unit =
    val versionId = calendar.scheduleVersionId
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, calendar.serviceId.namespace)
    execute(
      connection,
      """INSERT INTO toolycity.schedule_service_calendar
        |  (provider_id, dataset_id, version_id, service_id) VALUES (?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, calendar.serviceId.value)
    }
    calendar.weekly.foreach { weekly =>
      execute(
        connection,
        """INSERT INTO toolycity.schedule_calendar_weekly
          |  (provider_id, dataset_id, version_id, service_id, start_date, end_date,
          |   monday, tuesday, wednesday, thursday, friday, saturday, sunday)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
      ) { statement =>
        bindVersion(statement, versionId)
        statement.setString(4, calendar.serviceId.value)
        statement.setObject(5, weekly.startDate.value)
        statement.setObject(6, weekly.endDate.value)
        val days = weekly.daysOfWeek
        DayOfWeek.values().zipWithIndex.foreach { (day, offset) =>
          statement.setBoolean(7 + offset, days.contains(day))
        }
      }
    }
    insertBatch(
      connection,
      """INSERT INTO toolycity.schedule_calendar_exception
        |  (provider_id, dataset_id, version_id, service_id, service_date, exception_kind)
        |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
      calendar.exceptions
    ) { (statement, exception) =>
      bindVersion(statement, versionId)
      statement.setString(4, calendar.serviceId.value)
      statement.setObject(5, exception.date.value)
      statement.setString(
        6,
        exception.exception match
          case ServiceException.Added   => "added"
          case ServiceException.Removed => "removed"
      )
    }

  def findCalendar(
      versionId: ScheduleVersionId,
      serviceId: ServiceId
  ): IO[Option[ServiceCalendar]] = transactions.transaction(connection =>
    findCalendar(connection, versionId, serviceId)
  )

  def findCalendar(
      versionId: ScheduleVersionId,
      serviceId: ServiceId,
      timeout: FiniteDuration
  ): IO[Option[ServiceCalendar]] =
    transactions.readTransaction(timeout)(connection =>
      findCalendar(connection, versionId, serviceId)
    )

  def findCalendar(
      connection: Connection,
      versionId: ScheduleVersionId,
      serviceId: ServiceId
  ): Option[ServiceCalendar] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, serviceId.namespace)
    val exists = query(
      connection,
      """SELECT 1 FROM toolycity.schedule_service_calendar_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND service_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, serviceId.value)
    }(_.getInt(1)).nonEmpty
    if !exists then None
    else
      val weekly = query(
        connection,
        """SELECT start_date, end_date, monday, tuesday, wednesday, thursday,
          |  friday, saturday, sunday
          |FROM toolycity.schedule_calendar_weekly_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND service_id = ?""".stripMargin
      ) { statement =>
        bindVersion(statement, versionId)
        statement.setString(4, serviceId.value)
      } { result =>
        val start =
          valid(ServiceDate.from(result.getObject(1, classOf[LocalDate])))
        val end =
          valid(ServiceDate.from(result.getObject(2, classOf[LocalDate])))
        val days = DayOfWeek
          .values()
          .zipWithIndex
          .collect {
            case (day, index) if result.getBoolean(3 + index) => day
          }
          .toSet
        valid(WeeklyService.from(start, end, days))
      }.headOption
      val exceptions = query(
        connection,
        """SELECT service_date, exception_kind
          |FROM toolycity.schedule_calendar_exception_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND service_id = ?
          |ORDER BY service_date""".stripMargin
      ) { statement =>
        bindVersion(statement, versionId)
        statement.setString(4, serviceId.value)
      } { result =>
        val date =
          valid(ServiceDate.from(result.getObject(1, classOf[LocalDate])))
        val kind = result.getString(2) match
          case "added"   => ServiceException.Added
          case "removed" => ServiceException.Removed
          case _         => throw ScheduleDataInvalid()
        valid(ServiceExceptionDate.from(date, kind))
      }
      Some(
        valid(ServiceCalendar.from(versionId, serviceId, weekly, exceptions))
      )

  private[persistence] def putShape(shape: RouteShape): IO[Unit] =
    transactions.transaction(connection => putShape(connection, shape))

  private[persistence] def putShape(
      connection: Connection,
      shape: RouteShape
  ): Unit =
    val versionId = shape.scheduleVersionId
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, shape.id.namespace)
    if shape.points.size > ScheduleRepository.MaxRouteShapePoints then
      throw ScheduleDataInvalid()
    execute(
      connection,
      """INSERT INTO toolycity.schedule_route_shape
        |  (provider_id, dataset_id, version_id, shape_id, line_geometry)
        |VALUES (?, ?, ?, ?, ST_GeomFromText(?, 4326))""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, shape.id.value)
      setOptionalString(statement, 5, lineStringWkt(shape.points))
    }
    insertBatch(
      connection,
      """INSERT INTO toolycity.schedule_shape_point
        |  (provider_id, dataset_id, version_id, shape_id, sequence, latitude,
        |   longitude, distance, distance_unit, distance_unit_code)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
      shape.points
    ) { (statement, point) =>
      bindVersion(statement, versionId)
      statement.setString(4, shape.id.value)
      statement.setLong(5, point.sequence.value)
      statement.setDouble(6, point.position.latitude.value)
      statement.setDouble(7, point.position.longitude.value)
      point.distance match
        case Some(distance) =>
          statement.setDouble(8, distance.value)
          val (unit, code) = encodeDistanceUnit(distance.unit)
          statement.setString(9, unit)
          setOptionalString(statement, 10, code)
        case None =>
          statement.setNull(8, Types.DOUBLE)
          statement.setNull(9, Types.VARCHAR)
          statement.setNull(10, Types.VARCHAR)
    }

  def findShape(
      versionId: ScheduleVersionId,
      id: ShapeId
  ): IO[Option[RouteShape]] =
    transactions.transaction(connection => findShape(connection, versionId, id))

  def findShape(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: ShapeId
  ): Option[RouteShape] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    val exists = query(
      connection,
      """SELECT 1 FROM toolycity.schedule_route_shape_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND shape_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    }(_.getInt(1)).nonEmpty
    if !exists then None
    else
      val points = query(
        connection,
        """SELECT sequence, latitude, longitude, distance, distance_unit, distance_unit_code
          |FROM toolycity.schedule_shape_point_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND shape_id = ?
          |ORDER BY sequence LIMIT ?""".stripMargin
      ) { statement =>
        bindVersion(statement, versionId)
        statement.setString(4, id.value)
        statement.setInt(5, ScheduleRepository.MaxRouteShapePoints + 1)
      } { result =>
        val sequence = valid(ShapeSequence.from(result.getLong(1)))
        val position = valid(
          GeoPosition
            .from(result.getDouble(2), result.getDouble(3))
            .toEither
            .fold(errors => Left(errors.head), Right(_))
        )
        val distance =
          if result.getObject(4) == null then None
          else
            Some(
              valid(
                ShapeDistance.from(
                  result.getDouble(4),
                  decodeDistanceUnit(
                    result.getString(5),
                    optional(result, 6)
                  )
                )
              )
            )
        valid(ShapePoint.from(sequence, position, distance))
      }
      if points.size > ScheduleRepository.MaxRouteShapePoints then
        throw ScheduleDataInvalid()
      Some(valid(RouteShape.from(id, versionId, points)))

  private[persistence] def putTrip(trip: Trip): IO[Unit] =
    transactions.transaction(connection => putTrip(connection, trip))

  private[persistence] def putTrip(connection: Connection, trip: Trip): Unit =
    val versionId = trip.scheduleVersionId
    requireVersion(versionId)
    Vector(
      trip.id.namespace,
      trip.routeId.namespace,
      trip.serviceId.namespace
    ) ++
      trip.directionId.toVector.map(_.namespace) ++ trip.shapeId.toVector.map(
        _.namespace
      ) ++
      trip.stopTimes.map(_.stopId.namespace) foreach (namespace =>
        requireNamespace(versionId.datasetId, namespace)
      )
    val timezone = catalogZone(connection, versionId.datasetId)
    if trip.scheduleTimezone.exists(_ != timezone.orNull) then
      throw ScheduleDataInvalid()
    execute(
      connection,
      """INSERT INTO toolycity.schedule_trip
        |  (provider_id, dataset_id, version_id, trip_id, route_id, service_id,
        |   direction_id, headsign, shape_id)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, trip.id.value)
      statement.setString(5, trip.routeId.value)
      statement.setString(6, trip.serviceId.value)
      setOptionalString(statement, 7, trip.directionId.map(_.value))
      setOptionalString(statement, 8, trip.headsign)
      setOptionalString(statement, 9, trip.shapeId.map(_.value))
    }
    insertBatch(
      connection,
      """INSERT INTO toolycity.schedule_stop_time
        |  (provider_id, dataset_id, version_id, trip_id, sequence, stop_id,
        |   arrival_seconds, departure_seconds, timepoint_precision, pickup_rule,
        |   pickup_rule_code, drop_off_rule, drop_off_rule_code)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
      trip.stopTimes
    ) { (statement, stopTime) =>
      bindVersion(statement, versionId)
      statement.setString(4, trip.id.value)
      statement.setLong(5, stopTime.sequence.value)
      statement.setString(6, stopTime.stopId.value)
      setOptionalLong(statement, 7, stopTime.arrival.map(_.seconds))
      setOptionalLong(statement, 8, stopTime.departure.map(_.seconds))
      setOptionalString(statement, 9, stopTime.precision.map(encodePrecision))
      val (pickup, pickupCode) =
        stopTime.pickupRule.map(encodeAccessRule).getOrElse((None, None))
      val (dropOff, dropOffCode) =
        stopTime.dropOffRule.map(encodeAccessRule).getOrElse((None, None))
      setOptionalString(statement, 10, pickup)
      setOptionalString(statement, 11, pickupCode)
      setOptionalString(statement, 12, dropOff)
      setOptionalString(statement, 13, dropOffCode)
    }
    insertBatch(
      connection,
      """INSERT INTO toolycity.schedule_frequency_window
        |  (provider_id, dataset_id, version_id, trip_id, window_sequence,
        |   start_seconds, end_seconds, headway_seconds, semantics)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
      trip.frequencyWindows.zipWithIndex
    ) { (statement, indexed) =>
      val (window, index) = indexed
      bindVersion(statement, versionId)
      statement.setString(4, trip.id.value)
      statement.setLong(5, index.toLong)
      statement.setLong(6, window.start.seconds)
      statement.setLong(7, window.end.seconds)
      statement.setLong(8, window.headwaySeconds)
      statement.setString(
        9,
        window.semantics match
          case FrequencySemantics.HeadwayBased         => "headway_based"
          case FrequencySemantics.ExactHeadwaySchedule =>
            "exact_headway_schedule"
      )
    }

  def findTrip(versionId: ScheduleVersionId, id: TripId): IO[Option[Trip]] =
    transactions.transaction(connection => findTrip(connection, versionId, id))

  def findTrip(
      versionId: ScheduleVersionId,
      id: TripId,
      timeout: FiniteDuration
  ): IO[Option[Trip]] =
    transactions.readTransaction(timeout)(connection =>
      findTrip(connection, versionId, id)
    )

  def findTrip(
      connection: Connection,
      versionId: ScheduleVersionId,
      id: TripId
  ): Option[Trip] =
    requireVersion(versionId)
    requireNamespace(versionId.datasetId, id.namespace)
    query(
      connection,
      """SELECT route_id, service_id, direction_id, headsign, shape_id
        |FROM toolycity.schedule_trip_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND trip_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, id.value)
    } { result =>
      val namespace = SourceNamespace.forDataset(versionId.datasetId)
      val routeId = valid(RouteId.from(namespace, result.getString(1)))
      val serviceId = valid(ServiceId.from(namespace, result.getString(2)))
      val direction = optional(result, 3).map(value =>
        valid(DirectionId.from(namespace, value))
      )
      val shape =
        optional(result, 5).map(value => valid(ShapeId.from(namespace, value)))
      val route = findRoute(connection, versionId, routeId).getOrElse(
        throw ScheduleDataInvalid()
      )
      val timezone = routeTimezone(connection, versionId, route)
      val stopTimes = readStopTimes(connection, versionId, id)
      val frequencies = readFrequencyWindows(connection, versionId, id)
      valid(
        Trip.from(
          id,
          versionId,
          routeId,
          serviceId,
          direction,
          optional(result, 4),
          shape,
          stopTimes,
          frequencies,
          timezone
        )
      )
    }.headOption

  private def readStopTimes(
      connection: Connection,
      versionId: ScheduleVersionId,
      tripId: TripId
  ): Vector[StopTime] =
    query(
      connection,
      """SELECT sequence, stop_id, arrival_seconds, departure_seconds,
        |  timepoint_precision, pickup_rule, pickup_rule_code, drop_off_rule,
        |  drop_off_rule_code
        |FROM toolycity.schedule_stop_time_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND trip_id = ?
        |ORDER BY sequence""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, tripId.value)
    } { result =>
      val namespace = SourceNamespace.forDataset(versionId.datasetId)
      val sequence = valid(StopSequence.from(result.getLong(1)))
      val stopId = valid(StopId.from(namespace, result.getString(2)))
      val arrival = optionalLong(result, 3).map(value =>
        valid(ServiceTime.fromSeconds(value))
      )
      val departure = optionalLong(result, 4).map(value =>
        valid(ServiceTime.fromSeconds(value))
      )
      val precision = optional(result, 5).map {
        case "exact"       => TimepointPrecision.Exact
        case "approximate" => TimepointPrecision.Approximate
        case _             => throw ScheduleDataInvalid()
      }
      val pickup = decodeAccessRule(optional(result, 6), optional(result, 7))
      val dropOff = decodeAccessRule(optional(result, 8), optional(result, 9))
      valid(
        StopTime.from(
          sequence,
          stopId,
          arrival,
          departure,
          precision,
          pickup,
          dropOff
        )
      )
    }

  private def readFrequencyWindows(
      connection: Connection,
      versionId: ScheduleVersionId,
      tripId: TripId
  ): Vector[FrequencyWindow] =
    query(
      connection,
      """SELECT start_seconds, end_seconds, headway_seconds, semantics
        |FROM toolycity.schedule_frequency_window_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND trip_id = ?
        |ORDER BY window_sequence""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, tripId.value)
    } { result =>
      val semantics = result.getString(4) match
        case "headway_based"          => FrequencySemantics.HeadwayBased
        case "exact_headway_schedule" => FrequencySemantics.ExactHeadwaySchedule
        case _                        => throw ScheduleDataInvalid()
      valid(
        FrequencyWindow.from(
          valid(ServiceTime.fromSeconds(result.getLong(1))),
          valid(ServiceTime.fromSeconds(result.getLong(2))),
          result.getLong(3),
          semantics
        )
      )
    }

  private def routeTimezone(
      connection: Connection,
      versionId: ScheduleVersionId,
      route: Route
  ): Option[ZoneId] =
    val versionZone = storedVersionZone(connection, versionId)
    val agencyZone =
      route.agencyId.flatMap(id => agencyTimezone(connection, versionId, id))
    val agencyZones = otherAgencyZones(connection, versionId)
    if agencyZone.exists(zone => versionZone.exists(_ != zone)) ||
      agencyZones.size > 1 || agencyZones.exists(zone =>
        versionZone.exists(_ != zone)
      )
    then throw ScheduleDataInvalid()
    agencyZone.orElse(versionZone)

  private def storedVersionZone(
      connection: Connection,
      versionId: ScheduleVersionId
  ): Option[ZoneId] =
    query(
      connection,
      """SELECT time_zone_id FROM toolycity.schedule_version_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
    )(statement => bindVersion(statement, versionId)) { result =>
      optional(result, 1).map(decodeZone)
    }.headOption.getOrElse(throw ScheduleDataInvalid())

  private def agencyTimezone(
      connection: Connection,
      versionId: ScheduleVersionId,
      agencyId: AgencyId
  ): Option[ZoneId] =
    query(
      connection,
      """SELECT time_zone_id FROM toolycity.schedule_agency_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND agency_id = ?""".stripMargin
    ) { statement =>
      bindVersion(statement, versionId)
      statement.setString(4, agencyId.value)
    }(result => optional(result, 1).map(decodeZone)).headOption.flatten

  private def otherAgencyZones(
      connection: Connection,
      versionId: ScheduleVersionId
  ): Set[ZoneId] =
    query(
      connection,
      """SELECT DISTINCT time_zone_id FROM toolycity.schedule_agency_readable
        |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND time_zone_id IS NOT NULL""".stripMargin
    )(statement => bindVersion(statement, versionId)) { result =>
      decodeZone(result.getString(1))
    }.toSet

  private def catalogZone(
      connection: Connection,
      datasetId: DatasetId
  ): Option[ZoneId] =
    val descriptor = catalog
      .providerMetadata(connection, datasetId.providerId)
      .flatMap(_.datasets.find(_.id == datasetId))
      .getOrElse(throw ScheduleDataInvalid())
    descriptor.timeZone

  private def encodeMode(value: TransportMode): (String, Option[String]) =
    value match
      case TransportMode.Tram        => ("tram", None)
      case TransportMode.Metro       => ("metro", None)
      case TransportMode.Rail        => ("rail", None)
      case TransportMode.Bus         => ("bus", None)
      case TransportMode.Ferry       => ("ferry", None)
      case TransportMode.CableCar    => ("cable_car", None)
      case TransportMode.Gondola     => ("gondola", None)
      case TransportMode.Funicular   => ("funicular", None)
      case TransportMode.Trolleybus  => ("trolleybus", None)
      case TransportMode.Other(code) => ("other", Some(code))
      case TransportMode.Unknown     => ("unknown", None)

  private def decodeMode(
      code: String,
      sourceCode: Option[String]
  ): TransportMode =
    (code, sourceCode) match
      case ("tram", None)         => TransportMode.Tram
      case ("metro", None)        => TransportMode.Metro
      case ("rail", None)         => TransportMode.Rail
      case ("bus", None)          => TransportMode.Bus
      case ("ferry", None)        => TransportMode.Ferry
      case ("cable_car", None)    => TransportMode.CableCar
      case ("gondola", None)      => TransportMode.Gondola
      case ("funicular", None)    => TransportMode.Funicular
      case ("trolleybus", None)   => TransportMode.Trolleybus
      case ("other", Some(value)) => TransportMode.Other(value)
      case ("unknown", None)      => TransportMode.Unknown
      case _                      => throw ScheduleDataInvalid()

  private def encodeAccessibility(
      value: AccessibilityStatus
  ): (Option[String], Option[String]) = value match
    case AccessibilityStatus.Accessible    => (Some("accessible"), None)
    case AccessibilityStatus.NotAccessible => (Some("not_accessible"), None)
    case AccessibilityStatus.InheritedFromParent => (Some("inherited"), None)
    case AccessibilityStatus.Unknown             => (Some("unknown"), None)
    case AccessibilityStatus.Other(code)         => (Some("other"), Some(code))

  private def decodeAccessibility(
      code: Option[String],
      sourceCode: Option[String]
  ): Option[AccessibilityStatus] = (code, sourceCode) match
    case (None, None)                   => None
    case (Some("accessible"), None)     => Some(AccessibilityStatus.Accessible)
    case (Some("not_accessible"), None) =>
      Some(AccessibilityStatus.NotAccessible)
    case (Some("inherited"), None) =>
      Some(AccessibilityStatus.InheritedFromParent)
    case (Some("unknown"), None)      => Some(AccessibilityStatus.Unknown)
    case (Some("other"), Some(value)) => Some(AccessibilityStatus.Other(value))
    case _                            => throw ScheduleDataInvalid()

  private def encodePrecision(value: TimepointPrecision): String = value match
    case TimepointPrecision.Exact       => "exact"
    case TimepointPrecision.Approximate => "approximate"

  private def encodeAccessRule(
      value: StopTimeAccessRule
  ): (Option[String], Option[String]) = value match
    case StopTimeAccessRule.Regular        => (Some("regular"), None)
    case StopTimeAccessRule.NotAvailable   => (Some("not_available"), None)
    case StopTimeAccessRule.ArrangeByPhone => (Some("arrange_by_phone"), None)
    case StopTimeAccessRule.CoordinateWithDriver =>
      (Some("coordinate_with_driver"), None)
    case StopTimeAccessRule.Unknown     => (Some("unknown"), None)
    case StopTimeAccessRule.Other(code) => (Some("other"), Some(code))

  private def decodeAccessRule(
      code: Option[String],
      sourceCode: Option[String]
  ): Option[StopTimeAccessRule] = (code, sourceCode) match
    case (None, None)                  => None
    case (Some("regular"), None)       => Some(StopTimeAccessRule.Regular)
    case (Some("not_available"), None) => Some(StopTimeAccessRule.NotAvailable)
    case (Some("arrange_by_phone"), None) =>
      Some(StopTimeAccessRule.ArrangeByPhone)
    case (Some("coordinate_with_driver"), None) =>
      Some(StopTimeAccessRule.CoordinateWithDriver)
    case (Some("unknown"), None)      => Some(StopTimeAccessRule.Unknown)
    case (Some("other"), Some(value)) => Some(StopTimeAccessRule.Other(value))
    case _                            => throw ScheduleDataInvalid()

  private def encodeDistanceUnit(
      value: DistanceUnit
  ): (String, Option[String]) = value match
    case DistanceUnit.Metres        => ("metres", None)
    case DistanceUnit.Kilometres    => ("kilometres", None)
    case DistanceUnit.Unknown(code) => ("unknown", Some(code))

  private def decodeDistanceUnit(
      code: String,
      sourceCode: Option[String]
  ): DistanceUnit =
    (code, sourceCode) match
      case ("metres", None)         => DistanceUnit.Metres
      case ("kilometres", None)     => DistanceUnit.Kilometres
      case ("unknown", Some(value)) => DistanceUnit.Unknown(value)
      case _                        => throw ScheduleDataInvalid()

  private def requireVersion(id: ScheduleVersionId): Unit =
    if id == null then throw ScheduleDataInvalid()

  private def requireNamespace(
      datasetId: DatasetId,
      namespace: SourceNamespace
  ): Unit =
    if datasetId == null || namespace == null ||
      namespace != SourceNamespace.forDataset(datasetId)
    then throw ScheduleDataInvalid()

  private def bindVersion(
      statement: PreparedStatement,
      id: ScheduleVersionId
  ): Unit =
    statement.setString(1, id.datasetId.providerId.value)
    statement.setString(2, id.datasetId.value)
    statement.setString(3, id.value)

  private def setPosition(
      statement: PreparedStatement,
      latitudeIndex: Int,
      longitudeIndex: Int,
      position: Option[GeoPosition]
  ): Unit = position match
    case Some(value) =>
      statement.setDouble(latitudeIndex, value.latitude.value)
      statement.setDouble(longitudeIndex, value.longitude.value)
    case None =>
      statement.setNull(latitudeIndex, Types.DOUBLE)
      statement.setNull(longitudeIndex, Types.DOUBLE)

  private def readPosition(
      result: ResultSet,
      latitudeIndex: Int,
      longitudeIndex: Int
  ): Option[GeoPosition] =
    val latitude = result.getObject(latitudeIndex)
    val longitude = result.getObject(longitudeIndex)
    (latitude, longitude) match
      case (null, null)          => None
      case (null, _) | (_, null) => throw ScheduleDataInvalid()
      case _                     =>
        Some(
          valid(
            GeoPosition
              .from(
                result.getDouble(latitudeIndex),
                result.getDouble(longitudeIndex)
              )
              .toEither
              .fold(errors => Left(errors.head), Right(_))
          )
        )

  private def decodeStop(
      versionId: ScheduleVersionId,
      result: ResultSet
  ): Stop =
    val namespace = SourceNamespace.forDataset(versionId.datasetId)
    val id = valid(StopId.from(namespace, result.getString(1)))
    val parent =
      optional(result, 5).map(value => valid(StopAreaId.from(namespace, value)))
    val boarding = decodeAccessibility(optional(result, 6), optional(result, 7))
    valid(
      Stop.from(
        id,
        optional(result, 2),
        readPosition(result, 3, 4),
        parent,
        boarding
      )
    )

  private def lineStringWkt(points: Vector[ShapePoint]): Option[String] =
    Option.when(points.size >= 2) {
      points
        .map(point =>
          s"${point.position.longitude.value} ${point.position.latitude.value}"
        )
        .mkString("LINESTRING(", ",", ")")
    }

  private def requireMicrosecondPrecision(value: Option[Instant]): Unit =
    if value.exists(_.getNano % 1000 != 0) then throw ScheduleDataInvalid()

  private def setOptionalInstant(
      statement: PreparedStatement,
      index: Int,
      value: Option[Instant]
  ): Unit = value match
    case Some(instant) =>
      requireMicrosecondPrecision(Some(instant))
      statement.setObject(index, instant.atOffset(ZoneOffset.UTC))
    case None => statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE)

  private def readInstant(result: ResultSet, column: Int): Option[Instant] =
    Option(result.getObject(column, classOf[java.time.OffsetDateTime]))
      .map(_.toInstant)

  private def decodeZone(value: String): ZoneId =
    try ZoneId.of(value)
    catch case _: java.time.DateTimeException => throw ScheduleDataInvalid()

  private def setOptionalLong(
      statement: PreparedStatement,
      index: Int,
      value: Option[Long]
  ): Unit = value match
    case Some(number) => statement.setLong(index, number)
    case None         => statement.setNull(index, Types.BIGINT)

  private def optionalLong(result: ResultSet, column: Int): Option[Long] =
    val value = result.getLong(column)
    if result.wasNull() then None else Some(value)

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit = value match
    case Some(text) => statement.setString(index, text)
    case None       => statement.setNull(index, Types.VARCHAR)

  private def optional(result: ResultSet, column: Int): Option[String] =
    Option(result.getString(column))

  private def execute(
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit): Unit =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
      ()
    }

  private def insertBatch[A](
      connection: Connection,
      sql: String,
      values: Iterable[A]
  )(bind: (PreparedStatement, A) => Unit): Unit =
    if values.nonEmpty then
      Using.resource(connection.prepareStatement(sql)) { statement =>
        values.foreach { value =>
          bind(statement, value)
          statement.addBatch()
        }
        statement.executeBatch()
        ()
      }

  private def query[A](
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit)(read: ResultSet => A): Vector[A] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      JdbcTransactionRunner.applyReadDeadline(connection)
      JdbcTransactionRunner.registerReadStatement(statement)
      try
        val result = use(statement.executeQuery())
        val values = Vector.newBuilder[A]
        while result.next() do values += read(result)
        values.result()
      finally JdbcTransactionRunner.clearReadStatement(statement)
    }.get

  private def valid[A](result: Either[DomainError, A]): A =
    result.fold(_ => throw ScheduleDataInvalid(), identity)

private final case class ScheduleDataInvalid()
    extends IllegalStateException("Stored schedule data violates its contract")

object ScheduleRepository:
  private[persistence] val MaxRouteShapePoints = 10000
  val MaxSpatialResults = 500

  def apply(
      transactions: JdbcTransactionRunner,
      catalog: CatalogRepository
  ): ScheduleRepository = new ScheduleRepository(transactions, catalog)
