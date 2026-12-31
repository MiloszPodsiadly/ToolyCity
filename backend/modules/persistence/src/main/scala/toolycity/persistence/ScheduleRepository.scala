package toolycity.persistence

import cats.effect.IO
import java.sql.{Connection, PreparedStatement, ResultSet, Types}
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId, ZoneOffset}
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*

final case class SpatialStopPage(
    stops: Vector[Stop],
    nextAfter: Option[StopId]
)

final case class StopPageKey(
    providerId: ProviderId,
    datasetId: DatasetId,
    stopId: StopId
)

final case class VersionedScheduleStop(
    versionId: ScheduleVersionId,
    stop: Stop
)

final case class MultiVersionSpatialStopPage(
    activeVersions: Vector[ScheduleVersionId],
    stops: Vector[VersionedScheduleStop],
    hasMore: Boolean
)

final case class RoutePageKey(
    providerId: ProviderId,
    datasetId: DatasetId,
    routeId: RouteId
)

final case class VersionedScheduleRoute(
    versionId: ScheduleVersionId,
    route: Route,
    agencyName: Option[String],
    publishedAt: Option[Instant]
)

final case class MultiVersionRoutePage(
    activeVersions: Vector[ScheduleVersionId],
    routes: Vector[VersionedScheduleRoute],
    hasMore: Boolean
)

final case class PublicRouteShapeVariant(
    directionId: Option[String],
    shapeId: Option[String],
    points: Vector[GeoPosition],
    tooManyPoints: Boolean
)

final case class PublicRouteGeometry(
    versionId: Option[ScheduleVersionId],
    routeExists: Boolean,
    variants: Vector[PublicRouteShapeVariant],
    hasMoreVariants: Boolean,
    publishedAt: Option[Instant] = None
)

final case class DepartureServiceWindow(
    datasetId: DatasetId,
    stopId: StopId,
    serviceDate: LocalDate,
    fromServiceSeconds: Long,
    throughServiceSeconds: Long
)

final case class PublicScheduleDeparture(
    versionId: ScheduleVersionId,
    serviceDate: LocalDate,
    tripId: TripId,
    routeId: RouteId,
    directionId: Option[String],
    headsign: Option[String],
    stopSequence: Long,
    frequencyWindowSequence: Option[Long],
    departureSeconds: ServiceTime,
    frequencyEndSeconds: Option[ServiceTime],
    frequencyHeadwaySeconds: Option[Long],
    frequencySemantics: Option[String],
    pickupRule: String,
    routeName: Option[String],
    routeShortName: Option[String],
    routeMode: TransportMode,
    publishedAt: Option[Instant]
)

final case class MultiVersionDeparturePage(
    activeVersions: Vector[(LocalDate, ScheduleVersionId)],
    departures: Vector[PublicScheduleDeparture],
    hasMore: Boolean
)

final class ScheduleRepository private (
    transactions: JdbcTransactionRunner,
    catalog: CatalogRepository
):
  private val PublicReadDeadline = 2.seconds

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

  /** Resolves all date-effective active versions and reads a deterministic
    * multi-dataset stop page under one repeatable-read snapshot. The result
    * carries every active version, including datasets with no matching stops,
    * so callers can bind and validate an opaque continuation cursor.
    */
  def publicStopsInViewport(
      datasetIds: Vector[DatasetId],
      serviceDate: LocalDate,
      viewport: BoundingBox,
      after: Option[StopPageKey],
      limit: Int
  ): IO[MultiVersionSpatialStopPage] =
    publicSpatialStops(
      datasetIds,
      serviceDate,
      after,
      limit,
      viewport,
      None
    )

  /** Nearby results are radius matches ordered by the stable scoped stop key,
    * not nearest-first. This preserves deterministic keyset pagination without
    * sorting an unbounded radius result in memory.
    */
  def publicNearbyStops(
      datasetIds: Vector[DatasetId],
      serviceDate: LocalDate,
      center: GeoPosition,
      radius: NearbyRadius,
      after: Option[StopPageKey],
      limit: Int
  ): IO[MultiVersionSpatialStopPage] =
    publicSpatialStops(
      datasetIds,
      serviceDate,
      after,
      limit,
      null,
      Some(center -> radius)
    )

  private def publicSpatialStops(
      datasetIds: Vector[DatasetId],
      serviceDate: LocalDate,
      after: Option[StopPageKey],
      limit: Int,
      viewport: BoundingBox,
      nearby: Option[(GeoPosition, NearbyRadius)]
  ): IO[MultiVersionSpatialStopPage] =
    val invalidAfter = after.exists(key =>
      key == null || key.providerId.asInstanceOf[AnyRef] == null ||
        key.datasetId.asInstanceOf[AnyRef] == null ||
        key.stopId.asInstanceOf[AnyRef] == null ||
        key.providerId != key.datasetId.providerId ||
        key.stopId.namespace != SourceNamespace.forDataset(key.datasetId)
    )
    if datasetIds == null || datasetIds.isEmpty || datasetIds.size > 16 ||
      datasetIds.exists(
        _ == null
      ) || datasetIds.distinct.size != datasetIds.size ||
      serviceDate == null || after == null || invalidAfter ||
      limit <= 0 || limit > ScheduleRepository.MaxSpatialResults ||
      (nearby.isEmpty && viewport == null) || nearby.exists {
        (center, radius) =>
          center == null || radius == null
      }
    then IO.raiseError(ScheduleDataInvalid())
    else if after.exists(key => !datasetIds.contains(key.datasetId))
    then IO.raiseError(ScheduleDataInvalid())
    else
      transactions.readTransaction(
        PublicReadDeadline,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val activeVersions = query(
          connection,
          activeVersionsSql(datasetIds)
        ) { statement =>
          bindDatasets(statement, datasetIds)
          val dateIndex = datasetIds.size * 2 + 1
          statement.setObject(dateIndex, serviceDate)
          statement.setObject(dateIndex + 1, serviceDate)
          statement.setObject(dateIndex + 2, serviceDate)
        } { result =>
          val provider = valid(ProviderId.from(result.getString(1)))
          val dataset = valid(DatasetId.from(provider, result.getString(2)))
          valid(ScheduleVersionId.from(dataset, result.getString(3)))
        }
        if activeVersions.isEmpty then
          MultiVersionSpatialStopPage(Vector.empty, Vector.empty, false)
        else
          val scopePredicate = activeVersions
            .map(_ =>
              "(version.provider_id = ? AND version.dataset_id = ? AND version.version_id = ?)"
            )
            .mkString("(", " OR ", ")")
          val keyPredicate =
            "(?::text IS NULL OR (version.provider_id COLLATE \"C\", version.dataset_id COLLATE \"C\", stop.stop_id COLLATE \"C\") > (?::text COLLATE \"C\", ?::text COLLATE \"C\", ?::text COLLATE \"C\"))"
          val spatialPredicate = nearby match
            case None =>
              "stop.position && ST_MakeEnvelope(?, ?, ?, ?, 4326) AND ST_Intersects(stop.position, ST_MakeEnvelope(?, ?, ?, ?, 4326))"
            case Some(_) =>
              "stop.position IS NOT NULL AND ST_DWithin(stop.position::geography, ST_SetSRID(ST_MakePoint(?, ?), 4326)::geography, ?)"
          val queryText =
            s"""SELECT stop.stop_id, stop.name, stop.latitude, stop.longitude,
               |  stop.parent_area_id, stop.wheelchair_boarding,
               |  stop.wheelchair_boarding_code,
               |  version.provider_id, version.dataset_id, version.version_id
               |FROM toolycity.schedule_version_readable AS version
               |JOIN toolycity.schedule_stop_readable AS stop
               |  USING (provider_id, dataset_id, version_id)
               |WHERE $scopePredicate AND $keyPredicate AND $spatialPredicate
               |ORDER BY version.provider_id COLLATE "C", version.dataset_id COLLATE "C",
               |  stop.stop_id COLLATE "C"
               |LIMIT ?""".stripMargin
          val rows = query(connection, queryText) { statement =>
            var index = 1
            activeVersions.foreach { version =>
              statement.setString(index, version.datasetId.providerId.value)
              statement.setString(index + 1, version.datasetId.value)
              statement.setString(index + 2, version.value)
              index += 3
            }
            statement.setString(index, after.map(_.providerId.value).orNull)
            statement.setString(index + 1, after.map(_.providerId.value).orNull)
            statement.setString(index + 2, after.map(_.datasetId.value).orNull)
            statement.setString(index + 3, after.map(_.stopId.value).orNull)
            index += 4
            nearby match
              case None =>
                val viewportValue = viewport
                (0 until 2).foreach { offset =>
                  statement.setDouble(
                    index + offset * 4,
                    viewportValue.west.value
                  )
                  statement.setDouble(
                    index + offset * 4 + 1,
                    viewportValue.south.value
                  )
                  statement.setDouble(
                    index + offset * 4 + 2,
                    viewportValue.east.value
                  )
                  statement.setDouble(
                    index + offset * 4 + 3,
                    viewportValue.north.value
                  )
                }
                index += 8
              case Some((center, radius)) =>
                statement.setDouble(index, center.longitude.value)
                statement.setDouble(index + 1, center.latitude.value)
                statement.setDouble(index + 2, radius.metres)
                index += 3
            statement.setInt(index, limit + 1)
          } { result =>
            val provider = valid(ProviderId.from(result.getString(8)))
            val dataset = valid(DatasetId.from(provider, result.getString(9)))
            val versionId =
              valid(ScheduleVersionId.from(dataset, result.getString(10)))
            VersionedScheduleStop(versionId, decodeStop(versionId, result))
          }
          MultiVersionSpatialStopPage(
            activeVersions,
            rows.take(limit),
            rows.size > limit
          )
      }

  private def activeVersionsSql(datasetIds: Vector[DatasetId]): String =
    val datasetPredicate = datasetIds
      .map(_ => "(version.provider_id = ? AND version.dataset_id = ?)")
      .mkString("(", " OR ", ")")
    s"""SELECT DISTINCT ON (
       |  version.provider_id COLLATE "C", version.dataset_id COLLATE "C"
       |)
       |  version.provider_id, version.dataset_id, version.version_id
       |FROM toolycity.schedule_version_readable AS version
       |WHERE $datasetPredicate
       |  AND version.visibility_state IN ('active', 'superseded')
       |  AND version.activated_for_service_date <= ?
       |  AND version.effective_start <= ? AND version.effective_end >= ?
       |ORDER BY version.provider_id COLLATE "C", version.dataset_id COLLATE "C",
       |  version.activation_revision DESC, version.version_id COLLATE "C" DESC""".stripMargin

  private def bindDatasets(
      statement: PreparedStatement,
      datasetIds: Vector[DatasetId]
  ): Unit =
    datasetIds.zipWithIndex.foreach { (datasetId, offset) =>
      statement.setString(offset * 2 + 1, datasetId.providerId.value)
      statement.setString(offset * 2 + 2, datasetId.value)
    }

  def publicRoutes(
      datasetIds: Vector[DatasetId],
      serviceDate: LocalDate,
      after: Option[RoutePageKey],
      limit: Int
  ): IO[MultiVersionRoutePage] =
    val invalidAfter = after.exists(key =>
      key == null || key.providerId.asInstanceOf[AnyRef] == null ||
        key.datasetId.asInstanceOf[AnyRef] == null ||
        key.routeId.asInstanceOf[AnyRef] == null ||
        key.providerId != key.datasetId.providerId ||
        key.routeId.namespace != SourceNamespace.forDataset(key.datasetId)
    )
    if datasetIds == null || datasetIds.isEmpty || datasetIds.size > 16 ||
      datasetIds.exists(
        _ == null
      ) || datasetIds.distinct.size != datasetIds.size ||
      serviceDate == null || after == null || invalidAfter || limit <= 0 ||
      limit > ScheduleRepository.MaxSpatialResults ||
      after.exists(key => !datasetIds.contains(key.datasetId))
    then IO.raiseError(ScheduleDataInvalid())
    else
      transactions.readTransaction(
        PublicReadDeadline,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val activeVersions = query(
          connection,
          activeVersionsSql(datasetIds)
        ) { statement =>
          bindDatasets(statement, datasetIds)
          val dateIndex = datasetIds.size * 2 + 1
          statement.setObject(dateIndex, serviceDate)
          statement.setObject(dateIndex + 1, serviceDate)
          statement.setObject(dateIndex + 2, serviceDate)
        } { result =>
          val provider = valid(ProviderId.from(result.getString(1)))
          val dataset = valid(DatasetId.from(provider, result.getString(2)))
          valid(ScheduleVersionId.from(dataset, result.getString(3)))
        }
        if activeVersions.isEmpty then
          MultiVersionRoutePage(Vector.empty, Vector.empty, false)
        else
          val versionPredicate = activeVersions
            .map(_ =>
              "(version.provider_id = ? AND version.dataset_id = ? AND version.version_id = ?)"
            )
            .mkString("(", " OR ", ")")
          val rows = query(
            connection,
            s"""SELECT route.route_id, route.name, route.short_name,
              |  route.mode, route.mode_source_code, route.direction_id,
              |  route.agency_id, agency.name, version.published_at,
              |  version.provider_id, version.dataset_id, version.version_id
              |FROM toolycity.schedule_version_readable AS version
              |JOIN toolycity.schedule_route_readable AS route
              |  USING (provider_id, dataset_id, version_id)
              |LEFT JOIN toolycity.schedule_agency_readable AS agency
              |  ON agency.provider_id = route.provider_id
              | AND agency.dataset_id = route.dataset_id
              | AND agency.version_id = route.version_id
              | AND agency.agency_id = route.agency_id
              |WHERE $versionPredicate
              |  AND (?::text IS NULL OR
              |    (version.provider_id COLLATE "C", version.dataset_id COLLATE "C", route.route_id COLLATE "C") >
              |    (?::text COLLATE "C", ?::text COLLATE "C", ?::text COLLATE "C"))
              |ORDER BY version.provider_id COLLATE "C", version.dataset_id COLLATE "C",
              |  route.route_id COLLATE "C"
              |LIMIT ?""".stripMargin
          ) { statement =>
            var index = 1
            activeVersions.foreach { version =>
              statement.setString(index, version.datasetId.providerId.value)
              statement.setString(index + 1, version.datasetId.value)
              statement.setString(index + 2, version.value)
              index += 3
            }
            statement.setString(index, after.map(_.providerId.value).orNull)
            statement.setString(index + 1, after.map(_.providerId.value).orNull)
            statement.setString(index + 2, after.map(_.datasetId.value).orNull)
            statement.setString(index + 3, after.map(_.routeId.value).orNull)
            statement.setInt(index + 4, limit + 1)
          } { result =>
            val provider = valid(ProviderId.from(result.getString(10)))
            val dataset = valid(DatasetId.from(provider, result.getString(11)))
            val versionId =
              valid(ScheduleVersionId.from(dataset, result.getString(12)))
            val namespace = SourceNamespace.forDataset(dataset)
            val routeId = valid(RouteId.from(namespace, result.getString(1)))
            val directionId = optional(result, 6).map(value =>
              valid(DirectionId.from(namespace, value))
            )
            val agencyId = optional(result, 7).map(value =>
              valid(AgencyId.from(namespace, value))
            )
            val route = valid(
              Route.from(
                routeId,
                optional(result, 2),
                optional(result, 3),
                decodeMode(result.getString(4), optional(result, 5)),
                directionId,
                agencyId
              )
            )
            VersionedScheduleRoute(
              versionId,
              route,
              optional(result, 8),
              Option(result.getTimestamp(9)).map(_.toInstant)
            )
          }
          MultiVersionRoutePage(
            activeVersions,
            rows.take(limit),
            rows.size > limit
          )
      }

  def publicRouteGeometry(
      datasetId: DatasetId,
      serviceDate: LocalDate,
      routeId: RouteId,
      directionId: Option[String],
      shapeId: Option[String],
      maximumVariants: Int = ScheduleRepository.MaxPublicRouteVariants,
      maximumPointsPerVariant: Int = ScheduleRepository.MaxPublicRoutePoints
  ): IO[PublicRouteGeometry] =
    if datasetId == null || serviceDate == null ||
      routeId.asInstanceOf[AnyRef] == null ||
      routeId.namespace != SourceNamespace.forDataset(datasetId) ||
      directionId == null || shapeId == null ||
      directionId.exists(value => value == null || value.length > 256) ||
      shapeId.exists(value => value == null || value.length > 256) ||
      maximumVariants <= 0 || maximumVariants > ScheduleRepository.MaxPublicRouteVariants ||
      maximumPointsPerVariant <= 0 || maximumPointsPerVariant > ScheduleRepository.MaxPublicRoutePoints
    then IO.raiseError(ScheduleDataInvalid())
    else
      transactions.readTransaction(
        PublicReadDeadline,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val activeVersions = query(
          connection,
          activeVersionsSql(Vector(datasetId))
        ) { statement =>
          bindDatasets(statement, Vector(datasetId))
          statement.setObject(3, serviceDate)
          statement.setObject(4, serviceDate)
          statement.setObject(5, serviceDate)
        } { result =>
          valid(ScheduleVersionId.from(datasetId, result.getString(3)))
        }
        activeVersions.headOption match
          case None => PublicRouteGeometry(None, false, Vector.empty, false)
          case Some(versionId) =>
            val publishedAtRows = query(
              connection,
              """SELECT published_at FROM toolycity.schedule_version_readable
                |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
            ) { statement =>
              bindVersion(statement, versionId)
            }(result => Option(result.getTimestamp(1)).map(_.toInstant))
            val publishedAt = publishedAtRows.headOption.flatten
            val routeExists = query(
              connection,
              """SELECT 1 FROM toolycity.schedule_route_readable
                |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND route_id = ?""".stripMargin
            ) { statement =>
              bindVersion(statement, versionId)
              statement.setString(4, routeId.value)
            }(_.getInt(1)).nonEmpty
            if !routeExists then
              PublicRouteGeometry(Some(versionId), false, Vector.empty, false)
            else
              val variants = query(
                connection,
                """SELECT DISTINCT direction_id, shape_id
                  |FROM toolycity.schedule_trip_readable
                  |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND route_id = ?
                  |  AND (?::text IS NULL OR direction_id = ?)
                  |  AND (?::text IS NULL OR shape_id = ?)
                  |ORDER BY direction_id NULLS FIRST, shape_id NULLS FIRST
                  |LIMIT ?""".stripMargin
              ) { statement =>
                bindVersion(statement, versionId)
                statement.setString(4, routeId.value)
                statement.setString(5, directionId.orNull)
                statement.setString(6, directionId.orNull)
                statement.setString(7, shapeId.orNull)
                statement.setString(8, shapeId.orNull)
                statement.setInt(9, maximumVariants + 1)
              } { result =>
                (optional(result, 1), optional(result, 2))
              }
              val hasMore = variants.size > maximumVariants
              val boundedVariants = variants.take(maximumVariants)
              val ids = boundedVariants.flatMap(_._2).distinct
              val points =
                if ids.isEmpty then Vector.empty
                else
                  query(
                    connection,
                    """SELECT shape_id, sequence, latitude, longitude, point_count
                      |FROM (
                      |  SELECT shape_id, sequence, latitude, longitude,
                      |    count(*) OVER (PARTITION BY shape_id) AS point_count,
                      |    row_number() OVER (PARTITION BY shape_id ORDER BY sequence) AS point_number
                      |  FROM toolycity.schedule_shape_point_readable
                      |  WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
                      |    AND shape_id = ANY (?)
                      |) AS bounded
                      |WHERE point_number <= ?
                      |ORDER BY shape_id COLLATE "C", sequence""".stripMargin
                  ) { statement =>
                    bindVersion(statement, versionId)
                    statement.setArray(
                      4,
                      connection.createArrayOf("text", ids.toArray[AnyRef])
                    )
                    statement.setInt(5, maximumPointsPerVariant + 1)
                  } { result =>
                    val position = valid(
                      GeoPosition
                        .from(result.getDouble(3), result.getDouble(4))
                        .toEither
                        .fold(errors => Left(errors.head), Right(_))
                    )
                    (
                      result.getString(1),
                      result.getLong(2),
                      position,
                      result.getLong(5)
                    )
                  }
              val byShape = points.groupBy(_._1)
              val decoded = boundedVariants.map { (direction, shape) =>
                val shapePoints = shape.toVector.flatMap(id =>
                  byShape.getOrElse(id, Vector.empty).sortBy(_._2).map(_._3)
                )
                val tooMany = shape.exists(id =>
                  byShape
                    .getOrElse(id, Vector.empty)
                    .headOption
                    .exists(_._4 > maximumPointsPerVariant)
                )
                PublicRouteShapeVariant(direction, shape, shapePoints, tooMany)
              }
              PublicRouteGeometry(
                Some(versionId),
                true,
                decoded,
                hasMore,
                publishedAt
              )
      }

  def publicDepartures(
      windows: Vector[DepartureServiceWindow],
      limit: Int
  ): IO[MultiVersionDeparturePage] =
    val invalidWindows = windows == null || windows.isEmpty ||
      windows.size > 64 || windows.exists(window =>
        window == null || window.datasetId.asInstanceOf[AnyRef] == null ||
          window.stopId.asInstanceOf[AnyRef] == null ||
          window.stopId.namespace != SourceNamespace.forDataset(
            window.datasetId
          ) ||
          window.serviceDate == null || window.fromServiceSeconds < 0 ||
          window.throughServiceSeconds < window.fromServiceSeconds
      ) || windows
        .map(window => (window.datasetId, window.serviceDate))
        .distinct
        .size != windows.size
    if invalidWindows || limit <= 0 || limit > 100 then
      IO.raiseError(ScheduleDataInvalid())
    else
      val valuesSql = Vector
        .fill(windows.size)(
          "(?, ?, ?, ?, ?, ?)"
        )
        .mkString(", ")
      val requestedCte =
        s"""WITH requested(provider_id, dataset_id, stop_id, service_date, from_seconds, through_seconds) AS (
           |  VALUES $valuesSql
           |)""".stripMargin
      def bindWindows(statement: PreparedStatement): Unit =
        windows.zipWithIndex.foreach { (window, offset) =>
          val index = offset * 6 + 1
          statement.setString(index, window.datasetId.providerId.value)
          statement.setString(index + 1, window.datasetId.value)
          statement.setString(index + 2, window.stopId.value)
          statement.setObject(index + 3, window.serviceDate)
          statement.setLong(index + 4, window.fromServiceSeconds)
          statement.setLong(index + 5, window.throughServiceSeconds)
        }
      transactions.readTransaction(
        PublicReadDeadline,
        Connection.TRANSACTION_REPEATABLE_READ
      ) { connection =>
        val activeVersions = query(
          connection,
          s"""$requestedCte
             |SELECT DISTINCT ON (requested.provider_id COLLATE "C", requested.dataset_id COLLATE "C", requested.service_date)
             |  requested.service_date, version.provider_id, version.dataset_id, version.version_id
             |FROM requested
             |JOIN toolycity.schedule_version_readable AS version
             |  USING (provider_id, dataset_id)
             |WHERE version.visibility_state IN ('active', 'superseded')
             |  AND version.activated_for_service_date <= requested.service_date
             |  AND version.effective_start <= requested.service_date
             |  AND version.effective_end >= requested.service_date
             |ORDER BY requested.provider_id COLLATE "C", requested.dataset_id COLLATE "C",
             |  requested.service_date, version.activation_revision DESC,
             |  version.version_id COLLATE "C" DESC""".stripMargin
        )(bindWindows) { result =>
          val serviceDate = result.getObject(1, classOf[LocalDate])
          val provider = valid(ProviderId.from(result.getString(2)))
          val dataset = valid(DatasetId.from(provider, result.getString(3)))
          (
            serviceDate,
            valid(ScheduleVersionId.from(dataset, result.getString(4)))
          )
        }
        if activeVersions.isEmpty then
          MultiVersionDeparturePage(Vector.empty, Vector.empty, false)
        else
          val rows = query(
            connection,
            s"""$requestedCte,
               |active AS (
               |  SELECT DISTINCT ON (requested.provider_id COLLATE "C", requested.dataset_id COLLATE "C", requested.service_date)
               |    requested.*, version.version_id, version.published_at
               |  FROM requested
               |  JOIN toolycity.schedule_version_readable AS version
               |    USING (provider_id, dataset_id)
               |  WHERE version.visibility_state IN ('active', 'superseded')
               |    AND version.activated_for_service_date <= requested.service_date
               |    AND version.effective_start <= requested.service_date
               |    AND version.effective_end >= requested.service_date
               |  ORDER BY requested.provider_id COLLATE "C", requested.dataset_id COLLATE "C",
               |    requested.service_date, version.activation_revision DESC,
               |    version.version_id COLLATE "C" DESC
               |),
               |regular_departures AS (
               |  SELECT active.provider_id, active.dataset_id, active.version_id,
               |    active.service_date, trip.trip_id, trip.route_id, trip.direction_id,
               |    trip.headsign, stop_time.sequence, NULL::bigint AS frequency_sequence,
               |    COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) AS departure_seconds,
               |    NULL::bigint AS frequency_end_seconds, NULL::bigint AS headway_seconds,
               |    NULL::text AS frequency_semantics,
               |    COALESCE(stop_time.pickup_rule, 'regular') AS pickup_rule,
               |    route.name AS route_name, route.short_name AS route_short_name,
               |    route.mode, route.mode_source_code, active.published_at
               |  FROM active
               |  JOIN toolycity.schedule_stop_time_readable AS stop_time
               |    USING (provider_id, dataset_id, version_id)
               |  JOIN toolycity.schedule_trip_readable AS trip
               |    USING (provider_id, dataset_id, version_id, trip_id)
               |  JOIN toolycity.schedule_route_readable AS route
               |    ON route.provider_id = trip.provider_id AND route.dataset_id = trip.dataset_id
               |   AND route.version_id = trip.version_id AND route.route_id = trip.route_id
               |  JOIN toolycity.schedule_service_calendar_readable AS calendar
               |    ON calendar.provider_id = trip.provider_id AND calendar.dataset_id = trip.dataset_id
               |   AND calendar.version_id = trip.version_id AND calendar.service_id = trip.service_id
               |  LEFT JOIN toolycity.schedule_calendar_weekly_readable AS weekly
               |    ON weekly.provider_id = calendar.provider_id AND weekly.dataset_id = calendar.dataset_id
               |   AND weekly.version_id = calendar.version_id AND weekly.service_id = calendar.service_id
               |  LEFT JOIN toolycity.schedule_calendar_exception_readable AS exception
               |    ON exception.provider_id = calendar.provider_id AND exception.dataset_id = calendar.dataset_id
               |   AND exception.version_id = calendar.version_id AND exception.service_id = calendar.service_id
               |   AND exception.service_date = active.service_date
               |  WHERE stop_time.stop_id = active.stop_id
               |    AND COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds)
               |      BETWEEN active.from_seconds AND active.through_seconds
               |    AND stop_time.pickup_rule IS DISTINCT FROM 'not_available'
               |    AND (exception.exception_kind = 'added' OR
               |      (exception.exception_kind IS NULL AND weekly.start_date <= active.service_date
               |       AND weekly.end_date >= active.service_date AND
               |       CASE EXTRACT(ISODOW FROM active.service_date)::integer
               |         WHEN 1 THEN weekly.monday WHEN 2 THEN weekly.tuesday
               |         WHEN 3 THEN weekly.wednesday WHEN 4 THEN weekly.thursday
               |         WHEN 5 THEN weekly.friday WHEN 6 THEN weekly.saturday
               |         ELSE weekly.sunday END))
               |    AND NOT EXISTS (
               |      SELECT 1 FROM toolycity.schedule_frequency_window_readable AS frequency
               |      WHERE frequency.provider_id = trip.provider_id AND frequency.dataset_id = trip.dataset_id
               |        AND frequency.version_id = trip.version_id AND frequency.trip_id = trip.trip_id)
               |),
               |frequency_departures AS (
               |  SELECT active.provider_id, active.dataset_id, active.version_id,
               |    active.service_date, trip.trip_id, trip.route_id, trip.direction_id,
               |    trip.headsign, stop_time.sequence, frequency.window_sequence AS frequency_sequence,
               |    frequency.start_seconds + COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) - first_stop.start_seconds AS departure_seconds,
               |    frequency.end_seconds + COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) - first_stop.start_seconds AS frequency_end_seconds,
               |    frequency.headway_seconds, frequency.semantics AS frequency_semantics,
               |    COALESCE(stop_time.pickup_rule, 'regular') AS pickup_rule,
               |    route.name AS route_name, route.short_name AS route_short_name,
               |    route.mode, route.mode_source_code, active.published_at
               |  FROM active
               |  JOIN toolycity.schedule_stop_time_readable AS stop_time
               |    USING (provider_id, dataset_id, version_id)
               |  JOIN toolycity.schedule_trip_readable AS trip
               |    USING (provider_id, dataset_id, version_id, trip_id)
               |  JOIN toolycity.schedule_route_readable AS route
               |    ON route.provider_id = trip.provider_id AND route.dataset_id = trip.dataset_id
               |   AND route.version_id = trip.version_id AND route.route_id = trip.route_id
               |  JOIN toolycity.schedule_service_calendar_readable AS calendar
               |    ON calendar.provider_id = trip.provider_id AND calendar.dataset_id = trip.dataset_id
               |   AND calendar.version_id = trip.version_id AND calendar.service_id = trip.service_id
               |  LEFT JOIN toolycity.schedule_calendar_weekly_readable AS weekly
               |    ON weekly.provider_id = calendar.provider_id AND weekly.dataset_id = calendar.dataset_id
               |   AND weekly.version_id = calendar.version_id AND weekly.service_id = calendar.service_id
               |  LEFT JOIN toolycity.schedule_calendar_exception_readable AS exception
               |    ON exception.provider_id = calendar.provider_id AND exception.dataset_id = calendar.dataset_id
               |   AND exception.version_id = calendar.version_id AND exception.service_id = calendar.service_id
               |   AND exception.service_date = active.service_date
               |  JOIN toolycity.schedule_frequency_window_readable AS frequency
               |    ON frequency.provider_id = trip.provider_id AND frequency.dataset_id = trip.dataset_id
               |   AND frequency.version_id = trip.version_id AND frequency.trip_id = trip.trip_id
               |  JOIN LATERAL (
               |    SELECT COALESCE(first_time.departure_seconds, first_time.arrival_seconds) AS start_seconds
               |    FROM toolycity.schedule_stop_time_readable AS first_time
               |    WHERE first_time.provider_id = trip.provider_id AND first_time.dataset_id = trip.dataset_id
               |      AND first_time.version_id = trip.version_id AND first_time.trip_id = trip.trip_id
               |      AND COALESCE(first_time.departure_seconds, first_time.arrival_seconds) IS NOT NULL
               |    ORDER BY first_time.sequence LIMIT 1
               |  ) AS first_stop ON true
               |  WHERE stop_time.stop_id = active.stop_id
               |    AND COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) IS NOT NULL
               |    AND stop_time.pickup_rule IS DISTINCT FROM 'not_available'
               |    AND frequency.end_seconds + COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) - first_stop.start_seconds > active.from_seconds
               |    AND frequency.start_seconds + COALESCE(stop_time.departure_seconds, stop_time.arrival_seconds) - first_stop.start_seconds <= active.through_seconds
               |    AND (exception.exception_kind = 'added' OR
               |      (exception.exception_kind IS NULL AND weekly.start_date <= active.service_date
               |       AND weekly.end_date >= active.service_date AND
               |       CASE EXTRACT(ISODOW FROM active.service_date)::integer
               |         WHEN 1 THEN weekly.monday WHEN 2 THEN weekly.tuesday
               |         WHEN 3 THEN weekly.wednesday WHEN 4 THEN weekly.thursday
               |         WHEN 5 THEN weekly.friday WHEN 6 THEN weekly.saturday
               |         ELSE weekly.sunday END))
               |),
               |candidates AS (
               |  SELECT * FROM regular_departures
               |  UNION ALL
               |  SELECT * FROM frequency_departures
               |),
               |ranked AS (
               |  SELECT candidates.*,
               |    ROW_NUMBER() OVER (
               |      PARTITION BY provider_id, dataset_id, service_date
               |      ORDER BY departure_seconds, trip_id COLLATE "C", sequence,
               |        frequency_sequence NULLS FIRST
               |    ) AS candidate_rank
               |  FROM candidates
               |)
               |SELECT provider_id, dataset_id, version_id, service_date, trip_id, route_id,
               |  direction_id, headsign, sequence, frequency_sequence, departure_seconds,
               |  frequency_end_seconds, headway_seconds, frequency_semantics, pickup_rule,
               |  route_name, route_short_name, mode, mode_source_code, published_at
               |FROM ranked
               |WHERE candidate_rank <= ?
               |ORDER BY service_date, departure_seconds, provider_id COLLATE "C",
               |  dataset_id COLLATE "C", trip_id COLLATE "C", sequence,
               |  frequency_sequence NULLS FIRST""".stripMargin
          ) { statement =>
            bindWindows(statement)
            statement.setInt(windows.size * 6 + 1, limit + 1)
          } { result =>
            val provider = valid(ProviderId.from(result.getString(1)))
            val dataset = valid(DatasetId.from(provider, result.getString(2)))
            val versionId =
              valid(ScheduleVersionId.from(dataset, result.getString(3)))
            val namespace = SourceNamespace.forDataset(dataset)
            val tripId = valid(TripId.from(namespace, result.getString(5)))
            val routeId = valid(RouteId.from(namespace, result.getString(6)))
            val frequencyEnd = optionalLong(result, 12).map(value =>
              valid(ServiceTime.fromSeconds(value))
            )
            PublicScheduleDeparture(
              versionId,
              result.getObject(4, classOf[LocalDate]),
              tripId,
              routeId,
              optional(result, 7),
              optional(result, 8),
              result.getLong(9),
              optionalLong(result, 10),
              valid(ServiceTime.fromSeconds(result.getLong(11))),
              frequencyEnd,
              optionalLong(result, 13),
              optional(result, 14),
              result.getString(15),
              optional(result, 16),
              optional(result, 17),
              decodeMode(result.getString(18), optional(result, 19)),
              Option(result.getTimestamp(20)).map(_.toInstant)
            )
          }
          MultiVersionDeparturePage(
            activeVersions,
            rows.take(limit),
            rows.size > limit
          )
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
  val MaxPublicRouteVariants = 8
  val MaxPublicRoutePoints = 5000

  def apply(
      transactions: JdbcTransactionRunner,
      catalog: CatalogRepository
  ): ScheduleRepository = new ScheduleRepository(transactions, catalog)
