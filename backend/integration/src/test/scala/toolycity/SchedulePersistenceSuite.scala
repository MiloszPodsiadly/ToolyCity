package toolycity

import cats.effect.IO
import cats.syntax.all.*
import java.sql.{Connection, PreparedStatement}
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
import munit.CatsEffectSuite
import org.http4s.{Method, Request, Status, Uri}
import org.http4s.circe.CirceEntityDecoder.*
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.api.{ApiEnvelope, ApiFoundation, ApiProblem}
import toolycity.api.catalog.{
  ProductCity,
  ProductNetwork,
  ProductRegion,
  ProviderCatalogEntry,
  ProviderRuntimeEvidence,
  ProviderRuntimeState,
  PublicCatalogService,
  PublicReadPolicy,
  PublicReadScope
}
import toolycity.api.mobility.{ApiRouteGeometry, ApiRoutePage, ApiStopPage}
import toolycity.domain.*
import toolycity.persistence.{PersistenceError, PersistenceFailureKind}
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

class SchedulePersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test("versioned static schedule records round trip with their constraints") {
    IntegrationServices.postgres.use { fixture =>
      val providerId = right(ProviderId.from("schedule-store"))
      val datasetId = right(DatasetId.from(providerId, "gtfs"))
      val otherDatasetId = right(DatasetId.from(providerId, "other"))
      val namespace = SourceNamespace.forDataset(datasetId)
      val otherNamespace = SourceNamespace.forDataset(otherDatasetId)
      val warsaw = ZoneId.of("Europe/Warsaw")
      val descriptor = right(
        DatasetDescriptor.from(
          datasetId,
          Some("Primary schedule"),
          SourceFormat.GtfsSchedule,
          Some(warsaw),
          Set.empty
        )
      )
      val otherDescriptor = right(
        DatasetDescriptor.from(
          otherDatasetId,
          Some("Other schedule"),
          SourceFormat.GtfsSchedule,
          None,
          Set.empty
        )
      )
      val feedId = right(FeedId.from(providerId, "schedule-feed"))
      val identityScope = right(
        FeedIdentityScope.from(namespace, Set(datasetId))
      )
      val otherIdentityScope = right(
        FeedIdentityScope.from(otherNamespace, Set(otherDatasetId))
      )
      val staticCapability = right(
        CapabilityDeclaration.from(
          TransitCapability.StaticSchedule,
          CapabilitySupport.Supported,
          DeclaredCoverage.ProviderWide,
          DeclaredCoverage.ProviderWide
        )
      )
      val feed = right(
        FeedDescriptor.from(
          feedId,
          FeedKind.StaticSchedule,
          SourceFormat.GtfsSchedule,
          Vector(identityScope, otherIdentityScope),
          Vector(staticCapability),
          FeedUpdateSemantics.NotApplicable
        )
      )
      val metadata = right(
        ProviderMetadata.from(
          providerId,
          Some("Schedule provider"),
          right(
            ProviderCoverage.from(
              DeclaredCoverage.ProviderWide,
              DeclaredCoverage.ProviderWide
            )
          ),
          Vector(descriptor, otherDescriptor),
          Vector(feed),
          ProviderCertification.Verified,
          ProviderOperationalState.Healthy
        )
      )
      val request = right(
        ScheduleRequest.from(metadata, feedId, datasetId, namespace)
      )
      val otherRequest = right(
        ScheduleRequest.from(metadata, feedId, otherDatasetId, otherNamespace)
      )
      val v1 = right(ScheduleVersionId.from(datasetId, "schedule-v1"))
      val v2 = right(ScheduleVersionId.from(datasetId, "schedule-v2"))
      val otherVersionId =
        right(ScheduleVersionId.from(otherDatasetId, "other-v1"))
      val validInstant = Instant.parse("2026-12-07T10:15:30.123456Z")
      val version1 = right(
        ScheduleVersion.from(
          v1,
          Some("source-v1"),
          Some(validInstant),
          Some(validInstant),
          Some(
            right(
              EffectivePeriod.from(
                LocalDate.parse("2026-01-01"),
                LocalDate.parse("2026-12-31")
              )
            )
          ),
          Some(warsaw)
        )
      )
      val version2 = right(
        ScheduleVersion.from(
          v2,
          Some("source-v2"),
          None,
          None,
          None,
          Some(warsaw)
        )
      )
      val otherVersion = right(
        ScheduleVersion.from(otherVersionId, None, None, None, None)
      )
      val agencyId = right(AgencyId.from(namespace, "agency-v1-only"))
      val corruptAgencyId = right(AgencyId.from(namespace, "corrupt-timezone"))
      val agency =
        right(Agency.from(agencyId, Some("City Transit"), Some(warsaw)))
      val operatorId = right(OperatorId.from(namespace, "operator-01"))
      val operator = right(Operator.from(operatorId, Some("Transit Operator")))
      val routeId = right(RouteId.from(namespace, "route-v1-only"))
      val route = right(
        Route.from(
          routeId,
          Some("Central route"),
          Some("T1"),
          TransportMode.Other("CITY-TRAM"),
          Some(right(DirectionId.from(namespace, "eastbound"))),
          Some(agencyId)
        )
      )
      val v2RouteId = right(RouteId.from(namespace, "route-v2"))
      val v2Route = right(
        Route.from(v2RouteId, None, Some("R2"), TransportMode.Unknown, None)
      )
      val noTripsRouteId = right(RouteId.from(namespace, "route-without-trips"))
      val noTripsRoute = right(
        Route.from(
          noTripsRouteId,
          Some("Harbor route"),
          Some("H7"),
          TransportMode.Bus,
          None
        )
      )
      val areaId = right(StopAreaId.from(namespace, "area-01"))
      val position =
        right(
          GeoPosition
            .from(52.2297, 21.0122)
            .toEither
            .fold(errors => Left(errors.head), Right(_))
        )
      val area =
        right(StopArea.from(areaId, Some("Central area"), Some(position)))
      val stopId = right(StopId.from(namespace, "stop-v1-only"))
      val secondStopId = right(StopId.from(namespace, "stop-02"))
      val nearStopId = right(StopId.from(namespace, "stop-near"))
      val edgeStopId = right(StopId.from(namespace, "stop-edge"))
      val outsideStopId = right(StopId.from(namespace, "stop-outside"))
      val nearPosition = right(
        GeoPosition.from(52.2300, 21.0122).toEither.left.map(_.head)
      )
      val edgePosition = right(
        GeoPosition.from(52.2298, 21.0123).toEither.left.map(_.head)
      )
      val outsidePosition = right(
        GeoPosition.from(52.2301, 21.0122).toEither.left.map(_.head)
      )
      val stop = right(
        Stop.from(
          stopId,
          Some("Central station"),
          Some(position),
          Some(areaId),
          Some(AccessibilityStatus.Other("future-access-code"))
        )
      )
      val secondStop = right(
        Stop.from(
          secondStopId,
          None,
          None,
          None,
          Some(AccessibilityStatus.Unknown)
        )
      )
      val nearStop = right(
        Stop.from(
          nearStopId,
          Some("Nearby station"),
          Some(nearPosition),
          Some(areaId),
          Some(AccessibilityStatus.Accessible)
        )
      )
      val edgeStop = right(
        Stop.from(
          edgeStopId,
          Some("Viewport edge"),
          Some(edgePosition),
          Some(areaId),
          None
        )
      )
      val outsideStop = right(
        Stop.from(
          outsideStopId,
          Some("Outside viewport"),
          Some(outsidePosition),
          Some(areaId),
          None
        )
      )
      val serviceId = right(ServiceId.from(namespace, "weekday"))
      val christmas = right(ServiceDate.from(LocalDate.parse("2026-12-25")))
      val boxingDay = right(ServiceDate.from(LocalDate.parse("2026-12-26")))
      val weekly = right(
        WeeklyService.from(
          right(ServiceDate.from(LocalDate.parse("2026-01-01"))),
          right(ServiceDate.from(LocalDate.parse("2026-12-31"))),
          DayOfWeek.values().toSet
        )
      )
      val calendar1 = right(
        ServiceCalendar.from(
          v1,
          serviceId,
          Some(weekly),
          Vector(
            right(
              ServiceExceptionDate.from(christmas, ServiceException.Removed)
            ),
            right(ServiceExceptionDate.from(boxingDay, ServiceException.Added))
          )
        )
      )
      val calendar2 = right(
        ServiceCalendar.from(
          v2,
          serviceId,
          None,
          Vector(
            right(ServiceExceptionDate.from(christmas, ServiceException.Added))
          )
        )
      )
      val shapeId = right(ShapeId.from(namespace, "shape-01"))
      val secondShapeId = right(ShapeId.from(namespace, "shape-02"))
      val secondShapePosition = right(
        GeoPosition.from(52.2307, 21.0222).toEither.left.map(_.head)
      )
      val shape1 = right(
        RouteShape.from(
          shapeId,
          v1,
          Vector(
            right(
              ShapePoint.from(
                right(ShapeSequence.from(1)),
                position,
                Some(
                  right(
                    ShapeDistance.from(
                      0.0,
                      DistanceUnit.Unknown("source-unit-x")
                    )
                  )
                )
              )
            ),
            right(
              ShapePoint.from(
                right(ShapeSequence.from(2)),
                secondShapePosition,
                None
              )
            )
          )
        )
      )
      val shape2 = right(
        RouteShape.from(
          secondShapeId,
          v1,
          Vector(
            right(
              ShapePoint.from(right(ShapeSequence.from(1)), position, None)
            ),
            right(
              ShapePoint.from(
                right(ShapeSequence.from(2)),
                secondShapePosition,
                None
              )
            )
          )
        )
      )
      val tripId = right(TripId.from(namespace, "trip-v1"))
      val nextDayTripId = right(TripId.from(namespace, "trip-next-day"))
      val serviceTime1 = right(ServiceTime.parse("24:10:00"))
      val serviceTime2 = right(ServiceTime.parse("24:20:00"))
      val serviceTime3 = right(ServiceTime.parse("25:10:00"))
      val stopTimes = Vector(
        right(
          StopTime.from(
            right(StopSequence.from(10)),
            stopId,
            Some(serviceTime1),
            Some(serviceTime1),
            Some(TimepointPrecision.Approximate),
            Some(StopTimeAccessRule.Other("pickup-x")),
            Some(StopTimeAccessRule.Unknown)
          )
        ),
        right(
          StopTime.from(
            right(StopSequence.from(20)),
            stopId,
            Some(serviceTime2),
            Some(serviceTime2),
            Some(TimepointPrecision.Exact),
            Some(StopTimeAccessRule.Regular),
            None
          )
        ),
        right(
          StopTime.from(
            right(StopSequence.from(30)),
            secondStopId,
            Some(serviceTime3),
            Some(serviceTime3),
            None
          )
        )
      )
      val frequency = right(
        FrequencyWindow.from(
          right(ServiceTime.parse("24:00:00")),
          right(ServiceTime.parse("26:00:00")),
          900,
          FrequencySemantics.ExactHeadwaySchedule
        )
      )
      val trip = right(
        Trip.from(
          tripId,
          v1,
          routeId,
          serviceId,
          None,
          Some("Central - East"),
          Some(shapeId),
          stopTimes,
          Vector(frequency),
          Some(warsaw)
        )
      )
      def orderingTrip(rawId: String, rawTime: String): Trip =
        right(
          Trip.from(
            right(TripId.from(namespace, rawId)),
            v1,
            routeId,
            serviceId,
            None,
            Some(rawId),
            Some(shapeId),
            Vector(
              right(
                StopTime.from(
                  right(StopSequence.from(1)),
                  secondStopId,
                  Some(right(ServiceTime.parse(rawTime))),
                  Some(right(ServiceTime.parse(rawTime))),
                  Some(TimepointPrecision.Exact)
                )
              )
            ),
            Vector.empty,
            Some(warsaw)
          )
        )
      val latePreviousServiceDayTrip =
        orderingTrip("trip-late-prev", "25:00:00")
      val earlyCurrentServiceDayTrip =
        orderingTrip("trip-early-current", "00:05:00")
      val nextDayTrip = right(
        Trip.from(
          nextDayTripId,
          v1,
          routeId,
          serviceId,
          None,
          Some("Next day"),
          Some(shapeId),
          Vector(
            right(
              StopTime.from(
                right(StopSequence.from(10)),
                stopId,
                Some(right(ServiceTime.parse("00:30:00"))),
                Some(right(ServiceTime.parse("00:30:00"))),
                Some(TimepointPrecision.Exact)
              )
            )
          ),
          Vector.empty,
          Some(warsaw)
        )
      )
      val westbound = right(DirectionId.from(namespace, "westbound"))
      val northbound = right(DirectionId.from(namespace, "northbound"))
      val variantTrip = right(
        Trip.from(
          right(TripId.from(namespace, "trip-westbound")),
          v1,
          routeId,
          serviceId,
          Some(westbound),
          Some("East - Central"),
          Some(secondShapeId),
          stopTimes,
          Vector.empty,
          Some(warsaw)
        )
      )
      val missingShapeTrip = right(
        Trip.from(
          right(TripId.from(namespace, "trip-missing-shape")),
          v1,
          routeId,
          serviceId,
          Some(northbound),
          Some("North - Central"),
          None,
          stopTimes,
          Vector.empty,
          Some(warsaw)
        )
      )
      val wrongTimezoneTrip = right(
        Trip.from(
          right(TripId.from(namespace, "trip-wrong-timezone")),
          right(ScheduleVersionId.from(datasetId, "timezone-invalid")),
          right(RouteId.from(namespace, "timezone-route")),
          right(ServiceId.from(namespace, "timezone-service")),
          None,
          None,
          None,
          Vector(
            right(
              StopTime.from(
                right(StopSequence.from(1)),
                right(StopId.from(namespace, "timezone-stop")),
                Some(right(ServiceTime.parse("08:00:00"))),
                Some(right(ServiceTime.parse("08:00:00"))),
                Some(TimepointPrecision.Exact)
              )
            )
          ),
          Vector.empty,
          Some(ZoneId.of("Europe/Paris"))
        )
      )
      val timezoneVersion = right(
        ScheduleVersion.from(
          wrongTimezoneTrip.scheduleVersionId,
          Some("timezone-invalid"),
          None,
          Some(validInstant),
          Some(
            right(
              EffectivePeriod.from(
                LocalDate.parse("2026-01-01"),
                LocalDate.parse("2026-12-31")
              )
            )
          ),
          Some(warsaw)
        )
      )
      val timezoneRoute = right(
        Route.from(
          wrongTimezoneTrip.routeId,
          Some("Timezone route"),
          None,
          TransportMode.Bus,
          None
        )
      )
      val timezoneStop = right(
        Stop.from(
          right(StopId.from(namespace, "timezone-stop")),
          Some("Timezone stop"),
          None,
          None,
          None
        )
      )
      val timezoneCalendar = right(
        ServiceCalendar.from(
          timezoneVersion.id,
          wrongTimezoneTrip.serviceId,
          None,
          Vector(
            right(
              ServiceExceptionDate.from(
                right(ServiceDate.from(LocalDate.parse("2026-12-25"))),
                ServiceException.Added
              )
            )
          )
        )
      )
      val invalidAgency = right(
        Agency.from(
          corruptAgencyId,
          None,
          Some(ZoneId.of("Europe/Paris"))
        )
      )
      val invalidAgencyVersion = right(
        ScheduleVersion.from(
          right(ScheduleVersionId.from(datasetId, "agency-timezone-invalid")),
          Some("agency-timezone-invalid"),
          None,
          Some(validInstant),
          None,
          Some(warsaw)
        )
      )

      val database = fixture.database
      val migrator = fixture.migrator
      val migrations = IntegrationServices.migrate(fixture)
      for
        _ <- migrations
        _ <- Database.resource(database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IntegrationServices.importSchedule(
              db,
              request,
              version1,
              Vector(
                ScheduleRecord.AgencyValue(agency),
                ScheduleRecord.OperatorValue(operator),
                ScheduleRecord.RouteValue(route),
                ScheduleRecord.RouteValue(noTripsRoute),
                ScheduleRecord.StopAreaValue(area),
                ScheduleRecord.StopValue(stop),
                ScheduleRecord.StopValue(secondStop),
                ScheduleRecord.StopValue(nearStop),
                ScheduleRecord.StopValue(edgeStop),
                ScheduleRecord.StopValue(outsideStop),
                ScheduleRecord.CalendarValue(calendar1),
                ScheduleRecord.ShapeValue(shape1),
                ScheduleRecord.ShapeValue(shape2),
                ScheduleRecord.TripValue(trip),
                ScheduleRecord.TripValue(latePreviousServiceDayTrip),
                ScheduleRecord.TripValue(earlyCurrentServiceDayTrip),
                ScheduleRecord.TripValue(nextDayTrip),
                ScheduleRecord.TripValue(variantTrip),
                ScheduleRecord.TripValue(missingShapeTrip)
              )
            )
            _ <- IntegrationServices.importSchedule(
              db,
              request,
              version2,
              Vector(
                ScheduleRecord.RouteValue(v2Route),
                ScheduleRecord.CalendarValue(calendar2)
              )
            )
            _ <- IntegrationServices.importSchedule(
              db,
              otherRequest,
              otherVersion,
              Vector.empty,
              allowEmpty = true
            )
            _ <- assertForeignKeyNegatives(
              database,
              providerId.value,
              datasetId.value,
              v1.value,
              v2.value,
              otherDatasetId.value,
              otherVersionId.value
            )
            wrongAgencyZone <- IntegrationServices
              .importSchedule(
                db,
                request,
                invalidAgencyVersion,
                Vector(ScheduleRecord.AgencyValue(invalidAgency))
              )
              .attempt
            _ = assert(wrongAgencyZone.isLeft)
            timezoneMismatch <- IntegrationServices
              .importSchedule(
                db,
                request,
                timezoneVersion,
                Vector(
                  ScheduleRecord.RouteValue(timezoneRoute),
                  ScheduleRecord.StopValue(timezoneStop),
                  ScheduleRecord.CalendarValue(timezoneCalendar),
                  ScheduleRecord.TripValue(wrongTimezoneTrip)
                )
              )
              .attempt
            _ = assert(timezoneMismatch.isLeft)
            _ <- db.transaction { connection =>
              execute(
                connection,
                """UPDATE toolycity.schedule_version
                  |SET content_identity = decode(md5(version_id) || md5(version_id), 'hex'),
                  |    visibility_state = 'ready'
                  |WHERE provider_id = ?""".stripMargin
              )(_.setString(1, providerId.value))
            }
            publicServiceDate = LocalDate.parse("2026-12-25")
            _ <- db.scheduleImports.activate(v1, publicServiceDate)
            activeForPublicDate <- db.scheduleImports.activeVersion(
              datasetId,
              publicServiceDate
            )
            publicViewport = right(
              BoundingBox.from(
                right(Latitude.from(52.2297)),
                right(Longitude.from(21.0122)),
                right(Latitude.from(52.2300)),
                right(Longitude.from(21.0123))
              )
            )
            publicFirst <- db.schedules.publicStopsInViewport(
              Vector(datasetId),
              publicServiceDate,
              publicViewport,
              None,
              2
            )
            _ = assertEquals(
              publicFirst.activeVersions,
              activeForPublicDate.toVector
            )
            _ = assertEquals(
              publicFirst.stops.map(_.stop.id),
              Vector(edgeStopId, nearStopId)
            )
            _ = assert(publicFirst.hasMore)
            publicSecond <- db.schedules.publicStopsInViewport(
              Vector(datasetId),
              publicServiceDate,
              publicViewport,
              publicFirst.stops.lastOption.map(row =>
                toolycity.persistence.StopPageKey(
                  row.versionId.datasetId.providerId,
                  row.versionId.datasetId,
                  row.stop.id
                )
              ),
              2
            )
            _ = assertEquals(publicSecond.stops.map(_.stop.id), Vector(stopId))
            _ = assert(!publicSecond.hasMore)
            publicNearby <- db.schedules.publicNearbyStops(
              Vector(datasetId),
              publicServiceDate,
              position,
              right(NearbyRadius.fromMetres(40.0)),
              None,
              10
            )
            _ = assertEquals(
              publicNearby.stops.map(_.stop.id),
              Vector(edgeStopId, nearStopId, stopId)
            )
            publicRouteFirst <- db.schedules.publicRoutes(
              Vector(datasetId),
              publicServiceDate,
              None,
              1
            )
            _ = assertEquals(publicRouteFirst.activeVersions, Vector(v1))
            missingDatasetRoutePage <- db.schedules.publicRoutes(
              Vector(datasetId, otherDatasetId),
              publicServiceDate,
              None,
              10
            )
            _ = assertEquals(missingDatasetRoutePage.activeVersions, Vector(v1))
            missingDatasetStopPage <- db.schedules.publicStopsInViewport(
              Vector(datasetId, otherDatasetId),
              publicServiceDate,
              publicViewport,
              None,
              10
            )
            _ = assertEquals(missingDatasetStopPage.activeVersions, Vector(v1))
            _ = assertEquals(
              publicRouteFirst.routes.map(_.route.id),
              Vector(routeId)
            )
            _ = assert(publicRouteFirst.hasMore)
            publicRouteSecond <- db.schedules.publicRoutes(
              Vector(datasetId),
              publicServiceDate,
              publicRouteFirst.routes.lastOption.map(row =>
                toolycity.persistence.RoutePageKey(
                  row.versionId.datasetId.providerId,
                  row.versionId.datasetId,
                  row.route.id
                )
              ),
              1
            )
            _ = assertEquals(
              publicRouteSecond.routes.map(_.route.id),
              Vector(noTripsRouteId)
            )
            _ = assert(!publicRouteSecond.hasMore)
            publicGeometry <- db.schedules.publicRouteGeometry(
              datasetId,
              publicServiceDate,
              routeId,
              None,
              None
            )
            _ = assert(
              publicGeometry.routeExists && !publicGeometry.hasMoreVariants
            )
            _ = assertEquals(publicGeometry.variants.size, 3)
            _ = assertEquals(
              publicGeometry.variants.map(_.shapeId),
              Vector(Some(shapeId.value), None, Some(secondShapeId.value))
            )
            _ = assert(
              publicGeometry.variants
                .find(_.shapeId.contains(shapeId.value))
                .exists(_.points.size == 2)
            )
            _ = assert(
              publicGeometry.variants
                .find(_.shapeId.isEmpty)
                .exists(_.points.isEmpty)
            )
            missingSelectedGeometry <- db.schedules.publicRouteGeometry(
              datasetId,
              publicServiceDate,
              routeId,
              Some(northbound.value),
              None
            )
            _ = assertEquals(
              missingSelectedGeometry.variants.map(_.shapeId),
              Vector(None)
            )
            invalidRouteGeometry <- db.schedules.publicRouteGeometry(
              datasetId,
              publicServiceDate,
              right(RouteId.from(namespace, "unknown-route")),
              None,
              None
            )
            _ = assert(!invalidRouteGeometry.routeExists)
            christmasDepartures <- db.schedules.publicDepartures(
              Vector(
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  stopId,
                  publicServiceDate,
                  86400L,
                  93600L
                )
              ),
              10
            )
            _ = assertEquals(christmasDepartures.departures, Vector.empty)
            boxingDayDepartures <- db.schedules.publicDepartures(
              Vector(
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  stopId,
                  LocalDate.parse("2026-12-26"),
                  86400L,
                  93600L
                )
              ),
              10
            )
            _ = assertEquals(
              boxingDayDepartures.activeVersions,
              Vector(LocalDate.parse("2026-12-26") -> v1)
            )
            _ = assertEquals(boxingDayDepartures.departures.size, 6)
            boxingFrequencyDepartures = boxingDayDepartures.departures.filter(
              _.frequencySemantics.nonEmpty
            )
            _ = assert(
              boxingFrequencyDepartures.forall(
                _.frequencySemantics.contains("exact_headway_schedule")
              )
            )
            _ = assertEquals(
              boxingFrequencyDepartures.map(_.departureSeconds.render),
              Vector("24:00:00", "24:10:00")
            )
            acrossMidnight <- db.schedules.publicDepartures(
              Vector(
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  stopId,
                  LocalDate.parse("2026-12-26"),
                  86400L,
                  93600L
                ),
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  stopId,
                  LocalDate.parse("2026-12-27"),
                  0L,
                  7200L
                )
              ),
              1
            )
            _ = assertEquals(
              acrossMidnight.activeVersions.map(_._1),
              Vector(
                LocalDate.parse("2026-12-26"),
                LocalDate.parse("2026-12-27")
              )
            )
            _ = assertEquals(
              acrossMidnight.departures.headOption.map(value =>
                value.serviceDate -> value.departureSeconds.render
              ),
              Some(LocalDate.parse("2026-12-26") -> "24:00:00")
            )
            _ = assert(acrossMidnight.hasMore)
            correctlyOrderedCandidates <- db.schedules.publicDepartures(
              Vector(
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  secondStopId,
                  LocalDate.parse("2026-12-26"),
                  90000L,
                  90000L
                ),
                toolycity.persistence.DepartureServiceWindow(
                  datasetId,
                  secondStopId,
                  LocalDate.parse("2026-12-27"),
                  300L,
                  300L
                )
              ),
              1
            )
            _ = assert(correctlyOrderedCandidates.hasMore)
            _ = assert(
              correctlyOrderedCandidates.departures.exists(value =>
                value.tripId.value == "trip-late-prev" &&
                  value.departureSeconds.render == "25:00:00"
              )
            )
            _ = assert(
              correctlyOrderedCandidates.departures.exists(value =>
                value.tripId.value == "trip-early-current" &&
                  value.departureSeconds.render == "0:05:00"
              ),
              correctlyOrderedCandidates.departures
                .map(value =>
                  s"${value.serviceDate}:${value.tripId.value}:${value.departureSeconds.render}"
                )
                .mkString(",")
            )
            _ = assertEquals(
              correctlyOrderedCandidates.departures
                .filter(value =>
                  value.tripId.value == "trip-late-prev" ||
                    value.tripId.value == "trip-early-current"
                )
                .sortBy { value =>
                  val serviceDay = right(
                    ServiceDay.from(
                      right(ServiceDate.from(value.serviceDate)),
                      warsaw
                    )
                  )
                  right(serviceDay.instantFor(value.departureSeconds))
                }
                .headOption
                .map(_.tripId.value),
              Some("trip-early-current")
            )
            storedVersion <- db.schedules.findVersion(v1)
            _ = assertEquals(storedVersion.flatMap(_.timeZone), Some(warsaw))
            _ = assertEquals(
              storedVersion.flatMap(_.publishedAt),
              Some(validInstant)
            )
            storedAgency <- db.schedules.findAgency(v1, agencyId)
            _ = assertEquals(storedAgency.map(_.timeZone), Some(Some(warsaw)))
            storedOperator <- db.schedules.findOperator(v1, operatorId)
            _ = assertEquals(
              storedOperator.map(_.name),
              Some(Some("Transit Operator"))
            )
            storedRoute <- db.schedules.findRoute(v1, routeId)
            _ = assert(
              storedRoute.exists(_.mode == TransportMode.Other("CITY-TRAM"))
            )
            storedArea <- db.schedules.findStopArea(v1, areaId)
            _ = assertEquals(storedArea.flatMap(_.position), Some(position))
            _ = assertEquals(storedArea.flatMap(_.wheelchairBoarding), None)
            storedStop <- db.schedules.findStop(v1, stopId)
            _ = assertEquals(storedStop.flatMap(_.parentAreaId), Some(areaId))
            _ = assertEquals(
              storedStop.flatMap(_.wheelchairBoarding),
              Some(AccessibilityStatus.Other("future-access-code"))
            )
            viewport = right(
              BoundingBox.from(
                right(Latitude.from(52.2297)),
                right(Longitude.from(21.0122)),
                right(Latitude.from(52.2300)),
                right(Longitude.from(21.0123))
              )
            )
            firstViewportPage <- db.schedules.stopsInViewport(
              v1,
              viewport,
              None,
              2
            )
            _ = assertEquals(
              firstViewportPage.stops.map(_.id),
              Vector(edgeStopId, nearStopId)
            )
            _ = assertEquals(firstViewportPage.nextAfter, Some(nearStopId))
            secondViewportPage <- db.schedules.stopsInViewport(
              v1,
              viewport,
              firstViewportPage.nextAfter,
              2
            )
            _ = assertEquals(secondViewportPage.stops.map(_.id), Vector(stopId))
            _ = assertEquals(secondViewportPage.nextAfter, None)
            invalidLimit <- db.schedules
              .stopsInViewport(v1, viewport, None, 0)
              .attempt
            excessiveLimit <- db.schedules
              .stopsInViewport(
                v1,
                viewport,
                None,
                toolycity.persistence.ScheduleRepository.MaxSpatialResults + 1
              )
              .attempt
            _ = assert(invalidLimit.isLeft && excessiveLimit.isLeft)
            nearby <- db.schedules.nearbyStops(
              v1,
              position,
              right(NearbyRadius.fromMetres(40.0)),
              None,
              10
            )
            _ = assertEquals(
              nearby.stops.map(_.id),
              Vector(edgeStopId, nearStopId, stopId)
            )
            zeroRadius <- db.schedules.nearbyStops(
              v1,
              position,
              right(NearbyRadius.fromMetres(0.0)),
              None,
              10
            )
            _ = assertEquals(zeroRadius.stops.map(_.id), Vector(stopId))
            maximumRadius <- db.schedules.nearbyStops(
              v1,
              position,
              right(NearbyRadius.fromMetres(NearbyRadius.maximumMetres)),
              None,
              10
            )
            _ = assert(maximumRadius.stops.exists(_.id == outsideStopId))
            isolatedVersion <- db.schedules.stopsInViewport(
              v2,
              viewport,
              None,
              10
            )
            _ = assertEquals(isolatedVersion.stops, Vector.empty)
            _ <- db.transaction { connection =>
              val stopGeometry = pointGeometry(
                connection,
                providerId.value,
                datasetId.value,
                v1.value,
                stopId.value
              ).getOrElse(fail("stored stop geometry is missing"))
              assertEquals(stopGeometry, (4326, 21.0122, 52.2297))
              val areaGeometry = areaPointGeometry(
                connection,
                providerId.value,
                datasetId.value,
                v1.value,
                areaId.value
              ).getOrElse(fail("stored stop area geometry is missing"))
              assertEquals(areaGeometry, (4326, 21.0122, 52.2297))
              val shapeGeometry = lineGeometry(
                connection,
                providerId.value,
                datasetId.value,
                v1.value,
                shapeId.value
              ).getOrElse(fail("stored route geometry is missing"))
              assertEquals(
                shapeGeometry,
                (4326, 2, 2, 21.0122, 52.2297, 21.0222, 52.2307)
              )
              assert(
                hasLineGeometry(
                  connection,
                  providerId.value,
                  datasetId.value,
                  v1.value,
                  secondShapeId.value
                )
              )
            }
            storedCalendar1 <- db.schedules.findCalendar(v1, serviceId)
            storedCalendar2 <- db.schedules.findCalendar(v2, serviceId)
            _ = assert(storedCalendar1.exists(_.runsOn(boxingDay)))
            _ = assert(!storedCalendar1.exists(_.runsOn(christmas)))
            _ = assert(storedCalendar2.exists(_.runsOn(christmas)))
            _ = assertEquals(storedCalendar2.flatMap(_.weekly), None)
            storedShape1 <- db.schedules.findShape(v1, shapeId)
            storedShape2 <- db.schedules.findShape(v1, secondShapeId)
            _ = assert(storedShape1.nonEmpty && storedShape2.nonEmpty)
            _ = assertEquals(
              storedShape1.flatMap(_.points.head.distance).map(_.unit),
              Some(DistanceUnit.Unknown("source-unit-x"))
            )
            storedTrip <- db.schedules.findTrip(v1, tripId)
            actualTrip = storedTrip.getOrElse(fail("persisted trip is missing"))
            _ = assertEquals(
              actualTrip.stopTimes.map(_.stopId),
              Vector(stopId, stopId, secondStopId)
            )
            _ = assertEquals(
              actualTrip.stopTimes.map(_.sequence.value),
              Vector(10L, 20L, 30L)
            )
            _ = assertEquals(
              actualTrip.stopTimes.head.arrival,
              Some(serviceTime1)
            )
            _ = assertEquals(
              actualTrip.stopTimes.head.pickupRule,
              Some(StopTimeAccessRule.Other("pickup-x"))
            )
            _ = assertEquals(
              actualTrip.frequencyWindows.map(_.semantics),
              Vector(FrequencySemantics.ExactHeadwaySchedule)
            )
            _ = assertEquals(actualTrip.scheduleTimezone, Some(warsaw))
            springDate = right(ServiceDate.from(LocalDate.parse("2026-03-29")))
            autumnDate = right(ServiceDate.from(LocalDate.parse("2026-10-25")))
            startTime = right(ServiceTime.parse("24:00:00"))
            occurrenceAt = (date: ServiceDate) =>
              val source = right(
                SourceTripReference.from(
                  namespace,
                  Some(actualTrip.id),
                  Some(actualTrip.routeId),
                  None,
                  Some(date),
                  Some(startTime),
                  None,
                  None,
                  SourceTripRelationship.Scheduled
                )
              )
              val reference = right(
                TripReference.resolved(
                  source,
                  actualTrip,
                  storedVersion,
                  storedCalendar1
                )
              )
              right(
                ScheduledStopOccurrence.from(
                  reference,
                  actualTrip,
                  right(
                    SourceStopReference
                      .from(Some(stopId), Some(right(StopSequence.from(20))))
                  ),
                  ScheduledEventKind.Arrival
                )
              )
            springOccurrence = occurrenceAt(springDate)
            autumnOccurrence = occurrenceAt(autumnDate)
            resolvedStopTime = right(ServiceTime.parse("24:10:00"))
            _ = assertEquals(springOccurrence.scheduleTimezone, warsaw)
            _ = assertEquals(autumnOccurrence.scheduleTimezone, warsaw)
            _ = assertEquals(
              springOccurrence.scheduledAt,
              right(ServiceDay.from(springDate, warsaw))
                .instantFor(resolvedStopTime)
                .fold(error => fail(error.message), identity)
            )
            _ = assertEquals(
              autumnOccurrence.scheduledAt,
              right(ServiceDay.from(autumnDate, warsaw))
                .instantFor(resolvedStopTime)
                .fold(error => fail(error.message), identity)
            )
            _ <- verifyStaticHttpRoutes(db)
          yield ()
        }
        _ <- Database.resource(database).use { db =>
          val invalid = right(
            ScheduleVersion.from(
              right(ScheduleVersionId.from(datasetId, "submicrosecond")),
              None,
              Some(Instant.ofEpochSecond(1L, 123456789L)),
              None,
              None,
              Some(warsaw)
            )
          )
          IntegrationServices
            .importSchedule(
              db,
              request,
              invalid,
              Vector.empty,
              allowEmpty = true
            )
            .attempt
            .map(result => assert(result.isLeft))
        }
      yield ()
    }
  }

  private def verifyStaticHttpRoutes(database: Database): IO[Unit] =
    val providerId = right(ProviderId.from("schedule-http"))
    val datasetId = right(DatasetId.from(providerId, "public-fixture"))
    val feedId = right(FeedId.from(providerId, "static-feed"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val regionId = right(RegionId.from("schedule-http-region"))
    val networkId = right(NetworkId.from("schedule-http-network"))
    val cityId = right(CityId.from("schedule-http-city"))
    val network = right(Network.from(networkId, Some("HTTP fixture network")))
    val city = right(City.from(cityId, regionId, Some("HTTP fixture city")))
    val region = right(Region.from(regionId, Some("HTTP fixture region")))
    val timeZone = ZoneId.of("Europe/Warsaw")
    val providerCoverage = right(
      ProviderCoverage.from(
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some("HTTP fixture schedule"),
        SourceFormat.GtfsSchedule,
        Some(timeZone),
        Set.empty
      )
    )
    val staticCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val geometryCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.RouteGeometry,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val identityScope = right(
      FeedIdentityScope.from(namespace, Set(datasetId))
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(identityScope),
        Vector(staticCapability, geometryCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("HTTP fixture provider"),
        providerCoverage,
        Vector(dataset),
        Vector(feed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val request = right(
      ScheduleRequest.from(metadata, feedId, datasetId, namespace)
    )
    val versionId = right(ScheduleVersionId.from(datasetId, "http-v1"))
    val period = right(
      EffectivePeriod.from(
        LocalDate.parse("2020-01-01"),
        LocalDate.parse("2099-12-31")
      )
    )
    val publishedAt = Instant.parse("2026-12-01T10:00:00Z")
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some("http-fixture-v1"),
        Some(publishedAt),
        Some(publishedAt),
        Some(period),
        Some(timeZone)
      )
    )
    val stopIds = Vector(
      right(StopId.from(namespace, "stop-a")),
      right(StopId.from(namespace, "stop-b"))
    )
    val routeIds = Vector(
      right(RouteId.from(namespace, "route-a")),
      right(RouteId.from(namespace, "route-b"))
    )
    val routes = routeIds.map(id =>
      ScheduleRecord.RouteValue(
        right(
          Route.from(
            id,
            Some(id.value),
            Some(id.value),
            TransportMode.Bus,
            None,
            None
          )
        )
      )
    )
    val shapeId = right(ShapeId.from(namespace, "shape-a"))
    val directionId = right(DirectionId.from(namespace, "northbound"))
    val serviceId = right(ServiceId.from(namespace, "service-a"))
    val tripId = right(TripId.from(namespace, "trip-a"))
    val servicePeriod = right(
      WeeklyService.from(
        right(ServiceDate.from(LocalDate.parse("2020-01-01"))),
        right(ServiceDate.from(LocalDate.parse("2099-12-31"))),
        Set(
          DayOfWeek.MONDAY,
          DayOfWeek.TUESDAY,
          DayOfWeek.WEDNESDAY,
          DayOfWeek.THURSDAY,
          DayOfWeek.FRIDAY,
          DayOfWeek.SATURDAY,
          DayOfWeek.SUNDAY
        )
      )
    )
    val serviceCalendar = right(
      ServiceCalendar.from(
        versionId,
        serviceId,
        Some(servicePeriod),
        Vector.empty
      )
    )
    val shapePoints = Vector(
      (1L, 52.2297, 21.0122),
      (2L, 52.2300, 21.0130)
    ).map { (sequence, latitude, longitude) =>
      right(
        ShapePoint.from(
          right(ShapeSequence.from(sequence)),
          right(
            GeoPosition.from(latitude, longitude).toEither.left.map(_.head)
          ),
          None
        )
      )
    }
    val routeShape = right(RouteShape.from(shapeId, versionId, shapePoints))
    val firstStopTime = right(
      ServiceTime.parse("09:00:00")
    )
    val secondStopTime = right(ServiceTime.parse("09:05:00"))
    val tripStopTimes = Vector(
      (stopIds(0), 1L, firstStopTime),
      (stopIds(1), 2L, secondStopTime)
    ).map { (stopId, sequence, time) =>
      right(
        StopTime.from(
          right(StopSequence.from(sequence)),
          stopId,
          Some(time),
          Some(time),
          Some(TimepointPrecision.Exact)
        )
      )
    }
    val trip = right(
      Trip.from(
        tripId,
        versionId,
        routeIds.head,
        serviceId,
        Some(directionId),
        Some("Northbound"),
        Some(shapeId),
        tripStopTimes,
        Vector.empty,
        Some(timeZone)
      )
    )
    val geometryRecords = Vector(
      ScheduleRecord.CalendarValue(serviceCalendar),
      ScheduleRecord.ShapeValue(routeShape),
      ScheduleRecord.TripValue(trip)
    )
    val firstPosition = right(
      GeoPosition.from(52.2297, 21.0122).toEither.left.map(_.head)
    )
    val secondPosition = right(
      GeoPosition.from(52.2300, 21.0130).toEither.left.map(_.head)
    )
    val stops =
      Vector(firstPosition, secondPosition).zip(stopIds).map { (position, id) =>
        ScheduleRecord.StopValue(
          right(
            Stop.from(
              id,
              Some(id.value),
              Some(position),
              None,
              Some(AccessibilityStatus.Unknown)
            )
          )
        )
      }
    val scopes = Vector(
      TransitCapability.StaticSchedule,
      TransitCapability.RouteGeometry
    ).map(capability =>
      PublicReadScope
        .from(
          providerId,
          datasetId,
          feedId,
          namespace,
          capability,
          regionId,
          networkId
        )
        .fold(message => fail(message), identity)
    )
    val policy = PublicReadPolicy
      .from(scopes)
      .fold(message => fail(message), identity)
    val entry = ProviderCatalogEntry(
      metadata,
      registered = true,
      Vector(network),
      Map(networkId -> Vector(city)),
      Some("Synthetic HTTP schedule")
    )
    val productRegion = ProductRegion(
      regionId,
      "HTTP fixture region",
      "city",
      "implemented",
      Vector(
        ProductNetwork(
          networkId,
          "HTTP fixture network",
          "catalogued",
          Vector(ProductCity(cityId, "HTTP fixture city"))
        )
      )
    )
    val currentServiceDate = LocalDate.now(timeZone)

    for
      _ <- database.transaction { connection =>
        database.catalog.putRegion(connection, region)
        database.catalog.putCity(connection, city)
        database.catalog.putNetwork(connection, network)
        database.catalog.linkNetworkCity(
          connection,
          right(NetworkCity.from(networkId, cityId))
        )
        database.catalog.registerProviderMetadata(connection, metadata)
        database.catalog.linkProviderNetwork(
          connection,
          right(ProviderNetwork.from(providerId, networkId))
        )
      }
      _ <- IntegrationServices.importSchedule(
        database,
        request,
        version,
        routes ++ stops ++ geometryRecords
      )
      _ <- database.scheduleImports.activate(versionId, currentServiceDate)
      runtimeEvidence <- IO.realTimeInstant.map { now =>
        Vector(
          ProviderRuntimeEvidence(
            providerId,
            feedId,
            ProviderRuntimeState.Healthy,
            available = true,
            Some(now),
            Some(now),
            Some(now),
            1.hour
          )
        )
      }
      _ <- PublicCatalogService
        .resource(
          database,
          Vector(entry),
          policy,
          IO.pure(runtimeEvidence),
          productRegions = Vector(productRegion)
        )
        .use { catalog =>
          ApiFoundation
            .withCatalog(
              database,
              catalog,
              ApiGatewayConfig.defaults,
              None,
              () => "schedule-api-test"
            )
            .use { publicRoutes =>
              val http = publicRoutes.orNotFound
              val stopsUri = Uri
                .unsafeFromString(s"/api/v1/regions/${regionId.value}/stops")
                .withQueryParam("bbox", "21.0110,52.2290,21.0140,52.2310")
                .withQueryParam("limit", "1")
              val routesUri = Uri
                .unsafeFromString(s"/api/v1/regions/${regionId.value}/routes")
                .withQueryParam("limit", "1")

              for
                scopesResult <- catalog.capabilityScopes(
                  regionId,
                  TransitCapability.StaticSchedule
                )
                scopes = scopesResult.toOption.flatten.getOrElse(
                  fail(s"static schedule scope unavailable: $scopesResult")
                )
                _ = assertEquals(scopes.expectedScopes.size, 1)
                _ = assertEquals(scopes.scopes.size, 1)
                _ = assert(scopes.scopes.head.exclusiveDatasetCapabilityScope)
                geometryScopesResult <- catalog.capabilityScopes(
                  regionId,
                  TransitCapability.RouteGeometry
                )
                geometryScopes = geometryScopesResult.toOption.flatten
                  .getOrElse(
                    fail(
                      s"route geometry scope unavailable: $geometryScopesResult"
                    )
                  )
                _ = assertEquals(geometryScopes.expectedScopes.size, 1)
                _ = assertEquals(geometryScopes.scopes.size, 1)
                _ = assert(
                  geometryScopes.scopes.head.exclusiveDatasetCapabilityScope
                )
                repositoryGeometry <- database.schedules.publicRouteGeometry(
                  datasetId,
                  currentServiceDate,
                  routeIds.head,
                  None,
                  None
                )
                _ = assert(repositoryGeometry.routeExists)
                _ = assertEquals(repositoryGeometry.variants.size, 1)
                stopsResponse <- http.run(Request[IO](Method.GET, stopsUri))
                _ = assertEquals(stopsResponse.status, Status.Ok)
                firstStopPage <- stopsResponse.as[ApiEnvelope[ApiStopPage]]
                _ = assertEquals(firstStopPage.data.stops.size, 1)
                stopCursor <- IO.fromOption(firstStopPage.data.nextCursor)(
                  new AssertionError(
                    "the bounded stop page has no continuation"
                  )
                )
                nextStopResponse <- http.run(
                  Request[IO](
                    Method.GET,
                    stopsUri.withQueryParam("cursor", stopCursor)
                  )
                )
                _ = assertEquals(nextStopResponse.status, Status.Ok)
                nextStopPage <- nextStopResponse.as[ApiEnvelope[ApiStopPage]]
                _ = assertEquals(nextStopPage.data.stops.size, 1)
                _ = assertNotEquals(
                  firstStopPage.data.stops.head.id,
                  nextStopPage.data.stops.head.id
                )
                routesResponse <- http.run(Request[IO](Method.GET, routesUri))
                _ = assertEquals(routesResponse.status, Status.Ok)
                firstRoutePage <- routesResponse.as[ApiEnvelope[ApiRoutePage]]
                _ = assertEquals(firstRoutePage.data.routes.size, 1)
                routeCursor <- IO.fromOption(firstRoutePage.data.nextCursor)(
                  new AssertionError(
                    "the bounded route page has no continuation"
                  )
                )
                nextRouteResponse <- http.run(
                  Request[IO](
                    Method.GET,
                    routesUri.withQueryParam("cursor", routeCursor)
                  )
                )
                _ = assertEquals(nextRouteResponse.status, Status.Ok)
                nextRoutePage <- nextRouteResponse.as[ApiEnvelope[ApiRoutePage]]
                _ = assertEquals(nextRoutePage.data.routes.size, 1)
                _ = assertNotEquals(
                  firstRoutePage.data.routes.head.id,
                  nextRoutePage.data.routes.head.id
                )
                geometryResponse <- http.run(
                  Request[IO](
                    Method.GET,
                    Uri.unsafeFromString(
                      s"/api/v1/regions/${regionId.value}/routes/${firstRoutePage.data.routes.head.id}/geometry"
                    )
                  )
                )
                geometryProblem <-
                  if geometryResponse.status == Status.Ok then IO.pure(None)
                  else geometryResponse.as[ApiProblem].map(Some(_))
                _ = assertEquals(
                  geometryResponse.status,
                  Status.Ok,
                  geometryProblem.toString
                )
                geometryPage <- geometryResponse
                  .as[ApiEnvelope[ApiRouteGeometry]]
                geometryVariant <- IO.fromOption(
                  geometryPage.data.variants.find(_.shapeId.nonEmpty)
                )(
                  new AssertionError("the active route has no public shape ID")
                )
                _ = assert(geometryVariant.directionId.nonEmpty)
                selectedGeometryResponse <- http.run(
                  Request[
                    IO
                  ](
                    Method.GET,
                    Uri
                      .unsafeFromString(
                        s"/api/v1/regions/${regionId.value}/routes/${geometryPage.data.routeId}/geometry"
                      )
                      .withQueryParam(
                        "direction",
                        geometryVariant.directionId.get
                      )
                      .withQueryParam("shape", geometryVariant.shapeId.get)
                  )
                )
                _ = assertEquals(selectedGeometryResponse.status, Status.Ok)
                selectedGeometry <- selectedGeometryResponse
                  .as[ApiEnvelope[ApiRouteGeometry]]
                _ = assertEquals(
                  selectedGeometry.data.variants,
                  Vector(geometryVariant)
                )
                foreignDataset = right(
                  DatasetId.from(providerId, "foreign-schedule")
                )
                foreignShape = toolycity.api.mobility.PublicScopedId
                  .encode(
                    providerId,
                    foreignDataset,
                    "shape-a"
                  )
                  .fold(message => fail(message), identity)
                foreignGeometryResponse <- http.run(
                  Request[IO](
                    Method.GET,
                    Uri
                      .unsafeFromString(
                        s"/api/v1/regions/${regionId.value}/routes/${geometryPage.data.routeId}/geometry"
                      )
                      .withQueryParam("shape", foreignShape)
                  )
                )
                foreignGeometryProblem <- foreignGeometryResponse.as[ApiProblem]
                _ = assertEquals(
                  foreignGeometryResponse.status,
                  Status.BadRequest
                )
                _ = assertEquals(
                  foreignGeometryProblem.code,
                  "invalid_parameter"
                )
                stopId = firstStopPage.data.stops.head.id
                departuresResponse <- http.run(
                  Request[IO](
                    Method.GET,
                    Uri
                      .unsafeFromString(
                        s"/api/v1/regions/${regionId.value}/stops/$stopId/departures"
                      )
                      .withQueryParam("from", "2026-12-30T09:00:00Z")
                  )
                )
                departuresProblem <- departuresResponse.as[ApiProblem]
                _ = assertEquals(
                  departuresResponse.status,
                  Status.UnprocessableEntity
                )
                _ = assertEquals(departuresProblem.code, "unsupported_request")
              yield ()
            }
        }
    yield ()
  private def assertForeignKeyNegatives(
      database: DatabaseConfig,
      provider: String,
      dataset: String,
      v1: String,
      v2: String,
      otherDataset: String,
      otherVersion: String
  ): IO[Unit] =
    def rejected(sql: String)(bind: PreparedStatement => Unit): IO[Unit] =
      Database.resource(database).use { db =>
        db.transaction(connection => execute(connection, sql)(bind))
          .attempt
          .map { result =>
            assertEquals(
              result.fold(error => Some(error), _ => None).collect {
                case error: PersistenceError =>
                  error.kind
              },
              Some(PersistenceFailureKind.ConstraintViolation)
            )
          }
      }

    val routeWithOldAgency = rejected(
      """INSERT INTO toolycity.schedule_route
        |(provider_id, dataset_id, version_id, route_id, mode, agency_id)
        |VALUES (?, ?, ?, 'invalid-agency-route', 'bus', 'agency-v1-only')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v2)
    }
    val tripWithOldRoute = rejected(
      """INSERT INTO toolycity.schedule_trip
        |(provider_id, dataset_id, version_id, trip_id, route_id, service_id)
        |VALUES (?, ?, ?, 'invalid-route-trip', 'route-v1-only', 'weekday')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v2)
    }
    val tripWithOldCalendar = rejected(
      """INSERT INTO toolycity.schedule_trip
        |(provider_id, dataset_id, version_id, trip_id, route_id, service_id)
        |VALUES (?, ?, ?, 'invalid-calendar-trip', 'route-v2', 'legacy-v1-only')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v2)
    }
    val exceptionWithOldCalendar = rejected(
      """INSERT INTO toolycity.schedule_calendar_exception
        |(provider_id, dataset_id, version_id, service_id, service_date, exception_kind)
        |VALUES (?, ?, ?, 'legacy-v1-only', DATE '2026-12-25', 'added')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v2)
    }
    val tripWithOldShape = rejected(
      """INSERT INTO toolycity.schedule_trip
        |(provider_id, dataset_id, version_id, trip_id, route_id, service_id, shape_id)
        |VALUES (?, ?, ?, 'invalid-shape-trip', 'route-v2', 'weekday', 'shape-01')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v2)
    }
    val tripWithOtherDatasetRoute = rejected(
      """INSERT INTO toolycity.schedule_trip
        |(provider_id, dataset_id, version_id, trip_id, route_id, service_id)
        |VALUES (?, ?, ?, 'invalid-other-dataset-trip', 'route-v1-only', 'weekday')""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, otherDataset)
      statement.setString(3, otherVersion)
    }
    val invalidShapeGeometry = rejected(
      """INSERT INTO toolycity.schedule_route_shape
        |(provider_id, dataset_id, version_id, shape_id, line_geometry)
        |VALUES (?, ?, ?, 'invalid-shape-geometry',
        |  ST_GeomFromText('LINESTRING(181 0,182 0)', 4326))""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, v1)
    }
    val stopTimeWithOldStop = Database.resource(database).use { db =>
      db.transaction { connection =>
        execute(
          connection,
          """UPDATE toolycity.schedule_version SET visibility_state = 'staging'
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
        ) { statement =>
          statement.setString(1, provider)
          statement.setString(2, dataset)
          statement.setString(3, v2)
        }
        execute(
          connection,
          """INSERT INTO toolycity.schedule_trip
            |(provider_id, dataset_id, version_id, trip_id, route_id, service_id)
            |VALUES (?, ?, ?, 'v2-trip-for-stop-check', 'route-v2', 'weekday')""".stripMargin
        ) { statement =>
          statement.setString(1, provider)
          statement.setString(2, dataset)
          statement.setString(3, v2)
        }
        execute(
          connection,
          """INSERT INTO toolycity.schedule_stop_time
            |(provider_id, dataset_id, version_id, trip_id, sequence, stop_id)
            |VALUES (?, ?, ?, 'v2-trip-for-stop-check', 1, 'stop-v1-only')""".stripMargin
        ) { statement =>
          statement.setString(1, provider)
          statement.setString(2, dataset)
          statement.setString(3, v2)
        }
      }.attempt
        .map { result =>
          assertEquals(
            result.fold(error => Some(error), _ => None).collect {
              case error: PersistenceError => error.kind
            },
            Some(PersistenceFailureKind.ConstraintViolation)
          )
        }
    }

    (routeWithOldAgency *> tripWithOldRoute *> tripWithOldCalendar *>
      exceptionWithOldCalendar *> tripWithOldShape *> tripWithOtherDatasetRoute *>
      invalidShapeGeometry *> stopTimeWithOldStop)

  private def pointGeometry(
      connection: Connection,
      provider: String,
      dataset: String,
      version: String,
      stop: String
  ): Option[(Int, Double, Double)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT ST_SRID(position), ST_X(position), ST_Y(position)
          |FROM toolycity.schedule_stop_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND stop_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, version)
      statement.setString(4, stop)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(
          (result.getInt(1), result.getDouble(2), result.getDouble(3))
        )
      }
    }

  private def lineGeometry(
      connection: Connection,
      provider: String,
      dataset: String,
      version: String,
      shape: String
  ): Option[(Int, Int, Int, Double, Double, Double, Double)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT ST_SRID(line_geometry), ST_NDims(line_geometry),
          |  ST_NPoints(line_geometry),
          |  ST_X(ST_PointN(line_geometry, 1)), ST_Y(ST_PointN(line_geometry, 1)),
          |  ST_X(ST_PointN(line_geometry, 2)), ST_Y(ST_PointN(line_geometry, 2))
          |FROM toolycity.schedule_route_shape_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND shape_id = ? AND line_geometry IS NOT NULL""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, version)
      statement.setString(4, shape)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(
          (
            result.getInt(1),
            result.getInt(2),
            result.getInt(3),
            result.getDouble(4),
            result.getDouble(5),
            result.getDouble(6),
            result.getDouble(7)
          )
        )
      }
    }

  private def areaPointGeometry(
      connection: Connection,
      provider: String,
      dataset: String,
      version: String,
      area: String
  ): Option[(Int, Double, Double)] =
    Using.resource(
      connection.prepareStatement(
        """SELECT ST_SRID(position), ST_X(position), ST_Y(position)
          |FROM toolycity.schedule_stop_area_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND stop_area_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, version)
      statement.setString(4, area)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(
          (result.getInt(1), result.getDouble(2), result.getDouble(3))
        )
      }
    }

  private def hasLineGeometry(
      connection: Connection,
      provider: String,
      dataset: String,
      version: String,
      shape: String
  ): Boolean =
    Using.resource(
      connection.prepareStatement(
        """SELECT line_geometry IS NOT NULL
          |FROM toolycity.schedule_route_shape_readable
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |  AND shape_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, dataset)
      statement.setString(3, version)
      statement.setString(4, shape)
      Using.resource(statement.executeQuery()) { result =>
        result.next() && result.getBoolean(1)
      }
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def execute(
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit): Unit =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
      ()
    }
