package toolycity

import cats.effect.IO
import java.time.{DayOfWeek, LocalDate, ZoneOffset}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

final class TripLifecycleCoverageRegressionSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test("resolved incomplete observations receive truthful lifecycle coverage") {
    IntegrationServices.postgres.use { fixture =>
      val providerId = right(ProviderId.from("coverage-regression-provider"))
      val datasetId = right(DatasetId.from(providerId, "schedule"))
      val namespace = SourceNamespace.forDataset(datasetId)
      val vehicleFeedId = right(FeedId.from(providerId, "positions"))
      val scheduleFeedId = right(FeedId.from(providerId, "static"))
      val metadata = providerMetadata(
        providerId,
        datasetId,
        namespace,
        vehicleFeedId,
        scheduleFeedId
      )
      val scheduleRequest = right(
        ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
      )
      val serviceDate = LocalDate.now(ZoneOffset.UTC)
      val serviceDateValue = right(ServiceDate.from(serviceDate))
      val versionId = right(ScheduleVersionId.from(datasetId, "coverage-v1"))
      val effective = right(
        EffectivePeriod.from(serviceDate.minusDays(1), serviceDate.plusDays(2))
      )
      val now = InstantNow.value
      val version = right(
        ScheduleVersion.from(
          versionId,
          Some("source-v1"),
          None,
          Some(now),
          Some(effective),
          Some(ZoneOffset.UTC)
        )
      )
      val routeId = right(RouteId.from(namespace, "route"))
      val route =
        right(Route.from(routeId, Some("R"), None, TransportMode.Bus, None))
      val firstStopId = right(StopId.from(namespace, "first"))
      val lastStopId = right(StopId.from(namespace, "last"))
      val position =
        right(GeoPosition.from(52.1, 21.1).toEither.left.map(_.head))
      val firstStop =
        right(Stop.from(firstStopId, Some("First"), Some(position), None, None))
      val lastStop =
        right(Stop.from(lastStopId, Some("Last"), Some(position), None, None))
      val serviceId = right(ServiceId.from(namespace, "service"))
      val weekly = right(
        WeeklyService.from(
          right(ServiceDate.from(serviceDate.minusDays(1))),
          right(ServiceDate.from(serviceDate.plusDays(2))),
          DayOfWeek.values().toSet
        )
      )
      val calendar = right(
        ServiceCalendar.from(versionId, serviceId, Some(weekly), Vector.empty)
      )
      val firstTime = right(ServiceTime.parse("08:00:00"))
      val lastTime = right(ServiceTime.parse("08:10:00"))
      val firstStopTime = right(
        StopTime.from(
          right(StopSequence.from(1)),
          firstStopId,
          Some(firstTime),
          Some(firstTime),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      )
      val lastStopTime = right(
        StopTime.from(
          right(StopSequence.from(2)),
          lastStopId,
          Some(lastTime),
          Some(lastTime),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      )
      val tripId = right(TripId.from(namespace, "trip"))
      val trip = right(
        Trip.from(
          tripId,
          versionId,
          routeId,
          serviceId,
          None,
          None,
          None,
          Vector(firstStopTime, lastStopTime),
          Vector.empty,
          Some(ZoneOffset.UTC)
        )
      )
      val positionlessReference = resolvedReference(
        namespace,
        trip,
        version,
        calendar,
        serviceDateValue
      )
      val estimatedDate = right(ServiceDate.from(serviceDate.minusDays(1)))
      val estimatedReference = resolvedReference(
        namespace,
        trip,
        version,
        calendar,
        estimatedDate
      )
      val scope = right(
        FeedSnapshotScope.from(
          right(
            metadata.admitSourceScope(
              vehicleFeedId,
              datasetId,
              namespace,
              TransitCapability.VehiclePositions,
              mode = Some(TransportMode.Bus),
              purpose = AdmissionPurpose.Production
            )
          )
        )
      )
      val receivedAt = now.minusSeconds(1)
      val positionless = observationSnapshot(
        scope,
        datasetId,
        vehicleFeedId,
        namespace,
        "positionless",
        positionlessReference,
        receivedAt,
        None
      )
      val estimated = observationSnapshot(
        scope,
        datasetId,
        vehicleFeedId,
        namespace,
        "estimated",
        estimatedReference,
        receivedAt,
        Some(position)
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              version,
              Vector(
                ScheduleRecord.RouteValue(route),
                ScheduleRecord.StopValue(firstStop),
                ScheduleRecord.StopValue(lastStop),
                ScheduleRecord.CalendarValue(calendar),
                ScheduleRecord.TripValue(trip)
              )
            )
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """UPDATE toolycity.schedule_version
                      |SET visibility_state = 'ready',
                      |    content_identity = decode(repeat('00', 32), 'hex')
                      |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  statement.setString(2, datasetId.value)
                  statement.setString(3, versionId.value)
                  assert(statement.executeUpdate() == 1)
                }
              }
            }
            positionlessResult <- RealtimePersistenceTestSupport
              .processVehicleSnapshot(db, positionless)
            estimatedResult <- RealtimePersistenceTestSupport
              .processVehicleSnapshot(db, estimated)
            counts <- db.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  """SELECT
                    |  (SELECT count(*) FROM toolycity.realtime_trip_lifecycle
                    |   WHERE provider_id = ? AND dataset_id = ?
                    |     AND version_id = ? AND trip_id = ?
                    |     AND accepted_observation_count = 0
                    |     AND first_actual_at IS NULL AND last_actual_at IS NULL),
                    |  (SELECT count(*) FROM toolycity.realtime_vehicle_observations
                    |   WHERE provider_id = ? AND dataset_id = ?
                    |     AND trip_instance_id IS NOT NULL)""".stripMargin
                )
              ) { statement =>
                statement.setString(1, providerId.value)
                statement.setString(2, datasetId.value)
                statement.setString(3, versionId.value)
                statement.setString(4, tripId.value)
                statement.setString(5, providerId.value)
                statement.setString(6, datasetId.value)
                Using.resource(statement.executeQuery()) { rows =>
                  assert(rows.next())
                  (rows.getLong(1), rows.getLong(2))
                }
              }
            }
          yield
            assertEquals(positionlessResult.storedObservations, 1)
            assertEquals(estimatedResult.storedObservations, 1)
            assertEquals(counts, (2L, 2L))
        }
      yield ()
    }
  }

  private def providerMetadata(
      provider: ProviderId,
      dataset: DatasetId,
      namespace: SourceNamespace,
      vehicleFeed: FeedId,
      scheduleFeed: FeedId
  ): ProviderMetadata =
    val datasetDescriptor = right(
      DatasetDescriptor.from(
        dataset,
        Some("Coverage schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set.empty
      )
    )
    val vehicleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Vehicle,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Route
        )
      )
    )
    val scheduleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        )
      )
    )
    val vehicleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val scheduleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val vehicleDescriptor = right(
      FeedDescriptor.from(
        vehicleFeed,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(vehicleScope),
        Vector(vehicleCapability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
      )
    )
    val scheduleDescriptor = right(
      FeedDescriptor.from(
        scheduleFeed,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scheduleScope),
        Vector(scheduleCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    right(
      ProviderMetadata.from(
        provider,
        Some("Coverage regression provider"),
        right(
          ProviderCoverage
            .from(DeclaredCoverage.ProviderWide, DeclaredCoverage.ProviderWide)
        ),
        Vector(datasetDescriptor),
        Vector(vehicleDescriptor, scheduleDescriptor),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )

  private def resolvedReference(
      namespace: SourceNamespace,
      trip: Trip,
      version: ScheduleVersion,
      calendar: ServiceCalendar,
      serviceDate: ServiceDate
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(TripReference.resolved(source, trip, Some(version), Some(calendar)))

  private def observationSnapshot(
      scope: FeedSnapshotScope,
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      suffix: String,
      reference: TripReference,
      receivedAt: java.time.Instant,
      position: Option[GeoPosition]
  ): FeedSnapshot[VehicleObservation] =
    val source = right(RealtimeSourceContext.from(dataset, namespace, feed))
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        Some(receivedAt),
        None,
        None,
        receivedAt
      )
    )
    val vehicle = right(VehicleId.from(namespace, s"vehicle-$suffix"))
    val observation = position match
      case None =>
        right(
          PositionlessVehicleUpdate.from(
            metadata,
            Some(vehicle),
            Some(reference),
            None,
            None,
            None
          )
        )
      case Some(value) =>
        right(
          PositionedVehicleObservation.from(
            metadata,
            value,
            PositionEvidence.Estimated,
            Some(vehicle),
            Some(reference),
            None,
            None,
            None,
            None,
            None,
            None,
            None
          )
        )
    val entity = right(FeedEntityId.from(feed, s"coverage-$suffix"))
    val record = right(
      FeedRecord.from(
        Some(right(FeedEntityKey.from(scope, entity))),
        observation
      )
    )
    val batch = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(FeedSnapshot.vehiclePositions(scope, batch, None, receivedAt))

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )

  private object InstantNow:
    val value: java.time.Instant =
      java.time.Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
