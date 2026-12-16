package toolycity

import cats.effect.IO
import java.time.LocalDate
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.ScheduleRepository

/** Application-boundary adapter for versioned schedule evidence reads. */
final class GtfsRealtimeScheduleResolution private (
    resolver: GtfsTripResolver[IO]
):
  def tripUpdates(
      snapshot: FeedSnapshot[TripUpdate]
  ): IO[Either[GtfsTripResolutionError, FeedSnapshot[TripUpdate]]] =
    resolver.resolveTripUpdates(snapshot)

  def vehiclePositions(
      snapshot: FeedSnapshot[VehicleObservation]
  ): IO[Either[GtfsTripResolutionError, FeedSnapshot[VehicleObservation]]] =
    resolver.resolveVehiclePositions(snapshot)

object GtfsRealtimeScheduleResolution:
  def apply(
      imports: ScheduleImportService,
      schedules: ScheduleRepository,
      limits: GtfsLimits = GtfsLimits.defaults
  ): Either[GtfsLimitError, GtfsRealtimeScheduleResolution] =
    if imports == null || schedules == null || limits == null then
      Left(GtfsLimitError.InvalidConfiguration)
    else
      GtfsTripResolver[IO](
        new GtfsScheduleEvidenceReader[IO]:
          override def activeVersion(
              datasetId: DatasetId,
              serviceDate: LocalDate
          ): IO[Option[ScheduleVersionId]] =
            imports.activeVersion(datasetId, serviceDate)

          override def findVersion(
              versionId: ScheduleVersionId
          ): IO[Option[ScheduleVersion]] = schedules.findVersion(versionId)

          override def findTrip(
              versionId: ScheduleVersionId,
              tripId: TripId
          ): IO[Option[Trip]] = schedules.findTrip(versionId, tripId)

          override def findCalendar(
              versionId: ScheduleVersionId,
              serviceId: ServiceId
          ): IO[Option[ServiceCalendar]] =
            schedules.findCalendar(versionId, serviceId)
        ,
        limits
      ).map(new GtfsRealtimeScheduleResolution(_))
