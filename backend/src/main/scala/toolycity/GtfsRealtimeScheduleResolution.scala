package toolycity

import cats.effect.IO
import java.time.LocalDate
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.PersistenceError
import toolycity.persistence.PersistenceFailureKind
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
          override def versionSelections(
              datasetId: DatasetId,
              tripReferences: Vector[(LocalDate, TripId)],
              sourceVersionHint: Option[SourceReferenceValue]
          ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
            imports.versionSelections(
              datasetId,
              tripReferences,
              sourceVersionHint.map(_.value)
            )

          override def versionSelections(
              datasetId: DatasetId,
              tripReferences: Vector[(LocalDate, TripId)],
              sourceVersionHint: Option[SourceReferenceValue],
              remaining: scala.concurrent.duration.FiniteDuration
          ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
            read(
              imports.versionSelections(
                datasetId,
                tripReferences,
                sourceVersionHint.map(_.value),
                remaining
              )
            )

          override def findVersion(
              versionId: ScheduleVersionId
          ): IO[Option[ScheduleVersion]] = schedules.findVersion(versionId)

          override def findVersion(
              versionId: ScheduleVersionId,
              remaining: scala.concurrent.duration.FiniteDuration
          ): IO[Option[ScheduleVersion]] =
            read(schedules.findVersion(versionId, remaining))

          override def findTrip(
              versionId: ScheduleVersionId,
              tripId: TripId
          ): IO[Option[Trip]] = schedules.findTrip(versionId, tripId)

          override def findTrip(
              versionId: ScheduleVersionId,
              tripId: TripId,
              remaining: scala.concurrent.duration.FiniteDuration
          ): IO[Option[Trip]] =
            read(schedules.findTrip(versionId, tripId, remaining))

          override def findCalendar(
              versionId: ScheduleVersionId,
              serviceId: ServiceId
          ): IO[Option[ServiceCalendar]] =
            schedules.findCalendar(versionId, serviceId)

          override def findCalendar(
              versionId: ScheduleVersionId,
              serviceId: ServiceId,
              remaining: scala.concurrent.duration.FiniteDuration
          ): IO[Option[ServiceCalendar]] =
            read(schedules.findCalendar(versionId, serviceId, remaining))
        ,
        limits
      ).map(new GtfsRealtimeScheduleResolution(_))

  private def read[A](operation: IO[A]): IO[A] =
    operation.handleErrorWith {
      case error: PersistenceError
          if error.kind == PersistenceFailureKind.Timeout =>
        IO.raiseError(new GtfsEvidenceReadTimedOut)
      case error => IO.raiseError(error)
    }
