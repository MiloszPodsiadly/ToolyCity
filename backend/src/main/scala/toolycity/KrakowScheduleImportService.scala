package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import java.util.UUID
import scala.concurrent.duration.FiniteDuration
import toolycity.domain.ScheduleVersionId
import toolycity.persistence.ScheduleImportFailure
import toolycity.provider.{ProviderError, ScheduleRequest}
import toolycity.provider.krakow.{
  KrakowStaticScheduleFetch,
  KrakowTransitProvider
}

/** Connects one Krakow HTTP representation to the canonical TC-004 import.
  * Validation purpose remains isolated by the admitted request and this service
  * never activates a schedule.
  */
final class KrakowScheduleImportService private (
    provider: KrakowTransitProvider,
    imports: GtfsScheduleImportService
):
  def importSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      remainingSessionBudget: Option[FiniteDuration] = None
  ): IO[Either[ProviderError, Option[ScheduleVersionId]]] =
    if attemptId == null || request == null then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "Krakow schedule import request is incomplete"
        )
      )
    else
      provider
        .fetchStaticScheduleInput(request, remainingSessionBudget)
        .use {
          case modified: KrakowStaticScheduleFetch.Modified =>
            imports
              .importSchedule(attemptId, modified.input, modified.retrievedAt)
              .flatTap(_ => modified.acceptAfterImport)
              .map(version => Right(Some(version)))
          case KrakowStaticScheduleFetch.NotModified =>
            IO.pure(Right(None))
          case KrakowStaticScheduleFetch.Failed(error) =>
            IO.pure(Left(error))
        }

object KrakowScheduleImportService:
  def resource(
      provider: KrakowTransitProvider,
      imports: GtfsScheduleImportService
  ): Resource[IO, KrakowScheduleImportService] =
    if provider == null || imports == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "invalid Krakow schedule import configuration"
          )
        )
      )
    else Resource.pure(new KrakowScheduleImportService(provider, imports))
