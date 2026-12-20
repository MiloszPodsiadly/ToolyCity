package toolycity

import cats.effect.{IO, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.domain.ScheduleVersionId
import toolycity.persistence.ScheduleImportOwner
import toolycity.provider.{ProviderError, ScheduleRequest}
import toolycity.provider.krakow.{
  KrakowMeasured,
  KrakowStaticScheduleFetch,
  KrakowTransitProvider
}

/** Connects one accepted Krakow representation to the canonical TC-004 import.
  * Conditional requests are scoped to this persistence context and backed by a
  * still-usable completed import receipt.
  */
final class KrakowScheduleImportService private (
    provider: KrakowTransitProvider,
    imports: GtfsScheduleImportService,
    validatorScope: String,
    accepted: Ref[IO, Map[ScheduleImportOwner, GtfsAcceptedImportEvidence]],
    serial: Semaphore[IO]
):
  def importSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      remainingSessionBudget: Option[FiniteDuration] = None
  ): IO[Either[ProviderError, Option[ScheduleVersionId]]] =
    if attemptId == null || request == null then
      IO.raiseError(
        new IllegalArgumentException(
          "Krakow schedule import request is incomplete"
        )
      )
    else
      val totalBudget =
        remainingSessionBudget.fold(provider.staticOperationTimeout)(
          _.min(provider.staticOperationTimeout)
        )
      IO.monotonic.flatMap { started =>
        serial.permit
          .use(_ =>
            importWithinBudget(attemptId, request, totalBudget, started)
          )
          .timeoutTo(
            totalBudget,
            IO.pure(
              Left(ProviderError.Timeout(request.providerId, request.feedId))
            )
          )
      }

  private def importWithinBudget(
      attemptId: UUID,
      request: ScheduleRequest,
      totalBudget: FiniteDuration,
      started: FiniteDuration
  ): IO[Either[ProviderError, Option[ScheduleVersionId]]] =
    for
      owner = ownerOf(request)
      prior <- accepted.get.map(_.get(owner))
      usable <- prior
        .traverse(imports.acceptedEvidenceUsable(_, request))
        .map(_.getOrElse(false))
      _ <-
        if usable then IO.unit
        else
          accepted.update(_ - owner) *> provider.invalidateStaticValidators(
            request,
            validatorScope
          )
      remaining <- remainingBudget(started, totalBudget)
      result <-
        if remaining <= Duration.Zero then
          IO.pure(
            Left(ProviderError.Timeout(request.providerId, request.feedId))
          )
        else
          provider
            .fetchStaticScheduleMeasured(
              request,
              Some(remaining),
              acceptanceScope = validatorScope,
              allowConditionals = usable
            )
            .use { measured =>
              measured.value match
                case KrakowStaticScheduleFetch.Modified(
                      input,
                      retrievedAt,
                      acceptValidators
                    ) =>
                  importModified(
                    attemptId,
                    input,
                    retrievedAt,
                    acceptValidators
                  )
                case KrakowStaticScheduleFetch.NotModified =>
                  returnNotModifiedOrRecover(
                    attemptId,
                    request,
                    totalBudget,
                    started,
                    prior.filter(_ => usable),
                    measured
                  )
                case KrakowStaticScheduleFetch.Failed(error) =>
                  IO.pure(Left(error))
            }
    yield result

  private def returnNotModifiedOrRecover(
      attemptId: UUID,
      request: ScheduleRequest,
      totalBudget: FiniteDuration,
      started: FiniteDuration,
      prior: Option[GtfsAcceptedImportEvidence],
      observed: KrakowMeasured[KrakowStaticScheduleFetch]
  ): IO[Either[ProviderError, Option[ScheduleVersionId]]] =
    prior
      .traverse(imports.acceptedEvidenceUsable(_, request))
      .map(_.getOrElse(false))
      .flatMap {
        case true  => IO.pure(Right(None))
        case false =>
          accepted.update(_ - ownerOf(request)) *> provider
            .invalidateStaticValidators(
              request,
              validatorScope
            ) *>
            remainingBudget(started, totalBudget).flatMap { remaining =>
              val attemptsLeft = 2 - observed.statistics.requestCount
              val bytesLeft =
                provider.maximumStaticBodyBytes - observed.statistics.bodyBytesRead
              if remaining <= Duration.Zero then
                IO.pure(
                  Left(
                    ProviderError.Timeout(request.providerId, request.feedId)
                  )
                )
              else if attemptsLeft <= 0 || bytesLeft <= 0L then
                IO.pure(
                  Left(
                    ProviderError
                      .Unavailable(request.providerId, request.feedId)
                  )
                )
              else
                provider
                  .fetchStaticScheduleMeasured(
                    request,
                    Some(remaining),
                    maxAttempts = attemptsLeft,
                    maxBodyBytes = Some(bytesLeft),
                    acceptanceScope = validatorScope,
                    allowConditionals = false
                  )
                  .use {
                    case KrakowMeasured(
                          KrakowStaticScheduleFetch.Modified(
                            input,
                            retrievedAt,
                            acceptValidators
                          ),
                          _,
                          _
                        ) =>
                      importModified(
                        attemptId,
                        input,
                        retrievedAt,
                        acceptValidators
                      )
                    case KrakowMeasured(
                          KrakowStaticScheduleFetch.Failed(error),
                          _,
                          _
                        ) =>
                      IO.pure(Left(error))
                    case _ =>
                      IO.pure(
                        Left(
                          ProviderError
                            .Unavailable(request.providerId, request.feedId)
                        )
                      )
                  }
            }
      }

  private def importModified(
      attemptId: UUID,
      input: toolycity.gtfs.GtfsScheduleInput[IO],
      retrievedAt: java.time.Instant,
      acceptValidators: IO[Unit]
  ): IO[Either[ProviderError, Option[ScheduleVersionId]]] =
    imports
      .importScheduleWithEvidence(attemptId, input, retrievedAt)
      .flatMap { result =>
        val accept = result.acceptedEvidence match
          case Some(evidence) =>
            acceptValidators *> accepted.update(
              _.updated(evidence.owner, evidence)
            )
          case None => IO.unit
        accept.as(Right(Some(result.versionId)))
      }

  private def remainingBudget(
      started: FiniteDuration,
      totalBudget: FiniteDuration
  ): IO[FiniteDuration] =
    IO.monotonic.map(now => totalBudget - (now - started))

  private def ownerOf(request: ScheduleRequest): ScheduleImportOwner =
    ScheduleImportOwner(
      request.providerId,
      request.datasetId,
      request.feedId,
      request.purpose,
      request.sourceScope.region,
      request.sourceScope.network
    )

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
    else
      Resource.eval(
        Ref
          .of[IO, Map[ScheduleImportOwner, GtfsAcceptedImportEvidence]](
            Map.empty
          )
          .map { accepted =>
            Semaphore[IO](1).map { serial =>
              new KrakowScheduleImportService(
                provider,
                imports,
                s"canonical-${UUID.randomUUID()}",
                accepted,
                serial
              )
            }
          }
          .flatten
      )
