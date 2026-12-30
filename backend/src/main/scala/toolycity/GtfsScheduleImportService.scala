package toolycity

import cats.effect.{IO, Resource}
import java.time.{Instant, LocalDate}
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.*
import toolycity.provider.*

private[toolycity] final case class GtfsAcceptedImportEvidence(
    attemptId: UUID,
    owner: ScheduleImportOwner,
    version: ScheduleVersion,
    normalizedContentIdentity: Array[Byte],
    acceptedVersionId: ScheduleVersionId
)

private[toolycity] final case class GtfsScheduleImportResult(
    versionId: ScheduleVersionId,
    acceptedEvidence: Option[GtfsAcceptedImportEvidence]
)

/** Content-addressed bridge from bounded GTFS bytes to TC-003 schedule import.
  */
final class GtfsScheduleImportService private (
    imports: ScheduleImportService,
    limits: GtfsLimits
):
  def importSchedule(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant
  ): IO[ScheduleVersionId] =
    importScheduleWithEvidence(attemptId, input, retrievedAt).map(_.versionId)

  private[toolycity] def importScheduleWithEvidence(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant,
      remainingBudget: Option[FiniteDuration] = None
  ): IO[GtfsScheduleImportResult] =
    val budget =
      remainingBudget.fold(limits.maxElapsed)(_.min(limits.maxElapsed))
    if budget <= Duration.Zero then
      IO.raiseError(
        ScheduleImportFailure(
          "limit_exceeded",
          "GTFS acquisition exceeded its configured time limit"
        )
      )
    else
      GtfsParserConcurrency
        .permit[IO](limits.maxConcurrentAcquisitions, budget)
        .use { ownership =>
          ownership.within(
            importScheduleWithinLimit(attemptId, input, retrievedAt, ownership),
            IO.raiseError(new GtfsParserConcurrency.CapacityDeadlineExceeded)
          )
        }
        .handleErrorWith {
          case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
            IO.raiseError(
              ScheduleImportFailure(
                "limit_exceeded",
                "GTFS acquisition exceeded its configured time limit"
              )
            )
          case error => IO.raiseError(error)
        }

  private def importScheduleWithinLimit(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant,
      ownership: GtfsParserConcurrency.Ownership
  ): IO[GtfsScheduleImportResult] =
    if attemptId == null || input == null || retrievedAt == null then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule input is incomplete"
        )
      )
    else
      val request = input.request
      if request.datasetId.providerId != request.providerId then
        IO.raiseError(
          ScheduleImportFailure(
            "invalid_schedule",
            "schedule dataset is outside the authorized provider scope"
          )
        )
      else
        preflight(input, ownership).flatMap { bytes =>
          GtfsSchedulePreparation
            .prepare[IO](
              request,
              bytes,
              retrievedAt,
              limits,
              ownership,
              input.sourceProvenance
            )
            .flatMap {
              case Left(_) =>
                IO.raiseError(
                  ScheduleImportFailure(
                    "invalid_schedule",
                    "schedule content identity could not be created"
                  )
                )
              case Right(prepared) =>
                prepared.acquisition match
                  case Left(error) =>
                    imports
                      .importSchedule(
                        attemptId,
                        request,
                        prepared.version,
                        Resource.pure(
                          Left(error): Either[
                            ProviderError,
                            ScheduleAcquisition[IO]
                          ]
                        )
                      )
                      .map(versionId =>
                        GtfsScheduleImportResult(versionId, None)
                      )
                  case Right(value) if prepared.parseFailure.nonEmpty =>
                    imports
                      .importSchedule(
                        attemptId,
                        request,
                        prepared.version,
                        Resource.pure(
                          Right(value): Either[
                            ProviderError,
                            ScheduleAcquisition[IO]
                          ]
                        )
                      )
                      .map(versionId =>
                        GtfsScheduleImportResult(versionId, None)
                      )
                  case Right(value) =>
                    imports
                      .contentIdentityFor(
                        request,
                        prepared.version,
                        value.chunks,
                        limits.maxIdentityStateBytes
                      )
                      .attempt
                      .flatMap {
                        case Right(normalizedIdentity) =>
                          val owner = ScheduleImportOwner(
                            request.providerId,
                            request.datasetId,
                            request.feedId,
                            request.purpose,
                            request.sourceScope.region,
                            request.sourceScope.network
                          )
                          imports
                            .importContentAddressedSchedule(
                              attemptId,
                              request,
                              prepared.version,
                              Resource.pure(
                                Right(value): Either[
                                  ProviderError,
                                  ScheduleAcquisition[IO]
                                ]
                              ),
                              prepared.archiveFingerprint,
                              normalizedIdentity
                            )
                            .map { versionId =>
                              GtfsScheduleImportResult(
                                versionId,
                                Some(
                                  GtfsAcceptedImportEvidence(
                                    attemptId,
                                    owner,
                                    prepared.version,
                                    normalizedIdentity.clone(),
                                    versionId
                                  )
                                )
                              )
                            }
                        case Left(error) =>
                          imports
                            .importSchedule(
                              attemptId,
                              request,
                              prepared.version,
                              Resource.pure(
                                Left(malformed(request)): Either[
                                  ProviderError,
                                  ScheduleAcquisition[IO]
                                ]
                              )
                            )
                            .attempt *> IO.raiseError[GtfsScheduleImportResult](
                            error
                          )
                      }
            }
        }

  private[toolycity] def acceptedEvidenceUsable(
      evidence: GtfsAcceptedImportEvidence,
      request: ScheduleRequest
  ): IO[Boolean] =
    if evidence == null || request == null ||
      evidence.owner.providerId != request.providerId ||
      evidence.owner.datasetId != request.datasetId ||
      evidence.owner.feedId != request.feedId ||
      evidence.owner.purpose != request.purpose ||
      evidence.owner.regionId != request.sourceScope.region ||
      evidence.owner.networkId != request.sourceScope.network
    then IO.pure(false)
    else
      imports.acceptedSourceVersionUsable(
        evidence.attemptId,
        evidence.owner,
        evidence.version,
        evidence.normalizedContentIdentity,
        evidence.acceptedVersionId
      )

  def activate(versionId: ScheduleVersionId, serviceDate: LocalDate): IO[Unit] =
    imports.activate(versionId, serviceDate)

  def activeVersion(
      datasetId: DatasetId,
      serviceDate: LocalDate
  ): IO[Option[ScheduleVersionId]] =
    imports.activeVersion(datasetId, serviceDate)

  private def preflight(
      input: GtfsScheduleInput[IO],
      ownership: GtfsParserConcurrency.Ownership
  ): IO[Array[Byte]] =
    ownership.assertActive[IO] *>
      input.source.open
        .use { source =>
          source
            .take(limits.maxCompressedZipBytes + 1L)
            .compile
            .to(Array)
            .flatMap { bytes =>
              if bytes.length.toLong > limits.maxCompressedZipBytes then
                IO.raiseError(
                  ScheduleImportFailure(
                    "limit_exceeded",
                    "GTFS archive exceeds its configured input limit"
                  )
                )
              else IO.pure(bytes)
            }
        }
        .handleErrorWith {
          case error: ScheduleImportFailure => IO.raiseError(error)
          case _                            =>
            IO.raiseError(
              ScheduleImportFailure(
                "provider_error",
                "GTFS archive could not be read"
              )
            )
        }

  private def malformed(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )

object GtfsScheduleImportService:
  def resource(
      imports: ScheduleImportService,
      limits: GtfsLimits = GtfsLimits.defaults
  ): Resource[IO, GtfsScheduleImportService] =
    if imports == null || limits == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("invalid GTFS service configuration")
        )
      )
    else Resource.pure(new GtfsScheduleImportService(imports, limits))
