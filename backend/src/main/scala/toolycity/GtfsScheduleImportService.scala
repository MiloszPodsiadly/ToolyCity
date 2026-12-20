package toolycity

import cats.effect.{IO, Resource}
import java.time.{Instant, LocalDate}
import java.util.UUID
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.ScheduleImportFailure
import toolycity.provider.*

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
    GtfsParserConcurrency
      .permit[IO](limits.maxConcurrentAcquisitions, limits.maxElapsed)
      .use(_ => importScheduleWithinLimit(attemptId, input, retrievedAt))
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
      .timeoutTo(
        limits.maxElapsed,
        IO.raiseError(
          ScheduleImportFailure(
            "limit_exceeded",
            "GTFS acquisition exceeded its configured time limit"
          )
        )
      )

  private def importScheduleWithinLimit(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant
  ): IO[ScheduleVersionId] =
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
        preflight(input).flatMap { bytes =>
          GtfsSchedulePreparation
            .prepare[IO](request, bytes, retrievedAt, limits)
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
                    imports.importSchedule(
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
                  case Right(value) if prepared.parseFailure.nonEmpty =>
                    imports.importSchedule(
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
                          imports.importContentAddressedSchedule(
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
                            .attempt *> IO.raiseError[ScheduleVersionId](error)
                      }
            }
        }

  def activate(versionId: ScheduleVersionId, serviceDate: LocalDate): IO[Unit] =
    imports.activate(versionId, serviceDate)

  def activeVersion(
      datasetId: DatasetId,
      serviceDate: LocalDate
  ): IO[Option[ScheduleVersionId]] =
    imports.activeVersion(datasetId, serviceDate)

  private def preflight(
      input: GtfsScheduleInput[IO]
  ): IO[Array[Byte]] =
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
