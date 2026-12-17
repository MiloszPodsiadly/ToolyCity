package toolycity

import cats.effect.{IO, Resource}
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{Instant, LocalDate}
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import java.util.UUID
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.ScheduleImportFailure
import toolycity.provider.*

private[toolycity] object GtfsArchiveIdentity:
  private def purposeCode(purpose: AdmissionPurpose): String = purpose match
    case AdmissionPurpose.Production           => "production"
    case AdmissionPurpose.ControlledValidation => "controlled-validation"

  def versionId(
      request: ScheduleRequest,
      archiveFingerprint: String
  ): Either[DomainError, ScheduleVersionId] =
    if request == null || archiveFingerprint == null ||
      !archiveFingerprint.matches("[a-f0-9]{64}")
    then Left(InvalidSchedule("GTFS archive fingerprint is invalid"))
    else
      val scope = List(
        request.providerId.value,
        request.datasetId.value,
        request.feedId.value,
        purposeCode(request.purpose)
      ).mkString("\u0000")
      val scopeFingerprint = HexFormat
        .of()
        .formatHex(
          MessageDigest
            .getInstance("SHA-256")
            .digest(scope.getBytes(StandardCharsets.UTF_8))
        )
      ScheduleVersionId.from(
        request.datasetId,
        s"gtfs-$archiveFingerprint-$scopeFingerprint"
      )

  def matches(
      request: ScheduleRequest,
      versionId: ScheduleVersionId,
      archiveFingerprint: String
  ): Boolean =
    versionId != null &&
      versionId == versionIdFor(request, archiveFingerprint)

  private def versionIdFor(
      request: ScheduleRequest,
      archiveFingerprint: String
  ): ScheduleVersionId =
    versionId(request, archiveFingerprint).fold(_ => null, identity)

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
          for
            digest <- IO.blocking(
              HexFormat
                .of()
                .formatHex(
                  MessageDigest.getInstance("SHA-256").digest(bytes)
                )
            )
            id <- IO.fromEither(
              GtfsArchiveIdentity
                .versionId(request, digest)
                .left
                .map(_ =>
                  ScheduleImportFailure(
                    "invalid_schedule",
                    "schedule content identity could not be created"
                  )
                )
            )
            replayBudget = GtfsScheduleParser.replayBudget(limits)
            parsed <-
              if limits.maxReplayPasses <
                  GtfsScheduleParser.ImportReplayPasses
              then
                IO.pure(
                  Left(
                    failure(GtfsFailureCategory.LimitExceeded)
                  )
                )
              else
                val parserVersion = ScheduleVersion
                  .from(id, None, None, None, None, request.datasetTimeZone)
                  .fold(_ => null, identity)
                if parserVersion == null then
                  IO.pure(Left(failure(GtfsFailureCategory.InvalidReference)))
                else
                  GtfsScheduleParser.metadataFromBytes[IO](
                    request,
                    parserVersion,
                    bytes,
                    limits,
                    Some(replayBudget)
                  )
            result <- parsed match
              case Left(failure) => importFailure(attemptId, input, failure, id)
              case Right(metadata) =>
                val finalVersion = version(
                  id,
                  metadata,
                  retrievedAt.truncatedTo(ChronoUnit.MICROS)
                )
                for
                  acquired <- GtfsScheduleParser.acquisitionFromBytes[IO](
                    request,
                    finalVersion,
                    bytes,
                    limits,
                    Some(replayBudget),
                    Some(metadata)
                  )
                  imported <- acquired match
                    case Left(error) =>
                      imports.importSchedule(
                        attemptId,
                        request,
                        finalVersion,
                        Resource.pure(
                          Left(error): Either[
                            ProviderError,
                            ScheduleAcquisition[IO]
                          ]
                        )
                      )
                    case Right(value) =>
                      imports
                        .contentIdentityFor(
                          request,
                          finalVersion,
                          value.chunks,
                          limits.maxIdentityStateBytes
                        )
                        .attempt
                        .flatMap {
                          case Right(normalizedIdentity) =>
                            imports.importContentAddressedSchedule(
                              attemptId,
                              request,
                              finalVersion,
                              Resource.pure(
                                Right(value): Either[
                                  ProviderError,
                                  ScheduleAcquisition[IO]
                                ]
                              ),
                              digest,
                              normalizedIdentity
                            )
                          case Left(error) =>
                            imports
                              .importSchedule(
                                attemptId,
                                request,
                                finalVersion,
                                Resource.pure(
                                  Left(malformed(request)): Either[
                                    ProviderError,
                                    ScheduleAcquisition[IO]
                                  ]
                                )
                              )
                              .attempt *> IO.raiseError[ScheduleVersionId](
                              error
                            )
                        }
                yield imported
          yield result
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

  private def version(
      id: ScheduleVersionId,
      metadata: GtfsScheduleMetadata,
      retrievedAt: Instant
  ): ScheduleVersion =
    ScheduleVersion
      .from(
        id,
        metadata.feedVersion,
        None,
        Some(retrievedAt),
        metadata.effectivePeriod,
        Some(metadata.timeZone)
      )
      .fold(
        error => throw ScheduleImportFailure("invalid_schedule", error.message),
        identity
      )

  private def importFailure(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      failure: GtfsParseFailure,
      versionId: ScheduleVersionId
  ): IO[ScheduleVersionId] =
    val version = ScheduleVersion
      .from(versionId, None, None, None, None, input.request.datasetTimeZone)
      .fold(
        error => throw ScheduleImportFailure("invalid_schedule", error.message),
        identity
      )
    val error =
      failure.toProviderError(input.request.providerId, input.request.feedId)
    val acquisition = ScheduleAcquisition.from[IO](
      input.request,
      version,
      Stream.emit[IO, Either[ProviderError, ScheduleChunk]](Left(error))
    )
    acquisition match
      case Left(_) =>
        IO.raiseError(
          ScheduleImportFailure(
            "provider_error",
            "GTFS schedule parsing failed"
          )
        )
      case Right(value) =>
        imports.importSchedule(
          attemptId,
          input.request,
          version,
          Resource.pure[IO, Either[ProviderError, ScheduleAcquisition[IO]]](
            Right(value)
          )
        )

  private def malformed(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )

  private def failure(category: GtfsFailureCategory): GtfsParseFailure =
    GtfsParseFailure(GtfsDiagnostic(None, None, None, category))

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
