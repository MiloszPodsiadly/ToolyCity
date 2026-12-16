package toolycity

import cats.effect.{IO, Resource}
import cats.effect.std.Semaphore
import fs2.{Chunk, Stream}
import java.security.MessageDigest
import java.time.{Instant, LocalDate}
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import java.util.UUID
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.{ScheduleImportFailure, ScheduleRepository}
import toolycity.provider.*

/** Content-addressed bridge from bounded GTFS bytes to TC-003 schedule import.
  */
final class GtfsScheduleImportService private (
    imports: ScheduleImportService,
    schedules: ScheduleRepository,
    limits: GtfsLimits,
    acquisitionSlots: Semaphore[IO]
):
  def importSchedule(
      attemptId: UUID,
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant
  ): IO[ScheduleVersionId] =
    acquisitionSlots.permit
      .use(_ => importScheduleWithinLimit(attemptId, input, retrievedAt))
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
              ScheduleVersionId
                .from(request.datasetId, digest)
                .left
                .map(_ =>
                  ScheduleImportFailure(
                    "invalid_schedule",
                    "schedule content identity could not be created"
                  )
                )
            )
            parsed <- parseBytes(request, id, bytes)
            result <- parsed match
              case Left(failure) => importFailure(attemptId, input, failure, id)
              case Right(schedule) =>
                val finalVersion = version(
                  id,
                  schedule.metadata,
                  retrievedAt.truncatedTo(ChronoUnit.MICROS)
                )
                schedules.findVersion(id).flatMap {
                  case Some(existing)
                      if sameSourceMetadata(existing, finalVersion) =>
                    IO.pure(id)
                  case Some(_) =>
                    IO.raiseError(
                      ScheduleImportFailure(
                        "content_conflict",
                        "stored schedule metadata conflicts with the parsed content"
                      )
                    )
                  case None =>
                    val value = acquisition(
                      request,
                      finalVersion,
                      schedule.records
                    ).fold(
                      _ =>
                        throw ScheduleImportFailure(
                          "invalid_schedule",
                          "parsed schedule could not be admitted"
                        ),
                      identity
                    )
                    imports.importSchedule(
                      attemptId,
                      request,
                      finalVersion,
                      Resource
                        .pure[IO, Either[ProviderError, ScheduleAcquisition[
                          IO
                        ]]](
                          Right(value)
                        )
                    )
                }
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

  private def parseBytes(
      request: ScheduleRequest,
      id: ScheduleVersionId,
      bytes: Array[Byte]
  ): IO[Either[GtfsParseFailure, GtfsParsedSchedule]] =
    val source = ReplayableZipInput.from[IO](() =>
      Resource.pure(Stream.chunk(Chunk.array(bytes)).covary[IO])
    )
    source match
      case Left(_)      => IO.pure(Left(failure(GtfsFailureCategory.Malformed)))
      case Right(value) =>
        val input = GtfsScheduleInput.from(request, value)
        input match
          case Left(_) => IO.pure(Left(failure(GtfsFailureCategory.Malformed)))
          case Right(scheduleInput) =>
            val parserVersion = ScheduleVersion
              .from(id, None, None, None, None, request.datasetTimeZone)
              .fold(
                _ => null,
                identity
              )
            if parserVersion == null then
              IO.pure(Left(failure(GtfsFailureCategory.InvalidReference)))
            else GtfsScheduleParser.parse(scheduleInput, parserVersion, limits)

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

  private def sameSourceMetadata(
      left: ScheduleVersion,
      right: ScheduleVersion
  ): Boolean =
    left.id == right.id &&
      left.sourceVersionLabel == right.sourceVersionLabel &&
      left.publishedAt == right.publishedAt &&
      left.effectivePeriod == right.effectivePeriod &&
      left.timeZone == right.timeZone

  private def acquisition(
      request: ScheduleRequest,
      version: ScheduleVersion,
      records: Vector[ScheduleRecord]
  ): Either[ProviderError, ScheduleAcquisition[IO]] =
    val chunks = records
      .grouped(ScheduleChunk.MaxRecords)
      .map(values =>
        ScheduleChunk
          .from(values.toVector)
          .left
          .map(_ => malformed(request))
      )
      .toVector
    val stream = Stream.emits(chunks).covary[IO]
    ScheduleAcquisition
      .from(request, version, stream)
      .left
      .map(_ => malformed(request))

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
      schedules: ScheduleRepository,
      limits: GtfsLimits = GtfsLimits.defaults
  ): Resource[IO, GtfsScheduleImportService] =
    if imports == null || schedules == null || limits == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException("invalid GTFS service configuration")
        )
      )
    else
      Resource
        .eval(Semaphore[IO](limits.maxConcurrentAcquisitions))
        .map(gate =>
          new GtfsScheduleImportService(imports, schedules, limits, gate)
        )
