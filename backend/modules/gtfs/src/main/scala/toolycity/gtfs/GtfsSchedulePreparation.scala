package toolycity.gtfs

import cats.effect.Async
import cats.syntax.all.*
import fs2.Stream
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import toolycity.domain.*
import toolycity.provider.*

/** Content identity shared by provider adapters and the canonical importer. */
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

private[toolycity] final case class GtfsPreparedSchedule[F[_]](
    archiveFingerprint: String,
    version: ScheduleVersion,
    parseFailure: Option[GtfsParseFailure],
    acquisition: Either[ProviderError, ScheduleAcquisition[F]]
)

/** One bounded immutable ZIP snapshot prepared for normalized GTFS consumption.
  * The caller owns `bytes`; this method never opens or retains another source.
  */
private[toolycity] object GtfsSchedulePreparation:
  def prepare[F[_]: Async](
      request: ScheduleRequest,
      bytes: Array[Byte],
      retrievedAt: Instant,
      limits: GtfsLimits,
      ownership: GtfsParserConcurrency.Ownership
  ): F[Either[DomainError, GtfsPreparedSchedule[F]]] =
    val F = Async[F]
    if request == null || bytes == null || retrievedAt == null || limits == null ||
      ownership == null
    then F.pure(Left(InvalidSchedule("GTFS schedule input is incomplete")))
    else if request.datasetId.providerId != request.providerId ||
      bytes.length.toLong > limits.maxCompressedZipBytes
    then
      F.pure(Left(InvalidSchedule("GTFS schedule input is outside its scope")))
    else
      F.blocking(
        HexFormat
          .of()
          .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))
      ).flatMap { digest =>
        GtfsArchiveIdentity.versionId(request, digest) match
          case Left(error) => F.pure(Left(error))
          case Right(id)   =>
            val replayBudget = GtfsScheduleParser.replayBudget(limits)
            if limits.maxReplayPasses < GtfsScheduleParser.ImportReplayPasses
            then
              val version = ScheduleVersion
                .from(id, None, None, None, None, request.datasetTimeZone)
                .fold(_ => null, identity)
              if version == null then
                F.pure(
                  Left(InvalidSchedule("GTFS schedule version is invalid"))
                )
              else
                F.pure(
                  Right(
                    GtfsPreparedSchedule(
                      digest,
                      version,
                      Some(
                        GtfsParseFailure(
                          GtfsDiagnostic(
                            None,
                            None,
                            None,
                            GtfsFailureCategory.LimitExceeded
                          )
                        )
                      ),
                      Left(limitProviderError(request))
                    )
                  )
                )
            else
              val parserVersion = ScheduleVersion
                .from(id, None, None, None, None, request.datasetTimeZone)
                .fold(_ => null, identity)
              if parserVersion == null then
                F.pure(
                  Left(InvalidSchedule("GTFS schedule version is invalid"))
                )
              else
                GtfsScheduleParser
                  .metadataFromBytesOwned[F](
                    request,
                    parserVersion,
                    bytes,
                    limits,
                    Some(replayBudget),
                    ownership
                  )
                  .flatMap {
                    case Left(parseFailure) =>
                      val version = ScheduleVersion
                        .from(
                          id,
                          None,
                          None,
                          None,
                          None,
                          request.datasetTimeZone
                        )
                        .fold(_ => null, identity)
                      if version == null then
                        F.pure(
                          Left(
                            InvalidSchedule("GTFS schedule version is invalid")
                          )
                        )
                      else
                        val error = parseFailure.toProviderError(
                          request.providerId,
                          request.feedId
                        )
                        val acquisition = ScheduleAcquisition.from[F](
                          request,
                          version,
                          Stream.emit(Left(error))
                        )
                        F.pure(
                          acquisition
                            .leftMap(_ =>
                              InvalidSchedule(
                                "GTFS schedule acquisition is invalid"
                              )
                            )
                            .map(value =>
                              GtfsPreparedSchedule(
                                digest,
                                version,
                                Some(parseFailure),
                                Right(value)
                              )
                            )
                        )
                    case Right(metadata) =>
                      val version = ScheduleVersion
                        .from(
                          id,
                          metadata.feedVersion,
                          None,
                          Some(retrievedAt.truncatedTo(ChronoUnit.MICROS)),
                          metadata.effectivePeriod,
                          Some(metadata.timeZone)
                        )
                        .fold(_ => null, identity)
                      if version == null then
                        F.pure(
                          Left(
                            InvalidSchedule("GTFS schedule version is invalid")
                          )
                        )
                      else
                        GtfsScheduleParser
                          .acquisitionFromBytesOwned[F](
                            request,
                            version,
                            bytes,
                            limits,
                            Some(replayBudget),
                            Some(metadata),
                            ownership
                          )
                          .map { acquisition =>
                            Right(
                              GtfsPreparedSchedule(
                                digest,
                                version,
                                None,
                                acquisition
                              )
                            )
                          }
                  }
      }

  private def limitProviderError(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )
