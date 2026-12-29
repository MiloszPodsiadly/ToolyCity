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
      archiveFingerprint: String,
      sourceProvenance: Option[ScheduleSourceProvenance] = None
  ): Either[DomainError, ScheduleVersionId] =
    if request == null || archiveFingerprint == null ||
      !archiveFingerprint.matches("[a-f0-9]{64}") || sourceProvenance == null ||
      sourceProvenance.exists(_ == null)
    then Left(InvalidSchedule("GTFS archive fingerprint is invalid"))
    else
      val baseScope = List(
        request.providerId.value,
        request.datasetId.value,
        request.feedId.value,
        purposeCode(request.purpose)
      ).mkString("\u0000")
      val externalProvenance = sourceProvenance.filter(provenance =>
        provenance.sourceUri.nonEmpty || provenance.terms.nonEmpty
      )
      val scope = externalProvenance.fold(baseScope) { provenance =>
        val sourceFields = Vector.newBuilder[String]
        sourceFields += provenance.sourceUri.fold("")(_.toString)
        sourceFields += provenance.terms.size.toString
        provenance.terms.foreach { term =>
          sourceFields += term.uri.toString
          sourceFields += term.appliesTo
          sourceFields += term.version.getOrElse("")
          sourceFields += term.publisherDeclared.toString
        }
        baseScope + "\u0000" + sourceFields.result().mkString("\u0000")
      }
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
      archiveFingerprint: String,
      sourceProvenance: Option[ScheduleSourceProvenance] = None
  ): Boolean =
    versionId != null &&
      versionId == versionIdFor(request, archiveFingerprint, sourceProvenance)

  private def versionIdFor(
      request: ScheduleRequest,
      archiveFingerprint: String,
      sourceProvenance: Option[ScheduleSourceProvenance]
  ): ScheduleVersionId =
    versionId(request, archiveFingerprint, sourceProvenance).fold(
      _ => null,
      identity
    )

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
      ownership: GtfsParserConcurrency.Ownership,
      sourceProvenance: Option[ScheduleSourceProvenance] = None
  ): F[Either[DomainError, GtfsPreparedSchedule[F]]] =
    val F = Async[F]
    if request == null || bytes == null || retrievedAt == null || limits == null ||
      ownership == null || sourceProvenance == null ||
      sourceProvenance.exists(_ == null)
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
        GtfsArchiveIdentity.versionId(request, digest, sourceProvenance) match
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
                      sourceEvidence(
                        sourceProvenance,
                        digest,
                        metadata.attributionsCsv,
                        metadata.licensesCsv
                      ) match
                        case Left(error)       => F.pure(Left(error))
                        case Right(provenance) =>
                          val version = ScheduleVersion
                            .from(
                              id,
                              metadata.feedVersion,
                              None,
                              Some(retrievedAt.truncatedTo(ChronoUnit.MICROS)),
                              metadata.effectivePeriod,
                              Some(metadata.timeZone),
                              Some(provenance)
                            )
                            .fold(_ => null, identity)
                          if version == null then
                            F.pure(
                              Left(
                                InvalidSchedule(
                                  "GTFS schedule version is invalid"
                                )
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

  private def sourceEvidence(
      source: Option[ScheduleSourceProvenance],
      digest: String,
      attributionsCsv: Option[String],
      licensesCsv: Option[String]
  ): Either[DomainError, ScheduleSourceProvenance] =
    def mergedEvidence(
        declared: Option[String],
        archive: Option[String]
    ): Option[String] =
      (declared, archive) match
        case (Some(left), Some(right)) if left == right => Some(left)
        case (Some(left), Some(right))                 => Some(s"$left\n$right")
        case (value @ Some(_), None)                   => value
        case (None, value @ Some(_))                   => value
        case (None, None)                              => None

    ScheduleSourceProvenance.from(
      source.flatMap(_.sourceUri),
      Some(digest),
      source.fold(Vector.empty[ScheduleSourceTermsReference])(_.terms),
      mergedEvidence(source.flatMap(_.attributionsCsv), attributionsCsv),
      mergedEvidence(source.flatMap(_.licensesCsv), licensesCsv)
    )

  private def limitProviderError(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      request.providerId,
      request.feedId,
      PayloadProblem.Malformed
    )
