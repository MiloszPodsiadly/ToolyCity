package toolycity.domain

import java.net.URI
import java.nio.charset.StandardCharsets

final case class ScheduleSourceTermsReference(
    uri: URI,
    appliesTo: String,
    version: Option[String],
    publisherDeclared: Boolean
)

final class ScheduleSourceProvenance private (
    val sourceUri: Option[URI],
    val archiveSha256: Option[String],
    val terms: Vector[ScheduleSourceTermsReference],
    val attributionsCsv: Option[String],
    val licensesCsv: Option[String]
):
  def estimatedStorageBytes: Long =
    val utf8Bytes = (value: String) =>
      value.getBytes(StandardCharsets.UTF_8).length.toLong
    val termsBytes = terms.foldLeft(0L) { (total, term) =>
      total + 128L + utf8Bytes(term.uri.toString) + utf8Bytes(term.appliesTo) +
        term.version.fold(0L)(utf8Bytes)
    }
    1024L + sourceUri.fold(0L)(uri => utf8Bytes(uri.toString)) +
      archiveSha256.fold(0L)(utf8Bytes) +
      attributionsCsv.fold(0L)(utf8Bytes) + licensesCsv.fold(0L)(utf8Bytes) +
      termsBytes

object ScheduleSourceProvenance:
  val MaxTerms = 16
  val MaxCsvBytes = 64 * 1024

  def from(
      sourceUri: Option[URI],
      archiveSha256: Option[String],
      terms: Vector[ScheduleSourceTermsReference],
      attributionsCsv: Option[String],
      licensesCsv: Option[String]
  ): Either[DomainError, ScheduleSourceProvenance] =
    val csvWithinLimit = (value: Option[String]) =>
      value.forall(text =>
        text != null && text
          .getBytes(StandardCharsets.UTF_8)
          .length <= MaxCsvBytes
      )
    val validUri = (uri: URI) =>
      uri != null && uri.getScheme == "https" && uri.getHost != null &&
        uri.getUserInfo == null && uri.getFragment == null &&
        uri.toString.length <= 2048
    val validTerms = terms != null && terms.size <= MaxTerms &&
      terms.forall(term =>
        term != null && validUri(term.uri) && term.appliesTo != null &&
          term.appliesTo.nonEmpty && term.appliesTo.length <= 128 &&
          term.appliesTo.forall(character =>
            character >= ' ' && character != 127
          ) &&
          term.version != null && term.version.forall(value =>
            value.nonEmpty && value.length <= 128 &&
              value.forall(character => character >= ' ' && character != 127)
          )
      )
    if sourceUri == null || archiveSha256 == null || terms == null ||
      attributionsCsv == null || licensesCsv == null
    then Left(InvalidSchedule("schedule provenance fields must be present"))
    else if sourceUri.exists(uri => !validUri(uri)) || !validTerms ||
      archiveSha256.exists(value =>
        value == null || !value.matches("[a-f0-9]{64}")
      ) ||
      attributionsCsv.exists(value => value == null || value.isEmpty) ||
      licensesCsv.exists(value => value == null || value.isEmpty) ||
      !csvWithinLimit(attributionsCsv) || !csvWithinLimit(licensesCsv)
    then
      Left(
        InvalidSchedule("schedule provenance is invalid or exceeds its limit")
      )
    else
      Right(
        new ScheduleSourceProvenance(
          sourceUri,
          archiveSha256,
          terms,
          attributionsCsv,
          licensesCsv
        )
      )
