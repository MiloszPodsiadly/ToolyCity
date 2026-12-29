package toolycity.provider.warsaw

import toolycity.domain.AdmissionPurpose
import toolycity.gtfs.{GtfsInputError, GtfsScheduleInput, ReplayableZipInput}
import toolycity.provider.ScheduleRequest

/** Supplies a scoped ZIP source to the canonical GTFS importer. This adapter
  * performs no network access; the published candidate remains owner-gated
  * until its terms are approved.
  */
object WarsawStaticScheduleAdapter:
  def input[F[_]](
      request: ScheduleRequest,
      source: ReplayableZipInput[F],
      sourceAuthorized: Boolean = false
  ): Either[GtfsInputError, GtfsScheduleInput[F]] =
    if request == null || source == null ||
      request.providerId != WarsawProviderCatalog.providerId ||
      request.feedId != WarsawProviderCatalog.staticFeedId ||
      request.datasetId != WarsawProviderCatalog.datasetId ||
      request.identityNamespace != WarsawProviderCatalog.staticNamespace ||
      request.purpose == AdmissionPurpose.Production &&
      !sourceAuthorized
    then Left(GtfsInputError.MissingAuthorization)
    else
      GtfsScheduleInput.from(
        request,
        source,
        Some(WarsawProviderCatalog.sourceProvenance)
      )
