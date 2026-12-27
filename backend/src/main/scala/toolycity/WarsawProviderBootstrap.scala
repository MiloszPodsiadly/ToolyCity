package toolycity

import cats.effect.IO
import toolycity.domain.*
import toolycity.provider.warsaw.{
  WarsawGpsFeed,
  WarsawGpsProviderCatalog,
  WarsawProviderCatalog
}

/** Registers Warsaw GPS only after the caller has passed its explicit source
  * authorization boundary. Existing catalog identities are never overwritten.
  */
object WarsawProviderBootstrap:
  def registerIfMissing(
      database: Database,
      approvedMetadata: ProviderMetadata
  ): IO[ProviderMetadata] =
    if database == null || approvedMetadata == null ||
      approvedMetadata.providerId != WarsawGpsProviderCatalog.providerId ||
      approvedMetadata.certification != ProviderCertification.Verified
    then
      IO.raiseError(
        new IllegalArgumentException("Warsaw GPS catalog is not approved")
      )
    else
      database.transaction { connection =>
        val catalog = database.catalog
        catalog.providerMetadata(
          connection,
          WarsawGpsProviderCatalog.providerId
        ) match
          case Some(existing) =>
            if matchesGpsContract(existing) then existing
            else
              throw new IllegalStateException(
                "persisted Warsaw GPS catalog conflicts with the approved feed contract"
              )
          case None =>
            catalog.putRegion(connection, WarsawProviderCatalog.region)
            catalog.putCity(connection, WarsawProviderCatalog.city)
            catalog.putNetwork(connection, WarsawProviderCatalog.network)
            catalog.linkNetworkCity(
              connection,
              WarsawProviderCatalog.networkCity
            )
            catalog.registerProviderMetadata(connection, approvedMetadata)
            catalog.linkProviderNetwork(
              connection,
              ProviderNetwork
                .from(
                  WarsawGpsProviderCatalog.providerId,
                  WarsawGpsProviderCatalog.networkId
                )
                .fold(
                  error => throw new IllegalStateException(error.message),
                  identity
                )
            )
            catalog
              .providerMetadata(connection, WarsawGpsProviderCatalog.providerId)
              .filter(matchesGpsContract)
              .getOrElse(
                throw new IllegalStateException(
                  "approved Warsaw GPS catalog was not persisted"
                )
              )
      }

  private def matchesGpsContract(metadata: ProviderMetadata): Boolean =
    metadata.certification == ProviderCertification.Verified &&
      metadata.datasets.map(_.id).toSet ==
      WarsawGpsProviderCatalog.datasets.map(_.id).toSet &&
      metadata.feeds.map(_.id).toSet ==
      WarsawGpsProviderCatalog.feeds.map(_.id).toSet &&
      WarsawGpsFeed.values.forall { feed =>
        val expectedRoles = Set(
          SourceReferenceRole.Route,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Vehicle
        )
        metadata.feeds
          .find(_.id == feed.feedId)
          .exists { descriptor =>
            descriptor.scopes.size == 1 &&
            descriptor.scopes.exists(scope =>
              scope.namespace == feed.namespace &&
                scope.datasetIds == Set(feed.datasetId) &&
                scope.referenceRoles == expectedRoles
            )
          } &&
        metadata.capabilitySupport(
          feed.feedId,
          feed.datasetId,
          feed.namespace,
          TransitCapability.VehiclePositions,
          region = Some(WarsawGpsProviderCatalog.regionId),
          network = Some(WarsawGpsProviderCatalog.networkId),
          mode = Some(feed.mode)
        ) == CapabilitySupport.Supported
      }
