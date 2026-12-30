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
  def registerStaticIfMissing(
      database: Database,
      approvedMetadata: ProviderMetadata
  ): IO[ProviderMetadata] =
    val expected = WarsawProviderCatalog.metadata
    if database == null || approvedMetadata == null ||
      approvedMetadata.providerId != WarsawProviderCatalog.providerId ||
      approvedMetadata.certification != ProviderCertification.Verified ||
      approvedMetadata.datasets.map(_.id).toSet != expected.datasets
        .map(_.id)
        .toSet ||
      approvedMetadata.feeds.map(_.id).toSet != expected.feeds.map(_.id).toSet
    then
      IO.raiseError(
        new IllegalArgumentException(
          "Warsaw static schedule catalog is not explicitly approved"
        )
      )
    else
      database.transaction { connection =>
        val catalog = database.catalog
        catalog.providerMetadata(
          connection,
          WarsawProviderCatalog.providerId
        ) match
          case Some(existing) if matchesStaticContract(existing) => existing
          case Some(_)                                           =>
            throw new IllegalStateException(
              "persisted Warsaw static schedule catalog conflicts with its approved feed contract"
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
              WarsawProviderCatalog.providerNetwork
            )
            catalog
              .providerMetadata(connection, WarsawProviderCatalog.providerId)
              .filter(matchesStaticContract)
              .getOrElse(
                throw new IllegalStateException(
                  "approved Warsaw static schedule catalog was not persisted"
                )
              )
      }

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

  private def matchesStaticContract(metadata: ProviderMetadata): Boolean =
    metadata.providerId == WarsawProviderCatalog.providerId &&
      metadata.certification == ProviderCertification.Verified &&
      metadata.datasets.map(_.id).toSet ==
      WarsawProviderCatalog.metadata.datasets.map(_.id).toSet &&
      metadata.feeds.map(_.id).toSet ==
      WarsawProviderCatalog.metadata.feeds.map(_.id).toSet &&
      metadata.feeds
        .find(_.id == WarsawProviderCatalog.staticFeedId)
        .exists { descriptor =>
          descriptor.scopes.size == 1 &&
          descriptor.scopes.exists(scope =>
            scope.namespace == WarsawProviderCatalog.staticNamespace &&
              scope.datasetIds == Set(WarsawProviderCatalog.datasetId) &&
              scope.referenceRoles == Set(
                SourceReferenceRole.Agency,
                SourceReferenceRole.Direction,
                SourceReferenceRole.Route,
                SourceReferenceRole.Stop,
                SourceReferenceRole.Trip
              )
          )
        } &&
      metadata.capabilitySupport(
        WarsawProviderCatalog.staticFeedId,
        WarsawProviderCatalog.datasetId,
        WarsawProviderCatalog.staticNamespace,
        TransitCapability.StaticSchedule,
        region = Some(WarsawProviderCatalog.regionId),
        network = Some(WarsawProviderCatalog.networkId)
      ) == CapabilitySupport.Supported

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
