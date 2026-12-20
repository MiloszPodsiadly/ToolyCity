package toolycity

import cats.effect.IO
import toolycity.domain.*
import toolycity.provider.krakow.KrakowProviderCatalog

/** Registers the fixed Krakow catalog for an explicitly invoked validation
  * session. Ordinary server startup must not call this helper.
  */
object KrakowProviderBootstrap:
  def registerIfMissing(database: Database): IO[ProviderMetadata] =
    database.transaction { connection =>
      val catalog = database.catalog
      catalog.providerMetadata(
        connection,
        KrakowProviderCatalog.providerId
      ) match
        case Some(existing) => existing
        case None           =>
          catalog.putRegion(connection, KrakowProviderCatalog.region)
          catalog.putCity(connection, KrakowProviderCatalog.city)
          catalog.putNetwork(connection, KrakowProviderCatalog.network)
          catalog.linkNetworkCity(connection, KrakowProviderCatalog.networkCity)
          catalog.registerProviderMetadata(
            connection,
            KrakowProviderCatalog.metadata
          )
          catalog.linkProviderNetwork(
            connection,
            KrakowProviderCatalog.providerNetwork
          )
          catalog
            .providerMetadata(connection, KrakowProviderCatalog.providerId)
            .getOrElse(
              throw new IllegalStateException(
                "Krakow provider metadata was not persisted"
              )
            )
    }
