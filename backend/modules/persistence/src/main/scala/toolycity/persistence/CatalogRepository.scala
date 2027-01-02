package toolycity.persistence

import cats.effect.IO
import java.sql.{Connection, PreparedStatement, ResultSet, Types}
import java.time.ZoneId
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*

final case class ProviderCatalogSnapshot(
    metadata: ProviderMetadata,
    networks: Vector[Network],
    citiesByNetwork: Map[NetworkId, Vector[City]]
)

private[toolycity] final case class ProviderCatalogSnapshotRead(
    snapshots: Vector[ProviderCatalogSnapshot],
    queryCount: Int
)

final class CatalogRepository private (
    transactions: JdbcTransactionRunner
):
  private val MaximumListedProviders = 64
  private val MaximumNetworksPerProvider = 64
  private val MaximumCitiesPerNetwork = 256
  private val MaximumListedCities = 4096
  private val MaximumDatasetsPerProvider = 64
  private val MaximumFeedsPerProvider = 64
  private val MaximumScopesPerFeed = 64
  private val MaximumDatasetsPerScope = 64
  private val MaximumCapabilitiesPerFeed = 7
  private val MaximumListedCatalogRows = 16384
  private val CatalogReadTimeout = 2.seconds

  private final case class DatasetRow(
      providerId: ProviderId,
      id: DatasetId,
      name: Option[String],
      format: SourceFormat,
      timeZone: Option[ZoneId]
  )

  private final case class FeedRow(
      providerId: ProviderId,
      id: FeedId,
      kind: FeedKind,
      format: SourceFormat,
      semantics: FeedUpdateSemantics
  )

  private final case class ScopeRow(
      providerId: ProviderId,
      feedId: FeedId,
      scopeId: Long,
      namespaceKind: String,
      namespaceValue: String
  )

  private final case class CapabilityRow(
      providerId: ProviderId,
      feedId: FeedId,
      capabilityCode: String,
      support: CapabilitySupport,
      regionCoverageKind: String,
      modeCoverageKind: String
  )

  private[toolycity] def putRegion(region: Region): IO[Unit] =
    transactions.transaction(connection => putRegion(connection, region))

  private[toolycity] def putRegion(
      connection: Connection,
      region: Region
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.catalog_region (region_id, name) VALUES (?, ?)
        |ON CONFLICT (region_id) DO UPDATE SET name = EXCLUDED.name""".stripMargin
    ) { statement =>
      statement.setString(1, region.id.value)
      setOptionalString(statement, 2, region.name)
    }

  def findRegion(id: RegionId): IO[Option[Region]] =
    transactions.transaction(connection => findRegion(connection, id))

  def findRegion(connection: Connection, id: RegionId): Option[Region] =
    query(
      connection,
      "SELECT region_id, name FROM toolycity.catalog_region WHERE region_id = ?"
    )(_.setString(1, id.value)) { result =>
      valid(
        Region.from(valid(regionId(result.getString(1))), optional(result, 2))
      )
    }.headOption

  private[toolycity] def putCity(city: City): IO[Unit] =
    transactions.transaction(connection => putCity(connection, city))

  private[toolycity] def putCity(connection: Connection, city: City): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.catalog_city (city_id, region_id, name) VALUES (?, ?, ?)
        |ON CONFLICT (city_id) DO UPDATE SET region_id = EXCLUDED.region_id, name = EXCLUDED.name""".stripMargin
    ) { statement =>
      statement.setString(1, city.id.value)
      statement.setString(2, city.regionId.value)
      setOptionalString(statement, 3, city.name)
    }

  def findCity(id: CityId): IO[Option[City]] =
    transactions.transaction(connection => findCity(connection, id))

  def findCity(connection: Connection, id: CityId): Option[City] =
    query(
      connection,
      "SELECT city_id, region_id, name FROM toolycity.catalog_city WHERE city_id = ?"
    )(_.setString(1, id.value)) { result =>
      valid(
        City.from(
          valid(cityId(result.getString(1))),
          valid(regionId(result.getString(2))),
          optional(result, 3)
        )
      )
    }.headOption

  private[toolycity] def putNetwork(network: Network): IO[Unit] =
    transactions.transaction(connection => putNetwork(connection, network))

  private[toolycity] def putNetwork(
      connection: Connection,
      network: Network
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.catalog_network (network_id, name) VALUES (?, ?)
        |ON CONFLICT (network_id) DO UPDATE SET name = EXCLUDED.name""".stripMargin
    ) { statement =>
      statement.setString(1, network.id.value)
      setOptionalString(statement, 2, network.name)
    }

  def findNetwork(id: NetworkId): IO[Option[Network]] =
    transactions.transaction(connection => findNetwork(connection, id))

  def findNetwork(connection: Connection, id: NetworkId): Option[Network] =
    query(
      connection,
      "SELECT network_id, name FROM toolycity.catalog_network WHERE network_id = ?"
    )(_.setString(1, id.value)) { result =>
      valid(
        Network.from(
          valid(networkId(result.getString(1))),
          optional(result, 2)
        )
      )
    }.headOption

  private[toolycity] def linkNetworkCity(link: NetworkCity): IO[Unit] =
    transactions.transaction(connection => linkNetworkCity(connection, link))

  private[toolycity] def linkNetworkCity(
      connection: Connection,
      link: NetworkCity
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.catalog_network_city (network_id, city_id) VALUES (?, ?)
        |ON CONFLICT DO NOTHING""".stripMargin
    ) { statement =>
      statement.setString(1, link.networkId.value)
      statement.setString(2, link.cityId.value)
    }

  def citiesInNetwork(networkId: NetworkId): IO[Vector[City]] =
    transactions.transaction(connection =>
      citiesInNetwork(connection, networkId)
    )

  def citiesInNetwork(
      connection: Connection,
      networkId: NetworkId
  ): Vector[City] =
    query(
      connection,
      """SELECT city.city_id, city.region_id, city.name
        |FROM toolycity.catalog_network_city AS membership
        |JOIN toolycity.catalog_city AS city USING (city_id)
        |WHERE membership.network_id = ? ORDER BY city.city_id""".stripMargin
    )(_.setString(1, networkId.value)) { result =>
      valid(
        City.from(
          valid(cityId(result.getString(1))),
          valid(regionId(result.getString(2))),
          optional(result, 3)
        )
      )
    }

  private[toolycity] def linkProviderNetwork(link: ProviderNetwork): IO[Unit] =
    transactions.transaction(connection =>
      linkProviderNetwork(connection, link)
    )

  private[toolycity] def linkProviderNetwork(
      connection: Connection,
      link: ProviderNetwork
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.catalog_provider_network (provider_id, network_id) VALUES (?, ?)
        |ON CONFLICT DO NOTHING""".stripMargin
    ) { statement =>
      statement.setString(1, link.providerId.value)
      statement.setString(2, link.networkId.value)
    }

  def networksForProvider(providerId: ProviderId): IO[Vector[Network]] =
    transactions.transaction(connection =>
      networksForProvider(connection, providerId)
    )

  def networksForProvider(
      connection: Connection,
      providerId: ProviderId
  ): Vector[Network] =
    query(
      connection,
      """SELECT network.network_id, network.name
        |FROM toolycity.catalog_provider_network AS membership
        |JOIN toolycity.catalog_network AS network USING (network_id)
        |WHERE membership.provider_id = ? ORDER BY network.network_id""".stripMargin
    )(_.setString(1, providerId.value)) { result =>
      valid(
        Network.from(
          valid(networkId(result.getString(1))),
          optional(result, 2)
        )
      )
    }

  private[toolycity] def registerProviderMetadata(
      metadata: ProviderMetadata
  ): IO[Unit] =
    transactions.transaction(connection =>
      registerProviderMetadata(connection, metadata)
    )

  private[toolycity] def registerProviderMetadata(
      connection: Connection,
      metadata: ProviderMetadata
  ): Unit = insertProviderMetadata(connection, metadata)

  def providerMetadata(providerId: ProviderId): IO[Option[ProviderMetadata]] =
    transactions.transaction(connection =>
      providerMetadata(connection, providerId)
    )

  def providerCatalogSnapshots: IO[Vector[ProviderCatalogSnapshot]] =
    providerCatalogSnapshotsWithQueryCount.map(_.snapshots)

  private[toolycity] def providerCatalogSnapshotsWithQueryCount
      : IO[ProviderCatalogSnapshotRead] =
    providerCatalogSnapshotsWithQueryCount(() => ())

  private[toolycity] def providerCatalogSnapshotsWithQueryCount(
      afterProviderRows: () => Unit
  ): IO[ProviderCatalogSnapshotRead] =
    if afterProviderRows == null then
      IO.raiseError(
        new IllegalArgumentException("catalog read hook is missing")
      )
    else
      transactions.readTransaction(
        CatalogReadTimeout,
        Connection.TRANSACTION_REPEATABLE_READ
      )(connection =>
        readProviderCatalogSnapshots(connection, afterProviderRows)
      )

  private def readProviderCatalogSnapshots(
      connection: Connection,
      afterProviderRows: () => Unit
  ): ProviderCatalogSnapshotRead =
    var queryCount = 0
    def rows[A](
        sql: String
    )(bind: PreparedStatement => Unit)(decode: ResultSet => A): Vector[A] =
      queryCount += 1
      query(connection, sql)(bind)(decode)

    val providerRows = rows(
      """SELECT provider_id, name, certification, operational_state,
        |  region_coverage_kind, network_coverage_kind
        |FROM toolycity.catalog_provider ORDER BY provider_id LIMIT ?""".stripMargin
    )(_.setInt(1, MaximumListedProviders + 1)) { result =>
      validProviderId(result.getString(1)) -> ProviderRow(
        optional(result, 2),
        result.getString(3),
        result.getString(4),
        result.getString(5),
        result.getString(6)
      )
    }
    if providerRows.size > MaximumListedProviders then
      throw CatalogDataInvalid()
    afterProviderRows()
    val providerIds = providerRows.map(_._1)
    val providerValues = providerIds.map(_.value)
    if providerValues.isEmpty then
      ProviderCatalogSnapshotRead(Vector.empty, queryCount)
    else
      val providerPlaceholders = providerValues.map(_ => "?").mkString(",")
      def bindProviders(statement: PreparedStatement): Unit =
        providerValues.zipWithIndex.foreach { case (value, index) =>
          statement.setString(index + 1, value)
        }
      def providerRowsFor[A](
          select: String,
          maximum: Int
      )(decode: ResultSet => A): Vector[A] =
        val result = rows(
          s"$select LIMIT ?"
        ) { statement =>
          bindProviders(statement)
          statement.setInt(providerValues.size + 1, maximum + 1)
        }(decode)
        if result.size > maximum then throw CatalogDataInvalid()
        result

      val regionCoverageRows = providerRowsFor(
        s"""SELECT provider_id, region_id
           |FROM toolycity.catalog_provider_region_coverage
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, region_id""".stripMargin,
        MaximumListedCatalogRows
      )(result => result.getString(1) -> result.getString(2))
      val networkCoverageRows = providerRowsFor(
        s"""SELECT provider_id, network_id
           |FROM toolycity.catalog_provider_network_coverage
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, network_id""".stripMargin,
        MaximumListedCatalogRows
      )(result => result.getString(1) -> result.getString(2))
      val datasetRows = providerRowsFor(
        s"""SELECT provider_id, dataset_id, name, source_format,
           |  source_format_code, time_zone
           |FROM toolycity.catalog_dataset
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, dataset_id""".stripMargin,
        MaximumListedCatalogRows
      ) { result =>
        val providerId = validProviderId(result.getString(1))
        val timeZone = optional(result, 6).map { value =>
          try ZoneId.of(value)
          catch
            case _: java.time.DateTimeException => throw CatalogDataInvalid()
        }
        DatasetRow(
          providerId,
          valid(DatasetId.from(providerId, result.getString(2))),
          optional(result, 3),
          decodeSourceFormat(result.getString(4), optional(result, 5)),
          timeZone
        )
      }
      val companionRows = providerRowsFor(
        s"""SELECT provider_id, dataset_id, companion_dataset_id
           |FROM toolycity.catalog_dataset_companion
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, dataset_id, companion_dataset_id""".stripMargin,
        MaximumListedCatalogRows
      )(result =>
        (
          result.getString(1),
          result.getString(2),
          result.getString(3)
        )
      )
      val feedRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, feed_kind, feed_kind_code,
           |  source_format, source_format_code, update_semantics,
           |  delta_removal_support
           |FROM toolycity.catalog_feed
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id""".stripMargin,
        MaximumListedCatalogRows
      ) { result =>
        val providerId = validProviderId(result.getString(1))
        val feedId = valid(FeedId.from(providerId, result.getString(2)))
        FeedRow(
          providerId,
          feedId,
          decodeFeedKind(result.getString(3), optional(result, 4)),
          decodeSourceFormat(result.getString(5), optional(result, 6)),
          decodeUpdateSemantics(result.getString(7), optional(result, 8))
        )
      }
      val scopeRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, scope_id, namespace_kind,
           |  namespace_value
           |FROM toolycity.catalog_feed_identity_scope
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, scope_id""".stripMargin,
        MaximumListedCatalogRows
      ) { result =>
        val providerId = validProviderId(result.getString(1))
        ScopeRow(
          providerId,
          valid(FeedId.from(providerId, result.getString(2))),
          result.getLong(3),
          result.getString(4),
          result.getString(5)
        )
      }
      val scopeDatasetRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, scope_id, dataset_id
           |FROM toolycity.catalog_feed_identity_scope_dataset
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, scope_id, dataset_id""".stripMargin,
        MaximumListedCatalogRows
      ) { result =>
        val providerId = validProviderId(result.getString(1))
        (
          result.getString(1),
          result.getString(2),
          result.getLong(3),
          valid(DatasetId.from(providerId, result.getString(4)))
        )
      }
      val scopeRoleRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, scope_id, reference_role
           |FROM toolycity.catalog_feed_identity_scope_role
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, scope_id, reference_role""".stripMargin,
        MaximumListedCatalogRows
      )(result =>
        (
          result.getString(1),
          result.getString(2),
          result.getLong(3),
          decodeReferenceRole(result.getString(4))
        )
      )
      val capabilityRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, capability, support,
           |  region_coverage_kind, mode_coverage_kind
           |FROM toolycity.catalog_feed_capability
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, capability""".stripMargin,
        MaximumListedCatalogRows
      ) { result =>
        val providerId = validProviderId(result.getString(1))
        CapabilityRow(
          providerId,
          valid(FeedId.from(providerId, result.getString(2))),
          result.getString(3),
          decodeCapabilitySupport(result.getString(4)),
          result.getString(5),
          result.getString(6)
        )
      }
      val capabilityRegionRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, capability, region_id
           |FROM toolycity.catalog_feed_capability_region
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, capability, region_id""".stripMargin,
        MaximumListedCatalogRows
      )(result =>
        (
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getString(4)
        )
      )
      val capabilityModeRows = providerRowsFor(
        s"""SELECT provider_id, feed_id, capability, mode, mode_source_code
           |FROM toolycity.catalog_feed_capability_mode
           |WHERE provider_id IN ($providerPlaceholders)
           |ORDER BY provider_id, feed_id, capability, mode, mode_source_code""".stripMargin,
        MaximumListedCatalogRows
      )(result =>
        (
          result.getString(1),
          result.getString(2),
          result.getString(3),
          result.getString(4),
          optional(result, 5)
        )
      )

      def grouped[A, K](values: Vector[A])(key: A => K): Map[K, Vector[A]] =
        values.groupMap(key)(identity)
      val regionsByProvider =
        grouped(regionCoverageRows)(_._1).view.mapValues(_.map(_._2)).toMap
      val networksCoverageByProvider =
        grouped(networkCoverageRows)(_._1).view.mapValues(_.map(_._2)).toMap
      val datasetsByProvider = grouped(datasetRows)(_.providerId)
      val companionsByDataset = grouped(companionRows)(row =>
        (row._1, row._2)
      ).view.mapValues(_.map(_._3)).toMap
      val feedsByProvider = grouped(feedRows)(_.providerId)
      val scopesByFeed = grouped(scopeRows)(row => (row.providerId, row.feedId))
      val scopeDatasets = grouped(scopeDatasetRows)(row =>
        (row._1, row._2, row._3)
      ).view.mapValues(_.map(_._4)).toMap
      val scopeRoles = grouped(scopeRoleRows)(row =>
        (row._1, row._2, row._3)
      ).view.mapValues(_.map(_._4)).toMap
      val capabilityRegions = grouped(capabilityRegionRows)(row =>
        (row._1, row._2, row._3)
      ).view.mapValues(_.map(_._4)).toMap
      val capabilityModes = grouped(capabilityModeRows)(row =>
        (row._1, row._2, row._3)
      ).view.mapValues(_.map(row => row._4 -> row._5)).toMap
      val capabilitiesByFeed = grouped(capabilityRows)(row =>
        (row.providerId, row.feedId)
      ).view.mapValues { declarations =>
        if declarations.size > MaximumCapabilitiesPerFeed then
          throw CatalogDataInvalid()
        declarations.map { declaration =>
          val values = (
            declaration.providerId.value,
            declaration.feedId.value,
            declaration.capabilityCode
          )
          val regionValues = capabilityRegions.getOrElse(
            values,
            Vector.empty
          )
          val modeValues = capabilityModes.getOrElse(values, Vector.empty)
          if regionValues.size > MaximumListedProviders ||
            modeValues.size > MaximumListedProviders
          then throw CatalogDataInvalid()
          valid(
            CapabilityDeclaration.from(
              decodeCapability(declaration.capabilityCode),
              declaration.support,
              decodeCoverage(declaration.regionCoverageKind, regionValues)(
                regionId
              ),
              decodeModeCoverage(declaration.modeCoverageKind, modeValues)
            )
          )
        }
      }.toMap

      val metadataByProvider = providerRows.map { case (providerId, row) =>
        val provider = providerId.value
        val regionValues = regionsByProvider.getOrElse(provider, Vector.empty)
        val networkValues = networksCoverageByProvider.getOrElse(
          provider,
          Vector.empty
        )
        if regionValues.size > MaximumListedProviders ||
          networkValues.size > MaximumNetworksPerProvider
        then throw CatalogDataInvalid()
        val coverage = valid(
          ProviderCoverage.from(
            decodeCoverage(row.regionCoverageKind, regionValues)(regionId),
            decodeCoverage(row.networkCoverageKind, networkValues)(networkId)
          )
        )
        val providerDatasets = datasetsByProvider.getOrElse(
          providerId,
          Vector.empty
        )
        if providerDatasets.size > MaximumDatasetsPerProvider then
          throw CatalogDataInvalid()
        val datasets = providerDatasets.map { dataset =>
          val companionIds = companionsByDataset
            .getOrElse((provider, dataset.id.value), Vector.empty)
            .map(value => valid(DatasetId.from(providerId, value)))
          DatasetDescriptor
            .from(
              dataset.id,
              dataset.name,
              dataset.format,
              dataset.timeZone,
              companionIds.toSet
            )
            .fold(_ => throw CatalogDataInvalid(), identity)
        }
        val providerFeeds = feedsByProvider.getOrElse(providerId, Vector.empty)
        if providerFeeds.size > MaximumFeedsPerProvider then
          throw CatalogDataInvalid()
        val feeds = providerFeeds.map { feed =>
          val scopeValues = scopesByFeed.getOrElse(
            providerId -> feed.id,
            Vector.empty
          )
          if scopeValues.size > MaximumScopesPerFeed then
            throw CatalogDataInvalid()
          val scopes = scopeValues.map { scope =>
            val namespace = scope.namespaceKind match
              case "dataset" =>
                valid(DatasetId.from(providerId, scope.namespaceValue))
              case "identity_authority" =>
                valid(
                  IdentityAuthorityId.from(providerId, scope.namespaceValue)
                )
              case _ => throw CatalogDataInvalid()
            val scopeKey = (provider, feed.id.value, scope.scopeId)
            val datasetIds = scopeDatasets.getOrElse(scopeKey, Vector.empty)
            val roles = scopeRoles.getOrElse(scopeKey, Vector.empty)
            if datasetIds.size > MaximumDatasetsPerScope || roles.size > 7 then
              throw CatalogDataInvalid()
            valid(
              FeedIdentityScope.from(
                namespace,
                datasetIds.toSet,
                roles.toSet
              )
            )
          }
          val declarations = capabilitiesByFeed.getOrElse(
            providerId -> feed.id,
            Vector.empty
          )
          FeedDescriptor
            .from(
              feed.id,
              feed.kind,
              feed.format,
              scopes,
              declarations,
              feed.semantics
            )
            .fold(_ => throw CatalogDataInvalid(), identity)
        }
        val metadata = ProviderMetadata
          .from(
            providerId,
            row.name,
            coverage,
            datasets,
            feeds,
            decodeCertification(row.certification),
            decodeOperationalState(row.operationalState)
          )
          .fold(_ => throw CatalogDataInvalid(), identity)
        providerId -> metadata
      }.toMap
      val networkRows = rows(
        s"""SELECT bounded.provider_id, network.network_id, network.name
           |FROM (
           |  SELECT provider_id, network_id,
           |    row_number() OVER (PARTITION BY provider_id ORDER BY network_id) AS ordinal
           |  FROM toolycity.catalog_provider_network
           |  WHERE provider_id IN ($providerPlaceholders)
           |) AS bounded
           |JOIN toolycity.catalog_network AS network USING (network_id)
           |WHERE bounded.ordinal <= ?
           |ORDER BY bounded.provider_id, network.network_id""".stripMargin
      ) { statement =>
        bindProviders(statement)
        statement.setInt(
          providerValues.size + 1,
          MaximumNetworksPerProvider + 1
        )
      } { result =>
        val providerId = validProviderId(result.getString(1))
        val network = valid(
          Network.from(
            valid(networkId(result.getString(2))),
            optional(result, 3)
          )
        )
        providerId -> network
      }
      val networksByProvider =
        grouped(networkRows)(_._1).view.mapValues(_.map(_._2)).toMap
      if networksByProvider.values.exists(_.size > MaximumNetworksPerProvider)
      then throw CatalogDataInvalid()
      val networkIds = networkRows.map(_._2.id.value).distinct
      val cityRows =
        if networkIds.isEmpty then Vector.empty
        else
          val networkPlaceholders = networkIds.map(_ => "?").mkString(",")
          rows(
            s"""SELECT membership.network_id, city.city_id, city.region_id,
               |  city.name
               |FROM toolycity.catalog_network_city AS membership
               |JOIN toolycity.catalog_city AS city USING (city_id)
               |WHERE membership.network_id IN ($networkPlaceholders)
               |ORDER BY membership.network_id, city.city_id LIMIT ?""".stripMargin
          ) { statement =>
            networkIds.zipWithIndex.foreach { case (value, index) =>
              statement.setString(index + 1, value)
            }
            statement.setInt(networkIds.size + 1, MaximumListedCities + 1)
          } { result =>
            val network = valid(networkId(result.getString(1)))
            val region = valid(regionId(result.getString(3)))
            val city = valid(
              City.from(
                valid(cityId(result.getString(2))),
                region,
                optional(result, 4)
              )
            )
            network -> city
          }
      if cityRows.size > MaximumListedCities then throw CatalogDataInvalid()
      val citiesByNetwork =
        grouped(cityRows)(_._1).view.mapValues(_.map(_._2)).toMap
      if citiesByNetwork.values.exists(_.size > MaximumCitiesPerNetwork) then
        throw CatalogDataInvalid()

      var cityCount = 0
      val snapshots = providerRows.map { case (providerId, _) =>
        val networks = networksByProvider.getOrElse(providerId, Vector.empty)
        val providerCities = networks.map { network =>
          val cities = citiesByNetwork.getOrElse(network.id, Vector.empty)
          cityCount += cities.size
          if cityCount > MaximumListedCities then throw CatalogDataInvalid()
          network.id -> cities
        }.toMap
        ProviderCatalogSnapshot(
          metadataByProvider.getOrElse(providerId, throw CatalogDataInvalid()),
          networks,
          providerCities
        )
      }
      ProviderCatalogSnapshotRead(snapshots, queryCount)

  private def boundedNetworksForProvider(
      connection: Connection,
      id: ProviderId
  ): Vector[Network] =
    val networks = query(
      connection,
      """SELECT network.network_id, network.name
        |FROM toolycity.catalog_provider_network AS membership
        |JOIN toolycity.catalog_network AS network USING (network_id)
        |WHERE membership.provider_id = ? ORDER BY network.network_id LIMIT ?""".stripMargin
    ) { statement =>
      statement.setString(1, id.value)
      statement.setInt(2, MaximumNetworksPerProvider + 1)
    } { result =>
      valid(
        Network.from(
          valid(networkId(result.getString(1))),
          optional(result, 2)
        )
      )
    }
    if networks.size > MaximumNetworksPerProvider then
      throw CatalogDataInvalid()
    networks

  private def boundedCitiesInNetwork(
      connection: Connection,
      id: NetworkId
  ): Vector[City] =
    val cities = query(
      connection,
      """SELECT city.city_id, city.region_id, city.name
        |FROM toolycity.catalog_network_city AS membership
        |JOIN toolycity.catalog_city AS city USING (city_id)
        |WHERE membership.network_id = ? ORDER BY city.city_id LIMIT ?""".stripMargin
    ) { statement =>
      statement.setString(1, id.value)
      statement.setInt(2, MaximumCitiesPerNetwork + 1)
    } { result =>
      valid(
        City.from(
          valid(cityId(result.getString(1))),
          valid(regionId(result.getString(2))),
          optional(result, 3)
        )
      )
    }
    if cities.size > MaximumCitiesPerNetwork then throw CatalogDataInvalid()
    cities

  def reauthorizeRealtimeSnapshot(
      snapshot: FeedSnapshot[?]
  ): IO[Either[DomainError, FeedSnapshot[?]]] =
    if snapshot == null || snapshot.scope == null then
      IO.pure(Left(InvalidFeedSnapshot("snapshot must be present")))
    else
      providerMetadata(snapshot.scope.datasetId.providerId).map {
        case Some(metadata) => FeedSnapshot.reauthorize(snapshot, metadata)
        case None           =>
          Left(RequestNotAdmitted(RequestAdmissionProblem.InvalidScope))
      }

  def providerMetadata(
      connection: Connection,
      providerId: ProviderId
  ): Option[ProviderMetadata] = readProviderMetadata(connection, providerId)

  private def insertProviderMetadata(
      connection: Connection,
      metadata: ProviderMetadata
  ): Unit =
    val identityCapacityAvailable = query(
      connection,
      "SELECT to_regclass('toolycity.realtime_vehicle_identity_capacity') IS NOT NULL"
    )(_ => ())(_.getBoolean(1)).headOption.getOrElse(false)
    val provider = metadata.providerId.value
    val regionCoverage = coverageParts(metadata.coverage.regions)(_.value)
    val networkCoverage = coverageParts(metadata.coverage.networks)(_.value)
    execute(
      connection,
      """INSERT INTO toolycity.catalog_provider
        |  (provider_id, name, certification, operational_state, region_coverage_kind, network_coverage_kind)
        |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      setOptionalString(statement, 2, metadata.name)
      statement.setString(3, encodeCertification(metadata.certification))
      statement.setString(4, encodeOperationalState(metadata.operationalState))
      statement.setString(5, regionCoverage.kind)
      statement.setString(6, networkCoverage.kind)
    }
    if identityCapacityAvailable then
      execute(
        connection,
        """INSERT INTO toolycity.realtime_vehicle_identity_capacity
          |  (capacity_scope, provider_id, retained_identities)
          |VALUES ('provider', ?, 0)
          |ON CONFLICT ON CONSTRAINT realtime_vehicle_identity_capacity_scope_unique
          |DO NOTHING""".stripMargin
      )(_.setString(1, provider))

    insertStrings(
      connection,
      "INSERT INTO toolycity.catalog_provider_region_coverage (provider_id, region_id) VALUES (?, ?)",
      regionCoverage.values
    ) { (statement, value) =>
      statement.setString(1, provider)
      statement.setString(2, value)
    }
    insertStrings(
      connection,
      "INSERT INTO toolycity.catalog_provider_network_coverage (provider_id, network_id) VALUES (?, ?)",
      networkCoverage.values
    ) { (statement, value) =>
      statement.setString(1, provider)
      statement.setString(2, value)
    }

    metadata.datasets.sortBy(_.id.value).foreach { dataset =>
      val (format, sourceCode) = encodeSourceFormat(dataset.format)
      execute(
        connection,
        """INSERT INTO toolycity.catalog_dataset
          |  (provider_id, dataset_id, name, source_format, source_format_code, time_zone)
          |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, dataset.id.value)
        setOptionalString(statement, 3, dataset.name)
        statement.setString(4, format)
        setOptionalString(statement, 5, sourceCode)
        setOptionalString(statement, 6, dataset.timeZone.map(_.getId))
      }
    }
    metadata.datasets.sortBy(_.id.value).foreach { dataset =>
      insertStrings(
        connection,
        """INSERT INTO toolycity.catalog_dataset_companion
          |  (provider_id, dataset_id, companion_dataset_id) VALUES (?, ?, ?)""".stripMargin,
        dataset.companionDatasetIds.toVector.map(_.value).sorted
      ) { (statement, companionId) =>
        statement.setString(1, provider)
        statement.setString(2, dataset.id.value)
        statement.setString(3, companionId)
      }
    }

    metadata.feeds.sortBy(_.id.value).foreach { feed =>
      val (kind, kindCode) = encodeFeedKind(feed.kind)
      val (format, formatCode) = encodeSourceFormat(feed.format)
      val (semantics, removalSupport) =
        encodeUpdateSemantics(feed.updateSemantics)
      execute(
        connection,
        """INSERT INTO toolycity.catalog_feed
          |  (provider_id, feed_id, feed_kind, feed_kind_code, source_format, source_format_code,
          |   update_semantics, delta_removal_support)
          |VALUES (?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, feed.id.value)
        statement.setString(3, kind)
        setOptionalString(statement, 4, kindCode)
        statement.setString(5, format)
        setOptionalString(statement, 6, formatCode)
        statement.setString(7, semantics)
        setOptionalString(statement, 8, removalSupport)
      }
      feed.scopes.foreach(scope =>
        insertScope(
          connection,
          provider,
          feed.id.value,
          scope,
          identityCapacityAvailable
        )
      )
      feed.capabilities.foreach(declaration =>
        insertCapability(connection, provider, feed.id.value, declaration)
      )
    }

  private def insertScope(
      connection: Connection,
      provider: String,
      feedId: String,
      scope: FeedIdentityScope,
      identityCapacityAvailable: Boolean
  ): Unit =
    val namespace = scope.namespace
    val (namespaceKind, datasetNamespaceId, authorityNamespaceId) =
      namespace match
        case dataset: DatasetId =>
          ("dataset", Some(dataset.value), None)
        case authority: IdentityAuthorityId =>
          execute(
            connection,
            """INSERT INTO toolycity.catalog_identity_authority (provider_id, authority_id)
              |VALUES (?, ?) ON CONFLICT DO NOTHING""".stripMargin
          ) { statement =>
            statement.setString(1, provider)
            statement.setString(2, authority.value)
          }
          ("identity_authority", None, Some(authority.value))
    val scopeId = insertScopeRow(
      connection,
      provider,
      feedId,
      namespaceKind,
      namespace.value,
      datasetNamespaceId,
      authorityNamespaceId
    )
    if identityCapacityAvailable then
      execute(
        connection,
        """INSERT INTO toolycity.realtime_vehicle_identity_capacity
          |  (capacity_scope, provider_id, namespace_kind, namespace_value,
          |   retained_identities)
          |VALUES ('namespace', ?, ?, ?, 0)
          |ON CONFLICT ON CONSTRAINT realtime_vehicle_identity_capacity_scope_unique
          |DO NOTHING""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, namespaceKind)
        statement.setString(3, namespace.value)
      }
    insertStrings(
      connection,
      """INSERT INTO toolycity.catalog_feed_identity_scope_dataset
        |  (provider_id, feed_id, scope_id, namespace_kind, namespace_value, dataset_id)
        |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
      scope.datasetIds.toVector.map(_.value).sorted
    ) { (statement, datasetId) =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setLong(3, scopeId)
      statement.setString(4, namespaceKind)
      statement.setString(5, namespace.value)
      statement.setString(6, datasetId)
    }
    insertStrings(
      connection,
      """INSERT INTO toolycity.catalog_feed_identity_scope_role
        |  (provider_id, feed_id, scope_id, reference_role) VALUES (?, ?, ?, ?)""".stripMargin,
      scope.referenceRoles.toVector.map(encodeReferenceRole).sorted
    ) { (statement, role) =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setLong(3, scopeId)
      statement.setString(4, role)
    }

  private def insertScopeRow(
      connection: Connection,
      provider: String,
      feedId: String,
      namespaceKind: String,
      namespaceValue: String,
      datasetNamespaceId: Option[String],
      authorityNamespaceId: Option[String]
  ): Long =
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO toolycity.catalog_feed_identity_scope
          |  (provider_id, feed_id, namespace_kind, namespace_value, dataset_namespace_id, authority_namespace_id)
          |VALUES (?, ?, ?, ?, ?, ?) RETURNING scope_id""".stripMargin
      )
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setString(3, namespaceKind)
      statement.setString(4, namespaceValue)
      setOptionalString(statement, 5, datasetNamespaceId)
      setOptionalString(statement, 6, authorityNamespaceId)
      Using.resource(statement.executeQuery()) { result =>
        if result.next() then result.getLong(1)
        else throw CatalogDataInvalid()
      }
    }

  private def insertCapability(
      connection: Connection,
      provider: String,
      feedId: String,
      declaration: CapabilityDeclaration
  ): Unit =
    val regions = coverageParts(declaration.regions)(_.value)
    val modes = modeCoverageParts(declaration.modes)
    execute(
      connection,
      """INSERT INTO toolycity.catalog_feed_capability
        |  (provider_id, feed_id, capability, support, region_coverage_kind, mode_coverage_kind)
        |VALUES (?, ?, ?, ?, ?, ?)""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setString(3, encodeCapability(declaration.capability))
      statement.setString(4, encodeCapabilitySupport(declaration.support))
      statement.setString(5, regions.kind)
      statement.setString(6, modes.kind)
    }
    insertStrings(
      connection,
      """INSERT INTO toolycity.catalog_feed_capability_region
        |  (provider_id, feed_id, capability, region_id) VALUES (?, ?, ?, ?)""".stripMargin,
      regions.values
    ) { (statement, regionId) =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setString(3, encodeCapability(declaration.capability))
      statement.setString(4, regionId)
    }
    insertPairs(
      connection,
      """INSERT INTO toolycity.catalog_feed_capability_mode
        |  (provider_id, feed_id, capability, mode, mode_source_code) VALUES (?, ?, ?, ?, ?)""".stripMargin,
      modes.values
    ) { (statement, mode) =>
      statement.setString(1, provider)
      statement.setString(2, feedId)
      statement.setString(3, encodeCapability(declaration.capability))
      statement.setString(4, mode._1)
      setOptionalString(statement, 5, mode._2)
    }

  private def readProviderMetadata(
      connection: Connection,
      providerId: ProviderId
  ): Option[ProviderMetadata] =
    val provider = providerId.value
    query(
      connection,
      """SELECT name, certification, operational_state, region_coverage_kind, network_coverage_kind
        |FROM toolycity.catalog_provider WHERE provider_id = ?""".stripMargin
    )(_.setString(1, provider)) { result =>
      ProviderRow(
        optional(result, 1),
        result.getString(2),
        result.getString(3),
        result.getString(4),
        result.getString(5)
      )
    }.headOption.map { row =>
      val regions = readStrings(
        connection,
        "SELECT region_id FROM toolycity.catalog_provider_region_coverage WHERE provider_id = ? ORDER BY region_id",
        provider
      )
      val networks = readStrings(
        connection,
        "SELECT network_id FROM toolycity.catalog_provider_network_coverage WHERE provider_id = ? ORDER BY network_id",
        provider
      )
      val coverage = valid(
        ProviderCoverage.from(
          decodeCoverage(row.regionCoverageKind, regions)(regionId),
          decodeCoverage(row.networkCoverageKind, networks)(networkId)
        )
      )
      val datasets = query(
        connection,
        """SELECT dataset_id, name, source_format, source_format_code, time_zone
          |FROM toolycity.catalog_dataset WHERE provider_id = ? ORDER BY dataset_id""".stripMargin
      )(_.setString(1, provider)) { result =>
        val datasetId = valid(DatasetId.from(providerId, result.getString(1)))
        val companionIds = query(
          connection,
          """SELECT companion_dataset_id FROM toolycity.catalog_dataset_companion
            |WHERE provider_id = ? AND dataset_id = ? ORDER BY companion_dataset_id""".stripMargin
        ) { statement =>
          statement.setString(1, provider)
          statement.setString(2, datasetId.value)
        }(rows => valid(DatasetId.from(providerId, rows.getString(1))))
        val zone = optional(result, 5).map(value =>
          try ZoneId.of(value)
          catch
            case _: java.time.DateTimeException => throw CatalogDataInvalid()
        )
        valid(
          DatasetDescriptor.from(
            datasetId,
            optional(result, 2),
            decodeSourceFormat(result.getString(3), optional(result, 4)),
            zone,
            companionIds.toSet
          )
        )
      }
      val feeds = query(
        connection,
        """SELECT feed_id, feed_kind, feed_kind_code, source_format, source_format_code,
          |update_semantics, delta_removal_support
          |FROM toolycity.catalog_feed WHERE provider_id = ? ORDER BY feed_id""".stripMargin
      )(_.setString(1, provider)) { result =>
        val feedId = valid(FeedId.from(providerId, result.getString(1)))
        val scopes = readScopes(connection, provider, feedId)
        val capabilities = readCapabilities(connection, provider, feedId)
        valid(
          FeedDescriptor.from(
            feedId,
            decodeFeedKind(result.getString(2), optional(result, 3)),
            decodeSourceFormat(result.getString(4), optional(result, 5)),
            scopes,
            capabilities,
            decodeUpdateSemantics(result.getString(6), optional(result, 7))
          )
        )
      }
      valid(
        ProviderMetadata.from(
          providerId,
          row.name,
          coverage,
          datasets,
          feeds,
          decodeCertification(row.certification),
          decodeOperationalState(row.operationalState)
        )
      )
    }

  private def readScopes(
      connection: Connection,
      provider: String,
      feedId: FeedId
  ): Vector[FeedIdentityScope] =
    query(
      connection,
      """SELECT scope_id, namespace_kind, namespace_value
        |FROM toolycity.catalog_feed_identity_scope
        |WHERE provider_id = ? AND feed_id = ? ORDER BY scope_id""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, feedId.value)
    } { result =>
      val scopeId = result.getLong(1)
      val namespace = result.getString(2) match
        case "dataset" =>
          valid(DatasetId.from(validProviderId(provider), result.getString(3)))
        case "identity_authority" =>
          valid(
            IdentityAuthorityId.from(
              validProviderId(provider),
              result.getString(3)
            )
          )
        case _ => throw CatalogDataInvalid()
      val datasetIds = query(
        connection,
        """SELECT dataset_id FROM toolycity.catalog_feed_identity_scope_dataset
          |WHERE provider_id = ? AND feed_id = ? AND scope_id = ? ORDER BY dataset_id""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, feedId.value)
        statement.setLong(3, scopeId)
      }(result =>
        valid(DatasetId.from(validProviderId(provider), result.getString(1)))
      )
      val roles = query(
        connection,
        """SELECT reference_role FROM toolycity.catalog_feed_identity_scope_role
          |WHERE provider_id = ? AND feed_id = ? AND scope_id = ? ORDER BY reference_role""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, feedId.value)
        statement.setLong(3, scopeId)
      }(result => decodeReferenceRole(result.getString(1)))
      valid(FeedIdentityScope.from(namespace, datasetIds.toSet, roles.toSet))
    }

  private def readCapabilities(
      connection: Connection,
      provider: String,
      feedId: FeedId
  ): Vector[CapabilityDeclaration] =
    query(
      connection,
      """SELECT capability, support, region_coverage_kind, mode_coverage_kind
        |FROM toolycity.catalog_feed_capability
        |WHERE provider_id = ? AND feed_id = ? ORDER BY capability""".stripMargin
    ) { statement =>
      statement.setString(1, provider)
      statement.setString(2, feedId.value)
    } { result =>
      val capabilityCode = result.getString(1)
      val capability = decodeCapability(capabilityCode)
      val regionValues = query(
        connection,
        """SELECT region_id FROM toolycity.catalog_feed_capability_region
          |WHERE provider_id = ? AND feed_id = ? AND capability = ? ORDER BY region_id""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, feedId.value)
        statement.setString(3, capabilityCode)
      }(result => result.getString(1))
      val modeValues = query(
        connection,
        """SELECT mode, mode_source_code FROM toolycity.catalog_feed_capability_mode
          |WHERE provider_id = ? AND feed_id = ? AND capability = ? ORDER BY mode, mode_source_code""".stripMargin
      ) { statement =>
        statement.setString(1, provider)
        statement.setString(2, feedId.value)
        statement.setString(3, capabilityCode)
      }(result => (result.getString(1), optional(result, 2)))
      valid(
        CapabilityDeclaration.from(
          capability,
          decodeCapabilitySupport(result.getString(2)),
          decodeCoverage(result.getString(3), regionValues)(regionId),
          decodeModeCoverage(result.getString(4), modeValues)
        )
      )
    }

  private def readStrings(
      connection: Connection,
      sql: String,
      value: String
  ): Vector[String] =
    query(connection, sql)(_.setString(1, value))(_.getString(1))

  private def insertStrings(
      connection: Connection,
      sql: String,
      values: Vector[String]
  )(bind: (PreparedStatement, String) => Unit): Unit =
    if values.nonEmpty then
      Using.resource(connection.prepareStatement(sql)) { statement =>
        values.foreach { value =>
          bind(statement, value)
          statement.addBatch()
        }
        statement.executeBatch()
        ()
      }

  private def insertPairs[A, B](
      connection: Connection,
      sql: String,
      values: Vector[(A, B)]
  )(bind: (PreparedStatement, (A, B)) => Unit): Unit =
    if values.nonEmpty then
      Using.resource(connection.prepareStatement(sql)) { statement =>
        values.foreach { value =>
          bind(statement, value)
          statement.addBatch()
        }
        statement.executeBatch()
        ()
      }

  private def execute(
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit): Unit =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
      ()
    }

  private def query[A](
      connection: Connection,
      sql: String
  )(bind: PreparedStatement => Unit)(read: ResultSet => A): Vector[A] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      val values = Vector.newBuilder[A]
      while result.next() do values += read(result)
      values.result()
    }.get

  private def optional(result: ResultSet, column: Int): Option[String] =
    Option(result.getString(column))

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit =
    value match
      case Some(text) => statement.setString(index, text)
      case None       => statement.setNull(index, Types.VARCHAR)

  private def coverageParts[A](
      coverage: DeclaredCoverage[A]
  )(encode: A => String): CoverageParts[String] =
    coverage match
      case DeclaredCoverage.ProviderWide =>
        CoverageParts("provider_wide", Vector.empty)
      case DeclaredCoverage.Unspecified =>
        CoverageParts("unspecified", Vector.empty)
      case subset: DeclaredCoverage.Subset[?] =>
        val values = subset.values
          .asInstanceOf[Set[A]]
          .iterator
          .map(encode)
          .toVector
          .sorted
        CoverageParts("subset", values)

  private def modeCoverageParts(
      coverage: DeclaredCoverage[TransportMode]
  ): CoverageParts[(String, Option[String])] =
    coverage match
      case DeclaredCoverage.ProviderWide =>
        CoverageParts("provider_wide", Vector.empty)
      case DeclaredCoverage.Unspecified =>
        CoverageParts("unspecified", Vector.empty)
      case subset: DeclaredCoverage.Subset[?] =>
        val values = subset.values
          .asInstanceOf[Set[TransportMode]]
          .iterator
          .map(encodeTransportMode)
          .toVector
          .sortBy((code, sourceCode) => (code, sourceCode.getOrElse("")))
        CoverageParts("subset", values)

  private def decodeCoverage[A](
      kind: String,
      values: Vector[String]
  )(decode: String => Either[DomainError, A]): DeclaredCoverage[A] =
    kind match
      case "provider_wide" if values.isEmpty => DeclaredCoverage.ProviderWide
      case "unspecified" if values.isEmpty   => DeclaredCoverage.Unspecified
      case "subset" if values.nonEmpty       =>
        valid(DeclaredCoverage.subset(values.map(decode).map(valid).toSet))
      case _ => throw CatalogDataInvalid()

  private def decodeModeCoverage(
      kind: String,
      values: Vector[(String, Option[String])]
  ): DeclaredCoverage[TransportMode] =
    kind match
      case "provider_wide" if values.isEmpty => DeclaredCoverage.ProviderWide
      case "unspecified" if values.isEmpty   => DeclaredCoverage.Unspecified
      case "subset" if values.nonEmpty       =>
        val decoded = values.map { case (code, sourceCode) =>
          decodeTransportMode(code, sourceCode)._1
        }
        valid(DeclaredCoverage.subset(decoded.toSet))
      case _ => throw CatalogDataInvalid()

  private def regionId(value: String): Either[DomainError, RegionId] =
    RegionId.from(value)

  private def cityId(value: String): Either[DomainError, CityId] =
    CityId.from(value)

  private def networkId(value: String): Either[DomainError, NetworkId] =
    NetworkId.from(value)

  private def validProviderId(value: String): ProviderId =
    valid(ProviderId.from(value))

  private def encodeCertification(value: ProviderCertification): String =
    value match
      case ProviderCertification.Proposed => "proposed"
      case ProviderCertification.Verified => "verified"
      case ProviderCertification.Rejected => "rejected"

  private def decodeCertification(value: String): ProviderCertification =
    value match
      case "proposed" => ProviderCertification.Proposed
      case "verified" => ProviderCertification.Verified
      case "rejected" => ProviderCertification.Rejected
      case _          => throw CatalogDataInvalid()

  private def encodeOperationalState(value: ProviderOperationalState): String =
    value match
      case ProviderOperationalState.NotMeasured => "not_measured"
      case ProviderOperationalState.Healthy     => "healthy"
      case ProviderOperationalState.Degraded    => "degraded"
      case ProviderOperationalState.Unavailable => "unavailable"
      case ProviderOperationalState.Disabled    => "disabled"

  private def decodeOperationalState(value: String): ProviderOperationalState =
    value match
      case "not_measured" => ProviderOperationalState.NotMeasured
      case "healthy"      => ProviderOperationalState.Healthy
      case "degraded"     => ProviderOperationalState.Degraded
      case "unavailable"  => ProviderOperationalState.Unavailable
      case "disabled"     => ProviderOperationalState.Disabled
      case _              => throw CatalogDataInvalid()

  private def encodeSourceFormat(
      value: SourceFormat
  ): (String, Option[String]) =
    value match
      case SourceFormat.GtfsSchedule => ("gtfs_schedule", None)
      case SourceFormat.GtfsRealtime => ("gtfs_realtime", None)
      case SourceFormat.Json         => ("json", None)
      case SourceFormat.Other(code)  => ("other", Some(code))
      case SourceFormat.Unknown      => ("unknown", None)

  private def decodeSourceFormat(
      code: String,
      sourceCode: Option[String]
  ): SourceFormat =
    (code, sourceCode) match
      case ("gtfs_schedule", None) => SourceFormat.GtfsSchedule
      case ("gtfs_realtime", None) => SourceFormat.GtfsRealtime
      case ("json", None)          => SourceFormat.Json
      case ("other", Some(value))  => SourceFormat.Other(value)
      case ("unknown", None)       => SourceFormat.Unknown
      case _                       => throw CatalogDataInvalid()

  private def encodeFeedKind(value: FeedKind): (String, Option[String]) =
    value match
      case FeedKind.StaticSchedule   => ("static_schedule", None)
      case FeedKind.VehiclePositions => ("vehicle_positions", None)
      case FeedKind.TripUpdates      => ("trip_updates", None)
      case FeedKind.ServiceAlerts    => ("service_alerts", None)
      case FeedKind.CombinedRealtime => ("combined_realtime", None)
      case FeedKind.StopDepartures   => ("stop_departures", None)
      case FeedKind.VehicleOccupancy => ("vehicle_occupancy", None)
      case FeedKind.Other(code)      => ("other", Some(code))

  private def decodeFeedKind(
      code: String,
      sourceCode: Option[String]
  ): FeedKind =
    (code, sourceCode) match
      case ("static_schedule", None)   => FeedKind.StaticSchedule
      case ("vehicle_positions", None) => FeedKind.VehiclePositions
      case ("trip_updates", None)      => FeedKind.TripUpdates
      case ("service_alerts", None)    => FeedKind.ServiceAlerts
      case ("combined_realtime", None) => FeedKind.CombinedRealtime
      case ("stop_departures", None)   => FeedKind.StopDepartures
      case ("vehicle_occupancy", None) => FeedKind.VehicleOccupancy
      case ("other", Some(value))      => FeedKind.Other(value)
      case _                           => throw CatalogDataInvalid()

  private def encodeUpdateSemantics(
      value: FeedUpdateSemantics
  ): (String, Option[String]) =
    value match
      case FeedUpdateSemantics.FullOnly            => ("full_only", None)
      case FeedUpdateSemantics.DeltaOnly(removals) =>
        ("delta_only", Some(encodeRemovalSupport(removals)))
      case FeedUpdateSemantics.FullAndDelta(removals) =>
        ("full_and_delta", Some(encodeRemovalSupport(removals)))
      case FeedUpdateSemantics.Unknown       => ("unknown", None)
      case FeedUpdateSemantics.NotApplicable => ("not_applicable", None)

  private def decodeUpdateSemantics(
      code: String,
      removalSupport: Option[String]
  ): FeedUpdateSemantics =
    (code, removalSupport) match
      case ("full_only", None)         => FeedUpdateSemantics.FullOnly
      case ("delta_only", Some(value)) =>
        FeedUpdateSemantics.DeltaOnly(decodeRemovalSupport(value))
      case ("full_and_delta", Some(value)) =>
        FeedUpdateSemantics.FullAndDelta(decodeRemovalSupport(value))
      case ("unknown", None)        => FeedUpdateSemantics.Unknown
      case ("not_applicable", None) => FeedUpdateSemantics.NotApplicable
      case _                        => throw CatalogDataInvalid()

  private def encodeRemovalSupport(value: DeltaRemovalSupport): String =
    value match
      case DeltaRemovalSupport.Supported   => "supported"
      case DeltaRemovalSupport.Unsupported => "unsupported"
      case DeltaRemovalSupport.Unknown     => "unknown"

  private def decodeRemovalSupport(value: String): DeltaRemovalSupport =
    value match
      case "supported"   => DeltaRemovalSupport.Supported
      case "unsupported" => DeltaRemovalSupport.Unsupported
      case "unknown"     => DeltaRemovalSupport.Unknown
      case _             => throw CatalogDataInvalid()

  private def encodeReferenceRole(value: SourceReferenceRole): String =
    value match
      case SourceReferenceRole.Agency    => "agency"
      case SourceReferenceRole.Alert     => "alert"
      case SourceReferenceRole.Direction => "direction"
      case SourceReferenceRole.Route     => "route"
      case SourceReferenceRole.Stop      => "stop"
      case SourceReferenceRole.Trip      => "trip"
      case SourceReferenceRole.Vehicle   => "vehicle"

  private def decodeReferenceRole(value: String): SourceReferenceRole =
    value match
      case "agency"    => SourceReferenceRole.Agency
      case "alert"     => SourceReferenceRole.Alert
      case "direction" => SourceReferenceRole.Direction
      case "route"     => SourceReferenceRole.Route
      case "stop"      => SourceReferenceRole.Stop
      case "trip"      => SourceReferenceRole.Trip
      case "vehicle"   => SourceReferenceRole.Vehicle
      case _           => throw CatalogDataInvalid()

  private def encodeCapability(value: TransitCapability): String =
    value match
      case TransitCapability.StaticSchedule   => "static_schedule"
      case TransitCapability.VehiclePositions => "vehicle_positions"
      case TransitCapability.TripUpdates      => "trip_updates"
      case TransitCapability.ServiceAlerts    => "service_alerts"
      case TransitCapability.RouteGeometry    => "route_geometry"
      case TransitCapability.StopDepartures   => "stop_departures"
      case TransitCapability.VehicleOccupancy => "vehicle_occupancy"

  private def decodeCapability(value: String): TransitCapability =
    value match
      case "static_schedule"   => TransitCapability.StaticSchedule
      case "vehicle_positions" => TransitCapability.VehiclePositions
      case "trip_updates"      => TransitCapability.TripUpdates
      case "service_alerts"    => TransitCapability.ServiceAlerts
      case "route_geometry"    => TransitCapability.RouteGeometry
      case "stop_departures"   => TransitCapability.StopDepartures
      case "vehicle_occupancy" => TransitCapability.VehicleOccupancy
      case _                   => throw CatalogDataInvalid()

  private def encodeCapabilitySupport(value: CapabilitySupport): String =
    value match
      case CapabilitySupport.Supported   => "supported"
      case CapabilitySupport.Unsupported => "unsupported"
      case CapabilitySupport.Unknown     => "unknown"

  private def decodeCapabilitySupport(value: String): CapabilitySupport =
    value match
      case "supported"   => CapabilitySupport.Supported
      case "unsupported" => CapabilitySupport.Unsupported
      case "unknown"     => CapabilitySupport.Unknown
      case _             => throw CatalogDataInvalid()

  private def encodeTransportMode(
      value: TransportMode
  ): (String, Option[String]) =
    value match
      case TransportMode.Tram        => ("tram", None)
      case TransportMode.Metro       => ("metro", None)
      case TransportMode.Rail        => ("rail", None)
      case TransportMode.Bus         => ("bus", None)
      case TransportMode.Ferry       => ("ferry", None)
      case TransportMode.CableCar    => ("cable_car", None)
      case TransportMode.Gondola     => ("gondola", None)
      case TransportMode.Funicular   => ("funicular", None)
      case TransportMode.Trolleybus  => ("trolleybus", None)
      case TransportMode.Other(code) => ("other", Some(code))
      case TransportMode.Unknown     => ("unknown", None)

  private def decodeTransportMode(
      code: String,
      sourceCode: Option[String]
  ): (TransportMode, Option[String]) =
    val mode = (code, sourceCode) match
      case ("tram", None)         => TransportMode.Tram
      case ("metro", None)        => TransportMode.Metro
      case ("rail", None)         => TransportMode.Rail
      case ("bus", None)          => TransportMode.Bus
      case ("ferry", None)        => TransportMode.Ferry
      case ("cable_car", None)    => TransportMode.CableCar
      case ("gondola", None)      => TransportMode.Gondola
      case ("funicular", None)    => TransportMode.Funicular
      case ("trolleybus", None)   => TransportMode.Trolleybus
      case ("other", Some(value)) => TransportMode.Other(value)
      case ("unknown", None)      => TransportMode.Unknown
      case _                      => throw CatalogDataInvalid()
    (mode, sourceCode)

  private def valid[A](result: Either[DomainError, A]): A =
    result.fold(_ => throw CatalogDataInvalid(), identity)

private final case class CoverageParts[A](kind: String, values: Vector[A])

private final case class ProviderRow(
    name: Option[String],
    certification: String,
    operationalState: String,
    regionCoverageKind: String,
    networkCoverageKind: String
)

private final case class CatalogDataInvalid()
    extends IllegalStateException("Stored catalog data violates its contract")

object CatalogRepository:
  def apply(transactions: JdbcTransactionRunner): CatalogRepository =
    new CatalogRepository(transactions)
