package toolycity

import cats.effect.IO
import java.sql.Connection
import java.time.ZoneId
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.{PersistenceError, PersistenceFailureKind}
import toolycity.provider.ScheduleRequest
import toolycity.provider.krakow.{KrakowFeedKind, KrakowProviderCatalog}

class CatalogPersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test("catalog identity and provider metadata round trip through PostgreSQL") {
    IntegrationServices.postgres.use { fixture =>
      val regionId = right(RegionId.from("region-01"))
      val cityId = right(CityId.from("city-01"))
      val networkId = right(NetworkId.from("network-01"))
      val region = right(Region.from(regionId, Some("Region")))
      val city = right(City.from(cityId, regionId, Some("City")))
      val network = right(Network.from(networkId, Some("Network")))
      val providerId = right(ProviderId.from("Provider-A"))
      val secondProviderId = right(ProviderId.from("provider-a"))
      val datasetId = right(DatasetId.from(providerId, "Dataset.007"))
      val companionId = right(DatasetId.from(providerId, "companion"))
      val caseVariantId = right(DatasetId.from(providerId, "dataset.007"))
      val composedUnicodeId = right(DatasetId.from(providerId, "Caf\u00e9"))
      val decomposedUnicodeId = right(DatasetId.from(providerId, "Cafe\u0301"))
      val sameDatasetOtherProvider = right(
        DatasetId.from(secondProviderId, datasetId.value)
      )
      val otherProviderOnlyDataset = right(
        DatasetId.from(secondProviderId, "Only-Provider-B")
      )
      val metadata = providerMetadata(providerId, regionId, networkId)
      val secondMetadata = right(
        ProviderMetadata.from(
          secondProviderId,
          None,
          right(
            ProviderCoverage.from(
              DeclaredCoverage.ProviderWide,
              DeclaredCoverage.ProviderWide
            )
          ),
          Vector(
            right(
              DatasetDescriptor.from(
                sameDatasetOtherProvider,
                None,
                SourceFormat.GtfsSchedule,
                None,
                Set(otherProviderOnlyDataset)
              )
            ),
            right(
              DatasetDescriptor.from(
                otherProviderOnlyDataset,
                None,
                SourceFormat.Json,
                None,
                Set.empty
              )
            )
          ),
          Vector.empty,
          ProviderCertification.Proposed,
          ProviderOperationalState.NotMeasured
        )
      )
      val expected = Map(
        "Dataset.007" -> datasetId,
        "companion" -> companionId,
        "dataset.007" -> caseVariantId,
        "Caf\u00e9" -> composedUnicodeId,
        "Cafe\u0301" -> decomposedUnicodeId
      )
      val target = fixture.database.target
      val migrate = IntegrationServices.migrate(fixture)

      for
        _ <- migrate
        _ <- Database.resource(fixture.database).use { database =>
          val catalog = database.catalog
          for
            _ <- database.transaction { connection =>
              catalog.putRegion(connection, region)
              catalog.putCity(connection, city)
              catalog.putNetwork(connection, network)
              catalog.linkNetworkCity(
                connection,
                right(NetworkCity.from(networkId, cityId))
              )
              catalog.registerProviderMetadata(connection, metadata)
              catalog.linkProviderNetwork(
                connection,
                right(ProviderNetwork.from(providerId, networkId))
              )
              catalog.registerProviderMetadata(connection, secondMetadata)
            }
            stored <- catalog.providerMetadata(providerId)
            _ = assert(stored.nonEmpty)
            value = stored.get
            _ = assertEquals(value.providerId, providerId)
            _ = assertEquals(value.name, Some("Provider A"))
            _ = assertEquals(
              value.certification,
              ProviderCertification.Proposed
            )
            _ = assertEquals(
              value.operationalState,
              ProviderOperationalState.Degraded
            )
            _ = assertEquals(
              coverageValues(value.coverage.regions)(_.value),
              Set("region-01")
            )
            _ = assertEquals(
              coverageValues(value.coverage.networks)(_.value),
              Set("network-01")
            )
            _ = assertEquals(
              value.datasets.map(_.id.value).toSet,
              expected.keySet ++ Set("schedule")
            )
            _ = assertEquals(
              value.datasets.find(_.id == datasetId).flatMap(_.timeZone),
              Some(ZoneId.of("Europe/Warsaw"))
            )
            _ = assertEquals(
              value.datasets.find(_.id == datasetId).map(_.format),
              Some(SourceFormat.Other("CITY-A"))
            )
            _ = assertEquals(
              value.datasets.find(_.id.value == "schedule").map(_.format),
              Some(SourceFormat.Unknown)
            )
            feed = value.feeds.find(_.id.value == "realtime.007").get
            _ = assertEquals(feed.kind, FeedKind.CombinedRealtime)
            _ = assertEquals(feed.format, SourceFormat.GtfsRealtime)
            _ = assertEquals(
              feed.updateSemantics,
              FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Unknown)
            )
            scopes = feed.scopes
              .map(scope =>
                (scope.namespace, scope.datasetIds, scope.referenceRoles)
              )
              .toSet
            _ = assert(scopes.exists { (namespace, consumerDatasets, roles) =>
              namespace == SourceNamespace.forIdentityAuthority(
                right(IdentityAuthorityId.from(providerId, "Dataset.007"))
              ) && consumerDatasets == Set(datasetId, companionId) &&
              roles == Set(
                SourceReferenceRole.Stop,
                SourceReferenceRole.Vehicle
              )
            })
            _ = assert(scopes.exists { (namespace, consumerDatasets, roles) =>
              namespace == SourceNamespace.forDataset(companionId) &&
              consumerDatasets == Set(datasetId) &&
              roles == Set(SourceReferenceRole.Route, SourceReferenceRole.Trip)
            })
            capability = feed.capabilities
              .find(
                _.capability == TransitCapability.VehiclePositions
              )
              .get
            _ = assertEquals(capability.support, CapabilitySupport.Supported)
            _ = assertEquals(
              coverageValues(capability.regions)(_.value),
              Set("region-01")
            )
            _ = assertEquals(
              coverageValues(capability.modes)(modeCode),
              Set("tram", "other:R\u0100IL")
            )
            unknownCapability = feed.capabilities
              .find(
                _.capability == TransitCapability.TripUpdates
              )
              .get
            _ = assertEquals(
              unknownCapability.support,
              CapabilitySupport.Unknown
            )
            _ = assertEquals(
              unknownCapability.regions,
              DeclaredCoverage.Unspecified
            )
            _ = assertEquals(
              value.feeds.find(_.id.value == "future-feed").map(_.kind),
              Some(FeedKind.Other("City custom feed"))
            )
            _ = assertEquals(
              value.feeds.find(_.id.value == "future-feed").map(_.format),
              Some(SourceFormat.Unknown)
            )
            sameIdentityOtherProvider <- catalog.providerMetadata(
              secondProviderId
            )
            _ = assert(
              sameIdentityOtherProvider
                .exists(_.datasets.exists(_.id == sameDatasetOtherProvider))
            )
            foundRegion <- catalog.findRegion(regionId)
            foundCity <- catalog.findCity(cityId)
            foundNetwork <- catalog.findNetwork(networkId)
            cityMembership <- catalog.citiesInNetwork(networkId)
            providerNetworks <- catalog.networksForProvider(providerId)
            _ = assertEquals(foundRegion.map(_.id), Some(regionId))
            _ = assertEquals(foundCity.map(_.regionId), Some(regionId))
            _ = assertEquals(foundNetwork.map(_.name), Some(Some("Network")))
            _ = assertEquals(cityMembership.map(_.id), Vector(cityId))
            _ = assertEquals(providerNetworks.map(_.id), Vector(networkId))
            exactKeys <- database.transaction { connection =>
              queryLong(
                connection,
                """SELECT count(*) FROM toolycity.catalog_dataset
                  |WHERE provider_id = ? AND dataset_id IN (?, ?)""".stripMargin
              ) { statement =>
                statement.setString(1, providerId.value)
                statement.setString(2, "Dataset.007")
                statement.setString(3, "dataset.007")
              }
            }
            _ = assertEquals(exactKeys, 2L)
            actualCollation <- database.transaction { connection =>
              Using.resource(connection.createStatement()) { statement =>
                Using.resource(
                  statement.executeQuery(
                    """SELECT c.collname
                    |FROM pg_attribute AS a
                    |JOIN pg_collation AS c ON c.oid = a.attcollation
                    |WHERE a.attrelid = 'toolycity.catalog_dataset'::regclass
                    |  AND a.attname = 'dataset_id'""".stripMargin
                  )
                ) { result =>
                  assert(result.next())
                  result.getString(1)
                }
              }
            }
            _ = assertEquals(actualCollation, "C")
            rejectedCrossOwner <- database.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  """INSERT INTO toolycity.catalog_dataset_companion
                    |(provider_id, dataset_id, companion_dataset_id) VALUES (?, ?, ?)""".stripMargin
                )
              ) { statement =>
                statement.setString(1, providerId.value)
                statement.setString(2, datasetId.value)
                statement.setString(3, otherProviderOnlyDataset.value)
                statement.executeUpdate()
              }
            }.attempt
            _ = assertEquals(
              rejectedCrossOwner.left.toOption.collect {
                case error: PersistenceError => error.kind
              },
              Some(PersistenceFailureKind.ConstraintViolation)
            )
          yield ()
        }
      yield ()
    }
  }

  test(
    "catalog snapshot uses bounded coherent reads with shared network membership"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val sharedNetworkId = right(NetworkId.from("catalog-shared-network"))
      val providers = (1 to 5).toVector.map { index =>
        val providerId = right(ProviderId.from(s"catalog-batch-$index"))
        val regionId = right(RegionId.from(s"catalog-region-$index"))
        val networkId = if index <= 2 then sharedNetworkId
        else right(NetworkId.from(s"catalog-network-$index"))
        val cityId = right(CityId.from(s"catalog-city-$index"))
        val region = right(Region.from(regionId, Some(s"Region $index")))
        val network = right(Network.from(networkId, Some(networkId.value)))
        val city = right(City.from(cityId, regionId, Some(s"City $index")))
        (
          providerId,
          region,
          network,
          city,
          providerMetadata(providerId, regionId, networkId)
        )
      }
      val migrate = IntegrationServices.migrate(fixture)

      for
        _ <- migrate
        _ <- Database.resource(fixture.database).use { database =>
          def register(
              connection: Connection,
              provider: (
                  ProviderId,
                  Region,
                  Network,
                  City,
                  ProviderMetadata
              )
          ): Unit =
            val (providerId, region, network, city, metadata) = provider
            database.catalog.putRegion(connection, region)
            database.catalog.putNetwork(connection, network)
            database.catalog.putCity(connection, city)
            database.catalog.linkNetworkCity(
              connection,
              right(NetworkCity.from(network.id, city.id))
            )
            database.catalog.registerProviderMetadata(connection, metadata)
            database.catalog.linkProviderNetwork(
              connection,
              right(ProviderNetwork.from(providerId, network.id))
            )

          for
            _ <- database
              .transaction(connection => register(connection, providers.head))
            firstStarted <- IO.monotonic
            first <- database.catalog.providerCatalogSnapshotsWithQueryCount
            firstFinished <- IO.monotonic
            _ <- database.transaction { connection =>
              providers.tail.foreach(register(connection, _))
            }
            batchStarted <- IO.monotonic
            batch <- database.catalog.providerCatalogSnapshotsWithQueryCount
            batchFinished <- IO.monotonic
            _ <- IO.println(
              s"catalog_snapshot_queries first=${first.queryCount} five=${batch.queryCount} " +
                s"elapsed_ms=${(firstFinished - firstStarted).toMillis},${(batchFinished - batchStarted).toMillis}"
            )
          yield
            assertEquals(first.snapshots.size, 1)
            assertEquals(batch.snapshots.size, 5)
            assertEquals(first.queryCount, batch.queryCount)
            assert(batch.queryCount <= 16)
            assertEquals(
              batch.snapshots.take(2).map(_.networks.map(_.id.value)),
              Vector.fill(2)(Vector(sharedNetworkId.value))
            )
            assertEquals(
              batch.snapshots
                .take(2)
                .map(_.citiesByNetwork(sharedNetworkId).size),
              Vector(2, 2)
            )
        }
      yield ()
    }
  }

  test("catalog read remains on one repeatable snapshot during mutation") {
    IntegrationServices.postgres.use { fixture =>
      val regionId = right(RegionId.from("catalog-consistency-region"))
      val networkId = right(NetworkId.from("catalog-consistency-network"))
      val providerId = right(ProviderId.from("catalog-consistency-provider"))
      val metadata = providerMetadata(providerId, regionId, networkId)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          val afterProviderRows = new CountDownLatch(1)
          val resumeSnapshot = new CountDownLatch(1)
          val read = for
            _ <- database.transaction { connection =>
              database.catalog.putRegion(
                connection,
                right(Region.from(regionId, Some("Original Region")))
              )
              database.catalog.putNetwork(
                connection,
                right(Network.from(networkId, Some("Network")))
              )
              database.catalog.registerProviderMetadata(connection, metadata)
              database.catalog.linkProviderNetwork(
                connection,
                right(ProviderNetwork.from(providerId, networkId))
              )
            }
            readFiber <- database.catalog
              .providerCatalogSnapshotsWithQueryCount(() => {
                afterProviderRows.countDown()
                if !resumeSnapshot.await(10, TimeUnit.SECONDS) then
                  throw new IllegalStateException(
                    "catalog snapshot test did not release its read barrier"
                  )
              })
              .start
            reached <- IO.blocking(
              afterProviderRows.await(10, TimeUnit.SECONDS)
            )
            _ <- IO.raiseUnless(reached)(
              new IllegalStateException(
                "catalog snapshot did not reach its read barrier"
              )
            )
            _ <- Database
              .resource(
                DatabaseConfig(fixture.database.target, fixture.admin, 1)
              )
              .use { adminDatabase =>
                adminDatabase.transaction { connection =>
                  Using.resource(
                    connection.prepareStatement(
                      "UPDATE toolycity.catalog_provider SET name = ? WHERE provider_id = ?"
                    )
                  ) { statement =>
                    statement.setString(1, "Changed Provider")
                    statement.setString(2, providerId.value)
                    assertEquals(statement.executeUpdate(), 1)
                  }
                  Using.resource(
                    connection.prepareStatement(
                      "UPDATE toolycity.catalog_dataset SET name = ? WHERE provider_id = ? AND dataset_id = ?"
                    )
                  ) { statement =>
                    statement.setString(1, "Changed Dataset")
                    statement.setString(2, providerId.value)
                    statement.setString(3, "Dataset.007")
                    assertEquals(statement.executeUpdate(), 1)
                  }
                }
              }
            _ <- IO.blocking(resumeSnapshot.countDown())
            snapshot <- readFiber.joinWithNever
            changed <- database.catalog.providerMetadata(providerId)
          yield
            val stored = snapshot.snapshots.head.metadata
            assertEquals(stored.name, Some("Provider A"))
            assertEquals(
              stored.datasets.find(_.id.value == "Dataset.007").flatMap(_.name),
              Some("Primary")
            )
            assertEquals(changed.flatMap(_.name), Some("Changed Provider"))
            assertEquals(
              changed.flatMap(
                _.datasets.find(_.id.value == "Dataset.007").flatMap(_.name)
              ),
              Some("Changed Dataset")
            )
          read.guarantee(IO.blocking(resumeSnapshot.countDown()).void)
        }
      yield ()
    }
  }

  test("Krakow bootstrap preserves disabled and rejected authorization state") {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            first <- KrakowProviderBootstrap.registerIfMissing(database)
            _ = assertEquals(
              first.certification,
              ProviderCertification.Proposed
            )
            _ = assertEquals(
              first.operationalState,
              ProviderOperationalState.NotMeasured
            )
            region <- database.catalog.findRegion(
              KrakowProviderCatalog.regionId
            )
            city <- database.catalog.findCity(KrakowProviderCatalog.cityId)
            networks <- database.catalog.networksForProvider(
              KrakowProviderCatalog.providerId
            )
            cities <- database.catalog.citiesInNetwork(
              KrakowProviderCatalog.networkId
            )
            _ = assertEquals(
              region.map(_.id),
              Some(KrakowProviderCatalog.regionId)
            )
            _ = assertEquals(
              city.map(_.regionId),
              Some(KrakowProviderCatalog.regionId)
            )
            _ = assertEquals(
              networks.map(_.id),
              Vector(KrakowProviderCatalog.networkId)
            )
            _ = assertEquals(
              cities.map(_.id),
              Vector(KrakowProviderCatalog.cityId)
            )
            updated <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(
                admin.getConnection()
              ) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """UPDATE toolycity.catalog_provider
                      |SET certification = 'rejected', operational_state = 'disabled'
                      |WHERE provider_id = ?""".stripMargin
                  )
                ) { statement =>
                  statement.setString(
                    1,
                    KrakowProviderCatalog.providerId.value
                  )
                  statement.executeUpdate()
                }
              }
            }
            _ = assertEquals(updated, 1)
            second <- KrakowProviderBootstrap.registerIfMissing(database)
            _ = assertEquals(
              second.certification,
              ProviderCertification.Rejected
            )
            _ = assertEquals(
              second.operationalState,
              ProviderOperationalState.Disabled
            )
            schedule = KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(
                  KrakowProviderCatalog.datasetCodes.head
                ),
                KrakowFeedKind.StaticSchedule
              )
              .get
            dataset = KrakowProviderCatalog.datasets.head
            admission = ScheduleRequest.from(
              second,
              schedule.id,
              dataset.id,
              schedule.identityNamespace,
              AdmissionPurpose.ControlledValidation,
              region = Some(KrakowProviderCatalog.regionId),
              network = Some(KrakowProviderCatalog.networkId)
            )
            _ = assertEquals(
              admission.left.toOption.collect {
                case error: RequestNotAdmitted => error.problem
              },
              Some(RequestAdmissionProblem.CertificationRejected)
            )
          yield ()
        }
      yield ()
    }
  }

  private def providerMetadata(
      providerId: ProviderId,
      regionId: RegionId,
      networkId: NetworkId
  ): ProviderMetadata =
    val datasetId = right(DatasetId.from(providerId, "Dataset.007"))
    val companionId = right(DatasetId.from(providerId, "companion"))
    val scheduleId = right(DatasetId.from(providerId, "schedule"))
    val authorityId = right(IdentityAuthorityId.from(providerId, "Dataset.007"))
    val authorityNamespace = SourceNamespace.forIdentityAuthority(authorityId)
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        right(DeclaredCoverage.subset(Set(regionId))),
        right(
          DeclaredCoverage.subset(
            Set(TransportMode.Tram, TransportMode.Other("R\u0100IL"))
          )
        )
      )
    )
    val unknownCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.TripUpdates,
        CapabilitySupport.Unknown,
        DeclaredCoverage.Unspecified,
        DeclaredCoverage.ProviderWide
      )
    )
    val realtimeFeedId = right(FeedId.from(providerId, "realtime.007"))
    val realtimeFeed = right(
      FeedDescriptor.from(
        realtimeFeedId,
        FeedKind.CombinedRealtime,
        SourceFormat.GtfsRealtime,
        Vector(
          right(
            FeedIdentityScope.from(
              authorityNamespace,
              Set(datasetId, companionId),
              Set(SourceReferenceRole.Stop, SourceReferenceRole.Vehicle)
            )
          ),
          right(
            FeedIdentityScope.from(
              SourceNamespace.forDataset(companionId),
              Set(datasetId),
              Set(SourceReferenceRole.Route, SourceReferenceRole.Trip)
            )
          )
        ),
        Vector(capability, unknownCapability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Unknown)
      )
    )
    val futureFeed = right(
      FeedDescriptor.from(
        right(FeedId.from(providerId, "future-feed")),
        FeedKind.Other("City custom feed"),
        SourceFormat.Unknown,
        Vector(
          right(FeedIdentityScope.from(authorityNamespace, Set(datasetId)))
        ),
        Vector.empty,
        FeedUpdateSemantics.Unknown
      )
    )
    right(
      ProviderMetadata.from(
        providerId,
        Some("Provider A"),
        right(
          ProviderCoverage.from(
            right(DeclaredCoverage.subset(Set(regionId))),
            right(DeclaredCoverage.subset(Set(networkId)))
          )
        ),
        Vector(
          right(
            DatasetDescriptor.from(
              datasetId,
              Some("Primary"),
              SourceFormat.Other("CITY-A"),
              Some(ZoneId.of("Europe/Warsaw")),
              Set(companionId)
            )
          ),
          right(
            DatasetDescriptor.from(
              companionId,
              None,
              SourceFormat.GtfsSchedule,
              None,
              Set.empty
            )
          ),
          right(
            DatasetDescriptor.from(
              scheduleId,
              Some("Schedule metadata"),
              SourceFormat.Unknown,
              None,
              Set.empty
            )
          ),
          right(
            DatasetDescriptor.from(
              DatasetId.from(providerId, "dataset.007").toOption.get,
              None,
              SourceFormat.Json,
              None,
              Set.empty
            )
          ),
          right(
            DatasetDescriptor.from(
              DatasetId.from(providerId, "Caf\u00e9").toOption.get,
              None,
              SourceFormat.Json,
              None,
              Set.empty
            )
          ),
          right(
            DatasetDescriptor.from(
              DatasetId.from(providerId, "Cafe\u0301").toOption.get,
              None,
              SourceFormat.Json,
              None,
              Set.empty
            )
          )
        ),
        Vector(realtimeFeed, futureFeed),
        ProviderCertification.Proposed,
        ProviderOperationalState.Degraded
      )
    )

  private def coverageValues[A](coverage: DeclaredCoverage[A])(
      encode: A => String
  ): Set[String] =
    coverage match
      case subset: DeclaredCoverage.Subset[?] =>
        subset.values.asInstanceOf[Set[A]].map(encode)
      case _ => Set.empty

  private def modeCode(mode: TransportMode): String =
    mode match
      case TransportMode.Tram        => "tram"
      case TransportMode.Other(code) => s"other:$code"
      case other                     => other.toString.toLowerCase

  private def queryLong(
      connection: Connection,
      sql: String
  )(bind: java.sql.PreparedStatement => Unit): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      Using.resource(statement.executeQuery()) { result =>
        assert(result.next())
        result.getLong(1)
      }
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )
