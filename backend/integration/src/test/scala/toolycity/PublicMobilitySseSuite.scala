package toolycity.api.mobility

import cats.effect.{Deferred, IO, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Port}
import java.time.Instant
import java.time.temporal.ChronoUnit
import munit.CatsEffectSuite
import org.http4s.{HttpRoutes, Method, Request, Status, Uri}
import org.http4s.circe.CirceEntityDecoder.*
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import scala.concurrent.duration.*
import toolycity.{
  ApiGatewayConfig,
  Database,
  IntegrationServices,
  RealtimePersistenceTestSupport,
  RuntimeMetrics
}
import toolycity.api.{ApiFoundation, ApiProblem}
import toolycity.api.ApiRequestAdmission
import toolycity.api.catalog.*
import toolycity.domain.*

final class PublicMobilitySseSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes

  private def right[A](value: Either[?, A]): A =
    value.fold(error => fail(error.toString), identity)

  test("SSE snapshot is public and stream capacity recovers after disconnect") {
    IntegrationServices.postgres.use { fixture =>
      val providerId = right(ProviderId.from("public-sse-provider"))
      val datasetId = right(DatasetId.from(providerId, "vehicle-data"))
      val namespace = SourceNamespace.forDataset(datasetId)
      val feedId = right(FeedId.from(providerId, "vehicle-feed"))
      val regionId = right(RegionId.from("warsaw"))
      val networkId = right(NetworkId.from("public-sse-network"))
      val cityId = right(CityId.from("public-sse-city"))
      val region = right(Region.from(regionId, Some("Warsaw")))
      val network = right(Network.from(networkId, Some("SSE fixture network")))
      val city = right(City.from(cityId, regionId, Some("SSE fixture city")))
      val identityScope = right(
        FeedIdentityScope.from(
          namespace,
          Set(datasetId),
          Set(SourceReferenceRole.Vehicle)
        )
      )
      val dataset = right(
        DatasetDescriptor.from(
          datasetId,
          Some("SSE fixture vehicles"),
          SourceFormat.GtfsRealtime,
          None,
          Set.empty
        )
      )
      val coverage = right(
        ProviderCoverage.from(
          DeclaredCoverage.ProviderWide,
          DeclaredCoverage.ProviderWide
        )
      )
      val capability = right(
        CapabilityDeclaration.from(
          TransitCapability.VehiclePositions,
          CapabilitySupport.Supported,
          DeclaredCoverage.ProviderWide,
          right(DeclaredCoverage.subset(Set(TransportMode.Bus)))
        )
      )
      val feed = right(
        FeedDescriptor.from(
          feedId,
          FeedKind.VehiclePositions,
          SourceFormat.GtfsRealtime,
          Vector(identityScope),
          Vector(capability),
          FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
        )
      )
      val metadata = right(
        ProviderMetadata.from(
          providerId,
          Some("SSE fixture provider"),
          coverage,
          Vector(dataset),
          Vector(feed),
          ProviderCertification.Verified,
          ProviderOperationalState.Healthy
        )
      )
      val publicScope = right(
        PublicReadScope.from(
          providerId,
          datasetId,
          feedId,
          namespace,
          TransitCapability.VehiclePositions,
          regionId,
          networkId,
          Some(TransportMode.Bus)
        )
      )
      val policy = right(PublicReadPolicy.from(Vector(publicScope)))
      val entry = ProviderCatalogEntry(
        metadata,
        registered = true,
        Vector(network),
        Map(networkId -> Vector(city)),
        Some("Synthetic SSE fixture")
      )
      val productRegion = ProductRegion(
        regionId,
        "Warsaw",
        "city",
        "implemented",
        Vector(
          ProductNetwork(
            networkId,
            "SSE fixture network",
            "catalogued",
            Vector(ProductCity(cityId, "SSE fixture city"))
          )
        )
      )
      val now = Instant.now().truncatedTo(ChronoUnit.MICROS)
      val admitted = right(
        metadata.admitSourceScope(
          feedId,
          datasetId,
          namespace,
          TransitCapability.VehiclePositions,
          region = Some(regionId),
          network = Some(networkId),
          mode = Some(TransportMode.Bus),
          purpose = AdmissionPurpose.Production
        )
      )
      val snapshotScope = right(FeedSnapshotScope.from(admitted))
      val vehicleId = right(VehicleId.from(namespace, "sse-vehicle"))
      val position = right(
        GeoPosition.from(52.2297, 21.0122).toEither.left.map(_.head)
      )
      val observationMetadata = right(
        ObservationMetadata.from(
          right(RealtimeSourceContext.from(datasetId, namespace, feedId)),
          ObservationIdentityEvidence.NoStableId,
          Some(now.minusSeconds(1L)),
          None,
          Some(now.minusSeconds(1L)),
          now
        )
      )
      val observation = right(
        PositionedVehicleObservation.from(
          observationMetadata,
          position,
          PositionEvidence.Observed,
          Some(vehicleId),
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          None
        )
      )
      val entityKey = right(
        FeedEntityKey.from(
          snapshotScope,
          right(FeedEntityId.from(feedId, "sse-entity"))
        )
      )
      val record = right(FeedRecord.from(Some(entityKey), observation))
      val result = right(
        FeedSnapshotResult.records(
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector(record)
        )
      )
      val snapshot = right(
        FeedSnapshot.vehiclePositions(
          snapshotScope,
          result,
          Some(now.minusSeconds(1L)),
          now
        )
      )
      val runtimeEvidence = IO.realTimeInstant.map { current =>
        Vector(
          ProviderRuntimeEvidence(
            providerId,
            feedId,
            ProviderRuntimeState.Healthy,
            available = true,
            Some(current),
            Some(current),
            Some(current),
            1.hour
          )
        )
      }

      for
        _ <- IntegrationServices.migrate(fixture)
        metrics <- IntegrationServices.runtimeMetrics
        _ <- Database.resource(fixture.database.copy(maxPoolSize = 4)).use {
          database =>
            for
              _ <- database.transaction { connection =>
                database.catalog.putRegion(connection, region)
                database.catalog.putCity(connection, city)
                database.catalog.putNetwork(connection, network)
                database.catalog.linkNetworkCity(
                  connection,
                  right(NetworkCity.from(networkId, cityId))
                )
                database.catalog.registerProviderMetadata(connection, metadata)
                database.catalog.linkProviderNetwork(
                  connection,
                  right(ProviderNetwork.from(providerId, networkId))
                )
              }
              write <- RealtimePersistenceTestSupport.processVehicleSnapshot(
                database,
                snapshot
              )
              _ = assertEquals(write.latestPositionsApplied, 1)
              persisted <- database.realtime
                .latestPositionsForScopesSnapshot(Vector(snapshotScope), 10)
              _ = assertEquals(persisted.positions.size, 1)
              _ = assert(!persisted.hasMore)
              _ <- PublicCatalogService
                .resource(
                  database,
                  Vector(entry),
                  policy,
                  runtimeEvidence,
                  productRegions = Vector(productRegion)
                )
                .use { catalog =>
                  val config = ApiGatewayConfig.defaults.copy(
                    viewRefreshInterval = 100.millis,
                    maxActiveStreams = 1,
                    maxRequestsPerSecond = 5000,
                    maxRequestsPerPeerPerSecond = 1000
                  )
                  for
                    capabilities <- catalog.capabilityScopes(
                      regionId,
                      TransitCapability.VehiclePositions
                    )
                    _ = assertEquals(
                      capabilities.map(_.map(_.status.availability)),
                      Right(Some("available"))
                    )
                    _ <- routesResource(
                      database,
                      catalog,
                      config,
                      regionId,
                      metrics
                    )
                      .use { routes =>
                        for
                          port <- freePort
                          _ <- EmberServerBuilder
                            .default[IO]
                            .withHost(Host.fromString("127.0.0.1").get)
                            .withPort(port)
                            .withHttpApp(routes.orNotFound)
                            .build
                            .use { server =>
                              val uri = Uri.unsafeFromString(
                                s"http://127.0.0.1:${server.address.getPort}/api/v1/regions/warsaw/stream?bbox=21.0%2C52.2%2C21.1%2C52.3"
                              )
                              EmberClientBuilder
                                .default[IO]
                                .withTimeout(30.seconds)
                                .build
                                .use { client =>
                                  for
                                    abandonedStatus <- client
                                      .run(Request[IO](Method.GET, uri))
                                      .use(response => IO.pure(response.status))
                                    _ = assertEquals(abandonedStatus, Status.Ok)
                                    firstSnapshot <- Deferred[IO, String]
                                    firstResponse <- Deferred[IO, Status]
                                    firstStream <- consumeSnapshot(
                                      client,
                                      uri,
                                      firstSnapshot,
                                      firstResponse,
                                      remainingRateLimitRetries = 5
                                    ).start
                                    firstStatus <- firstResponse.get.timeout(
                                      5.seconds
                                    )
                                    _ = assertEquals(firstStatus, Status.Ok)
                                    firstFrame <- firstSnapshot.get.timeout(
                                      10.seconds
                                    )
                                    _ = assert(
                                      firstFrame.contains("event: snapshot")
                                    )
                                    saturated <- client
                                      .run(Request[IO](Method.GET, uri))
                                      .use { response =>
                                        response.as[ApiProblem].map { problem =>
                                          val retryAfter =
                                            response.headers.headers
                                              .find(
                                                _.name == org.typelevel.ci
                                                  .CIString("Retry-After")
                                              )
                                              .map(_.value)
                                          assertEquals(
                                            response.status,
                                            Status.TooManyRequests
                                          )
                                          assertEquals(
                                            problem.code,
                                            "rate_limited"
                                          )
                                          assertEquals(retryAfter, Some("1"))
                                        }
                                      }
                                    _ <- firstStream.cancel
                                    recoveredSnapshot <- Deferred[IO, String]
                                    recoveredResponse <- Deferred[IO, Status]
                                    recoveredStream <- consumeSnapshot(
                                      client,
                                      uri,
                                      recoveredSnapshot,
                                      recoveredResponse,
                                      remainingRateLimitRetries = 5
                                    ).start
                                    recoveredStatus <- recoveredResponse.get
                                      .timeout(
                                        5.seconds
                                      )
                                    _ = assertEquals(recoveredStatus, Status.Ok)
                                    recoveredFrame <- recoveredSnapshot.get
                                      .timeout(
                                        10.seconds
                                      )
                                    _ = assert(
                                      recoveredFrame.contains("event: snapshot")
                                    )
                                    _ <- recoveredStream.cancel
                                    renderedMetrics <- metrics.renderedMetrics
                                    _ = assert(
                                      renderedMetrics.contains(
                                        "toolycity_api_stream_first_frame_emission_seconds_count{scope=\"vehicles\"} 2"
                                      )
                                    )
                                  yield saturated
                                }
                            }
                        yield ()
                      }
                  yield ()
                }
            yield ()
        }
      yield ()
    }
  }

  private def routesResource(
      database: Database,
      catalog: PublicCatalogService,
      config: ApiGatewayConfig,
      regionId: RegionId,
      metrics: RuntimeMetrics
  ): Resource[IO, HttpRoutes[IO]] =
    val (viewConcurrency, scheduleConcurrency) =
      ApiFoundation.publicPoolConcurrency(database.maxPoolSize, config)
    val boundedConfig = config.copy(
      maxConcurrentRegionReads = viewConcurrency
    )
    for
      scheduleReadSlots <- Resource.eval(
        Semaphore[IO](scheduleConcurrency.toLong)
      )
      vehicleReadView <- PublicVehicleReadView.resource(
        database,
        catalog,
        boundedConfig,
        Some(metrics)
      )
      _ <- Resource.eval(
        vehicleReadView.refreshRegion(regionId).flatMap { refreshed =>
          vehicleReadView.region(regionId).flatMap { generation =>
            IO.raiseUnless(refreshed && generation.isRight)(
              new AssertionError(
                s"public vehicle read-view failed to warm: $generation"
              )
            )
          }
        }
      )
      admission <- ApiRequestAdmission.resource(config)
      routes <- Resource.eval(
        IO.delay(
          ApiFoundation.routes(
            () => "public-sse-test",
            ApiFoundation.openApiDocument(includeCatalog = true),
            Some(catalog),
            admission,
            None,
            Some(
              new PublicMobilityReader(
                database,
                catalog,
                vehicleReadView,
                scheduleReadSlots
              )
            )
          )
        )
      )
    yield routes

  private def consumeSnapshot(
      client: org.http4s.client.Client[IO],
      uri: Uri,
      snapshot: Deferred[IO, String],
      responseSeen: Deferred[IO, Status],
      remainingRateLimitRetries: Int = 0
  ): IO[Unit] =
    client.run(Request[IO](Method.GET, uri)).use { response =>
      if remainingRateLimitRetries > 0 &&
        response.status == Status.TooManyRequests
      then
        val retryAfter = response.headers.headers
          .find(_.name == org.typelevel.ci.CIString("Retry-After"))
          .flatMap(_.value.toLongOption)
        response.body.compile.drain *> retryAfter.fold(
          IO.raiseError[Unit](
            new AssertionError("rate-limited stream omitted Retry-After")
          )
        )(delay =>
          IO.sleep(delay.seconds) *>
            consumeSnapshot(
              client,
              uri,
              snapshot,
              responseSeen,
              remainingRateLimitRetries - 1
            )
        )
      else
        responseSeen.complete(response.status) *>
          (if response.status == Status.Ok then
             response.body
               .through(fs2.text.utf8.decode)
               .evalMap(chunk => snapshot.complete(chunk).void)
               .compile
               .drain
           else
             response.body
               .through(fs2.text.utf8.decode)
               .compile
               .string
               .flatMap(body =>
                 IO.raiseError(
                   new AssertionError(
                     s"SSE handshake returned ${response.status}: $body"
                   )
                 )
               ))
    }

  private def freePort: IO[Port] = IO.blocking {
    val socket = new java.net.ServerSocket(0)
    try Port.fromInt(socket.getLocalPort).get
    finally socket.close()
  }
