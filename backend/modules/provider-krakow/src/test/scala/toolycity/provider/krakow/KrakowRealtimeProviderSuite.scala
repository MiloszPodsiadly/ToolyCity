package toolycity.provider.krakow

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import com.google.transit.realtime.GtfsRealtime
import fs2.Stream
import java.time.Instant
import munit.CatsEffectSuite
import org.http4s.{Request, Response, Status}
import org.http4s.client.Client
import scala.jdk.CollectionConverters.*
import toolycity.domain.*
import toolycity.gtfs.GtfsLimits
import toolycity.provider.*

final class KrakowRealtimeProviderSuite extends CatsEffectSuite:
  private val fixedNow = Instant.parse("2026-12-19T12:00:00Z")
  private val staleRequestTime = fixedNow.minusSeconds(120)
  private val sourceTime = fixedNow.minusSeconds(15)
  private val realtimeKinds = Vector(
    KrakowFeedKind.VehiclePositions,
    KrakowFeedKind.TripUpdates,
    KrakowFeedKind.ServiceAlerts
  )

  private def right[E, A](value: Either[E, A]): A =
    value.fold(error => fail(String.valueOf(error)), identity)

  private def metadata(
      certification: ProviderCertification = ProviderCertification.Proposed,
      operationalState: ProviderOperationalState =
        ProviderOperationalState.NotMeasured
  ): ProviderMetadata =
    right(
      ProviderMetadata.from(
        KrakowProviderCatalog.metadata.providerId,
        KrakowProviderCatalog.metadata.name,
        KrakowProviderCatalog.metadata.coverage,
        KrakowProviderCatalog.metadata.datasets,
        KrakowProviderCatalog.metadata.feeds,
        certification,
        operationalState
      )
    )

  private def request(
      code: KrakowDatasetCode,
      kind: KrakowFeedKind,
      sourceMetadata: ProviderMetadata = KrakowProviderCatalog.metadata,
      purpose: AdmissionPurpose = AdmissionPurpose.ControlledValidation
  ): RealtimeRequest =
    val datasetId = KrakowProviderCatalog.datasetIdFor(code)
    val feed = KrakowProviderCatalog.feed(datasetId, kind).get
    val scope = right(
      RealtimeFeedScope.from(
        sourceMetadata,
        feed.id,
        datasetId,
        feed.identityNamespace,
        kind.capability,
        region = Some(KrakowProviderCatalog.regionId),
        network = Some(KrakowProviderCatalog.networkId),
        purpose = purpose
      )
    )
    kind match
      case KrakowFeedKind.VehiclePositions =>
        right(VehicleObservationsRequest.from(scope, staleRequestTime))
      case KrakowFeedKind.TripUpdates =>
        right(TripUpdatesRequest.from(scope, staleRequestTime))
      case KrakowFeedKind.ServiceAlerts =>
        right(ServiceAlertsRequest.from(scope, staleRequestTime))
      case KrakowFeedKind.StaticSchedule => fail("static feed is not realtime")

  private def emptyFullDataset: Array[Byte] =
    feed(Vector.empty)

  private def feed(entities: Vector[GtfsRealtime.FeedEntity]): Array[Byte] =
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("2.0")
          .setIncrementality(
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
          )
          .setTimestamp(sourceTime.getEpochSecond)
          .setFeedVersion("fixture-source-v1")
      )
      .addAllEntity(entities.asJava)
      .build()
      .toByteArray

  private def vehicleEntity(id: String): GtfsRealtime.FeedEntity =
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(50.0614f)
      .setLongitude(19.9366f)
      .build()
    val vehicle = GtfsRealtime.VehiclePosition
      .newBuilder()
      .setVehicle(GtfsRealtime.VehicleDescriptor.newBuilder().setId(id))
      .setPosition(position)
      .setTimestamp(sourceTime.minusSeconds(5).getEpochSecond)
      .build()
    GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-vehicle")
      .setVehicle(vehicle)
      .build()

  private def tripUpdateEntity(tripId: String): GtfsRealtime.FeedEntity =
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(
        GtfsRealtime.TripDescriptor
          .newBuilder()
          .setTripId(tripId)
          .setStartDate("20261219")
      )
      .setTimestamp(sourceTime.minusSeconds(4).getEpochSecond)
      .build()
    GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-trip-update")
      .setTripUpdate(update)
      .build()

  private def serviceAlertEntity(routeId: String): GtfsRealtime.FeedEntity =
    val translation = GtfsRealtime.TranslatedString.Translation
      .newBuilder()
      .setLanguage("en")
      .setText("Temporary service change")
      .build()
    val description = GtfsRealtime.TranslatedString.Translation
      .newBuilder()
      .setLanguage("en")
      .setText("A route reference awaiting authority evidence")
      .build()
    val alert = GtfsRealtime.Alert
      .newBuilder()
      .setHeaderText(
        GtfsRealtime.TranslatedString.newBuilder().addTranslation(translation)
      )
      .setDescriptionText(
        GtfsRealtime.TranslatedString
          .newBuilder()
          .addTranslation(description)
      )
      .addInformedEntity(
        GtfsRealtime.EntitySelector.newBuilder().setRouteId(routeId)
      )
      .build()
    GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-alert")
      .setAlert(alert)
      .build()

  private def response(bytes: Array[Byte]): Response[IO] =
    Response[IO](status = Status.Ok)
      .withBodyStream(Stream.emits(bytes).covary[IO])

  private def fetch(
      provider: KrakowTransitProvider,
      kind: KrakowFeedKind,
      request: RealtimeRequest
  ): IO[Either[ProviderError, FeedSnapshot[? <: RealtimeCandidate]]] =
    kind match
      case KrakowFeedKind.VehiclePositions =>
        provider
          .fetchVehicleObservations(
            request.asInstanceOf[VehicleObservationsRequest]
          )
          .map(_.map(value => value: FeedSnapshot[? <: RealtimeCandidate]))
      case KrakowFeedKind.TripUpdates =>
        provider
          .fetchTripUpdates(request.asInstanceOf[TripUpdatesRequest])
          .map(_.map(value => value: FeedSnapshot[? <: RealtimeCandidate]))
      case KrakowFeedKind.ServiceAlerts =>
        provider
          .fetchServiceAlerts(request.asInstanceOf[ServiceAlertsRequest])
          .map(_.map(value => value: FeedSnapshot[? <: RealtimeCandidate]))
      case KrakowFeedKind.StaticSchedule =>
        IO.pure(
          Left(
            ProviderError.UnsupportedFeedSemantics(
              KrakowProviderCatalog.providerId,
              request.scope.feedId
            )
          )
        )

  private def summary(
      snapshot: FeedSnapshot[? <: RealtimeCandidate]
  ): (FeedId, DatasetId, SourceNamespace, Instant, Option[Instant], Boolean) =
    val emptyFull = snapshot.result match
      case records: AdmittedFeedSnapshotResult.Records[?] =>
        records.mode == SnapshotUpdateMode.Full &&
        records.completeness == SnapshotCompleteness.Complete &&
        records.upserts.isEmpty
      case _ => false
    (
      snapshot.scope.feedId,
      snapshot.scope.datasetId,
      snapshot.scope.identityNamespace,
      snapshot.receivedAt,
      snapshot.publishedAt,
      emptyFull
    )

  private def clientFor(
      observed: Ref[IO, Vector[Request[IO]]],
      bytes: Array[Byte]
  ): Client[IO] =
    Client[IO] { httpRequest =>
      Resource.eval(observed.update(_ :+ httpRequest).as(response(bytes)))
    }

  private def provider(
      client: Client[IO],
      wallClock: IO[Instant] = IO.pure(fixedNow)
  ): IO[KrakowTransitProvider] =
    KrakowHttpTransport
      .injected(
        client,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        wallClock,
        _ => IO.unit,
        base => IO.pure(base)
      )
      .flatMap(KrakowTransitProvider.injected(_))

  test(
    "all nine realtime endpoints return typed, dataset-scoped full snapshots"
  ) {
    val selected = for
      code <- KrakowDatasetCode.values.toVector
      kind <- realtimeKinds
    yield code -> kind
    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      adapter <- provider(clientFor(observed, emptyFullDataset))
      values <- selected.traverse { case (code, kind) =>
        val authorized = request(code, kind)
        fetch(adapter, kind, authorized).flatMap {
          case Left(error) => IO.raiseError(new AssertionError(error.toString))
          case Right(snapshot) => IO.pure((code, kind, summary(snapshot)))
        }
      }
      calls <- observed.get
    yield
      assertEquals(calls.size, 9)
      assertEquals(calls.map(_.method).distinct, Vector(org.http4s.Method.GET))
      assertEquals(calls.map(_.uri).distinct.size, 9)
      values.foreach { case (code, kind, details) =>
        val expected = KrakowProviderCatalog
          .feed(KrakowProviderCatalog.datasetIdFor(code), kind)
          .get
        assertEquals(details._1, expected.id)
        assertEquals(details._2, expected.datasetId)
        assertEquals(details._3, expected.identityNamespace)
        assertEquals(details._4, fixedNow)
        assertEquals(details._5, Some(sourceTime))
        assert(
          details._6,
          "valid empty FULL_DATASET must remain complete and empty"
        )
      }
  }

  test(
    "production, cross-dataset and malformed realtime requests fail closed"
  ) {
    val feedA = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        KrakowFeedKind.VehiclePositions
      )
      .get
    val datasetM = KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.M)
    val foreignScope = right(
      FeedIdentityScope.from(feedA.identityNamespace, Set(datasetM), Set.empty)
    )
    val capability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        right(DeclaredCoverage.subset(Set(KrakowProviderCatalog.regionId))),
        DeclaredCoverage.ProviderWide
      )
    )
    val foreignFeed = right(
      FeedDescriptor.from(
        feedA.id,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(foreignScope),
        Vector(capability),
        FeedUpdateSemantics.FullOnly
      )
    )
    val foreignMetadata = right(
      ProviderMetadata.from(
        KrakowProviderCatalog.providerId,
        Some("synthetic invalid scope"),
        KrakowProviderCatalog.metadata.coverage,
        KrakowProviderCatalog.metadata.datasets.filter(_.id == datasetM),
        Vector(foreignFeed),
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )
    val foreignScopeRequest = right(
      RealtimeFeedScope.from(
        foreignMetadata,
        feedA.id,
        datasetM,
        feedA.identityNamespace,
        TransitCapability.VehiclePositions,
        region = Some(KrakowProviderCatalog.regionId),
        network = Some(KrakowProviderCatalog.networkId),
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    val foreignRequest = right(
      VehicleObservationsRequest.from(foreignScopeRequest, staleRequestTime)
    )

    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      adapter <- provider(clientFor(observed, Array[Byte](0x0f)))
      productionRequest = request(
        KrakowDatasetCode.A,
        KrakowFeedKind.VehiclePositions,
        metadata(ProviderCertification.Verified),
        AdmissionPurpose.Production
      )
      productionResult <- fetch(
        adapter,
        KrakowFeedKind.VehiclePositions,
        productionRequest
      )
      foreignResult <- adapter.fetchVehicleObservations(foreignRequest)
      malformedRequest = request(
        KrakowDatasetCode.M,
        KrakowFeedKind.TripUpdates
      ).asInstanceOf[TripUpdatesRequest]
      malformedResult <- adapter.fetchTripUpdates(malformedRequest)
      calls <- observed.get
    yield
      assertEquals(
        productionResult,
        Left(
          ProviderError.CapabilityUnverified(
            KrakowProviderCatalog.providerId,
            TransitCapability.VehiclePositions,
            Some(feedA.id)
          )
        )
      )
      assert(foreignResult.isLeft)
      assertEquals(
        malformedResult,
        Left(
          ProviderError.InvalidPayload(
            KrakowProviderCatalog.providerId,
            KrakowProviderCatalog
              .feed(datasetM, KrakowFeedKind.TripUpdates)
              .get
              .id,
            PayloadProblem.Malformed
          )
        )
      )
      assertEquals(calls.size, 1)
      assertEquals(
        calls.head.uri,
        KrakowProviderCatalog
          .feed(datasetM, KrakowFeedKind.TripUpdates)
          .get
          .endpoint
      )
  }

  test("vehicle identifiers stay feed scoped and retain their observed times") {
    val payload = feed(Vector(vehicleEntity("001aB")))
    val selected = Vector(KrakowDatasetCode.A, KrakowDatasetCode.M)
    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      adapter <- provider(clientFor(observed, payload))
      snapshots <- selected.traverse { code =>
        val authorized = request(code, KrakowFeedKind.VehiclePositions)
          .asInstanceOf[VehicleObservationsRequest]
        adapter.fetchVehicleObservations(authorized).flatMap {
          case Left(error) => IO.raiseError(new AssertionError(error.toString))
          case Right(snapshot) => IO.pure(snapshot)
        }
      }
      calls <- observed.get
    yield
      val records = snapshots.map(
        _.result.asInstanceOf[
          AdmittedFeedSnapshotResult.Records[VehicleObservation]
        ]
      )
      val vehicles = records.map(_.upserts.head.value)
      val ids = vehicles.flatMap(_.vehicleId)
      assertEquals(calls.size, 2)
      assertEquals(ids.map(_.value), Vector("001aB", "001aB"))
      assertEquals(ids.map(_.namespace).distinct.size, 2)
      assertEquals(
        ids.map(_.namespace),
        snapshots.map(_.scope.identityNamespace)
      )
      assertEquals(
        vehicles.map(_.metadata.observedAt),
        Vector.fill(2)(Some(sourceTime.minusSeconds(5)))
      )
      assertEquals(snapshots.map(_.receivedAt), Vector.fill(2)(fixedNow))
  }

  test(
    "unproven trip and alert references survive as partial feed candidates"
  ) {
    val tripBytes = feed(Vector(tripUpdateEntity("0007A")))
    val alertBytes = feed(Vector(serviceAlertEntity("R-001")))
    val selected = Vector(
      KrakowFeedKind.TripUpdates -> tripBytes,
      KrakowFeedKind.ServiceAlerts -> alertBytes
    )
    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      client = Client[IO] { httpRequest =>
        val bytes = selected
          .find { case (kind, _) =>
            KrakowProviderCatalog.feeds.exists(feed =>
              feed.id == feedIdOf(httpRequest.uri) && feed.feedKind == kind
            )
          }
          .map(_._2)
          .getOrElse(Array.emptyByteArray)
        Resource.eval(observed.update(_ :+ httpRequest).as(response(bytes)))
      }
      adapter <- provider(client)
      tripResult <- adapter.fetchTripUpdates(
        request(
          KrakowDatasetCode.A,
          KrakowFeedKind.TripUpdates
        ).asInstanceOf[TripUpdatesRequest]
      )
      alertResult <- adapter.fetchServiceAlerts(
        request(
          KrakowDatasetCode.A,
          KrakowFeedKind.ServiceAlerts
        ).asInstanceOf[ServiceAlertsRequest]
      )
      calls <- observed.get
    yield
      val tripSnapshot = right(tripResult)
      val tripRecords = tripSnapshot.result.asInstanceOf[
        AdmittedFeedSnapshotResult.Records[TripUpdate]
      ]
      val tripReference = tripRecords.upserts.head.value.tripReference.get
      assertEquals(tripRecords.completeness, SnapshotCompleteness.Partial)
      assertEquals(
        tripReference.status,
        TripReferenceStatus.Unresolved(
          TripResolutionReason.MissingScheduleEvidence
        )
      )
      assertEquals(
        tripReference.source.namespace,
        tripSnapshot.scope.identityNamespace
      )
      assertEquals(tripReference.source.tripId.map(_.value), Some("0007A"))

      val alertSnapshot = right(alertResult)
      val alertRecords = alertSnapshot.result.asInstanceOf[
        AdmittedFeedSnapshotResult.Records[ServiceAlert]
      ]
      val routeTarget =
        alertRecords.upserts.head.value.selectors.get.head.targets.head
      val route = routeTarget match
        case AlertTarget.Route(id) => id
        case other                 => fail(s"unexpected alert selector: $other")
      assertEquals(alertRecords.completeness, SnapshotCompleteness.Partial)
      assertEquals(route.namespace, alertSnapshot.scope.identityNamespace)
      assertEquals(route.value, "R-001")
      assertEquals(calls.size, 2)
  }

  private def feedIdOf(uri: org.http4s.Uri): FeedId =
    KrakowProviderCatalog.feeds.find(_.endpoint == uri).map(_.id).get
