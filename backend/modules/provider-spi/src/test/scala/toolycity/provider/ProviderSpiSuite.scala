package toolycity.provider

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.time.Instant
import munit.CatsEffectSuite
import scala.compiletime.testing.typeChecks
import toolycity.domain.*

final class ProviderSpiSuite extends CatsEffectSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val providerId = right(ProviderId.from("provider-spi-fixture"))
  private val datasetA = right(DatasetId.from(providerId, "schedule-A"))
  private val datasetM = right(DatasetId.from(providerId, "schedule-M"))
  private val authority = right(
    IdentityAuthorityId.from(providerId, "shared-test-authority")
  )
  private val namespace = SourceNamespace.forIdentityAuthority(authority)
  private val receivedAt = Instant.parse("2026-12-07T10:00:00Z")
  private val retryAt = Instant.parse("2026-12-07T10:05:00Z")

  private def coverage[A]: DeclaredCoverage[A] = DeclaredCoverage.ProviderWide

  private def feed(
      name: String,
      capability: TransitCapability,
      support: CapabilitySupport = CapabilitySupport.Supported
  ): FeedDescriptor =
    val feedId = right(FeedId.from(providerId, name))
    val scope = right(
      FeedIdentityScope.from(namespace, Set(datasetA, datasetM))
    )
    val declaration = right(
      CapabilityDeclaration.from(
        capability,
        support,
        coverage[RegionId],
        coverage[TransportMode]
      )
    )
    right(
      FeedDescriptor.from(
        feedId,
        capability match
          case TransitCapability.VehiclePositions => FeedKind.VehiclePositions
          case TransitCapability.TripUpdates      => FeedKind.TripUpdates
          case TransitCapability.ServiceAlerts    => FeedKind.ServiceAlerts
          case TransitCapability.StopDepartures   => FeedKind.StopDepartures
          case _                                  => FeedKind.CombinedRealtime,
        SourceFormat.GtfsRealtime,
        Vector(scope),
        Vector(declaration),
        FeedUpdateSemantics.FullOnly
      )
    )

  private val positionFeed =
    feed("positions", TransitCapability.VehiclePositions)
  private val departureFeed =
    feed("departures", TransitCapability.StopDepartures)
  private val unknownFeed = feed(
    "unknown-alerts",
    TransitCapability.ServiceAlerts,
    CapabilitySupport.Unknown
  )
  private val unsupportedFeed = feed(
    "unsupported-alerts",
    TransitCapability.ServiceAlerts,
    CapabilitySupport.Unsupported
  )

  private def metadata(feeds: Vector[FeedDescriptor]): ProviderMetadata =
    val datasets = Vector(
      right(
        DatasetDescriptor.from(
          datasetA,
          Some("Synthetic schedule A"),
          SourceFormat.GtfsSchedule,
          None,
          Set(datasetM)
        )
      ),
      right(
        DatasetDescriptor.from(
          datasetM,
          Some("Synthetic schedule M"),
          SourceFormat.GtfsSchedule,
          None,
          Set(datasetA)
        )
      )
    )
    right(
      ProviderMetadata.from(
        providerId,
        Some("Test-only provider"),
        right(
          ProviderCoverage.from(
            DeclaredCoverage.Unspecified,
            DeclaredCoverage.Unspecified
          )
        ),
        datasets,
        feeds,
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )

  private def feedRequestScope(
      feedDescriptor: FeedDescriptor,
      datasetId: DatasetId,
      capability: TransitCapability
  ): RealtimeFeedScope =
    right(
      RealtimeFeedScope.from(
        providerId,
        feedDescriptor.id,
        datasetId,
        namespace,
        capability
      )
    )

  private type ScheduleHandler =
    ScheduleRequest => Resource[IO, Either[ProviderError, ScheduleAcquisition[
      IO
    ]]]

  private final class FixtureProvider(
      val metadata: ProviderMetadata,
      scheduleHandler: ScheduleHandler
  ) extends TransitProvider[IO]:
    override def fetchSchedule(
        request: ScheduleRequest
    ): Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]] =
      scheduleHandler(request)

    override def fetchVehiclePositions(
        request: VehiclePositionsRequest
    ): IO[Either[ProviderError, FeedSnapshot[PositionedVehicleObservation]]] =
      fetch(
        request,
        (scope, records, publishedAt, receivedAt) =>
          FeedSnapshot.vehiclePositions(scope, records, publishedAt, receivedAt)
      )

    override def fetchTripUpdates(
        request: TripUpdatesRequest
    ): IO[Either[ProviderError, FeedSnapshot[TripUpdate]]] =
      fetch(
        request,
        (scope, records, publishedAt, receivedAt) =>
          FeedSnapshot.tripUpdates(scope, records, publishedAt, receivedAt)
      )

    override def fetchServiceAlerts(
        request: ServiceAlertsRequest
    ): IO[Either[ProviderError, FeedSnapshot[ServiceAlert]]] =
      fetch(
        request,
        (scope, records, publishedAt, receivedAt) =>
          FeedSnapshot.serviceAlerts(scope, records, publishedAt, receivedAt)
      )

    override def fetchStopDepartures(
        request: StopDeparturesRequest
    ): IO[Either[ProviderError, FeedSnapshot[DeparturePrediction]]] =
      fetch(
        request,
        (scope, records, publishedAt, receivedAt) =>
          FeedSnapshot.stopDepartures(scope, records, publishedAt, receivedAt)
      )

    private def fetch[A](
        request: RealtimeRequest,
        build: (
            FeedSnapshotScope,
            FeedSnapshotResult[A],
            Option[Instant],
            Instant
        ) => Either[DomainError, FeedSnapshot[A]]
    ): IO[Either[ProviderError, FeedSnapshot[A]]] =
      val scope = request.scope
      val support = metadata.capabilitySupport(
        scope.feedId,
        scope.datasetId,
        scope.identityNamespace,
        scope.capability
      )
      support match
        case CapabilitySupport.Unsupported =>
          IO.pure(
            Left(
              ProviderError.UnsupportedCapability(
                scope.providerId,
                scope.capability,
                Some(scope.feedId)
              )
            )
          )
        case CapabilitySupport.Unknown =>
          IO.pure(
            Left(
              ProviderError.CapabilityUnverified(
                scope.providerId,
                scope.capability,
                Some(scope.feedId)
              )
            )
          )
        case CapabilitySupport.Supported =>
          val descriptor = metadata.feeds.find(_.id == scope.feedId).get
          val snapshotScope = FeedSnapshotScope.from(
            descriptor,
            scope.datasetId,
            scope.identityNamespace,
            scope.capability
          )
          val empty = FeedSnapshotResult.records[A](
            SnapshotUpdateMode.Full,
            SnapshotCompleteness.Complete,
            Vector.empty
          )
          val result = for
            readyScope <- snapshotScope
            records <- empty
            snapshot <- build(readyScope, records, None, request.receivedAt)
          yield snapshot
          IO.pure(
            result.left
              .map(_ =>
                ProviderError.InvalidPayload(
                  scope.providerId,
                  scope.feedId,
                  PayloadProblem.InvalidReference
                )
              )
          )

  private def scheduleRequest(): ScheduleRequest =
    right(ScheduleRequest.from(metadata(Vector.empty), datasetA))

  private def scheduleVersion(datasetId: DatasetId): ScheduleVersion =
    right(
      ScheduleVersion.from(
        right(ScheduleVersionId.from(datasetId, "source-version-1")),
        Some("synthetic-version"),
        None,
        Some(receivedAt),
        None
      )
    )

  private def makeAcquisition(
      request: ScheduleRequest,
      version: ScheduleVersion,
      chunks: Stream[IO, Either[ProviderError, ScheduleChunk]]
  ): ScheduleAcquisition[IO] =
    right(ScheduleAcquisition.from(request, version, chunks))

  private def consume(
      acquisition: ScheduleAcquisition[IO]
  ): IO[Either[ProviderError, Int]] =
    acquisition.chunks.compile.fold[Either[ProviderError, Int]](Right(0)) {
      case (Left(error), _)             => Left(error)
      case (Right(total), Left(error))  => Left(error)
      case (Right(total), Right(chunk)) => Right(total + chunk.records.size)
    }

  test(
    "separate and combined provider metadata retains dataset and feed scopes"
  ) {
    val positionOnly = metadata(Vector(positionFeed))
    val departureOnly = metadata(Vector(departureFeed))
    val mixed = metadata(Vector(positionFeed, departureFeed))

    assertEquals(
      positionOnly.capabilitySupport(
        positionFeed.id,
        datasetA,
        namespace,
        TransitCapability.VehiclePositions
      ),
      CapabilitySupport.Supported
    )
    assertEquals(
      departureOnly.capabilitySupport(
        departureFeed.id,
        datasetM,
        namespace,
        TransitCapability.StopDepartures
      ),
      CapabilitySupport.Supported
    )
    assertEquals(
      mixed.capabilitySupport(
        positionFeed.id,
        datasetM,
        namespace,
        TransitCapability.StopDepartures
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      mixed.capabilitySupport(
        departureFeed.id,
        datasetA,
        namespace,
        TransitCapability.StopDepartures
      ),
      CapabilitySupport.Supported
    )
  }

  test(
    "typed realtime requests reject mismatched capabilities at construction"
  ) {
    val scope = feedRequestScope(
      positionFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val wrongProvider = right(ProviderId.from("different-provider"))

    assert(VehiclePositionsRequest.from(scope, receivedAt).isRight)
    assert(StopDeparturesRequest.from(scope, receivedAt).isLeft)
    assert(
      RealtimeFeedScope
        .from(
          wrongProvider,
          positionFeed.id,
          datasetA,
          namespace,
          TransitCapability.VehiclePositions
        )
        .isLeft
    )
    assert(
      !typeChecks("""
        import toolycity.provider.*
        import toolycity.domain.*
        import cats.effect.IO
        val provider: TransitProvider[IO] = ???
        val request: VehiclePositionsRequest = ???
        provider.fetchStopDepartures(request)
      """)
    )
  }

  test(
    "legitimate empty data differs from unknown and unsupported capability"
  ) {
    val positionMetadata = metadata(Vector(positionFeed))
    val adapter = new FixtureProvider(
      positionMetadata,
      _ =>
        Resource.pure(
          Left(
            ProviderError.UnsupportedFeedSemantics(providerId, positionFeed.id)
          )
        )
    )
    val positionRequest = right(
      VehiclePositionsRequest.from(
        feedRequestScope(
          positionFeed,
          datasetA,
          TransitCapability.VehiclePositions
        ),
        receivedAt
      )
    )
    val unknownRequest = right(
      ServiceAlertsRequest.from(
        feedRequestScope(
          unknownFeed,
          datasetA,
          TransitCapability.ServiceAlerts
        ),
        receivedAt
      )
    )
    val unsupportedRequest = right(
      ServiceAlertsRequest.from(
        feedRequestScope(
          unsupportedFeed,
          datasetA,
          TransitCapability.ServiceAlerts
        ),
        receivedAt
      )
    )
    val unknownAdapter = new FixtureProvider(
      metadata(Vector(unknownFeed)),
      _ =>
        Resource.pure(
          Left(
            ProviderError.UnsupportedFeedSemantics(providerId, unknownFeed.id)
          )
        )
    )
    val unsupportedAdapter = new FixtureProvider(
      metadata(Vector(unsupportedFeed)),
      _ =>
        Resource.pure(
          Left(
            ProviderError.UnsupportedFeedSemantics(
              providerId,
              unsupportedFeed.id
            )
          )
        )
    )

    for
      empty <- adapter.fetchVehiclePositions(positionRequest)
      unknown <- unknownAdapter.fetchServiceAlerts(unknownRequest)
      unsupported <- unsupportedAdapter.fetchServiceAlerts(unsupportedRequest)
    yield
      assert(empty.isRight)
      val snapshot = right(
        empty.left.map(_ => InvalidObservation("expected empty snapshot"))
      )
      assert(snapshot.result.isInstanceOf[FeedSnapshotResult.Records[?]])
      assertEquals(
        unknown,
        Left(
          ProviderError.CapabilityUnverified(
            providerId,
            TransitCapability.ServiceAlerts,
            Some(unknownFeed.id)
          )
        )
      )
      assertEquals(
        unsupported,
        Left(
          ProviderError.UnsupportedCapability(
            providerId,
            TransitCapability.ServiceAlerts,
            Some(unsupportedFeed.id)
          )
        )
      )
  }

  test(
    "provider errors preserve retry metadata without carrying raw messages"
  ) {
    val withRetry =
      ProviderError.RateLimited(providerId, positionFeed.id, Some(retryAt))
    val withoutRetry =
      ProviderError.RateLimited(providerId, positionFeed.id, None)

    assertEquals(
      withRetry,
      ProviderError.RateLimited(providerId, positionFeed.id, Some(retryAt))
    )
    assertEquals(
      withoutRetry,
      ProviderError.RateLimited(providerId, positionFeed.id, None)
    )
  }

  test(
    "schedule acquisition streams bounded typed chunks and only completes on normal end"
  ) {
    val request = scheduleRequest()
    val version = scheduleVersion(datasetA)
    val agency = right(
      Agency.from(
        right(AgencyId.from(namespace, "agency-1")),
        Some("Synthetic agency")
      )
    )
    val chunk =
      right(ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(agency))))
    val successfulAcquisition = makeAcquisition(
      request,
      version,
      Stream.emit(Right(chunk)).covary[IO]
    )
    val failure = ProviderError.Unavailable(providerId, positionFeed.id)
    val failedAcquisition = makeAcquisition(
      request,
      version,
      Stream.emits(Vector(Right(chunk), Left(failure))).covary[IO]
    )

    for
      completed <- consume(successfulAcquisition)
      failed <- consume(failedAcquisition)
    yield
      assertEquals(completed, Right(1))
      assertEquals(failed, Left(failure))
      assert(
        ScheduleChunk
          .from(
            Vector.fill(ScheduleChunk.MaxRecords + 1)(
              ScheduleRecord.AgencyValue(agency)
            )
          )
          .isLeft
      )
      assert(
        ScheduleAcquisition
          .from(request, scheduleVersion(datasetM), Stream.empty)
          .isLeft
      )
  }

  test("schedule Resource finalizes after upstream failure and cancellation") {
    for
      releases <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      request = scheduleRequest()
      version = scheduleVersion(datasetA)
      failingStream = Stream.raiseError[IO](
        new IllegalStateException("test-only stream failure")
      )
      failingAcquisition = makeAcquisition(request, version, failingStream)
      failureProvider = new FixtureProvider(
        metadata(Vector.empty),
        _ =>
          Resource.make(IO.pure(Right(failingAcquisition)))(_ =>
            releases.update(_ + 1)
          )
      )
      failed <- failureProvider
        .fetchSchedule(request)
        .use {
          case Left(error) =>
            IO.raiseError[Unit](new AssertionError(error.toString))
          case Right(value) => value.chunks.compile.drain
        }
        .attempt
      afterFailure <- releases.get
      waitingStream =
        Stream.eval(started.complete(()).void).drain ++
          Stream.never[IO].covaryOutput[Either[ProviderError, ScheduleChunk]]
      waitingAcquisition = makeAcquisition(request, version, waitingStream)
      waitingProvider = new FixtureProvider(
        metadata(Vector.empty),
        _ =>
          Resource.make(IO.pure(Right(waitingAcquisition)))(_ =>
            releases.update(_ + 1)
          )
      )
      fiber <- waitingProvider
        .fetchSchedule(request)
        .use {
          case Left(error) =>
            IO.raiseError[Unit](new AssertionError(error.toString))
          case Right(value) => value.chunks.compile.drain
        }
        .start
      _ <- started.get
      _ <- fiber.cancel
      afterCancellation <- releases.get
    yield
      assert(failed.isLeft)
      assertEquals(afterFailure, 1)
      assertEquals(afterCancellation, 2)
  }
