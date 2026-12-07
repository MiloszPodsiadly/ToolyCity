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

  private def admissionProblem[A](
      result: Either[DomainError, A]
  ): Option[RequestAdmissionProblem] =
    result.left.toOption.collect { case error: RequestNotAdmitted =>
      error.problem
    }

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
      support: CapabilitySupport = CapabilitySupport.Supported,
      updateSemantics: FeedUpdateSemantics = FeedUpdateSemantics.FullOnly
  ): FeedDescriptor =
    val feedId = right(FeedId.from(providerId, name))
    val scope = right(
      FeedIdentityScope.from(
        namespace,
        Set(datasetA, datasetM),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Alert,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Route,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Vehicle
        )
      )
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
        updateSemantics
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

  private val scheduleDatasetNamespace = SourceNamespace.forDataset(datasetA)
  private def staticScheduleFeed(
      name: String,
      support: CapabilitySupport = CapabilitySupport.Supported,
      kind: FeedKind = FeedKind.StaticSchedule,
      format: SourceFormat = SourceFormat.GtfsSchedule,
      capability: TransitCapability = TransitCapability.StaticSchedule
  ): FeedDescriptor =
    val scope = right(
      FeedIdentityScope.from(scheduleDatasetNamespace, Set(datasetA))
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
        right(FeedId.from(providerId, name)),
        kind,
        format,
        Vector(scope),
        Vector(declaration),
        FeedUpdateSemantics.NotApplicable
      )
    )

  private val scheduleFeed = staticScheduleFeed("static-schedule")

  private def metadata(
      feeds: Vector[FeedDescriptor],
      operationalState: ProviderOperationalState =
        ProviderOperationalState.NotMeasured,
      certification: ProviderCertification = ProviderCertification.Proposed,
      providerCoverage: ProviderCoverage = right(
        ProviderCoverage.from(
          DeclaredCoverage.ProviderWide,
          DeclaredCoverage.ProviderWide
        )
      )
  ): ProviderMetadata =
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
        providerCoverage,
        datasets,
        feeds,
        certification,
        operationalState
      )
    )

  private def feedRequestScope(
      feedDescriptor: FeedDescriptor,
      datasetId: DatasetId,
      capability: TransitCapability
  ): RealtimeFeedScope =
    right(
      RealtimeFeedScope.from(
        metadata(Vector(feedDescriptor)),
        feedDescriptor.id,
        datasetId,
        namespace,
        capability,
        purpose = AdmissionPurpose.ControlledValidation
      )
    )

  private type ScheduleHandler =
    ScheduleRequest => Resource[IO, Either[ProviderError, ScheduleAcquisition[
      IO
    ]]]

  private type VehicleHandler =
    VehicleObservationsRequest => IO[
      Either[ProviderError, FeedSnapshot[VehicleObservation]]
    ]

  private final class FixtureProvider(
      val metadata: ProviderMetadata,
      scheduleHandler: ScheduleHandler,
      vehicleHandler: Option[VehicleHandler] = None
  ) extends TransitProvider[IO]:
    override def fetchSchedule(
        request: ScheduleRequest
    ): Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]] =
      scheduleHandler(request)

    override def fetchVehicleObservations(
        request: VehicleObservationsRequest
    ): IO[Either[ProviderError, FeedSnapshot[VehicleObservation]]] =
      vehicleHandler.fold(
        fetch(
          request,
          (scope, records, publishedAt, receivedAt) =>
            FeedSnapshot.vehiclePositions(
              scope,
              records,
              publishedAt,
              receivedAt
            )
        )
      )(_(request))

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

    private def fetch[A <: RealtimeCandidate](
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
          val admittedScope = metadata.admitSourceScope(
            scope.feedId,
            scope.datasetId,
            scope.identityNamespace,
            scope.capability,
            purpose = scope.purpose
          )
          val snapshotScope = admittedScope.flatMap(FeedSnapshotScope.from)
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
    right(
      ScheduleRequest.from(
        metadata(Vector(scheduleFeed)),
        scheduleFeed.id,
        datasetA,
        scheduleDatasetNamespace,
        AdmissionPurpose.ControlledValidation
      )
    )

  private def scheduleVersion(
      datasetId: DatasetId,
      versionLabel: String = "source-version-1"
  ): ScheduleVersion =
    right(
      ScheduleVersion.from(
        right(ScheduleVersionId.from(datasetId, versionLabel)),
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
    val foreignFeedId = right(
      FeedId.from(right(ProviderId.from("different-provider")), "positions")
    )
    val undeclaredFeedId = right(FeedId.from(providerId, "undeclared-feed"))
    val unsupportedAdmission = RealtimeFeedScope.from(
      metadata(Vector(unsupportedFeed)),
      unsupportedFeed.id,
      datasetA,
      namespace,
      TransitCapability.ServiceAlerts
    )
    val unknownAdmission = RealtimeFeedScope.from(
      metadata(Vector(unknownFeed)),
      unknownFeed.id,
      datasetA,
      namespace,
      TransitCapability.ServiceAlerts
    )

    assert(VehicleObservationsRequest.from(scope, receivedAt).isRight)
    assert(StopDeparturesRequest.from(scope, receivedAt).isLeft)
    assert(
      RealtimeFeedScope
        .from(
          metadata(Vector(positionFeed)),
          foreignFeedId,
          datasetA,
          namespace,
          TransitCapability.VehiclePositions
        )
        .isLeft
    )
    assertEquals(
      RealtimeFeedScope
        .from(
          metadata(Vector(positionFeed)),
          undeclaredFeedId,
          datasetA,
          namespace,
          TransitCapability.VehiclePositions
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      unsupportedAdmission.left.toOption.collect {
        case error: RequestNotAdmitted => error.problem
      },
      Some(RequestAdmissionProblem.UnsupportedCapability)
    )
    assertEquals(
      unknownAdmission.left.toOption.collect { case error: RequestNotAdmitted =>
        error.problem
      },
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assert(VehicleObservationsRequest.from(scope, null).isLeft)
    assert(
      !typeChecks("""
        import toolycity.provider.*
        import toolycity.domain.*
        import cats.effect.IO
        val provider: TransitProvider[IO] = ???
        val request: VehicleObservationsRequest = ???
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
      VehicleObservationsRequest.from(
        feedRequestScope(
          positionFeed,
          datasetA,
          TransitCapability.VehiclePositions
        ),
        receivedAt
      )
    )
    val unknownAdmission = metadata(Vector(unknownFeed)).admitSourceScope(
      unknownFeed.id,
      datasetA,
      namespace,
      TransitCapability.ServiceAlerts
    )
    val unsupportedAdmission =
      metadata(Vector(unsupportedFeed)).admitSourceScope(
        unsupportedFeed.id,
        datasetA,
        namespace,
        TransitCapability.ServiceAlerts
      )

    adapter.fetchVehicleObservations(positionRequest).map { empty =>
      assert(empty.isRight)
      val snapshot = right(
        empty.left.map(_ => InvalidObservation("expected empty snapshot"))
      )
      assert(
        snapshot.result
          .isInstanceOf[AdmittedFeedSnapshotResult.Records[?]]
      )
      assertEquals(
        unknownAdmission.left.toOption.map(_.problem),
        Some(RequestAdmissionProblem.CapabilityUnverified)
      )
      assertEquals(
        unsupportedAdmission.left.toOption.map(_.problem),
        Some(RequestAdmissionProblem.UnsupportedCapability)
      )
    }
  }

  test("vehicle SPI delivers both positioned and positionless observations") {
    val providerMetadata = metadata(Vector(positionFeed))
    val request = right(
      VehicleObservationsRequest.from(
        feedRequestScope(
          positionFeed,
          datasetA,
          TransitCapability.VehiclePositions
        ),
        receivedAt
      )
    )
    val positionlessSource = right(
      RealtimeSourceContext.from(datasetA, namespace, positionFeed.id)
    )
    val positionlessMetadata = right(
      ObservationMetadata.from(
        positionlessSource,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )
    val positionless = right(
      PositionlessVehicleUpdate.from(
        positionlessMetadata,
        None,
        None,
        None,
        None,
        Some(OccupancyStatus.Empty)
      )
    )
    val positionedMetadata = right(
      ObservationMetadata.from(
        positionlessSource,
        ObservationIdentityEvidence.NoStableId,
        Some(receivedAt),
        None,
        None,
        receivedAt
      )
    )
    val position = right(
      GeoPosition.from(0.0, 0.0).toEither.left.map(_.head)
    )
    val positioned = right(
      PositionedVehicleObservation.from(
        positionedMetadata,
        position,
        PositionEvidence.Observed,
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
    val handler: VehicleHandler = request =>
      val result = for
        scope <- FeedSnapshotScope.from(request.scope.sourceScope)
        records <- FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector(
            right(FeedRecord.from(None, positioned)),
            right(FeedRecord.from(None, positionless))
          )
        )
        snapshot <- FeedSnapshot.vehiclePositions(
          scope,
          records,
          None,
          request.receivedAt
        )
      yield snapshot
      IO.pure(
        result.left.map(_ =>
          ProviderError.InvalidPayload(
            providerId,
            positionFeed.id,
            PayloadProblem.InvalidReference
          )
        )
      )
    val provider = new FixtureProvider(
      providerMetadata,
      _ =>
        Resource.pure(
          Left(ProviderError.Unavailable(providerId, positionFeed.id))
        ),
      Some(handler)
    )

    provider.fetchVehicleObservations(request).map {
      case Left(error)     => fail(error.toString)
      case Right(snapshot) =>
        val records = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        assertEquals(records.upserts.size, 2)
        assert(
          records.upserts.head.value.isInstanceOf[PositionedVehicleObservation]
        )
        val positionlessValue = records.upserts(1).value
        assert(positionlessValue.isInstanceOf[PositionlessVehicleUpdate])
        assertEquals(positionlessValue.stopId, None)
        assertEquals(positionlessValue.metadata.observedAt, None)
        assertEquals(
          positionlessValue.asInstanceOf[PositionlessVehicleUpdate].occupancy,
          Some(OccupancyStatus.Empty)
        )
        assertEquals(positioned.position.latitude.value, 0.0)
        assertEquals(positioned.position.longitude.value, 0.0)
    }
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

  test("schedule requests require an explicitly admitted static feed") {
    val accepted = scheduleRequest()
    val unsupported = staticScheduleFeed(
      "unsupported-static",
      support = CapabilitySupport.Unsupported
    )
    val unknown = staticScheduleFeed(
      "unknown-static",
      support = CapabilitySupport.Unknown
    )
    val unverifiedFormat = staticScheduleFeed(
      "unverified-static-format",
      support = CapabilitySupport.Unknown,
      format = SourceFormat.Unknown
    )
    val unsupportedResult = ScheduleRequest.from(
      metadata(Vector(unsupported)),
      unsupported.id,
      datasetA,
      scheduleDatasetNamespace
    )
    val unknownResult = ScheduleRequest.from(
      metadata(Vector(unknown)),
      unknown.id,
      datasetA,
      scheduleDatasetNamespace
    )
    val unverifiedFormatResult = ScheduleRequest.from(
      metadata(Vector(unverifiedFormat)),
      unverifiedFormat.id,
      datasetA,
      scheduleDatasetNamespace
    )
    val missingFeed = ScheduleRequest.from(
      metadata(Vector.empty),
      scheduleFeed.id,
      datasetA,
      scheduleDatasetNamespace
    )
    val missingCapabilityFeed = staticScheduleFeed(
      "route-geometry-only",
      capability = TransitCapability.RouteGeometry
    )
    val missingCapability = ScheduleRequest.from(
      metadata(Vector(missingCapabilityFeed)),
      missingCapabilityFeed.id,
      datasetA,
      scheduleDatasetNamespace
    )
    val wrongNamespace = ScheduleRequest.from(
      metadata(Vector(scheduleFeed)),
      scheduleFeed.id,
      datasetA,
      namespace
    )
    val unavailable = ScheduleRequest.from(
      metadata(
        feeds = Vector(scheduleFeed),
        operationalState = ProviderOperationalState.Unavailable,
        certification = ProviderCertification.Verified
      ),
      scheduleFeed.id,
      datasetA,
      scheduleDatasetNamespace
    )

    assertEquals(accepted.feedId, scheduleFeed.id)
    assertEquals(accepted.identityNamespace, scheduleDatasetNamespace)
    assertEquals(accepted.sourceScope.providerId, providerId)
    assertEquals(accepted.sourceScope.feedId, scheduleFeed.id)
    assertEquals(accepted.purpose, AdmissionPurpose.ControlledValidation)
    assertEquals(
      admissionProblem(missingFeed),
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      admissionProblem(missingCapability),
      Some(RequestAdmissionProblem.UnknownCapability)
    )
    assertEquals(
      admissionProblem(unsupportedResult),
      Some(RequestAdmissionProblem.UnsupportedCapability)
    )
    assertEquals(
      admissionProblem(unknownResult),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      admissionProblem(unverifiedFormatResult),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      admissionProblem(wrongNamespace),
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      admissionProblem(unavailable),
      Some(RequestAdmissionProblem.ProviderUnavailable)
    )
  }

  test("static JSON admission shares compatibility and full-coverage policy") {
    val jsonSchedule = staticScheduleFeed(
      "json-static-schedule",
      format = SourceFormat.Json
    )
    val jsonRequest = ScheduleRequest.from(
      metadata(Vector(jsonSchedule)),
      jsonSchedule.id,
      datasetA,
      scheduleDatasetNamespace,
      AdmissionPurpose.ControlledValidation
    )
    val jsonGeometry = staticScheduleFeed(
      "json-route-geometry",
      format = SourceFormat.Json,
      capability = TransitCapability.RouteGeometry
    )
    val geometryMetadata = metadata(Vector(jsonGeometry))
    val geometryAdmission = geometryMetadata.admitSourceScope(
      jsonGeometry.id,
      datasetA,
      scheduleDatasetNamespace,
      TransitCapability.RouteGeometry,
      purpose = AdmissionPurpose.ControlledValidation
    )
    val unverifiedOtherFormat = staticScheduleFeed(
      "other-static-format",
      format = SourceFormat.Other("CITY_STATIC")
    )
    val otherFormatMetadata = metadata(Vector(unverifiedOtherFormat))
    val otherFormatAdmission = ScheduleRequest.from(
      otherFormatMetadata,
      unverifiedOtherFormat.id,
      datasetA,
      scheduleDatasetNamespace,
      AdmissionPurpose.ControlledValidation
    )
    val incompleteCoverage = right(
      ProviderCoverage.from(
        DeclaredCoverage.Unspecified,
        DeclaredCoverage.ProviderWide
      )
    )
    val incompleteMetadata = metadata(
      Vector(jsonSchedule),
      providerCoverage = incompleteCoverage
    )
    val incompleteRequest = ScheduleRequest.from(
      incompleteMetadata,
      jsonSchedule.id,
      datasetA,
      scheduleDatasetNamespace,
      AdmissionPurpose.ControlledValidation
    )
    val staticScope = right(
      FeedIdentityScope.from(scheduleDatasetNamespace, Set(datasetA))
    )
    val staticCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        coverage[RegionId],
        coverage[TransportMode]
      )
    )
    def descriptor(
        name: String,
        kind: FeedKind,
        format: SourceFormat,
        semantics: FeedUpdateSemantics
    ) =
      FeedDescriptor.from(
        right(FeedId.from(providerId, name)),
        kind,
        format,
        Vector(staticScope),
        Vector(staticCapability),
        semantics
      )
    val gtfsRealtimeAsStatic = descriptor(
      "gtfs-realtime-as-static",
      FeedKind.StaticSchedule,
      SourceFormat.GtfsRealtime,
      FeedUpdateSemantics.NotApplicable
    )
    val mismatchedKind = descriptor(
      "mismatched-static-kind",
      FeedKind.VehiclePositions,
      SourceFormat.Json,
      FeedUpdateSemantics.NotApplicable
    )
    val mismatchedSemantics = descriptor(
      "mismatched-static-semantics",
      FeedKind.StaticSchedule,
      SourceFormat.Json,
      FeedUpdateSemantics.FullOnly
    )

    assert(jsonRequest.isRight)
    assertEquals(
      geometryMetadata.capabilitySupport(
        jsonGeometry.id,
        datasetA,
        scheduleDatasetNamespace,
        TransitCapability.RouteGeometry
      ),
      CapabilitySupport.Supported
    )
    assert(geometryAdmission.isRight)
    assertEquals(
      otherFormatMetadata.capabilitySupport(
        unverifiedOtherFormat.id,
        datasetA,
        scheduleDatasetNamespace,
        TransitCapability.StaticSchedule
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      admissionProblem(otherFormatAdmission),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      admissionProblem(incompleteRequest),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assert(gtfsRealtimeAsStatic.isLeft)
    assert(mismatchedKind.isLeft)
    assert(mismatchedSemantics.isLeft)
  }

  test("unknown realtime update semantics cannot produce an executable scope") {
    val unknownSemanticsFeed = feed(
      "unknown-update-semantics",
      TransitCapability.VehiclePositions,
      updateSemantics = FeedUpdateSemantics.Unknown
    )
    val provider = metadata(Vector(unknownSemanticsFeed))
    val admission = provider.admitSourceScope(
      unknownSemanticsFeed.id,
      datasetA,
      namespace,
      TransitCapability.VehiclePositions,
      purpose = AdmissionPurpose.ControlledValidation
    )
    val requestScope = RealtimeFeedScope.from(
      provider,
      unknownSemanticsFeed.id,
      datasetA,
      namespace,
      TransitCapability.VehiclePositions,
      purpose = AdmissionPurpose.ControlledValidation
    )

    assertEquals(
      provider.capabilitySupport(
        unknownSemanticsFeed.id,
        datasetA,
        namespace,
        TransitCapability.VehiclePositions
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      admission.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      admissionProblem(requestScope),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
  }

  test(
    "schedule chunks bind every record to the selected dataset and version"
  ) {
    val request = scheduleRequest()
    val version = scheduleVersion(datasetA)
    val foreignNamespace = SourceNamespace.forDataset(datasetM)
    val agencyId = right(AgencyId.from(scheduleDatasetNamespace, "agency-1"))
    val agency = right(Agency.from(agencyId, Some("Agency A")))
    val operator = right(
      Operator.from(
        right(OperatorId.from(scheduleDatasetNamespace, "operator-1")),
        Some("Operator A")
      )
    )
    val routeId = right(RouteId.from(scheduleDatasetNamespace, "route-1"))
    val route = right(
      Route.from(
        routeId,
        Some("Route A"),
        None,
        TransportMode.Bus,
        None,
        Some(agencyId)
      )
    )
    val areaId = right(StopAreaId.from(scheduleDatasetNamespace, "area-1"))
    val area = right(StopArea.from(areaId, None, None))
    val stopId = right(StopId.from(scheduleDatasetNamespace, "stop-1"))
    val stop =
      right(Stop.from(stopId, Some("Stop A"), None, Some(areaId), None))
    val serviceId = right(ServiceId.from(scheduleDatasetNamespace, "service-1"))
    val calendar = right(
      ServiceCalendar.from(version.id, serviceId, None, Vector.empty)
    )
    val sequence = right(StopSequence.from(1))
    val serviceTime = right(ServiceTime.fromSeconds(3600))
    val stopTime = right(
      StopTime.from(
        sequence,
        stopId,
        Some(serviceTime),
        Some(serviceTime),
        None
      )
    )
    val shapeId = right(ShapeId.from(scheduleDatasetNamespace, "shape-1"))
    val tripId = right(TripId.from(scheduleDatasetNamespace, "trip-1"))
    val trip = right(
      Trip.from(
        tripId,
        version.id,
        routeId,
        serviceId,
        None,
        None,
        Some(shapeId),
        Vector(stopTime),
        Vector.empty
      )
    )
    val shapePoint = right(
      ShapePoint.from(
        right(ShapeSequence.from(1)),
        right(GeoPosition.from(0.0, 0.0).toEither.left.map(_.head)),
        None
      )
    )
    val shape = right(RouteShape.from(shapeId, version.id, Vector(shapePoint)))
    val validChunk = right(
      ScheduleChunk.from(
        Vector(
          ScheduleRecord.AgencyValue(agency),
          ScheduleRecord.OperatorValue(operator),
          ScheduleRecord.RouteValue(route),
          ScheduleRecord.StopAreaValue(area),
          ScheduleRecord.StopValue(stop),
          ScheduleRecord.TripValue(trip),
          ScheduleRecord.CalendarValue(calendar),
          ScheduleRecord.ShapeValue(shape)
        )
      )
    )
    val foreignAgency = right(
      Agency.from(
        right(AgencyId.from(foreignNamespace, "foreign-agency")),
        None
      )
    )
    val foreignStop = right(
      Stop.from(
        right(StopId.from(foreignNamespace, "foreign-stop")),
        None,
        None,
        None,
        None
      )
    )
    val foreignCalendar = right(
      ServiceCalendar.from(
        scheduleVersion(datasetM, "foreign-calendar-version").id,
        right(ServiceId.from(foreignNamespace, "foreign-service")),
        None,
        Vector.empty
      )
    )
    val priorVersion = scheduleVersion(datasetA, "prior-source-version")
    val priorCalendar = right(
      ServiceCalendar.from(
        priorVersion.id,
        serviceId,
        None,
        Vector.empty
      )
    )
    val priorTrip = right(
      Trip.from(
        right(TripId.from(scheduleDatasetNamespace, "prior-trip")),
        priorVersion.id,
        routeId,
        serviceId,
        None,
        None,
        Some(shapeId),
        Vector(stopTime),
        Vector.empty
      )
    )
    val priorShape = right(
      RouteShape.from(shapeId, priorVersion.id, Vector(shapePoint))
    )
    val invalidChunks = Vector(
      right(
        ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(foreignAgency)))
      ),
      right(ScheduleChunk.from(Vector(ScheduleRecord.StopValue(foreignStop)))),
      right(
        ScheduleChunk.from(
          Vector(ScheduleRecord.CalendarValue(foreignCalendar))
        )
      ),
      right(
        ScheduleChunk.from(
          Vector(ScheduleRecord.CalendarValue(priorCalendar))
        )
      ),
      right(ScheduleChunk.from(Vector(ScheduleRecord.TripValue(priorTrip)))),
      right(ScheduleChunk.from(Vector(ScheduleRecord.ShapeValue(priorShape))))
    )

    for
      valid <- consume(
        makeAcquisition(
          request,
          version,
          Stream.emit(Right(validChunk)).covary[IO]
        )
      )
      invalid <- invalidChunks.traverse(chunk =>
        consume(
          makeAcquisition(
            request,
            version,
            Stream.emit(Right(chunk)).covary[IO]
          )
        )
      )
    yield
      assertEquals(valid, Right(8))
      assert(invalid.forall(_.isLeft))
  }

  test(
    "schedule acquisition streams bounded typed chunks and only completes on normal end"
  ) {
    val request = scheduleRequest()
    val version = scheduleVersion(datasetA)
    val agency = right(
      Agency.from(
        right(AgencyId.from(scheduleDatasetNamespace, "agency-1")),
        Some("Synthetic agency")
      )
    )
    val chunk =
      right(ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(agency))))
    val foreignAgency = right(
      Agency.from(
        right(AgencyId.from(SourceNamespace.forDataset(datasetM), "foreign")),
        None
      )
    )
    val foreignChunk = right(
      ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(foreignAgency)))
    )
    val successfulAcquisition = makeAcquisition(
      request,
      version,
      Stream.emit(Right(chunk)).covary[IO]
    )
    val failure = ProviderError.Unavailable(providerId, scheduleFeed.id)

    for
      afterInvalid <- Ref.of[IO, Int](0)
      afterTypedFailure <- Ref.of[IO, Int](0)
      afterWrongCalendar <- Ref.of[IO, Int](0)
      invalidSequence =
        Stream.emit(Right(chunk)).covary[IO] ++
          Stream.emit(Right(foreignChunk)).covary[IO] ++
          Stream
            .eval(afterInvalid.update(_ + 1))
            .as(
              Right(chunk): Either[ProviderError, ScheduleChunk]
            )
      failedSequence =
        Stream.emit(Right(chunk)).covary[IO] ++
          Stream.emit(Left(failure)).covary[IO] ++
          Stream
            .eval(afterTypedFailure.update(_ + 1))
            .as(
              Right(chunk): Either[ProviderError, ScheduleChunk]
            )
      wrongVersion = scheduleVersion(datasetA, "wrong-calendar-version")
      serviceId = right(ServiceId.from(scheduleDatasetNamespace, "service-1"))
      wrongVersionCalendar = right(
        ServiceCalendar.from(wrongVersion.id, serviceId, None, Vector.empty)
      )
      wrongVersionCalendarChunk = right(
        ScheduleChunk.from(
          Vector(ScheduleRecord.CalendarValue(wrongVersionCalendar))
        )
      )
      wrongCalendarSequence =
        Stream.emit(Right(wrongVersionCalendarChunk)).covary[IO] ++
          Stream
            .eval(afterWrongCalendar.update(_ + 1))
            .as(Right(chunk): Either[ProviderError, ScheduleChunk])
      invalidAcquisition = makeAcquisition(request, version, invalidSequence)
      failedAcquisition = makeAcquisition(request, version, failedSequence)
      wrongCalendarAcquisition = makeAcquisition(
        request,
        version,
        wrongCalendarSequence
      )
      completed <- consume(successfulAcquisition)
      failed <- consume(failedAcquisition)
      invalid <- consume(invalidAcquisition)
      wrongCalendarOutput <- wrongCalendarAcquisition.chunks.compile.toVector
      laterChunksEvaluated <- afterInvalid.get
      afterFailureEvaluated <- afterTypedFailure.get
      afterWrongCalendarEvaluated <- afterWrongCalendar.get
    yield
      assertEquals(completed, Right(1))
      assertEquals(failed, Left(failure))
      assert(invalid.isLeft)
      assertEquals(
        wrongCalendarOutput,
        Vector(
          Left(
            ProviderError.InvalidPayload(
              providerId,
              scheduleFeed.id,
              PayloadProblem.InvalidReference
            )
          )
        )
      )
      assertEquals(laterChunksEvaluated, 0)
      assertEquals(afterFailureEvaluated, 0)
      assertEquals(afterWrongCalendarEvaluated, 0)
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

  test("schedule acquisition validates terminal provider error ownership") {
    val request = scheduleRequest()
    val version = scheduleVersion(datasetA)
    val otherProvider = right(ProviderId.from("other-provider"))
    val otherFeed = right(FeedId.from(providerId, "other-schedule-feed"))
    val malformed = ProviderError.InvalidPayload(
      providerId,
      scheduleFeed.id,
      null
    )
    val malformedRetry = ProviderError.RateLimited(
      providerId,
      scheduleFeed.id,
      Some(null)
    )
    val foreignProvider = ProviderError.Timeout(otherProvider, scheduleFeed.id)
    val foreignFeed = ProviderError.Unavailable(providerId, otherFeed)
    val wrongCapability = ProviderError.UnsupportedCapability(
      providerId,
      TransitCapability.RouteGeometry,
      Some(scheduleFeed.id)
    )
    val wrongOptionalFeed = ProviderError.CapabilityUnverified(
      providerId,
      TransitCapability.StaticSchedule,
      Some(otherFeed)
    )
    val invalidErrors = Vector(
      (null: ProviderError, PayloadProblem.Malformed),
      (malformed, PayloadProblem.Malformed),
      (malformedRetry, PayloadProblem.Malformed),
      (
        ProviderError.Timeout(null.asInstanceOf[ProviderId], scheduleFeed.id),
        PayloadProblem.Malformed
      ),
      (ProviderError.Timeout(providerId, null), PayloadProblem.Malformed),
      (foreignProvider, PayloadProblem.InvalidReference),
      (foreignFeed, PayloadProblem.InvalidReference),
      (wrongCapability, PayloadProblem.InvalidReference),
      (wrongOptionalFeed, PayloadProblem.InvalidReference),
      (
        ProviderError.CapabilityUnverified(
          providerId,
          TransitCapability.StaticSchedule,
          Some(null)
        ),
        PayloadProblem.Malformed
      )
    )
    val providerWideCapabilityError = ProviderError.CapabilityUnverified(
      providerId,
      TransitCapability.StaticSchedule,
      None
    )
    val validRateLimit = ProviderError.RateLimited(
      providerId,
      scheduleFeed.id,
      Some(retryAt)
    )
    val validTimeout = ProviderError.Timeout(providerId, scheduleFeed.id)
    val validUnavailable =
      ProviderError.Unavailable(providerId, scheduleFeed.id)

    def output(error: ProviderError) =
      makeAcquisition(
        request,
        version,
        Stream
          .emit(Left(error): Either[ProviderError, ScheduleChunk])
          .covary[IO]
      ).chunks.compile.toVector

    val agency = right(
      Agency.from(
        right(AgencyId.from(scheduleDatasetNamespace, "terminal-agency")),
        None
      )
    )
    val chunk = right(
      ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(agency)))
    )

    for
      invalidOutputs <- invalidErrors.traverse { case (error, problem) =>
        output(error).map(_ -> problem)
      }
      optionalOutput <- output(providerWideCapabilityError)
      timeoutOutput <- output(validTimeout)
      unavailableOutput <- output(validUnavailable)
      rateLimitOutput <- output(validRateLimit)
      terminalEffects <- Ref.of[IO, Int](0)
      terminalSequence =
        Stream.emit(Right(chunk)).covary[IO] ++
          Stream
            .emit(Left(foreignFeed): Either[ProviderError, ScheduleChunk])
            .covary[IO] ++
          Stream
            .eval(terminalEffects.update(_ + 1))
            .as(Right(chunk): Either[ProviderError, ScheduleChunk])
      terminalOutput <- makeAcquisition(
        request,
        version,
        terminalSequence
      ).chunks.compile.toVector
      effectsAfterTerminal <- terminalEffects.get
      emptyStream: Stream[IO, Either[ProviderError, ScheduleChunk]] =
        Stream.empty
      emptyAcquisition = makeAcquisition(request, version, emptyStream)
      emptyOutput <- emptyAcquisition.chunks.compile.toVector
      emptyCount <- consume(emptyAcquisition)
    yield
      invalidOutputs.foreach { case (records, problem) =>
        assertEquals(
          records,
          Vector(
            Left(
              ProviderError.InvalidPayload(
                request.providerId,
                request.feedId,
                problem
              )
            )
          )
        )
      }
      assertEquals(optionalOutput, Vector(Left(providerWideCapabilityError)))
      assertEquals(timeoutOutput, Vector(Left(validTimeout)))
      assertEquals(unavailableOutput, Vector(Left(validUnavailable)))
      assertEquals(rateLimitOutput, Vector(Left(validRateLimit)))
      assertEquals(terminalOutput.size, 2)
      assert(terminalOutput.head.isRight)
      assertEquals(
        terminalOutput.last,
        Left(
          ProviderError.InvalidPayload(
            request.providerId,
            request.feedId,
            PayloadProblem.InvalidReference
          )
        )
      )
      assertEquals(effectsAfterTerminal, 0)
      assertEquals(emptyOutput, Vector.empty)
      assertEquals(emptyCount, Right(0))
  }

  test("schedule Resource finalizes after upstream failure and cancellation") {
    for
      releases <- Ref.of[IO, Int](0)
      started <- Deferred[IO, Unit]
      request = scheduleRequest()
      version = scheduleVersion(datasetA)
      agency = right(
        Agency.from(
          right(AgencyId.from(scheduleDatasetNamespace, "resource-agency")),
          None
        )
      )
      chunk = right(
        ScheduleChunk.from(Vector(ScheduleRecord.AgencyValue(agency)))
      )
      cleanAcquisition = makeAcquisition(
        request,
        version,
        Stream.emit(Right(chunk)).covary[IO]
      )
      cleanProvider = new FixtureProvider(
        metadata(Vector(scheduleFeed)),
        _ =>
          Resource.make(IO.pure(Right(cleanAcquisition)))(_ =>
            releases.update(_ + 1)
          )
      )
      clean <- cleanProvider.fetchSchedule(request).use {
        case Left(error)  => IO.pure(Left(error))
        case Right(value) => consume(value)
      }
      afterClean <- releases.get
      typedError = ProviderError.Unavailable(providerId, scheduleFeed.id)
      typedErrorAcquisition = makeAcquisition(
        request,
        version,
        Stream.emit(Left(typedError)).covary[IO]
      )
      typedErrorProvider = new FixtureProvider(
        metadata(Vector(scheduleFeed)),
        _ =>
          Resource.make(IO.pure(Right(typedErrorAcquisition)))(_ =>
            releases.update(_ + 1)
          )
      )
      typed <- typedErrorProvider.fetchSchedule(request).use {
        case Left(error)  => IO.pure(Left(error))
        case Right(value) => consume(value)
      }
      afterTypedError <- releases.get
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
      assertEquals(clean, Right(1))
      assertEquals(afterClean, 1)
      assertEquals(typed, Left(typedError))
      assertEquals(afterTypedError, 2)
      assert(failed.isLeft)
      assertEquals(afterFailure, 3)
      assertEquals(afterCancellation, 4)
  }
