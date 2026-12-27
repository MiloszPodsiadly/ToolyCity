package toolycity.provider.krakow

import cats.effect.{Clock, IO, Resource}
import cats.syntax.all.*
import fs2.{Chunk, Stream}
import java.time.Instant
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.provider.*

/** Typed result for the canonical root importer. A modified archive carries a
  * replayable in-memory source whose lifetime is bounded by the surrounding
  * Resource. Its validators can be accepted only after canonical import.
  */
private[toolycity] sealed trait KrakowStaticScheduleFetch

private[toolycity] object KrakowStaticScheduleFetch:
  final case class Modified(
      input: GtfsScheduleInput[IO],
      retrievedAt: Instant,
      private val accept: IO[Unit]
  ) extends KrakowStaticScheduleFetch:
    private[toolycity] def acceptAfterImport: IO[Unit] = accept

  case object NotModified extends KrakowStaticScheduleFetch
  final case class Failed(error: ProviderError)
      extends KrakowStaticScheduleFetch

private[toolycity] final case class KrakowMeasured[+A](
    value: A,
    statistics: KrakowHttpStatistics,
    contentFingerprint: Option[String] = None
)

final class KrakowTransitProvider private[krakow] (
    private val transport: KrakowHttpTransport[IO],
    private val validators: KrakowValidatorStore[IO],
    private val limits: GtfsLimits,
    private val configurationGeneration: String
) extends TransitProvider[IO]:
  override val metadata: ProviderMetadata = KrakowProviderCatalog.metadata

  override def fetchSchedule(
      request: ScheduleRequest
  ): Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]] =
    catalogScheduleFeed(request) match
      case Left(error) =>
        Resource.pure(
          Left(error): Either[
            ProviderError,
            ScheduleAcquisition[IO]
          ]
        )
      case Right(feed) =>
        Resource.eval(Clock[IO].monotonic).flatMap { operationStarted =>
          val operationBudget = staticOperationTimeout
          KrakowStaticArchiveAdmission
            .permit(operationBudget)
            .flatMap { _ =>
              Resource.eval(Clock[IO].monotonic).flatMap { admittedAt =>
                val transportBudget =
                  (operationBudget - (admittedAt - operationStarted))
                    .max(Duration.Zero)
                if transportBudget <= Duration.Zero then
                  Resource.pure(Left(timeout(request)))
                else
                  transport
                    .fetch(feed, remainingSessionBudget = Some(transportBudget))
                    .flatMap {
                      case KrakowTransportResult.Modified(payload, _, _) =>
                        Resource.eval(Clock[IO].monotonic).flatMap {
                          fetchedAt =>
                            val remaining =
                              (operationBudget - (fetchedAt - operationStarted))
                                .max(Duration.Zero)
                            val parserBudget = remaining.min(limits.maxElapsed)
                            if parserBudget <= Duration.Zero then
                              Resource.pure(Left(timeout(request)))
                            else
                              GtfsParserConcurrency
                                .permit[IO](
                                  limits.maxConcurrentAcquisitions,
                                  parserBudget
                                )
                                .flatMap { ownership =>
                                  Resource
                                    .eval(
                                      ownership.within(
                                        Clock[IO].realTimeInstant.flatMap {
                                          retrievedAt =>
                                            GtfsSchedulePreparation.prepare[IO](
                                              request,
                                              payload.toArray,
                                              retrievedAt,
                                              limits,
                                              ownership,
                                              Some(
                                                KrakowTransitProvider
                                                  .sourceProvenance(feed)
                                              )
                                            )
                                        },
                                        IO.raiseError(
                                          new GtfsParserConcurrency.CapacityDeadlineExceeded
                                        )
                                      )
                                    )
                                    .map {
                                      case Left(_) =>
                                        Left(invalidReference(request))
                                      case Right(prepared) =>
                                        prepared.acquisition
                                    }
                                }
                                .handleErrorWith {
                                  case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
                                    Resource.pure(Left(timeout(request)))
                                  case error =>
                                    Resource.eval(IO.raiseError(error))
                                }
                        }
                      case KrakowTransportResult.NotModified(_) =>
                        Resource.pure(Left(unavailable(feed)))
                      case KrakowTransportResult.Failed(error, _) =>
                        Resource.pure(Left(error))
                    }
              }
            }
            .handleErrorWith {
              case _: KrakowStaticArchiveAdmission.AdmissionCapacityExceeded =>
                Resource.pure(Left(unavailable(feed)))
              case _: KrakowStaticArchiveAdmission.CapacityDeadlineExceeded =>
                Resource.pure(Left(timeout(request)))
              case error => Resource.eval(IO.raiseError(error))
            }
        }

  /** Fetches one static representation for the root's canonical importer. The
    * HTTP permit remains held until that import finishes and releases this
    * Resource. No archive is written to disk or fetched by a replay open.
    */
  private[toolycity] def fetchStaticScheduleInput(
      request: ScheduleRequest,
      remainingSessionBudget: Option[FiniteDuration] = None,
      acceptanceScope: String = "read-only-spi",
      allowConditionals: Boolean = false
  ): Resource[IO, KrakowStaticScheduleFetch] =
    fetchStaticScheduleMeasured(
      request,
      remainingSessionBudget,
      acceptanceScope = acceptanceScope,
      allowConditionals = allowConditionals
    ).map(_.value)

  private[toolycity] def fetchStaticScheduleMeasured(
      request: ScheduleRequest,
      remainingSessionBudget: Option[FiniteDuration] = None,
      maxAttempts: Int = 2,
      maxBodyBytes: Option[Long] = None,
      acceptanceScope: String = "read-only-spi",
      allowConditionals: Boolean = false
  ): Resource[IO, KrakowMeasured[KrakowStaticScheduleFetch]] =
    catalogScheduleFeed(request) match
      case Left(error) =>
        Resource.pure(
          KrakowMeasured(
            KrakowStaticScheduleFetch.Failed(error),
            noStatistics
          )
        )
      case Right(feed) =>
        val generation = validatorGeneration(request, acceptanceScope)
        if !KrakowTransitProvider.validGeneration(generation) then
          Resource.pure(
            KrakowMeasured(
              KrakowStaticScheduleFetch.Failed(invalidReference(request)),
              noStatistics
            )
          )
        else
          Resource.eval(Clock[IO].monotonic).flatMap { operationStarted =>
            val operationBudget = remainingSessionBudget.fold(
              transport.staticOperationTimeout
            )(_.min(transport.staticOperationTimeout))
            val timedOut = KrakowMeasured(
              KrakowStaticScheduleFetch.Failed(timeout(request)),
              noStatistics
            )
            KrakowStaticArchiveAdmission
              .permit(operationBudget)
              .flatMap { _ =>
                Resource.eval(Clock[IO].monotonic).flatMap { admittedAt =>
                  val transportBudget =
                    (operationBudget - (admittedAt - operationStarted))
                      .max(Duration.Zero)
                  if transportBudget <= Duration.Zero then
                    Resource.pure(timedOut)
                  else
                    val token =
                      if allowConditionals then
                        Resource.eval(
                          validators
                            .begin(feed, generation, acceptanceScope)
                            .map(Some(_))
                        )
                      else Resource.pure[IO, Option[Long]](None)
                    token.flatMap { currentToken =>
                      Resource.eval(Clock[IO].monotonic).flatMap {
                        beforeTransport =>
                          val remainingTransportBudget =
                            (operationBudget -
                              (beforeTransport - operationStarted)).max(
                              Duration.Zero
                            )
                          if remainingTransportBudget <= Duration.Zero then
                            Resource.pure(timedOut)
                          else
                            transport
                              .fetch(
                                feed,
                                validatorStore = Option.when(allowConditionals)(
                                  validators
                                ),
                                configurationGeneration = generation,
                                remainingSessionBudget = Some(
                                  remainingTransportBudget
                                ),
                                maxAttempts = maxAttempts,
                                maxBodyBytes = maxBodyBytes,
                                validatorContextId = Some(acceptanceScope)
                              )
                              .flatMap {
                                case KrakowTransportResult.Modified(
                                      payload,
                                      responseValidators,
                                      statistics
                                    ) =>
                                  Resource
                                    .eval(Clock[IO].realTimeInstant)
                                    .map { retrievedAt =>
                                      val immutableBytes = payload.toArray
                                      val source = ReplayableZipInput
                                        .from[IO](() =>
                                          Resource.pure(
                                            Stream
                                              .chunk(
                                                Chunk
                                                  .array(immutableBytes.clone())
                                              )
                                              .covary[IO]
                                          )
                                        )
                                        .fold(
                                          _ =>
                                            throw new IllegalStateException(
                                              "missing GTFS source"
                                            ),
                                          identity
                                        )
                                      val input = GtfsScheduleInput
                                        .from(
                                          request,
                                          source,
                                          Some(
                                            KrakowTransitProvider
                                              .sourceProvenance(feed)
                                          )
                                        )
                                        .fold(
                                          _ =>
                                            throw new IllegalStateException(
                                              "missing GTFS request"
                                            ),
                                          identity
                                        )
                                      KrakowMeasured(
                                        KrakowStaticScheduleFetch.Modified(
                                          input,
                                          retrievedAt,
                                          currentToken.fold(IO.unit)(token =>
                                            validators.commitAccepted(
                                              feed,
                                              generation,
                                              acceptanceScope,
                                              token,
                                              responseValidators
                                            )
                                          )
                                        ),
                                        statistics,
                                        Some(payload.sha256)
                                      )
                                    }
                                case KrakowTransportResult.NotModified(
                                      statistics
                                    ) =>
                                  Resource.pure(
                                    KrakowMeasured(
                                      KrakowStaticScheduleFetch.NotModified,
                                      statistics
                                    )
                                  )
                                case KrakowTransportResult.Failed(
                                      error,
                                      statistics
                                    ) =>
                                  Resource.pure(
                                    KrakowMeasured(
                                      KrakowStaticScheduleFetch.Failed(error),
                                      statistics
                                    )
                                  )
                              }
                      }
                    }
                }
              }
              .handleErrorWith {
                case _: KrakowStaticArchiveAdmission.AdmissionCapacityExceeded =>
                  Resource.pure(
                    KrakowMeasured(
                      KrakowStaticScheduleFetch.Failed(unavailable(feed)),
                      noStatistics
                    )
                  )
                case _: KrakowStaticArchiveAdmission.CapacityDeadlineExceeded =>
                  Resource.pure(timedOut)
                case error => Resource.eval(IO.raiseError(error))
              }
          }

  private[toolycity] def invalidateStaticValidators(
      request: ScheduleRequest,
      acceptanceScope: String
  ): IO[Unit] =
    catalogScheduleFeed(request) match
      case Left(_)     => IO.unit
      case Right(feed) =>
        val generation = validatorGeneration(request, acceptanceScope)
        validators.invalidate(feed, generation, acceptanceScope)

  private[toolycity] def validatorContextResource(
      contextId: String
  ): Resource[IO, Unit] =
    Resource.make(validators.openContext(contextId))(_ =>
      validators.closeContext(contextId)
    )

  private[toolycity] def staticOperationTimeout: FiniteDuration =
    transport.staticOperationTimeout

  private[toolycity] def maximumStaticBodyBytes: Long =
    limits.maxCompressedZipBytes

  private[toolycity] def validatorStateCounts: IO[(Int, Int, Int)] =
    validators.stateCounts

  override def fetchVehicleObservations(
      request: VehicleObservationsRequest
  ): IO[Either[ProviderError, FeedSnapshot[VehicleObservation]]] =
    fetchRealtime(
      request,
      KrakowFeedKind.VehiclePositions,
      TransitCapability.VehiclePositions,
      VehicleObservationsRequest.from
    ).map(_.flatMap {
      case GtfsRealtimeSnapshot.VehiclePositions(value) => Right(value)
      case _ => Left(invalidRealtimeReference(request))
    })

  override def fetchTripUpdates(
      request: TripUpdatesRequest
  ): IO[Either[ProviderError, FeedSnapshot[TripUpdate]]] =
    fetchRealtime(
      request,
      KrakowFeedKind.TripUpdates,
      TransitCapability.TripUpdates,
      TripUpdatesRequest.from
    ).map(_.flatMap {
      case GtfsRealtimeSnapshot.TripUpdates(value) => Right(value)
      case _ => Left(invalidRealtimeReference(request))
    })

  override def fetchServiceAlerts(
      request: ServiceAlertsRequest
  ): IO[Either[ProviderError, FeedSnapshot[ServiceAlert]]] =
    fetchRealtime(
      request,
      KrakowFeedKind.ServiceAlerts,
      TransitCapability.ServiceAlerts,
      ServiceAlertsRequest.from
    ).map(_.flatMap {
      case GtfsRealtimeSnapshot.ServiceAlerts(value) => Right(value)
      case _ => Left(invalidRealtimeReference(request))
    })

  override def fetchStopDepartures(
      request: StopDeparturesRequest
  ): IO[Either[ProviderError, FeedSnapshot[DeparturePrediction]]] =
    IO.pure(
      Left(
        ProviderError.UnsupportedCapability(
          KrakowProviderCatalog.providerId,
          TransitCapability.StopDepartures,
          Option(request).map(_.scope.feedId)
        )
      )
    )

  private def catalogScheduleFeed(
      request: ScheduleRequest
  ): Either[ProviderError, KrakowFeed] =
    if request == null || request.providerId != KrakowProviderCatalog.providerId ||
      request.purpose == null ||
      request.identityNamespace == null
    then Left(invalidReference(request))
    else
      KrakowProviderCatalog
        .feed(request.feedId, request.datasetId)
        .filter(_.feedKind == KrakowFeedKind.StaticSchedule)
        .filter(_.identityNamespace == request.identityNamespace)
        .filter(
          _.identityNamespace == SourceNamespace.forDataset(request.datasetId)
        )
        .filter(_.datasetId.providerId == request.providerId)
        .filter(_ =>
          request.sourceScope.capability == TransitCapability.StaticSchedule &&
            request.sourceScope.region == Some(
              KrakowProviderCatalog.regionId
            ) &&
            request.sourceScope.network == Some(
              KrakowProviderCatalog.networkId
            ) &&
            request.sourceScope.mode.isEmpty &&
            request.sourceScope.isEntireDeclaredCoverageSelection
        )
        .filter(feed =>
          feed.feedKind.identityRoles.forall(role =>
            request.sourceScope.hasReferenceAuthority(
              request.identityNamespace,
              role
            )
          )
        ) match
        case None => Left(invalidReference(request))
        case Some(feed) if request.purpose == AdmissionPurpose.Production =>
          Left(
            ProviderError.CapabilityUnverified(
              KrakowProviderCatalog.providerId,
              TransitCapability.StaticSchedule,
              Some(feed.id)
            )
          )
        case Some(feed)
            if request.purpose == AdmissionPurpose.ControlledValidation =>
          Right(feed)
        case Some(_) => Left(invalidReference(request))

  private def fetchRealtime(
      request: RealtimeRequest,
      expectedKind: KrakowFeedKind,
      capability: TransitCapability,
      requestAtReceipt: (RealtimeFeedScope, Instant) => Either[
        DomainError,
        RealtimeRequest
      ]
  ): IO[Either[ProviderError, GtfsRealtimeSnapshot]] =
    fetchRealtimeMeasured(request, expectedKind, capability, requestAtReceipt)
      .map(_.value)

  private[krakow] def fetchRealtimeForValidation(
      request: RealtimeRequest,
      expectedKind: KrakowFeedKind,
      remainingSessionBudget: Option[FiniteDuration],
      maxAttempts: Int,
      maxBodyBytes: Option[Long],
      onStatistics: KrakowHttpStatistics => IO[Unit] = _ => IO.unit
  ): IO[KrakowMeasured[Either[ProviderError, GtfsRealtimeSnapshot]]] =
    val requestAtReceipt: (RealtimeFeedScope, Instant) => Either[
      DomainError,
      RealtimeRequest
    ] = expectedKind match
      case KrakowFeedKind.VehiclePositions => VehicleObservationsRequest.from
      case KrakowFeedKind.TripUpdates      => TripUpdatesRequest.from
      case KrakowFeedKind.ServiceAlerts    => ServiceAlertsRequest.from
      case KrakowFeedKind.StaticSchedule   =>
        (scope, _) => Left(InvalidSchedule("static feeds are not realtime"))
    fetchRealtimeMeasured(
      request,
      expectedKind,
      expectedKind.capability,
      requestAtReceipt,
      remainingSessionBudget,
      maxAttempts,
      maxBodyBytes,
      onStatistics
    )

  private def fetchRealtimeMeasured(
      request: RealtimeRequest,
      expectedKind: KrakowFeedKind,
      capability: TransitCapability,
      requestAtReceipt: (RealtimeFeedScope, Instant) => Either[
        DomainError,
        RealtimeRequest
      ],
      remainingSessionBudget: Option[FiniteDuration] = None,
      maxAttempts: Int = 2,
      maxBodyBytes: Option[Long] = None,
      onStatistics: KrakowHttpStatistics => IO[Unit] = _ => IO.unit
  ): IO[KrakowMeasured[Either[ProviderError, GtfsRealtimeSnapshot]]] =
    catalogRealtimeFeed(request, expectedKind, capability) match
      case Left(error) => IO.pure(KrakowMeasured(Left(error), noStatistics))
      case Right(feed) =>
        transport
          .fetch(
            feed,
            remainingSessionBudget = remainingSessionBudget,
            maxAttempts = maxAttempts,
            maxBodyBytes = maxBodyBytes
          )
          .use {
            case KrakowTransportResult.Modified(payload, _, statistics) =>
              onStatistics(statistics) *> transport.completedAt.flatMap {
                receivedAt =>
                  val parsedInput = for
                    finalRequest <- requestAtReceipt(
                      request.scope,
                      receivedAt
                    ).left
                      .map(_ => invalidRealtimeReference(request))
                    input <- GtfsRealtimeInput
                      .from(
                        finalRequest,
                        Resource.pure(
                          Stream
                            .chunk(Chunk.array(payload.toArray))
                            .covary[IO]
                        )
                      )
                      .left
                      .map(_ => invalidRealtimeReference(request))
                  yield input
                  parsedInput match
                    case Left(error) =>
                      IO.pure(KrakowMeasured(Left(error), statistics))
                    case Right(input) =>
                      GtfsRealtimeParser.parse(input, limits).map {
                        case Right(snapshot) =>
                          KrakowMeasured(
                            Right(snapshot),
                            statistics,
                            Some(payload.sha256)
                          )
                        case Left(error) =>
                          KrakowMeasured(
                            Left(
                              error.toProviderError(feed.id.providerId, feed.id)
                            ),
                            statistics,
                            Some(payload.sha256)
                          )
                      }
              }
            case KrakowTransportResult.NotModified(statistics) =>
              onStatistics(statistics) *>
                IO.pure(KrakowMeasured(Left(unavailable(feed)), statistics))
            case KrakowTransportResult.Failed(error, statistics) =>
              onStatistics(statistics) *> IO.pure(
                KrakowMeasured(Left(error), statistics)
              )
          }

  private def catalogRealtimeFeed(
      request: RealtimeRequest,
      expectedKind: KrakowFeedKind,
      capability: TransitCapability
  ): Either[ProviderError, KrakowFeed] =
    val fallback = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
        expectedKind
      )
      .get
    if request == null || request.scope == null then
      Left(invalidRealtimeReference(request, fallback))
    else
      val scope = request.scope
      KrakowProviderCatalog
        .feed(scope.feedId, scope.datasetId)
        .filter(_.feedKind == expectedKind)
        .filter(_.identityNamespace == scope.identityNamespace)
        .filter(_.datasetId.providerId == scope.providerId)
        .filter(_ => scope.providerId == KrakowProviderCatalog.providerId)
        .filter(_ => scope.capability == capability)
        .filter(_ =>
          scope.sourceScope.region == Some(KrakowProviderCatalog.regionId)
        )
        .filter(_ =>
          scope.sourceScope.network == Some(KrakowProviderCatalog.networkId)
        )
        .filter(_ => scope.sourceScope.mode.isEmpty)
        .filter(_ => scope.sourceScope.isEntireDeclaredCoverageSelection)
        .filter(_ =>
          scope.purpose == AdmissionPurpose.ControlledValidation
        ) match
        case Some(feed)                                           => Right(feed)
        case None if scope.purpose == AdmissionPurpose.Production =>
          Left(unverified(request, capability))
        case None => Left(invalidRealtimeReference(request))

  private def invalidRealtimeReference(
      request: RealtimeRequest,
      fallback: KrakowFeed = KrakowProviderCatalog
        .feed(
          KrakowProviderCatalog.datasetIdFor(KrakowDatasetCode.A),
          KrakowFeedKind.VehiclePositions
        )
        .get
  ): ProviderError =
    ProviderError.InvalidPayload(
      Option(request)
        .map(_.scope)
        .map(_.providerId)
        .getOrElse(KrakowProviderCatalog.providerId),
      Option(request).map(_.scope).map(_.feedId).getOrElse(fallback.id),
      PayloadProblem.InvalidReference
    )

  private def purposeGeneration(purpose: AdmissionPurpose): String =
    val suffix = purpose match
      case AdmissionPurpose.Production           => "production"
      case AdmissionPurpose.ControlledValidation => "controlled-validation"
    s"$configurationGeneration-$suffix"

  private def validatorGeneration(
      request: ScheduleRequest,
      acceptanceScope: String
  ): String =
    val geographicScope =
      s"${request.sourceScope.region.map(_.value).getOrElse("")}\u0000${request.sourceScope.network.map(_.value).getOrElse("")}"
    val context = s"$acceptanceScope\u0000$geographicScope"
    val digest = java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(context.getBytes(java.nio.charset.StandardCharsets.UTF_8))
    s"${purposeGeneration(request.purpose)}-${java.util.HexFormat.of().formatHex(digest).take(32)}"

  private def invalidReference(request: ScheduleRequest): ProviderError =
    ProviderError.InvalidPayload(
      Option(request)
        .map(_.providerId)
        .getOrElse(KrakowProviderCatalog.providerId),
      Option(request)
        .map(_.feedId)
        .getOrElse(KrakowProviderCatalog.feeds.head.id),
      PayloadProblem.InvalidReference
    )

  private def unavailable(feed: KrakowFeed): ProviderError =
    ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id)

  private def timeout(request: ScheduleRequest): ProviderError =
    ProviderError.Timeout(request.providerId, request.feedId)

  private def unverified(
      request: RealtimeRequest,
      capability: TransitCapability
  ): ProviderError =
    ProviderError.CapabilityUnverified(
      KrakowProviderCatalog.providerId,
      capability,
      Option(request).map(_.scope.feedId)
    )

  private def noStatistics: KrakowHttpStatistics =
    KrakowHttpStatistics(Vector.empty, scala.concurrent.duration.Duration.Zero)

object KrakowTransitProvider:
  private[krakow] def sourceProvenance(
      feed: KrakowFeed
  ): ScheduleSourceProvenance =
    ScheduleSourceProvenance
      .from(
        Some(java.net.URI.create(feed.endpoint.renderString)),
        None,
        Vector.empty,
        None,
        None
      )
      .fold(
        _ => throw new IllegalStateException("invalid GTFS source provenance"),
        identity
      )

  def resource(
      limits: GtfsLimits = GtfsLimits.defaults,
      configurationGeneration: String = "krakow-catalog-v1"
  ): Resource[IO, KrakowTransitProvider] =
    require(
      limits != null && validGeneration(configurationGeneration),
      "invalid Krakow provider settings"
    )
    for
      transport <- KrakowHttpTransport.resource(limits)
      validators <- Resource.eval(KrakowValidatorStore.create[IO])
    yield new KrakowTransitProvider(
      transport,
      validators,
      limits,
      configurationGeneration
    )

  private[krakow] def injected(
      transport: KrakowHttpTransport[IO],
      limits: GtfsLimits = GtfsLimits.defaults,
      configurationGeneration: String = "krakow-test-v1"
  ): IO[KrakowTransitProvider] =
    if transport == null || limits == null || !validGeneration(
        configurationGeneration
      )
    then
      IO.raiseError(
        new IllegalArgumentException("invalid Krakow provider settings")
      )
    else
      KrakowValidatorStore.create[IO].map { validators =>
        new KrakowTransitProvider(
          transport,
          validators,
          limits,
          configurationGeneration
        )
      }

  private[krakow] def validGeneration(value: String): Boolean =
    value != null && value.nonEmpty && value.length <= 96 &&
      value.forall(ch =>
        ch.isLetterOrDigit || ch == '-' || ch == '_' || ch == '.'
      )
