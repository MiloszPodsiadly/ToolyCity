package toolycity.provider.krakow

import cats.effect.{IO, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.concurrent.duration.*
import munit.CatsEffectSuite
import org.http4s.{Request, Response, Status}
import org.http4s.client.Client
import toolycity.domain.*
import toolycity.gtfs.GtfsLimits
import toolycity.provider.*

final class KrakowTransitProviderSuite extends CatsEffectSuite:
  private val fixedNow = Instant.parse("2026-12-19T12:00:00Z")

  private def right[E, A](value: Either[E, A]): A =
    value.fold(error => fail(String.valueOf(error)), identity)

  private def request(code: KrakowDatasetCode): ScheduleRequest =
    val feed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(code),
        KrakowFeedKind.StaticSchedule
      )
      .get
    right(
      ScheduleRequest.from(
        KrakowProviderCatalog.metadata,
        feed.id,
        feed.datasetId,
        feed.identityNamespace,
        AdmissionPurpose.ControlledValidation,
        region = Some(KrakowProviderCatalog.regionId),
        network = Some(KrakowProviderCatalog.networkId)
      )
    )

  private def metadata(
      certification: ProviderCertification,
      wideStaticSelectors: Boolean = false
  ): ProviderMetadata =
    val original = KrakowProviderCatalog.metadata
    val coverage =
      if wideStaticSelectors then
        right(
          ProviderCoverage.from(
            DeclaredCoverage.ProviderWide,
            DeclaredCoverage.ProviderWide
          )
        )
      else original.coverage
    val feeds = original.feeds.map { feed =>
      if !wideStaticSelectors || feed.kind != FeedKind.StaticSchedule then feed
      else
        val capabilities = feed.capabilities.map { declaration =>
          if declaration.capability != TransitCapability.StaticSchedule then
            declaration
          else
            right(
              CapabilityDeclaration.from(
                declaration.capability,
                declaration.support,
                DeclaredCoverage.ProviderWide,
                DeclaredCoverage.ProviderWide
              )
            )
        }
        right(
          FeedDescriptor.from(
            feed.id,
            feed.kind,
            feed.format,
            feed.scopes,
            capabilities,
            feed.updateSemantics
          )
        )
    }
    right(
      ProviderMetadata.from(
        original.providerId,
        original.name,
        coverage,
        original.datasets,
        feeds,
        certification,
        original.operationalState
      )
    )

  private def requestFrom(
      metadata: ProviderMetadata,
      code: KrakowDatasetCode,
      purpose: AdmissionPurpose,
      region: Option[RegionId],
      network: Option[NetworkId]
  ): Either[DomainError, ScheduleRequest] =
    val feed = KrakowProviderCatalog
      .feed(
        KrakowProviderCatalog.datasetIdFor(code),
        KrakowFeedKind.StaticSchedule
      )
      .get
    ScheduleRequest.from(
      metadata,
      feed.id,
      feed.datasetId,
      feed.identityNamespace,
      purpose,
      region,
      network
    )

  private def archive(code: KrakowDatasetCode): Array[Byte] =
    val suffix = code.key
    val tables = Vector(
      "agency.txt" ->
        s"agency_id,agency_name,agency_url,agency_timezone\nagency-$suffix,Agency $suffix,https://example.test,Europe/Warsaw\n",
      "stops.txt" ->
        s"stop_id,stop_name,stop_lat,stop_lon\nstop-$suffix,Stop $suffix,50.0600,19.9400\n",
      "routes.txt" ->
        s"route_id,route_type,agency_id,route_short_name\nroute-$suffix,3,agency-$suffix,1\n",
      "trips.txt" ->
        s"route_id,service_id,trip_id\nroute-$suffix,service-$suffix,trip-$suffix\n",
      "stop_times.txt" ->
        s"trip_id,arrival_time,departure_time,stop_id,stop_sequence\ntrip-$suffix,08:00:00,08:00:00,stop-$suffix,1\n",
      "calendar_dates.txt" ->
        s"service_id,date,exception_type\nservice-$suffix,20261217,1\n",
      "feed_info.txt" ->
        (
          "feed_publisher_name,feed_publisher_url,feed_lang,feed_version\n" +
            "Example Transit,https://example.test,en,fixture-2026\n"
        )
    )
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    tables.foreach { case (name, value) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(value.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def response(bytes: Array[Byte]): Response[IO] =
    Response[IO](status = Status.Ok)
      .withBodyStream(Stream.emits(bytes).covary[IO])

  test("A, M and T use the same validated adapter with dataset-local IDs") {
    val fixtures =
      KrakowDatasetCode.values.toVector.map(code => code -> archive(code))
    for
      requests <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      client = Client[IO] { request =>
        val bytes = fixtures
          .find { case (code, _) =>
            KrakowProviderCatalog
              .feed(
                KrakowProviderCatalog.datasetIdFor(code),
                KrakowFeedKind.StaticSchedule
              )
              .exists(_.endpoint == request.uri)
          }
          .map(_._2)
          .getOrElse(Array.emptyByteArray)
        Resource.eval(requests.update(_ :+ request).as(response(bytes)))
      }
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      provider <- KrakowTransitProvider.injected(transport)
      results <- fixtures.traverse { case (code, _) =>
        val authorized = request(code)
        provider.fetchSchedule(authorized).use {
          case Left(error)  => IO.raiseError(new AssertionError(error.toString))
          case Right(value) =>
            value.chunks.compile.toVector
              .map(chunks => (authorized.datasetId, value.version.id, chunks))
        }
      }
      observed <- requests.get
      validatorCounts <- provider.validatorStateCounts
    yield
      assertEquals(observed.length, 3)
      assertEquals(validatorCounts, (0, 0, 0))
      assertEquals(
        observed.map(_.method),
        Vector.fill(3)(org.http4s.Method.GET)
      )
      assertEquals(results.map(_._1).distinct.size, 3)
      assertEquals(results.map(_._2).distinct.size, 3)
      results.foreach { case (datasetId, versionId, chunks) =>
        assertEquals(versionId.datasetId, datasetId)
        val agencies = chunks.collect { case Right(chunk) =>
          chunk.records.collect { case ScheduleRecord.AgencyValue(value) =>
            value.id.namespace
          }
        }.flatten
        assert(agencies.nonEmpty)
        assert(agencies.forall(_ == SourceNamespace.forDataset(datasetId)))
      }
  }

  test("a request outside the catalog is rejected before any HTTP request") {
    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      client = Client[IO] { request =>
        Resource.eval(
          observed
            .update(_ :+ request)
            .as(response(archive(KrakowDatasetCode.A)))
        )
      }
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      provider <- KrakowTransitProvider.injected(transport)
      result <- provider.fetchSchedule(null).use(IO.pure)
      calls <- observed.get
    yield
      assert(result.isLeft)
      assertEquals(calls, Vector.empty)
  }

  test(
    "both static acquisition paths fail closed for production and incomplete selectors"
  ) {
    val verifiedMetadata = metadata(ProviderCertification.Verified)
    val wideMetadata = metadata(
      ProviderCertification.Proposed,
      wideStaticSelectors = true
    )
    val production = right(
      requestFrom(
        verifiedMetadata,
        KrakowDatasetCode.A,
        AdmissionPurpose.Production,
        Some(KrakowProviderCatalog.regionId),
        Some(KrakowProviderCatalog.networkId)
      )
    )
    val missingSelectors = right(
      requestFrom(
        wideMetadata,
        KrakowDatasetCode.A,
        AdmissionPurpose.ControlledValidation,
        None,
        None
      )
    )
    val wrongSelectors = right(
      requestFrom(
        wideMetadata,
        KrakowDatasetCode.A,
        AdmissionPurpose.ControlledValidation,
        Some(right(RegionId.from("other-region"))),
        Some(right(NetworkId.from("other-network")))
      )
    )
    val narrowedWideSelection = right(
      requestFrom(
        wideMetadata,
        KrakowDatasetCode.A,
        AdmissionPurpose.ControlledValidation,
        Some(KrakowProviderCatalog.regionId),
        Some(KrakowProviderCatalog.networkId)
      )
    )
    val requests = Vector(
      production,
      missingSelectors,
      wrongSelectors,
      narrowedWideSelection
    )

    for
      observed <- Ref.of[IO, Vector[Request[IO]]](Vector.empty)
      client = Client[IO] { request =>
        Resource.eval(
          observed
            .update(_ :+ request)
            .as(response(archive(KrakowDatasetCode.A)))
        )
      }
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      provider <- KrakowTransitProvider.injected(transport)
      results <- requests.traverse { value =>
        for
          direct <- provider.fetchSchedule(value).use(IO.pure)
          measured <- provider.fetchStaticScheduleMeasured(value).use(IO.pure)
        yield (direct.left.toOption, measured.value)
      }
      calls <- observed.get
    yield
      assertEquals(
        results.head._1.collect {
          case error: ProviderError.CapabilityUnverified => error.capability
        },
        Some(TransitCapability.StaticSchedule)
      )
      results.tail.foreach { case (directError, measuredResult) =>
        assert(directError.exists(_.isInstanceOf[ProviderError.InvalidPayload]))
        assert(
          measuredResult match
            case KrakowStaticScheduleFetch.Failed(
                  _: ProviderError.InvalidPayload
                ) =>
              true
            case _ => false
        )
      }
      assert(
        results.head._2 match
          case KrakowStaticScheduleFetch.Failed(
                _: ProviderError.CapabilityUnverified
              ) =>
            true
          case _ => false
      )
      assertEquals(calls, Vector.empty)
  }

  test(
    "static archive admission is shared and held through direct consumption"
  ) {
    for
      firstRequests <- Ref.of[IO, Int](0)
      secondRequests <- Ref.of[IO, Int](0)
      firstRetained <- cats.effect.Deferred[IO, Unit]
      releaseFirst <- cats.effect.Deferred[IO, Unit]
      firstClient = Client[IO] { _ =>
        Resource.eval(
          firstRequests.update(_ + 1).as(response(archive(KrakowDatasetCode.A)))
        )
      }
      secondClient = Client[IO] { _ =>
        Resource.eval(
          secondRequests
            .update(_ + 1)
            .as(response(archive(KrakowDatasetCode.M)))
        )
      }
      firstTransport <- KrakowHttpTransport.injected(
        firstClient,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      secondTransport <- KrakowHttpTransport.injected(
        secondClient,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      firstProvider <- KrakowTransitProvider.injected(firstTransport)
      secondProvider <- KrakowTransitProvider.injected(secondTransport)
      first <- firstProvider
        .fetchSchedule(request(KrakowDatasetCode.A))
        .use {
          case Left(error) =>
            IO.raiseError[Unit](new AssertionError(error.toString))
          case Right(acquisition) =>
            firstRetained.complete(()).void *>
              releaseFirst.get *> acquisition.chunks.compile.drain
        }
        .start
      result <-
        (for
          _ <- firstRetained.get.timeout(5.seconds)
          baseline <- IO.delay(KrakowStaticArchiveAdmission.waitingCount)
          waiting <- secondProvider
            .fetchStaticScheduleMeasured(request(KrakowDatasetCode.M))
            .use(IO.pure)
            .start
          _ <- awaitArchiveWaiterAbove(baseline)
          requestsWhileWaiting <- secondRequests.get
          _ <- waiting.cancel
          waitingCountAfterCancel <- IO.delay(
            KrakowStaticArchiveAdmission.waitingCount
          )
          timedOut <- secondProvider
            .fetchStaticScheduleMeasured(
              request(KrakowDatasetCode.M),
              remainingSessionBudget = Some(50.millis)
            )
            .use(IO.pure)
          requestsAfterTimeout <- secondRequests.get
          _ <- releaseFirst.complete(())
          firstResult <- first.join
          _ <- firstResult match
            case cats.effect.Outcome.Succeeded(value) => value
            case cats.effect.Outcome.Errored(error)   => IO.raiseError(error)
            case cats.effect.Outcome.Canceled()       =>
              IO.raiseError(new AssertionError("first archive owner canceled"))
          recovered <- secondProvider
            .fetchStaticScheduleMeasured(request(KrakowDatasetCode.M))
            .use(IO.pure)
          finalRequests <- secondRequests.get
          firstRequestCount <- firstRequests.get
        yield (
          baseline,
          requestsWhileWaiting,
          waitingCountAfterCancel,
          timedOut.value,
          requestsAfterTimeout,
          recovered.value,
          finalRequests,
          firstRequestCount
        )).guarantee(releaseFirst.complete(()).void *> first.cancel)
    yield
      val (
        baseline,
        waitingRequests,
        waitingCount,
        timeoutResult,
        timedOutRequests,
        recovered,
        finalRequests,
        firstRequestCount
      ) = result
      assertEquals(waitingRequests, 0)
      assert(waitingCount <= baseline)
      assert(
        timeoutResult match
          case KrakowStaticScheduleFetch.Failed(_: ProviderError.Timeout) =>
            true
          case _ => false
      )
      assertEquals(timedOutRequests, 0)
      assert(
        recovered match
          case KrakowStaticScheduleFetch.Modified(_, _, _) => true
          case _                                           => false
      )
      assertEquals(finalRequests, 1)
      assertEquals(firstRequestCount, 1)
  }

  test("canceling a blocked static download releases archive admission") {
    for
      downloadStarted <- cats.effect.Deferred[IO, Unit]
      blockDownload <- cats.effect.Deferred[IO, Unit]
      laterRequests <- Ref.of[IO, Int](0)
      blockedClient = Client[IO] { _ =>
        val body =
          Stream
            .eval(downloadStarted.complete(()).void *> blockDownload.get)
            .drain ++ Stream.emits(archive(KrakowDatasetCode.A)).covary[IO]
        Resource.eval(
          IO.pure(Response[IO](status = Status.Ok).withBodyStream(body))
        )
      }
      laterClient = Client[IO] { _ =>
        Resource.eval(
          laterRequests
            .update(_ + 1)
            .as(response(archive(KrakowDatasetCode.M)))
        )
      }
      blockedTransport <- KrakowHttpTransport.injected(
        blockedClient,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      laterTransport <- KrakowHttpTransport.injected(
        laterClient,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      blockedProvider <- KrakowTransitProvider.injected(blockedTransport)
      laterProvider <- KrakowTransitProvider.injected(laterTransport)
      downloading <- blockedProvider
        .fetchStaticScheduleMeasured(request(KrakowDatasetCode.A))
        .use(IO.pure)
        .start
      result <-
        (for
          _ <- downloadStarted.get.timeout(5.seconds)
          _ <- downloading.cancel
          recovered <- laterProvider
            .fetchStaticScheduleMeasured(
              request(KrakowDatasetCode.M),
              remainingSessionBudget = Some(250.millis)
            )
            .use(IO.pure)
          requests <- laterRequests.get
        yield (recovered.value, requests)).guarantee(
          blockDownload.complete(()).void *> downloading.cancel
        )
    yield
      val (recovered, requests) = result
      assert(
        recovered match
          case KrakowStaticScheduleFetch.Modified(_, _, _) => true
          case _                                           => false
      )
      assertEquals(requests, 1)
  }

  test("static archive admission bounds the waiting queue") {
    for
      holderStarted <- cats.effect.Deferred[IO, Unit]
      releaseHolder <- cats.effect.Deferred[IO, Unit]
      requests <- Ref.of[IO, Int](0)
      client = Client[IO] { _ =>
        Resource.eval(
          requests.update(_ + 1).as(response(archive(KrakowDatasetCode.A)))
        )
      }
      transport <- KrakowHttpTransport.injected(
        client,
        GtfsLimits.defaults,
        KrakowTransportSettings(),
        IO.pure(fixedNow),
        _ => IO.unit,
        base => IO.pure(base)
      )
      provider <- KrakowTransitProvider.injected(transport)
      waiterCancellations <- Ref.of[IO, Vector[IO[Unit]]](Vector.empty)
      holder <- KrakowStaticArchiveAdmission
        .permit(5.seconds)
        .use(_ => holderStarted.complete(()).void *> releaseHolder.get)
        .start
      result <-
        (for
          _ <- holderStarted.get
          waiters <- Vector.fill(3)(()).traverse { _ =>
            provider
              .fetchStaticScheduleMeasured(
                request(KrakowDatasetCode.A),
                remainingSessionBudget = Some(5.seconds)
              )
              .use(IO.pure)
              .start
              .flatTap(waiter => waiterCancellations.update(_ :+ waiter.cancel))
          }
          _ <- awaitArchiveWaitersAtLeast(3)
          admittedAtLimit <- IO.delay(
            KrakowStaticArchiveAdmission.admittedCount
          )
          overflow <- provider
            .fetchStaticScheduleMeasured(request(KrakowDatasetCode.A))
            .use(IO.pure)
          requestsAtLimit <- requests.get
          _ <- waiters.traverse_(_.cancel)
          admittedAfterCancel <- IO.delay(
            KrakowStaticArchiveAdmission.admittedCount
          )
          _ <- releaseHolder.complete(())
          holderResult <- holder.join
          _ <- holderResult match
            case cats.effect.Outcome.Succeeded(value) => value
            case cats.effect.Outcome.Errored(error)   => IO.raiseError(error)
            case cats.effect.Outcome.Canceled()       =>
              IO.raiseError(new AssertionError("archive holder canceled"))
          admittedAfterRelease <- IO.delay(
            KrakowStaticArchiveAdmission.admittedCount
          )
        yield (
          admittedAtLimit,
          overflow.value,
          requestsAtLimit,
          admittedAfterCancel,
          admittedAfterRelease
        )).guarantee(
          releaseHolder.complete(()).void *>
            waiterCancellations.get.flatMap(_.sequence_) *> holder.cancel
        )
    yield
      val (
        admittedAtLimit,
        overflow,
        requestsAtLimit,
        admittedAfterCancel,
        admittedAfterRelease
      ) = result
      assertEquals(admittedAtLimit, 4)
      assert(
        overflow match
          case KrakowStaticScheduleFetch.Failed(_: ProviderError.Unavailable) =>
            true
          case _ => false
      )
      assertEquals(requestsAtLimit, 0)
      assertEquals(admittedAfterCancel, 1)
      assertEquals(admittedAfterRelease, 0)
  }

  private def awaitArchiveWaiterAbove(baseline: Int): IO[Unit] =
    def waitForWaiter: IO[Unit] = IO.defer {
      if KrakowStaticArchiveAdmission.waitingCount > baseline then IO.unit
      else IO.cede *> waitForWaiter
    }
    waitForWaiter.timeout(5.seconds)

  private def awaitArchiveWaitersAtLeast(minimum: Int): IO[Unit] =
    def waitForQueue: IO[Unit] = IO.defer {
      if KrakowStaticArchiveAdmission.waitingCount >= minimum then IO.unit
      else IO.cede *> waitForQueue
    }
    waitForQueue.timeout(5.seconds)
