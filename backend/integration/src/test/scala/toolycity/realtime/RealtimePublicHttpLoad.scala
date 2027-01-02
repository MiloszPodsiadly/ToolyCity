package toolycity.realtime

import cats.data.Kleisli
import cats.effect.{Deferred, IO, Resource}
import cats.effect.std.{Semaphore, Supervisor}
import cats.syntax.all.*
import com.comcast.ip4s.{Host, Port}
import fs2.text
import io.circe.Json
import io.circe.jawn.parse
import java.net.ServerSocket
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, LongAdder}
import org.http4s.{Method, Request, Response, Uri}
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import toolycity.{ApiGatewayConfig, Database, RuntimeMetrics}
import toolycity.api.ApiFoundation
import toolycity.api.catalog.*
import toolycity.domain.*

/** Local real-socket load harness for the mixed pipeline profile. */
private[realtime] object RealtimePublicHttpLoad:
  private val SseClients = 500
  private val SseConnectionStagger = 5.millis
  private val RestInterval = 10.millis
  private val RestConcurrency = 128
  private val SlowReaderEvery = 20
  private val SlowReaderDelay = 100.millis
  private val FreshnessLimit = 5.seconds

  final case class Result(
      initialSseClients: Int,
      sseConnections: Long,
      sseReconnects: Long,
      sseFrames: Long,
      sseBytes: Long,
      sseSnapshots: Long,
      sseDeltas: Long,
      sseResyncs: Long,
      invalidSseFrames: Long,
      sseRequestFailures: Long,
      staleSseFrames: Long,
      peakActiveSseClients: Int,
      slowReaderClients: Int,
      initialClientsByRegion: Map[String, Long],
      sseFramesByRegion: Map[String, Long],
      restOffered: Long,
      restIssued: Long,
      restCompleted: Long,
      restSkippedForCapacity: Long,
      restFailed: Long,
      restBytes: Long,
      restMaxStartLatenessMillis: Double,
      restP95Millis: Double,
      restMaximumMillis: Double,
      restRatePerSecond: Double,
      restStatuses: Map[Int, Long],
      restRequestsByRegion: Map[String, Long]
  ):
    private val expectedRegions = RealtimePublisherFixtures.performanceRegions
      .map(_.id.value)
      .toSet

    def passed: Boolean =
      initialSseClients == SseClients && sseFrames > 0L &&
        sseDeltas > 0L &&
        invalidSseFrames == 0L && sseRequestFailures == 0L &&
        staleSseFrames == 0L &&
        peakActiveSseClients == SseClients &&
        initialClientsByRegion.keySet == expectedRegions &&
        sseFramesByRegion.keySet == expectedRegions &&
        restRequestsByRegion.keySet == expectedRegions &&
        initialClientsByRegion.values.forall(_ == SseClients / 5) &&
        sseFramesByRegion.values.forall(_ > 0L) && restOffered > 0L &&
        restIssued == restOffered && restCompleted == restOffered &&
        restSkippedForCapacity == 0L &&
        restFailed == 0L && restP95Millis <= 100.0 &&
        restRatePerSecond >= 99.0 && restStatuses.keySet == Set(200)

  private final class Counters:
    val firstFrameClients = ConcurrentHashMap.newKeySet[Integer]()
    val sseRequestAttempts = new LongAdder
    val serverRequestsStarted = new LongAdder
    val serverResponsesReady = new LongAdder
    val sseConnections = new LongAdder
    val sseReconnects = new LongAdder
    val sseFrames = new LongAdder
    val sseBytes = new LongAdder
    val sseSnapshots = new LongAdder
    val sseDeltas = new LongAdder
    val sseResyncs = new LongAdder
    val invalidSseFrames = new LongAdder
    val sseRequestFailures = new LongAdder
    val staleSseFrames = new LongAdder
    val initialClientsByRegion = new ConcurrentHashMap[String, LongAdder]()
    val sseFramesByRegion = new ConcurrentHashMap[String, LongAdder]()
    val activeSseClients = new AtomicInteger(0)
    val peakActiveSseClients = new AtomicInteger(0)
    val restOffered = new LongAdder
    val restIssued = new LongAdder
    val restCompleted = new LongAdder
    val restSkippedForCapacity = new LongAdder
    val restFailed = new LongAdder
    val restBytes = new LongAdder
    val restStartLatenessNanos = new AtomicLong(0L)
    val restStartedAtNanos = new AtomicLong(0L)
    val restFinishedAtNanos = new AtomicLong(0L)
    val restDurationsNanos = new ConcurrentLinkedQueue[java.lang.Long]()
    val restStatuses = new ConcurrentHashMap[Integer, LongAdder]()
    val restRequestsByRegion = new ConcurrentHashMap[String, LongAdder]()
    val restFailureKinds = new ConcurrentHashMap[String, LongAdder]()

    def readinessSummary: String =
      s"request_attempts=${sseRequestAttempts.sum()} " +
        s"server_requests=${serverRequestsStarted.sum()} " +
        s"server_responses=${serverResponsesReady.sum()} " +
        s"first_frames=${firstFrameClients.size()} connections=${sseConnections.sum()} " +
        s"active=${activeSseClients.get()} invalid=${invalidSseFrames.sum()} " +
        s"by_region=${countersMap(initialClientsByRegion)}"

    def result: Result =
      val durations =
        restDurationsNanos.iterator().asScala.map(_.longValue).toVector.sorted
      val completed = restCompleted.sum()
      val seconds =
        (restFinishedAtNanos.get() - restStartedAtNanos.get()).toDouble / 1e9
      val rate = if seconds <= 0.0 then 0.0 else completed.toDouble / seconds
      Result(
        firstFrameClients.size(),
        sseConnections.sum(),
        sseReconnects.sum(),
        sseFrames.sum(),
        sseBytes.sum(),
        sseSnapshots.sum(),
        sseDeltas.sum(),
        sseResyncs.sum(),
        invalidSseFrames.sum(),
        sseRequestFailures.sum(),
        staleSseFrames.sum(),
        peakActiveSseClients.get(),
        SseClients / SlowReaderEvery,
        countersMap(initialClientsByRegion),
        countersMap(sseFramesByRegion),
        restOffered.sum(),
        restIssued.sum(),
        completed,
        restSkippedForCapacity.sum(),
        restFailed.sum(),
        restBytes.sum(),
        restStartLatenessNanos.get().toDouble / 1e6,
        percentileMillis(durations, 0.95),
        durations.lastOption.fold(0.0)(_ / 1e6),
        rate,
        restStatuses.asScala.iterator.map { case (status, count) =>
          status.intValue() -> count.sum()
        }.toMap,
        countersMap(restRequestsByRegion)
      )

    private def countersMap(
        values: ConcurrentHashMap[String, LongAdder]
    ): Map[String, Long] =
      values.asScala.iterator.map { case (key, value) =>
        key -> value.sum()
      }.toMap

  private final case class PartialFrame(
      event: Option[String] = None,
      id: Option[String] = None,
      data: Vector[String] = Vector.empty
  )
  private[realtime] final case class ValidatedFrame(
      asOf: Option[Instant],
      nextCursor: Option[String]
  )

  def run[A](
      database: Database,
      metrics: RuntimeMetrics
  )(work: IO[A]): IO[(A, Result)] =
    Resource.eval(IO(new Counters)).use { counters =>
      serverResource(database, metrics, counters).use { baseUri =>
        EmberClientBuilder
          .default[IO]
          .withTimeout(20.seconds)
          .withMaxTotal(SseClients + RestConcurrency)
          .withMaxPerKey(_ => SseClients + RestConcurrency)
          .build
          .use { client =>
            Supervisor[IO](await = false).use { supervisor =>
              def responseStatus(uri: Uri): IO[Int] =
                client
                  .run(Request[IO](Method.GET, uri))
                  .use(response =>
                    response.body.compile.drain.as(response.status.code)
                  )
                  .timeout(5.seconds)

              val region = RealtimePublisherFixtures.performanceRegions.head
              val bounds =
                s"${region.longitude - 0.1},${region.latitude - 0.1}," +
                  s"${region.longitude + 0.1},${region.latitude + 0.1}"
              val regionsUri = Uri.unsafeFromString(
                s"${baseUri.renderString}/api/v1/regions"
              )
              val vehiclesUri = Uri
                .unsafeFromString(
                  s"${baseUri.renderString}/api/v1/regions/${region.id.value}/vehicles"
                )
                .withQueryParam("bbox", bounds)
                .withQueryParam("limit", "100")
              val streamUri = Uri
                .unsafeFromString(
                  s"${baseUri.renderString}/api/v1/regions/${region.id.value}/stream"
                )
                .withQueryParam("bbox", bounds)
                .withQueryParam("limit", "100")
              for
                regionStatus <- responseStatus(regionsUri).attempt
                vehiclesStatus <- responseStatus(vehiclesUri).attempt
                streamStatus <- client
                  .run(Request[IO](Method.GET, streamUri))
                  .use(response => IO.pure(response.status.code))
                  .timeout(5.seconds)
                  .attempt
                _ <- IO.println(
                  s"public_http_preflight regions=$regionStatus " +
                    s"vehicles=$vehiclesStatus stream=$streamStatus"
                )
                _ <- (regionStatus, vehiclesStatus, streamStatus) match
                  case (Right(_), Right(_), Right(_)) =>
                    IO {
                      counters.serverRequestsStarted.reset()
                      counters.serverResponsesReady.reset()
                    }
                  case (Left(error), _, _) =>
                    IO.raiseError(
                      new IllegalStateException(
                        s"Public HTTP regions preflight failed: ${error.getMessage}",
                        error
                      )
                    )
                  case (_, Left(error), _) =>
                    IO.raiseError(
                      new IllegalStateException(
                        s"Public HTTP vehicles preflight failed: ${error.getMessage}",
                        error
                      )
                    )
                  case (_, _, Left(error)) =>
                    IO.raiseError(
                      new IllegalStateException(
                        s"Public HTTP stream preflight failed: ${error.getMessage}",
                        error
                      )
                    )
                stop <- Deferred[IO, Unit]
                clientsReady <- Deferred[IO, Unit]
                clientFibers <- (0 until SseClients).toVector.traverse { id =>
                  supervisor.supervise(
                    sseClient(
                      client,
                      baseUri,
                      id,
                      counters,
                      stop,
                      clientsReady
                    )
                  )
                }
                _ <- clientsReady.get.timeoutTo(
                  60.seconds,
                  metrics.renderedMetrics.flatMap { rendered =>
                    val streamMetrics = rendered.linesIterator
                      .filter(line =>
                        line.startsWith("toolycity_api_streams_") ||
                          line.startsWith(
                            "toolycity_api_stream_first_frame_emission_seconds"
                          )
                      )
                      .mkString(" | ")
                    IO.raiseError(
                      new java.util.concurrent.TimeoutException(
                        s"HTTP load clients did not become ready: ${counters.readinessSummary} " +
                          s"api_stream_metrics=$streamMetrics"
                      )
                    )
                  }
                )
                _ <- IO.println(
                  s"public_http_ready ${counters.readinessSummary}"
                )
                restStop <- Deferred[IO, Unit]
                restSlots <- Semaphore[IO](RestConcurrency.toLong)
                restFiber <- supervisor.supervise(
                  generateRestTraffic(
                    client,
                    baseUri,
                    counters,
                    supervisor,
                    restStop,
                    restSlots
                  )
                )
                result <- (for
                  workResult <- work.attempt
                  _ <- restStop.complete(()).void
                  _ <- stop.complete(()).void
                  _ <- clientFibers
                    .parTraverse_(_.cancel)
                    .timeoutTo(
                      10.seconds,
                      IO.println("public_http_sse_cancel_timeout")
                    )
                  restDrain <- restFiber.joinWithNever.attempt
                  loadResult <- IO(counters.result)
                  _ <- IO.println(
                    "public_http_load passed=" + loadResult.passed +
                      " initial_sse=" + loadResult.initialSseClients +
                      " connections=" + loadResult.sseConnections +
                      " reconnects=" + loadResult.sseReconnects +
                      " frames=" + loadResult.sseFrames +
                      " sse_request_failures=" + loadResult.sseRequestFailures +
                      " peak_active=" + loadResult.peakActiveSseClients +
                      " rest_offered=" + loadResult.restOffered +
                      " rest_issued=" + loadResult.restIssued +
                      " rest_completed=" + loadResult.restCompleted +
                      " rest_failed=" + loadResult.restFailed +
                      " rest_skipped=" + loadResult.restSkippedForCapacity +
                      " rest_rate=" + loadResult.restRatePerSecond +
                      " rest_p95_ms=" + loadResult.restP95Millis +
                      " rest_max_ms=" + loadResult.restMaximumMillis +
                      " drain_error=" + restDrain.left.toOption
                        .map(error => error.getClass.getSimpleName)
                        .getOrElse("none")
                  )
                  value <- workResult.liftTo[IO]
                yield value -> loadResult).guarantee(
                  restStop.complete(()).void *>
                    stop.complete(()).void *>
                    clientFibers
                      .parTraverse_(_.cancel)
                      .timeoutTo(
                        10.seconds,
                        IO.println("public_http_sse_cleanup_timeout")
                      ) *>
                    restFiber.cancel.timeoutTo(
                      5.seconds,
                      IO.println("public_http_rest_cancel_timeout")
                    )
                )
              yield result
            }
          }
      }
    }

  private def serverResource(
      database: Database,
      metrics: RuntimeMetrics,
      counters: Counters
  ): Resource[IO, Uri] =
    val regions = RealtimePublisherFixtures.performanceRegions
    val networks = regions.map { region =>
      right(
        Network.from(
          region.networkId,
          Some(region.name + " Performance Network")
        )
      )
    }
    val scopes = regions.map { region =>
      right(
        PublicReadScope.from(
          RealtimePublisherFixtures.providerId,
          RealtimePublisherFixtures.datasetId,
          RealtimePublisherFixtures.vehicleFeed,
          RealtimePublisherFixtures.namespace,
          TransitCapability.VehiclePositions,
          region.id,
          region.networkId,
          None
        )
      )
    }
    val policy = right(PublicReadPolicy.from(scopes))
    val products = regions.zip(networks).map { case (region, network) =>
      ProductRegion(
        region.id,
        region.name,
        "city",
        "implemented",
        Vector(
          ProductNetwork(
            network.id,
            network.name.getOrElse(region.name + " Performance Network"),
            "catalogued",
            Vector.empty
          )
        )
      )
    }
    val candidate = ProviderCatalogEntry(
      RealtimePublisherFixtures.metadata,
      registered = true,
      networks,
      Map.empty,
      Some("Synthetic performance fixture")
    )
    val evidence = IO.realTimeInstant.map { now =>
      RealtimePublisherFixtures.metadata.feeds.map(feed =>
        ProviderRuntimeEvidence(
          RealtimePublisherFixtures.providerId,
          feed.id,
          ProviderRuntimeState.Healthy,
          available = true,
          Some(now),
          Some(now),
          Some(now),
          1.minute
        )
      )
    }
    val config = ApiGatewayConfig.defaults.copy(
      maxActiveStreams = SseClients + 100,
      maxConcurrentRequests = SseClients + RestConcurrency,
      maxRequestsPerSecond = 10000,
      maxRequestsPerPeerPerSecond = 10000
    )
    for
      catalog <- PublicCatalogService.resource(
        database,
        Vector(candidate),
        policy,
        evidence,
        products,
        Some(metrics)
      )
      routes <- ApiFoundation.withCatalog(
        database,
        catalog,
        config,
        Some(metrics)
      )
      port <- Resource.eval(freePort)
      server <- EmberServerBuilder
        .default[IO]
        .withMaxConnections(SseClients + RestConcurrency)
        .withHost(Host.fromString("127.0.0.1").get)
        .withPort(port)
        .withHttpApp(
          Kleisli[IO, Request[IO], Response[IO]] { request =>
            IO(counters.serverRequestsStarted.increment()) *>
              routes
                .orNotFound(request)
                .flatTap(_ => IO(counters.serverResponsesReady.increment()))
          }
        )
        .build
    yield Uri.unsafeFromString(s"http://127.0.0.1:${server.address.getPort}")

  private def sseClient(
      client: org.http4s.client.Client[IO],
      baseUri: Uri,
      clientId: Int,
      counters: Counters,
      stop: Deferred[IO, Unit],
      clientsReady: Deferred[IO, Unit]
  ): IO[Unit] =
    val region = RealtimePublisherFixtures.performanceRegions(
      clientId % RealtimePublisherFixtures.performanceRegions.size
    )
    val bounds =
      s"${region.longitude - 0.1},${region.latitude - 0.1}," +
        s"${region.longitude + 0.1},${region.latitude + 0.1}"
    val uri = Uri
      .unsafeFromString(
        s"${baseUri.renderString}/api/v1/regions/${region.id.value}/stream"
      )
      .withQueryParam("bbox", bounds)
      .withQueryParam("limit", "100")
    var sawInitialSnapshot = false
    var connectedBefore = false

    def reconnectDelay(failures: Int): FiniteDuration =
      val exponent = Math.min(Math.max(failures - 1, 0), 3)
      val backoffMillis = Math.min(5000L, 1000L << exponent)
      val jitterMillis = (clientId.toLong * 37L + failures.toLong * 17L) % 500L
      (backoffMillis + jitterMillis).millis

    def retryAfter(delay: FiniteDuration, failures: Int): IO[Unit] =
      stop.tryGet.flatMap {
        case Some(_) => IO.unit
        case None    =>
          IO.sleep(delay) *> stop.tryGet.flatMap {
            case Some(_) => IO.unit
            case None    => connect(failures)
          }
      }

    def connect(consecutiveFailures: Int): IO[Unit] =
      IO.defer {
        var stopping = false
        var rejectedStatus = false
        IO(counters.sseRequestAttempts.increment()) *>
          client
            .run(Request[IO](Method.GET, uri))
            .use { response =>
              if response.status.code != 200 then
                IO { rejectedStatus = true } *> response.body.compile.drain
              else
                val active = counters.activeSseClients.incrementAndGet()
                counters.sseConnections.increment()
                if connectedBefore then counters.sseReconnects.increment()
                connectedBefore = true
                updateMaximum(counters.peakActiveSseClients, active)
                val body = consumeSseBody(
                  response.body,
                  clientId,
                  region.id.value,
                  counters,
                  () => sawInitialSnapshot,
                  value => sawInitialSnapshot = value,
                  clientsReady
                )
                val connectionEnd = IO.race(body, stop.get).flatMap {
                  case Left(_)  => IO.unit
                  case Right(_) => IO { stopping = true }
                }
                connectionEnd.guarantee(
                  IO(counters.activeSseClients.decrementAndGet()).void
                )
            }
            .attempt
            .flatMap {
              case Left(_) if stopping => IO.unit
              case Left(_)             =>
                IO(counters.sseRequestFailures.increment()) *>
                  retryAfter(
                    reconnectDelay(consecutiveFailures + 1),
                    consecutiveFailures + 1
                  )
              case Right(_) if stopping       => IO.unit
              case Right(_) if rejectedStatus =>
                IO(counters.sseRequestFailures.increment()) *>
                  retryAfter(
                    reconnectDelay(consecutiveFailures + 1),
                    consecutiveFailures + 1
                  )
              case Right(_) =>
                IO(counters.sseRequestFailures.increment()) *>
                  retryAfter(
                    reconnectDelay(consecutiveFailures + 1),
                    consecutiveFailures + 1
                  )
            }
      }

    IO.sleep(SseConnectionStagger * clientId.toLong) *> connect(0)

  private def consumeSseBody(
      body: fs2.Stream[IO, Byte],
      clientId: Int,
      expectedRegion: String,
      counters: Counters,
      hasInitialSnapshot: () => Boolean,
      setInitialSnapshot: Boolean => Unit,
      clientsReady: Deferred[IO, Unit]
  ): IO[Unit] =
    var partial = PartialFrame()
    var lastCursor = Option.empty[String]
    body
      .through(text.utf8.decode)
      .through(text.lines)
      .evalMap { line =>
        if line.isEmpty then
          val frame = partial
          partial = PartialFrame()
          if frame.event.isEmpty then IO.unit
          else
            val rawJson = frame.data.mkString("\n")
            val result = validateFrame(
              expectedRegion,
              frame.event.get,
              frame.id.getOrElse(""),
              rawJson,
              lastCursor
            )
            result match
              case Left(_)          => IO(counters.invalidSseFrames.increment())
              case Right(validated) =>
                val validSnapshot = frame.event.contains("snapshot")
                val first = validSnapshot && !hasInitialSnapshot()
                if first then setInitialSnapshot(true)
                lastCursor = validated.nextCursor.orElse(lastCursor)
                val freshness = validated.asOf.map { timestamp =>
                  Math.max(
                    0L,
                    java.time.Duration.between(timestamp, Instant.now()).toNanos
                  )
                }
                IO {
                  counters.sseFrames.increment()
                  frame.event.get match
                    case "snapshot"        => counters.sseSnapshots.increment()
                    case "delta"           => counters.sseDeltas.increment()
                    case "resync_required" => counters.sseResyncs.increment()
                    case _                 => ()
                  counters.sseBytes.add(
                    rawJson
                      .getBytes(java.nio.charset.StandardCharsets.UTF_8)
                      .length
                      .toLong
                  )
                  counters.sseFramesByRegion
                    .computeIfAbsent(expectedRegion, _ => new LongAdder)
                    .increment()
                  freshness.foreach { age =>
                    if age > FreshnessLimit.toNanos then
                      counters.staleSseFrames.increment()
                  }
                } *> (if first then
                        IO.delay(
                          counters.firstFrameClients
                            .add(Integer.valueOf(clientId))
                        ).flatMap { added =>
                          if added then
                            IO(
                              counters.initialClientsByRegion
                                .computeIfAbsent(
                                  expectedRegion,
                                  _ => new LongAdder
                                )
                                .increment()
                            ) *> (if counters.firstFrameClients
                                      .size() == SseClients
                                  then clientsReady.complete(()).void
                                  else IO.unit)
                          else IO.unit
                        }
                      else IO.unit) *>
                  (if clientId % SlowReaderEvery == 0 then
                     IO.sleep(SlowReaderDelay)
                   else IO.unit)
        else if line.startsWith(":") then IO.unit
        else
          val next =
            if line.startsWith("event:") then
              partial.copy(event = Some(line.drop(6).trim))
            else if line.startsWith("id:") then
              partial.copy(id = Some(line.drop(3).trim))
            else if line.startsWith("data:") then
              partial.copy(data = partial.data :+ line.drop(5).trim)
            else partial
          if next.data.map(_.length).sum > 1024 * 1024 then
            IO(counters.invalidSseFrames.increment()) *> IO {
              partial = PartialFrame()
            }
          else IO { partial = next }
      }
      .compile
      .drain

  private[realtime] def validateFrame(
      expectedRegion: String,
      event: String,
      id: String,
      rawJson: String,
      previousCursor: Option[String]
  ): Either[String, ValidatedFrame] =
    if id.isEmpty || rawJson.isEmpty then Left("SSE frame omitted id or data")
    else
      parse(rawJson).leftMap(_.getMessage).flatMap { json =>
        val cursor = json.hcursor
        val base = for
          version <- cursor.get[Int]("schemaVersion").leftMap(_.getMessage)
          region <- cursor.get[String]("regionId").leftMap(_.getMessage)
          _ <- Either.cond(
            version == 1 && region == expectedRegion,
            (),
            "SSE frame region or schema version did not match"
          )
        yield ()
        base.flatMap { _ =>
          event match
            case "snapshot" =>
              for
                cursorValue <- cursor
                  .get[String]("snapshotCursor")
                  .leftMap(_.getMessage)
                _ <- Either.cond(
                  cursorValue == id,
                  (),
                  "snapshot cursor mismatch"
                )
                complete <- cursor
                  .get[Boolean]("complete")
                  .leftMap(_.getMessage)
                status <- cursor.get[String]("status").leftMap(_.getMessage)
                _ <- Either.cond(
                  complete && status == "available",
                  (),
                  "snapshot is incomplete or unavailable"
                )
                _ <- cursor.get[Vector[Json]]("vehicles").leftMap(_.getMessage)
                asOf <- cursor.get[String]("asOf").leftMap(_.getMessage)
                timestamp <- Either
                  .catchNonFatal(Instant.parse(asOf))
                  .leftMap(_.getMessage)
              yield ValidatedFrame(Some(timestamp), Some(cursorValue))
            case "delta" =>
              for
                fromCursor <- cursor
                  .get[String]("fromCursor")
                  .leftMap(_.getMessage)
                cursorValue <- cursor
                  .get[String]("toCursor")
                  .leftMap(_.getMessage)
                _ <- Either.cond(
                  cursorValue == id && previousCursor.contains(fromCursor),
                  (),
                  "delta cursor sequence has a gap"
                )
                _ <- cursor.get[Vector[Json]]("upserts").leftMap(_.getMessage)
                _ <- cursor
                  .get[Vector[String]]("removedVehicleIds")
                  .leftMap(_.getMessage)
                asOf <- cursor.get[String]("asOf").leftMap(_.getMessage)
                timestamp <- Either
                  .catchNonFatal(Instant.parse(asOf))
                  .leftMap(_.getMessage)
              yield ValidatedFrame(Some(timestamp), Some(cursorValue))
            case "resync_required" =>
              cursor
                .get[String]("reason")
                .leftMap(_.getMessage)
                .as(
                  ValidatedFrame(None, Some(id))
                )
            case _ => Left("unsupported SSE event")
        }
      }

  private def generateRestTraffic(
      client: org.http4s.client.Client[IO],
      baseUri: Uri,
      counters: Counters,
      supervisor: Supervisor[IO],
      stop: Deferred[IO, Unit],
      slots: Semaphore[IO]
  ): IO[Unit] =
    val active = new AtomicInteger(0)
    def awaitDrained: IO[Unit] =
      def waitForActiveRequests: IO[Unit] =
        if active.get() == 0 then IO.unit
        else IO.sleep(10.millis) *> waitForActiveRequests
      waitForActiveRequests.timeoutTo(
        30.seconds,
        IO.defer {
          val activeRequests = active.get()
          val offered = counters.restOffered.sum()
          val issued = counters.restIssued.sum()
          val completed = counters.restCompleted.sum()
          val failed = counters.restFailed.sum()
          val skipped = counters.restSkippedForCapacity.sum()
          val failureKinds = counters.restFailureKinds.asScala.iterator.map {
            case (kind, count) => kind -> count.sum()
          }.toMap
          IO.println(
            s"public_http_rest_drain_timeout active=$activeRequests offered=$offered " +
              s"issued=$issued completed=$completed failed=$failed skipped=$skipped " +
              s"failure_kinds=$failureKinds"
          ) *> IO.println(
            s"public_http_rest_drain_sse ${counters.readinessSummary}"
          ) *>
            IO.raiseError(
              new java.util.concurrent.TimeoutException(
                "REST requests did not drain: active=" + activeRequests +
                  " issued=" + issued + " completed=" + completed +
                  " failed=" + failed
              )
            )
        }
      )
    def request(index: Long, scheduledAt: FiniteDuration): IO[Unit] =
      val region = RealtimePublisherFixtures.performanceRegions(
        (index % RealtimePublisherFixtures.performanceRegions.size).toInt
      )
      val bounds =
        s"${region.longitude - 0.1},${region.latitude - 0.1}," +
          s"${region.longitude + 0.1},${region.latitude + 0.1}"
      val uri = Uri
        .unsafeFromString(
          s"${baseUri.renderString}/api/v1/regions/${region.id.value}/vehicles"
        )
        .withQueryParam("bbox", bounds)
        .withQueryParam("limit", "100")
      for
        _ <- IO(
          counters.restRequestsByRegion
            .computeIfAbsent(region.id.value, _ => new LongAdder)
            .increment()
        )
        started <- IO.monotonic
        _ = counters.restStartLatenessNanos.accumulateAndGet(
          Math.max(0L, (started - scheduledAt).toNanos),
          (previous, current) => Math.max(previous, current)
        )
        result <- client
          .run(Request[IO](Method.GET, uri))
          .use { response =>
            response.body.through(text.utf8.decode).compile.string.map { body =>
              val validBody =
                parse(body).toOption.exists { json =>
                  val data = json.hcursor.downField("data")
                  data.get[Int]("schemaVersion").toOption.contains(1) &&
                  data
                    .get[String]("regionId")
                    .toOption
                    .contains(region.id.value) &&
                  data.get[Boolean]("complete").toOption.contains(true) &&
                  data.get[String]("status").toOption.contains("available") &&
                  data.get[Vector[Json]]("vehicles").isRight
                }
              (
                response.status.code,
                validBody,
                body
                  .getBytes(java.nio.charset.StandardCharsets.UTF_8)
                  .length
                  .toLong
              )
            }
          }
          .attempt
        finished <- IO.monotonic
        _ <- IO {
          result match
            case Right((status, true, bytes)) =>
              counters.restBytes.add(bytes)
              counters.restStatuses
                .computeIfAbsent(Integer.valueOf(status), _ => new LongAdder)
                .increment()
              counters.restDurationsNanos.add((finished - started).toNanos)
              counters.restCompleted.increment()
            case Right((status, false, bytes)) =>
              counters.restBytes.add(bytes)
              counters.restStatuses
                .computeIfAbsent(Integer.valueOf(status), _ => new LongAdder)
                .increment()
              counters.restFailed.increment()
            case Left(error) =>
              counters.restFailed.increment()
              counters.restFailureKinds
                .computeIfAbsent(
                  error.getClass.getSimpleName,
                  _ => new LongAdder
                )
                .increment()
        }
      yield ()

    def loop(index: Long, scheduledStart: FiniteDuration): IO[Unit] =
      IO.defer {
        stop.tryGet.flatMap {
          case Some(_) =>
            awaitDrained
          case None =>
            val scheduledAt = scheduledStart + RestInterval * (index + 1L)
            IO.monotonic.flatMap { now =>
              val delay = scheduledAt - now
              (if delay > Duration.Zero then IO.sleep(delay) else IO.unit) *>
                stop.tryGet.flatMap {
                  case Some(_) =>
                    awaitDrained
                  case None =>
                    IO(counters.restOffered.increment()) *>
                      slots.tryAcquire.flatMap {
                        case false =>
                          IO(counters.restSkippedForCapacity.increment()) *>
                            loop(index + 1L, scheduledStart)
                        case true =>
                          IO(counters.restIssued.increment()) *>
                            IO(active.incrementAndGet()) *>
                            supervisor
                              .supervise(
                                request(index, scheduledAt)
                                  .guarantee(
                                    slots.release *>
                                      IO(active.decrementAndGet()).void
                                  )
                              )
                              .void *> loop(index + 1L, scheduledStart)
                      }
                }
            }
        }
      }

    IO.monotonic.flatMap { start =>
      IO {
        counters.restStartedAtNanos.set(System.nanoTime())
      } *> loop(0L, start).guarantee(
        IO(counters.restFinishedAtNanos.set(System.nanoTime()))
      )
    }

  private def freePort: IO[Port] = IO.blocking {
    val socket = new ServerSocket(0)
    try Port.fromInt(socket.getLocalPort).get
    finally socket.close()
  }

  private def right[A](value: Either[?, A]): A =
    value.fold(
      error => throw new IllegalArgumentException(error.toString),
      identity
    )

  private def updateMaximum(value: AtomicInteger, candidate: Int): Unit =
    var previous = value.get()
    while candidate > previous && !value.compareAndSet(previous, candidate) do
      previous = value.get()

  private def percentileMillis(values: Vector[Long], quantile: Double): Double =
    if values.isEmpty then 0.0
    else
      val index = math.ceil(quantile * values.size.toDouble).toInt.max(1) - 1
      values(index.min(values.size - 1)).toDouble / 1e6
