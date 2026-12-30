package toolycity

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.effect.std.Semaphore
import cats.syntax.all.*
import fs2.Stream
import java.net.URI
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.time.{Instant, LocalDate, ZonedDateTime}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import org.http4s.{Header, Headers, Method, Request, Response, Status, Uri}
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.ci.CIString
import org.typelevel.log4cats.Logger
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.gtfs.{GtfsLimits, ReplayableZipInput}
import toolycity.persistence.ScheduleImportFailure
import toolycity.provider.ScheduleRequest
import toolycity.provider.warsaw.WarsawProviderCatalog

enum WarsawStaticScheduleState:
  case Disabled,
    AuthorizationBlocked,
    OwnedElsewhere,
    Starting,
    Fetching,
    Backoff,
    Deferred,
    Unchanged,
    Imported,
    InvalidContent,
    BudgetRefused

  def metricName: String = this match
    case Disabled             => "disabled"
    case AuthorizationBlocked => "authorization_blocked"
    case OwnedElsewhere       => "owned_elsewhere"
    case Starting             => "starting"
    case Fetching             => "fetching"
    case Backoff              => "backoff"
    case Deferred             => "deferred"
    case Unchanged            => "unchanged"
    case Imported             => "imported"
    case InvalidContent       => "invalid_content"
    case BudgetRefused        => "budget_refused"

final case class WarsawStaticScheduleStatus(
    state: WarsawStaticScheduleState,
    ready: Boolean,
    activeVersionId: Option[ScheduleVersionId],
    lastSuccessAt: Option[Instant]
)

private final case class StaticValidators(
    etag: Option[String],
    lastModified: Option[String]
):
  def nonEmpty: Boolean = etag.nonEmpty || lastModified.nonEmpty

private final class WarsawStaticScheduleArchiveTooLarge
    extends RuntimeException("Warsaw static archive exceeded its byte limit")

private final class WarsawStaticScheduleFetchRejected(message: String)
    extends RuntimeException(message)

private final class WarsawStaticScheduleAuthorizationRejected
    extends RuntimeException("Warsaw static schedule source denied access")

private[toolycity] enum WarsawStaticScheduleRetryAfter:
  case Delay(value: FiniteDuration)
  case BeyondSchedulingHorizon

private enum WarsawStaticScheduleRetryFence:
  case Until(deadline: FiniteDuration)
  case Indefinite

private final class WarsawStaticScheduleRetryable(
    cause: Throwable,
    val retryAfter: Option[WarsawStaticScheduleRetryAfter] = None
) extends RuntimeException(
      "Warsaw static schedule fetch failed temporarily",
      cause
    )

private final class WarsawStaticScheduleInvalidContent(cause: Throwable)
    extends RuntimeException(
      "Warsaw static schedule content was rejected",
      cause
    )

private final class WarsawStaticScheduleActivationFailed(cause: Throwable)
    extends RuntimeException(
      "validated Warsaw schedule activation failed",
      cause
    )

private enum WarsawStaticScheduleFetchResult:
  case NotModified(
      activeVersionId: Option[ScheduleVersionId],
      validators: Option[StaticValidators]
  )
  case Downloaded(
      versionId: ScheduleVersionId,
      wasAlreadyActive: Boolean,
      validators: Option[StaticValidators]
  )

final class WarsawStaticScheduleRefreshService private (
    database: Database,
    imports: GtfsScheduleImportService,
    request: ScheduleRequest,
    config: WarsawStaticScheduleRuntimeConfig,
    client: Client[IO],
    endpoint: Uri,
    retryDelays: Vector[FiniteDuration],
    maxArchiveBytes: Long,
    initialRefresh: Deferred[IO, Unit],
    statusRef: Ref[IO, WarsawStaticScheduleStatus],
    validators: Ref[IO, Option[StaticValidators]],
    serial: Semaphore[IO],
    metrics: RuntimeMetrics,
    logger: Logger[IO],
    retrySleep: FiniteDuration => IO[Unit] = IO.sleep,
    wallClock: IO[Instant] = IO.realTimeInstant,
    monotonicClock: IO[FiniteDuration] = IO.monotonic,
    serviceDate: () => LocalDate = () =>
      LocalDate.now(
        WarsawProviderCatalog.dataset.timeZone.getOrElse(
          java.time.ZoneId.of("Europe/Warsaw")
        )
      ),
    retryFence: AtomicReference[Option[WarsawStaticScheduleRetryFence]] =
      new AtomicReference(None)
):
  import WarsawStaticScheduleRefreshService.{
    FileReadChunkBytes,
    addDeadline,
    durationNanos
  }

  def status: IO[WarsawStaticScheduleStatus] = statusRef.get
  def healthy: IO[Boolean] = statusRef.get.map(_.ready)
  private[toolycity] def awaitInitialRefresh: IO[Unit] = initialRefresh.get

  private[toolycity] def refreshNow: IO[Unit] =
    if !config.enabled || !config.authorized || imports == null || client == null
    then IO.unit
    else
      serial.permit.use { _ =>
        retryFenceActive.flatMap {
          case true  => reconcileDeferredReadiness
          case false => refreshWithRetry
        }
      }

  private def refreshWithRetry: IO[Unit] =
    val retryBudgetNanos = retryDelays.foldLeft(BigInt(0))((total, delay) =>
      total + durationNanos(delay)
    )

    def attempt(attemptIndex: Int, elapsedRetryNanos: BigInt): IO[Unit] =
      setState(WarsawStaticScheduleState.Fetching) *>
        fetchAndImport().handleErrorWith {
          case error: WarsawStaticScheduleRetryable
              if attemptIndex < retryDelays.size =>
            val policyDelay = retryDelays(attemptIndex)
            val retryDelay = error.retryAfter match
              case Some(
                    WarsawStaticScheduleRetryAfter.BeyondSchedulingHorizon
                  ) =>
                None
              case Some(WarsawStaticScheduleRetryAfter.Delay(value)) =>
                Some(if value > policyDelay then value else policyDelay)
              case None => Some(policyDelay)
            retryDelay match
              case None        => deferRetry(None)
              case Some(delay) =>
                val delayNanos = durationNanos(delay)
                val nextElapsed = elapsedRetryNanos + delayNanos
                if delayNanos > BigInt(Long.MaxValue) then deferRetry(None)
                else if nextElapsed > retryBudgetNanos then
                  deferRetry(
                    Some(FiniteDuration(delayNanos.toLong, NANOSECONDS))
                  )
                else
                  val boundedDelay = FiniteDuration(
                    delayNanos.toLong,
                    NANOSECONDS
                  )
                  setState(WarsawStaticScheduleState.Backoff) *>
                    retrySleep(boundedDelay) *>
                    attempt(attemptIndex + 1, nextElapsed)
          case error: WarsawStaticScheduleRetryable =>
            error.retryAfter match
              case None => recordFailure(error)
              case Some(
                    WarsawStaticScheduleRetryAfter.BeyondSchedulingHorizon
                  ) =>
                deferRetry(None)
              case Some(WarsawStaticScheduleRetryAfter.Delay(value)) =>
                val minimum = retryDelays.lastOption.getOrElse(Duration.Zero)
                deferRetry(Some(if value > minimum then value else minimum))
          case error if isRetryable(error) && attemptIndex < retryDelays.size =>
            val delay = retryDelays(attemptIndex)
            val delayNanos = durationNanos(delay)
            val nextElapsed = elapsedRetryNanos + delayNanos
            if delayNanos > BigInt(Long.MaxValue) then deferRetry(None)
            else if nextElapsed > retryBudgetNanos then
              deferRetry(Some(FiniteDuration(delayNanos.toLong, NANOSECONDS)))
            else
              setState(WarsawStaticScheduleState.Backoff) *>
                retrySleep(FiniteDuration(delayNanos.toLong, NANOSECONDS)) *>
                attempt(attemptIndex + 1, nextElapsed)
          case error => recordFailure(error)
        }
    attempt(0, BigInt(0))

  private def retryFenceActive: IO[Boolean] =
    monotonicClock.flatMap { now =>
      IO.delay(Option(retryFence.get()).flatten).flatMap {
        case Some(WarsawStaticScheduleRetryFence.Indefinite) => IO.pure(true)
        case Some(WarsawStaticScheduleRetryFence.Until(deadline)) =>
          if durationNanos(now) < durationNanos(deadline) then IO.pure(true)
          else IO.delay(retryFence.set(None)).as(false)
        case None => IO.pure(false)
      }
    }

  private def deferRetry(delay: Option[FiniteDuration]): IO[Unit] =
    monotonicClock.flatMap { now =>
      val nextFence = delay match
        case None        => Some(WarsawStaticScheduleRetryFence.Indefinite)
        case Some(value) =>
          addDeadline(now, value).fold[Option[WarsawStaticScheduleRetryFence]](
            Some(WarsawStaticScheduleRetryFence.Indefinite)
          )(deadline => Some(WarsawStaticScheduleRetryFence.Until(deadline)))
      IO.delay(retryFence.set(nextFence)) *> reconcileDeferredReadiness
    }

  private def reconcileDeferredReadiness: IO[Unit] =
    setDeferredReadiness(None) *>
      imports
        .activeVersion(WarsawProviderCatalog.datasetId, currentServiceDate)
        .attempt
        .flatMap {
          case Right(activeVersion) => setDeferredReadiness(activeVersion)
          case Left(error)          =>
            logger.warn(error)(
              "Warsaw static schedule deferred readiness could not be verified"
            )
        }

  private def setDeferredReadiness(
      activeVersion: Option[ScheduleVersionId]
  ): IO[Unit] =
    statusRef.update { previous =>
      WarsawStaticScheduleStatus(
        WarsawStaticScheduleState.Deferred,
        activeVersion.nonEmpty,
        activeVersion,
        previous.lastSuccessAt
      )
    } *> statusRef.get.flatMap { current =>
      IO.delay(
        metrics.warsawStaticScheduleStatus(
          current.state.metricName,
          current.ready,
          current.lastSuccessAt
        )
      )
    }

  private def fetchAndImport(forceUnconditional: Boolean = false): IO[Unit] =
    validators.get
      .map(_.filter(_.nonEmpty))
      .flatMap { currentValidators =>
        val conditionalHeaders = currentValidators
          .filterNot(_ => forceUnconditional)
          .toList
          .flatMap { value =>
            value.etag.toList.map(rawHeader("If-None-Match", _)) ++
              value.lastModified.toList.map(rawHeader("If-Modified-Since", _))
          }
        val outgoing = Request[IO](Method.GET, endpoint)
          .putHeaders(
            rawHeader("Accept", "application/zip") :: conditionalHeaders
          )
        client
          .run(outgoing)
          .use { response =>
            val responseValidators = validatorsFrom(response)
            response.status match
              case Status.NotModified =>
                imports
                  .activeVersion(
                    WarsawProviderCatalog.datasetId,
                    currentServiceDate
                  )
                  .map(activeVersionId =>
                    WarsawStaticScheduleFetchResult.NotModified(
                      activeVersionId,
                      responseValidators.orElse(currentValidators)
                    )
                  )
              case Status.Ok =>
                imports
                  .activeVersion(
                    WarsawProviderCatalog.datasetId,
                    currentServiceDate
                  )
                  .flatMap { activeBeforeFetch =>
                    activeBeforeFetch
                      .traverse(activeArchiveFingerprint)
                      .map(_.flatten)
                      .flatMap { activeFingerprint =>
                        validateContentLength(response) *>
                          importDownloaded(
                            response,
                            activeBeforeFetch,
                            activeFingerprint
                          ).map { (versionId, wasAlreadyActive) =>
                            WarsawStaticScheduleFetchResult.Downloaded(
                              versionId,
                              wasAlreadyActive,
                              responseValidators.filter(_.nonEmpty)
                            )
                          }
                      }
                  }
              case status if status.code == 401 || status.code == 403 =>
                IO.raiseError(new WarsawStaticScheduleAuthorizationRejected)
              case status if status.code == 429 || status.code >= 500 =>
                wallClock.flatMap { receivedAt =>
                  IO.raiseError(
                    new WarsawStaticScheduleRetryable(
                      new IllegalStateException(s"HTTP ${status.code}"),
                      WarsawStaticScheduleRefreshService.parseRetryAfter(
                        rawHeaderValue(response.headers, "Retry-After"),
                        receivedAt
                      )
                    )
                  )
                }
              case status =>
                IO.raiseError(
                  new WarsawStaticScheduleFetchRejected(
                    s"Warsaw static schedule source returned HTTP ${status.code}"
                  )
                )
          }
          .handleErrorWith {
            case error: WarsawStaticScheduleFetchRejected =>
              IO.raiseError(error)
            case error: WarsawStaticScheduleRetryable => IO.raiseError(error)
            case error: WarsawStaticScheduleArchiveTooLarge =>
              IO.raiseError(error)
            case error: WarsawStaticScheduleInvalidContent =>
              IO.raiseError(error)
            case error: WarsawStaticScheduleAuthorizationRejected =>
              IO.raiseError(error)
            case error: WarsawStaticScheduleActivationFailed =>
              IO.raiseError(error)
            case error: ScheduleImportFailure => IO.raiseError(error)
            case error                        =>
              error match
                case _: IllegalArgumentException =>
                  IO.raiseError(new WarsawStaticScheduleInvalidContent(error))
                case _ =>
                  IO.raiseError(new WarsawStaticScheduleRetryable(error))
          }
      }
      .flatMap {
        case WarsawStaticScheduleFetchResult.NotModified(
              Some(versionId),
              next
            ) =>
          validators.set(next) *>
            setState(
              WarsawStaticScheduleState.Unchanged,
              Some(versionId),
              Some(Instant.now())
            )
        case WarsawStaticScheduleFetchResult.NotModified(None, _)
            if !forceUnconditional =>
          fetchAndImport(forceUnconditional = true)
        case WarsawStaticScheduleFetchResult.NotModified(None, _) =>
          IO.raiseError(
            new WarsawStaticScheduleFetchRejected(
              "source returned 304 without an active validated schedule"
            )
          )
        case WarsawStaticScheduleFetchResult.Downloaded(
              versionId,
              alreadyActive,
              next
            ) =>
          validators.set(next) *>
            setState(
              if alreadyActive then WarsawStaticScheduleState.Unchanged
              else WarsawStaticScheduleState.Imported,
              Some(versionId),
              Some(Instant.now())
            )
      }

  private def validateContentLength(response: Response[IO]): IO[Unit] =
    rawHeaderValue(response.headers, "Content-Length") match
      case None        => IO.unit
      case Some(value) =>
        value.toLongOption match
          case Some(length) if length >= 0L && length <= maxArchiveBytes =>
            IO.unit
          case _ => IO.raiseError(new WarsawStaticScheduleArchiveTooLarge)

  private def importDownloaded(
      response: Response[IO],
      activeBeforeFetch: Option[ScheduleVersionId],
      activeFingerprint: Option[String]
  ): IO[(ScheduleVersionId, Boolean)] =
    Resource
      .make(
        IO.blocking(
          Files.createTempFile("toolycity-warsaw-static-", ".zip")
        )
      )(path => IO.blocking(Files.deleteIfExists(path)).void)
      .use { path =>
        writeBounded(response, path).flatMap { archiveFingerprint =>
          val unchangedActive =
            activeBeforeFetch
              .filter(_ => activeFingerprint.contains(archiveFingerprint))
          unchangedActive
            .traverse(_ =>
              imports.activeVersion(
                WarsawProviderCatalog.datasetId,
                currentServiceDate
              )
            )
            .flatMap {
              case Some(Some(active)) if unchangedActive.contains(active) =>
                IO.pure(active -> true)
              case _ =>
                replayableFile(path).flatMap { source =>
                  staticScheduleAdapterInput(request, source) match
                    case Left(error) =>
                      IO.raiseError(
                        new WarsawStaticScheduleInvalidContent(
                          new IllegalArgumentException(
                            s"Warsaw static schedule input rejected: $error"
                          )
                        )
                      )
                    case Right(input) =>
                      val attemptId = UUID.randomUUID()
                      val retrievedAt =
                        Instant.now().truncatedTo(ChronoUnit.MICROS)
                      imports
                        .importSchedule(attemptId, input, retrievedAt)
                        .flatMap { versionId =>
                          imports
                            .activate(versionId, currentServiceDate)
                            .handleErrorWith(error =>
                              IO.raiseError(
                                new WarsawStaticScheduleActivationFailed(error)
                              )
                            ) *>
                            imports
                              .activeVersion(
                                WarsawProviderCatalog.datasetId,
                                currentServiceDate
                              )
                              .flatMap {
                                case Some(active) if active == versionId =>
                                  IO.pure(
                                    versionId -> activeBeforeFetch
                                      .contains(versionId)
                                  )
                                case _ =>
                                  IO.raiseError(
                                    new ScheduleImportFailure(
                                      "activation_failed",
                                      "validated Warsaw schedule did not become active"
                                    )
                                  )
                              }
                        }
                }
            }
        }
      }

  private def writeBounded(response: Response[IO], path: Path): IO[String] =
    val digest = MessageDigest.getInstance("SHA-256")
    Resource
      .make(IO.blocking(Files.newOutputStream(path)))(output =>
        IO.blocking(output.close())
      )
      .use { output =>
        response.body.chunks
          .evalMapAccumulate(0L) { (total, chunk) =>
            IO.blocking {
              val next = Math.addExact(total, chunk.size.toLong)
              if next > maxArchiveBytes then
                throw new WarsawStaticScheduleArchiveTooLarge
              val bytes = chunk.toArray
              digest.update(bytes)
              output.write(bytes)
              next -> ()
            }
          }
          .compile
          .drain
      }
      .flatMap(_ => IO.delay(HexFormat.of().formatHex(digest.digest())))

  private def activeArchiveFingerprint(
      versionId: ScheduleVersionId
  ): IO[Option[String]] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT source_archive_sha256
            |FROM toolycity.schedule_version_readable
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, WarsawProviderCatalog.providerId.value)
        statement.setString(2, WarsawProviderCatalog.datasetId.value)
        statement.setString(3, versionId.value)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then Option(result.getString(1)) else None
        }
      }
    }

  private def replayableFile(path: Path): IO[ReplayableZipInput[IO]] =
    IO.fromEither(
      ReplayableZipInput
        .from[IO](() =>
          Resource
            .make(IO.blocking(Files.newInputStream(path)))(input =>
              IO.blocking(input.close())
            )
            .map(input =>
              fs2.io.readInputStream(
                IO.pure(input),
                chunkSize = FileReadChunkBytes,
                closeAfterUse = false
              )
            )
        )
        .leftMap(error => new IllegalArgumentException(error.toString))
    )

  private def recordFailure(error: Throwable): IO[Unit] =
    val nextState = error match
      case _: WarsawStaticScheduleArchiveTooLarge =>
        WarsawStaticScheduleState.InvalidContent
      case _: WarsawStaticScheduleInvalidContent =>
        WarsawStaticScheduleState.InvalidContent
      case _: WarsawStaticScheduleFetchRejected =>
        WarsawStaticScheduleState.InvalidContent
      case _: WarsawStaticScheduleAuthorizationRejected =>
        WarsawStaticScheduleState.AuthorizationBlocked
      case failure: ScheduleImportFailure
          if failure.storageAdmissionFailure.nonEmpty =>
        WarsawStaticScheduleState.BudgetRefused
      case failure: ScheduleImportFailure
          if failure.code == "invalid_schedule" ||
            failure.code == "limit_exceeded" || failure.code == "provider_error" =>
        WarsawStaticScheduleState.InvalidContent
      case _ => WarsawStaticScheduleState.Backoff
    val serviceDate = currentServiceDate
    val failureDetail = error match
      case failure: ScheduleImportFailure =>
        s" code=${failure.code} admission=${failure.storageAdmissionFailure.fold("none")(_.toString)} detail=${failure.getMessage}"
      case _ => ""
    imports
      .activeVersion(WarsawProviderCatalog.datasetId, serviceDate)
      .attempt
      .flatMap { active =>
        val activeVersion = active.toOption.flatten
        statusRef.get.flatMap { previous =>
          val activeVersionAfterCheck =
            if active.isRight then activeVersion else previous.activeVersionId
          val next = WarsawStaticScheduleStatus(
            nextState,
            activeVersionAfterCheck.nonEmpty,
            activeVersionAfterCheck,
            previous.lastSuccessAt
          )
          statusRef.set(next) *>
            IO.delay(
              metrics.warsawStaticScheduleStatus(
                next.state.metricName,
                next.activeVersionId.nonEmpty,
                next.lastSuccessAt
              )
            ) *>
            logger.warn(
              s"Warsaw static schedule refresh failed category=${nextState.metricName} " +
                s"error=${error.getClass.getSimpleName}$failureDetail"
            )
        }
      }

  private def setState(
      nextState: WarsawStaticScheduleState,
      activeVersion: Option[ScheduleVersionId] = None,
      lastSuccessAt: Option[Instant] = None
  ): IO[Unit] =
    statusRef.update { previous =>
      val active = activeVersion.orElse(previous.activeVersionId)
      val success = lastSuccessAt.orElse(previous.lastSuccessAt)
      WarsawStaticScheduleStatus(
        nextState,
        active.nonEmpty,
        active,
        success
      )
    } *> statusRef.get.flatMap { current =>
      IO.delay(
        metrics.warsawStaticScheduleStatus(
          current.state.metricName,
          current.activeVersionId.nonEmpty,
          current.lastSuccessAt
        )
      )
    }

  private def scheduleLoop: IO[Unit] =
    refreshNow *> initialRefresh.complete(()).void *>
      IO.sleep(config.refreshInterval) *> IO.defer(scheduleLoop)

  private def currentServiceDate: LocalDate =
    serviceDate()

  private def isRetryable(error: Throwable): Boolean = error match
    case _: WarsawStaticScheduleRetryable   => true
    case _: java.net.ConnectException       => true
    case _: java.net.SocketTimeoutException => true
    case _                                  => false

  private def rawHeader(name: String, value: String): Header.Raw =
    Header.Raw(CIString(name), value)

  private def rawHeaderValue(headers: Headers, name: String): Option[String] =
    headers.headers
      .find(_.name == CIString(name))
      .map(_.value)

  private def validatorsFrom(
      response: Response[IO]
  ): Option[StaticValidators] =
    val value = StaticValidators(
      rawHeaderValue(response.headers, "ETag"),
      rawHeaderValue(response.headers, "Last-Modified")
    )
    Option.when(value.nonEmpty)(value)

  private def staticScheduleAdapterInput(
      request: ScheduleRequest,
      source: ReplayableZipInput[IO]
  ) =
    toolycity.provider.warsaw.WarsawStaticScheduleAdapter.input(
      request,
      source,
      sourceAuthorized = true
    )

object WarsawStaticScheduleRefreshService:
  private[toolycity] val MaxCompressedArchiveBytes = 64L * 1024L * 1024L
  private val FileReadChunkBytes = 64 * 1024
  private val MaximumRetryAfterSeconds = 365L * 24L * 60L * 60L

  private[toolycity] def parseRetryAfter(
      raw: Option[String],
      now: Instant
  ): Option[WarsawStaticScheduleRetryAfter] =
    raw.flatMap(Option(_)).flatMap { value =>
      val trimmed = value.trim
      if value.length > 1024 && trimmed.nonEmpty && trimmed
          .forall(character => character >= '0' && character <= '9')
      then Some(WarsawStaticScheduleRetryAfter.BeyondSchedulingHorizon)
      else if !validRetryAfterHeader(value) then None
      else
        try
          if trimmed.nonEmpty && trimmed
              .forall(character => character >= '0' && character <= '9')
          then
            val seconds = BigInt(trimmed)
            if seconds > BigInt(MaximumRetryAfterSeconds) then
              Some(WarsawStaticScheduleRetryAfter.BeyondSchedulingHorizon)
            else
              Some(
                WarsawStaticScheduleRetryAfter.Delay(seconds.toLong.seconds)
              )
          else
            val deadline =
              ZonedDateTime
                .parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME)
                .toInstant
            val requested = java.time.Duration.between(now, deadline)
            if requested.isNegative || requested.isZero then None
            else if requested.compareTo(
                java.time.Duration.ofSeconds(MaximumRetryAfterSeconds)
              ) > 0
            then Some(WarsawStaticScheduleRetryAfter.BeyondSchedulingHorizon)
            else
              Some(
                WarsawStaticScheduleRetryAfter.Delay(
                  requested.toNanos.nanos
                )
              )
        catch case scala.util.control.NonFatal(_) => None
    }

  private def validRetryAfterHeader(value: String): Boolean =
    value != null && value.length <= 1024 && value.nonEmpty &&
      !value.exists(character =>
        character < ' ' || character == '\u007f' || character == '\r' ||
          character == '\n'
      )

  private[toolycity] def durationNanos(value: FiniteDuration): BigInt =
    BigInt(value.length) * BigInt(value.unit.toNanos(1L))

  private[toolycity] def addDeadline(
      now: FiniteDuration,
      delay: FiniteDuration
  ): Option[FiniteDuration] =
    val deadline = durationNanos(now) + durationNanos(delay)
    Option.when(
      deadline >= BigInt(Long.MinValue) && deadline <= BigInt(Long.MaxValue)
    )(FiniteDuration(deadline.toLong, NANOSECONDS))

  def resource(
      database: Database,
      config: WarsawStaticScheduleRuntimeConfig,
      metrics: RuntimeMetrics,
      logger: Logger[IO]
  ): Resource[IO, WarsawStaticScheduleRefreshService] =
    if database == null || config == null || metrics == null || logger == null
    then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "Warsaw static schedule runtime configuration is invalid"
          )
        )
      )
    else if !config.enabled || !config.authorized then
      inactive(database, config, metrics, logger)
    else
      EmberClientBuilder
        .default[IO]
        .withMaxTotal(1)
        .withMaxPerKey(_ => 1)
        .withTimeout(30.seconds)
        .withRetryPolicy((_, _, _) => None)
        .withMaxDrainBytes(0L)
        .build
        .flatMap(client =>
          active(
            database,
            config,
            metrics,
            logger,
            client,
            Uri.unsafeFromString(
              WarsawProviderCatalog.staticSource.uri.toString
            ),
            Vector(1.second, 5.seconds),
            MaxCompressedArchiveBytes
          )
        )

  private[toolycity] def resourceForTest(
      database: Database,
      config: WarsawStaticScheduleRuntimeConfig,
      metrics: RuntimeMetrics,
      logger: Logger[IO],
      client: Client[IO],
      localEndpoint: Uri,
      retryDelays: Vector[FiniteDuration] = Vector(1.second, 5.seconds),
      maxArchiveBytes: Long = MaxCompressedArchiveBytes,
      retrySleep: FiniteDuration => IO[Unit] = IO.sleep,
      wallClock: IO[Instant] = IO.realTimeInstant,
      monotonicClock: IO[FiniteDuration] = IO.monotonic,
      serviceDate: () => LocalDate = () =>
        LocalDate.now(
          WarsawProviderCatalog.dataset.timeZone.getOrElse(
            java.time.ZoneId.of("Europe/Warsaw")
          )
        )
  ): Resource[IO, WarsawStaticScheduleRefreshService] =
    if localEndpoint == null then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "test Warsaw static schedule transport must use local loopback HTTP"
          )
        )
      )
    else if {
      val endpoint = URI.create(localEndpoint.renderString)
      endpoint.getScheme != "http" || endpoint.getHost != "127.0.0.1"
    } then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "test Warsaw static schedule transport must use local loopback HTTP"
          )
        )
      )
    else if database == null || config == null || metrics == null ||
      logger == null || client == null || retryDelays == null ||
      retryDelays.exists(_ < Duration.Zero) || maxArchiveBytes <= 0L ||
      serviceDate == null
    then
      Resource.eval(
        IO.raiseError(
          new IllegalArgumentException(
            "Warsaw static schedule test resource is invalid"
          )
        )
      )
    else if !config.enabled || !config.authorized then
      inactive(database, config, metrics, logger)
    else
      active(
        database,
        config,
        metrics,
        logger,
        client,
        localEndpoint,
        retryDelays,
        maxArchiveBytes,
        retrySleep,
        wallClock,
        monotonicClock,
        serviceDate
      )

  private def inactive(
      database: Database,
      config: WarsawStaticScheduleRuntimeConfig,
      metrics: RuntimeMetrics,
      logger: Logger[IO]
  ): Resource[IO, WarsawStaticScheduleRefreshService] =
    val state =
      if !config.enabled then WarsawStaticScheduleState.Disabled
      else WarsawStaticScheduleState.AuthorizationBlocked
    val ready = !config.enabled
    for
      status <- Resource.eval(
        Ref.of[IO, WarsawStaticScheduleStatus](
          WarsawStaticScheduleStatus(state, ready, None, None)
        )
      )
      initialRefresh <- Resource.eval(Deferred[IO, Unit])
      _ <- Resource.eval(initialRefresh.complete(()))
      validators <- Resource.eval(Ref.of[IO, Option[StaticValidators]](None))
      serial <- Resource.eval(Semaphore[IO](1L))
      _ <- Resource.eval(
        IO.delay(
          metrics.warsawStaticScheduleStatus(state.metricName, false, None)
        ) *>
          (if !config.enabled then
             logger.info("Warsaw static schedule refresh status=disabled")
           else
             logger.warn(
               s"Warsaw static schedule refresh status=authorization_blocked blockers=${config.activationBlockers.mkString(",")}"
             ))
      )
    yield new WarsawStaticScheduleRefreshService(
      database,
      null,
      null,
      config,
      null,
      Uri.unsafeFromString(WarsawProviderCatalog.staticSource.uri.toString),
      Vector(1.second, 5.seconds),
      MaxCompressedArchiveBytes,
      initialRefresh,
      status,
      validators,
      serial,
      metrics,
      logger
    )

  private def active(
      database: Database,
      config: WarsawStaticScheduleRuntimeConfig,
      metrics: RuntimeMetrics,
      logger: Logger[IO],
      client: Client[IO],
      endpoint: Uri,
      retryDelays: Vector[FiniteDuration],
      maxArchiveBytes: Long,
      retrySleep: FiniteDuration => IO[Unit] = IO.sleep,
      wallClock: IO[Instant] = IO.realTimeInstant,
      monotonicClock: IO[FiniteDuration] = IO.monotonic,
      serviceDate: () => LocalDate = () =>
        LocalDate.now(
          WarsawProviderCatalog.dataset.timeZone.getOrElse(
            java.time.ZoneId.of("Europe/Warsaw")
          )
        )
  ): Resource[IO, WarsawStaticScheduleRefreshService] =
    val approvedMetadata = ProviderMetadata
      .from(
        WarsawProviderCatalog.metadata.providerId,
        WarsawProviderCatalog.metadata.name,
        WarsawProviderCatalog.metadata.coverage,
        WarsawProviderCatalog.metadata.datasets,
        WarsawProviderCatalog.metadata.feeds,
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
      .fold(
        error =>
          throw new IllegalStateException(
            s"approved Warsaw static schedule metadata is invalid: ${error.message}"
          ),
        identity
      )
    for
      owns <- database.warsawStaticScheduleOwnership
      result <-
        if !owns then
          for
            status <- Resource.eval(
              Ref.of[IO, WarsawStaticScheduleStatus](
                WarsawStaticScheduleStatus(
                  WarsawStaticScheduleState.OwnedElsewhere,
                  false,
                  None,
                  None
                )
              )
            )
            initialRefresh <- Resource.eval(Deferred[IO, Unit])
            _ <- Resource.eval(initialRefresh.complete(()))
            validators <- Resource.eval(
              Ref.of[IO, Option[StaticValidators]](None)
            )
            serial <- Resource.eval(Semaphore[IO](1L))
            _ <- Resource.eval(
              IO.delay(
                metrics
                  .warsawStaticScheduleStatus("owned_elsewhere", false, None)
              ) *> logger.warn(
                "Warsaw static schedule refresh status=owned_elsewhere"
              )
            )
          yield new WarsawStaticScheduleRefreshService(
            database,
            null,
            null,
            config,
            null,
            endpoint,
            retryDelays,
            maxArchiveBytes,
            initialRefresh,
            status,
            validators,
            serial,
            metrics,
            logger,
            serviceDate = serviceDate
          )
        else
          for
            _ <- Resource.eval(
              WarsawProviderBootstrap.registerStaticIfMissing(
                database,
                approvedMetadata
              )
            )
            request <- Resource.eval(
              IO.fromEither(
                ScheduleRequest
                  .from(
                    approvedMetadata,
                    WarsawProviderCatalog.staticFeedId,
                    WarsawProviderCatalog.datasetId,
                    WarsawProviderCatalog.staticNamespace,
                    AdmissionPurpose.Production,
                    region = Some(WarsawProviderCatalog.regionId),
                    network = Some(WarsawProviderCatalog.networkId)
                  )
                  .leftMap(error => new IllegalArgumentException(error.message))
              )
            )
            imports = GtfsScheduleImportService.resource(
              ScheduleImportService(
                database.scheduleImports,
                database.storageAdmission,
                limits = ScheduleImportLimits(
                  maxTotalSqlRows = GtfsLimits.defaults.maxTotalReplayRows,
                  maxTotalBytes = GtfsLimits.defaults.maxTotalReplayBytes
                ),
                telemetry = metrics
              )
            )
            gtfs <- imports
            status <- Resource.eval(
              Ref.of[IO, WarsawStaticScheduleStatus](
                WarsawStaticScheduleStatus(
                  WarsawStaticScheduleState.Starting,
                  false,
                  None,
                  None
                )
              )
            )
            initialRefresh <- Resource.eval(Deferred[IO, Unit])
            validators <- Resource.eval(
              Ref.of[IO, Option[StaticValidators]](None)
            )
            serial <- Resource.eval(Semaphore[IO](1L))
            service = new WarsawStaticScheduleRefreshService(
              database,
              gtfs,
              request,
              config,
              client,
              endpoint,
              retryDelays,
              maxArchiveBytes,
              initialRefresh,
              status,
              validators,
              serial,
              metrics,
              logger,
              retrySleep,
              wallClock,
              monotonicClock,
              serviceDate
            )
            _ <- Resource.eval(
              IO.delay(
                metrics.warsawStaticScheduleStatus("starting", false, None)
              ) *>
                logger.info(
                  s"Warsaw static schedule refresh started interval_hours=${config.refreshInterval.toHours}"
                )
            )
            _ <- Resource.make(service.scheduleLoop.start)(_.cancel)
          yield service
    yield result
