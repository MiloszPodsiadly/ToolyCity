package toolycity.provider.krakow

import cats.effect.{Async, Clock, IO, Ref, Resource, Sync}
import cats.effect.std.{Random, Semaphore}
import cats.effect.syntax.all.*
import cats.syntax.all.*
import java.io.{ByteArrayOutputStream, IOException}
import java.net.{ConnectException, SocketTimeoutException}
import java.time.{Duration as JavaDuration, Instant, ZonedDateTime}
import java.time.format.DateTimeFormatter
import java.util.Locale
import java.util.concurrent.atomic.AtomicReference
import org.http4s.{Headers, MediaType, Method, Request, Response, Status}
import org.http4s.client.Client
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.ci.CIString
import scala.concurrent.duration.*
import scala.util.control.NonFatal
import toolycity.domain.FeedId
import toolycity.gtfs.GtfsLimits
import toolycity.provider.{PayloadProblem, ProviderError}

private[krakow] final case class KrakowHttpAttemptStatistics(
    statusCode: Option[Int],
    bodyBytesRead: Long,
    elapsed: FiniteDuration
)

private[krakow] final case class KrakowHttpStatistics(
    attempts: Vector[KrakowHttpAttemptStatistics],
    elapsed: FiniteDuration
):
  def requestCount: Int = attempts.size
  def bodyBytesRead: Long = attempts.foldLeft(0L)(_ + _.bodyBytesRead)
  def lastStatusCode: Option[Int] = attempts.lastOption.flatMap(_.statusCode)

private[krakow] final class KrakowPayload private[krakow] (
    private val value: Array[Byte]
):
  def size: Int = value.length
  private[krakow] def toArray: Array[Byte] = value.clone()
  private[krakow] def sha256: String =
    java.util.HexFormat
      .of()
      .formatHex(
        java.security.MessageDigest.getInstance("SHA-256").digest(value)
      )

private[krakow] final case class KrakowResponseValidators(
    etag: Option[String],
    lastModified: Option[Instant]
)

private[krakow] sealed trait KrakowTransportResult:
  def statistics: KrakowHttpStatistics

private[krakow] object KrakowTransportResult:
  final case class Modified(
      payload: KrakowPayload,
      validators: KrakowResponseValidators,
      statistics: KrakowHttpStatistics
  ) extends KrakowTransportResult

  final case class NotModified(
      statistics: KrakowHttpStatistics
  ) extends KrakowTransportResult

  final case class Failed(
      error: ProviderError,
      statistics: KrakowHttpStatistics
  ) extends KrakowTransportResult

/** Validators stay in memory and are scoped by exact feed and configuration.
  * Callers commit them only after accepting the matching representation.
  */
private[krakow] final class KrakowValidatorStore[F[_]] private[krakow] (
    state: Ref[F, KrakowValidatorStore.State]
)(using F: Sync[F]):
  import KrakowValidatorStore.*

  private[krakow] def current(
      feed: KrakowFeed,
      generation: String,
      contextId: String
  ): F[Option[KrakowResponseValidators]] =
    if !validFeed(feed) || !validGeneration(generation) ||
      !validGeneration(contextId)
    then F.pure(None)
    else
      state.get.map { current =>
        Option
          .when(current.activeContexts.contains(contextId))(
            current.accepted
              .get(key(feed, generation, contextId))
              .flatMap(sanitize)
          )
          .flatten
      }

  private[krakow] def openContext(contextId: String): F[Unit] =
    if !validGeneration(contextId) then
      F.raiseError(new IllegalArgumentException("invalid validator scope"))
    else
      state
        .modify { current =>
          if current.activeContexts.contains(contextId) then
            (current, Left("validator context is already active"))
          else if current.activeContexts.size >= MaximumActiveContexts then
            (current, Left("validator context limit has been reached"))
          else
            (
              current.copy(activeContexts = current.activeContexts + contextId),
              Right(())
            )
        }
        .flatMap(
          _.fold(
            message => F.raiseError[Unit](new IllegalStateException(message)),
            F.pure
          )
        )

  private[krakow] def closeContext(contextId: String): F[Unit] =
    if !validGeneration(contextId) then F.unit
    else
      state.update { current =>
        current.copy(
          activeContexts = current.activeContexts - contextId,
          latest = current.latest.filterNot { case (key, _) =>
            key.contextId == contextId
          },
          accepted = current.accepted.filterNot { case (key, _) =>
            key.contextId == contextId
          }
        )
      }

  private[krakow] def begin(
      feed: KrakowFeed,
      generation: String,
      contextId: String
  ): F[Long] =
    if !validFeed(feed) || !validGeneration(generation) ||
      !validGeneration(contextId)
    then F.raiseError(new IllegalArgumentException("invalid validator scope"))
    else
      state
        .modify { current =>
          if !current.activeContexts.contains(contextId) then
            (current, Left("validator context is not active"))
          else
            val token = if current.nextToken == Long.MaxValue then 1L
            else current.nextToken + 1L
            (
              current.copy(
                nextToken = token,
                latest = current.latest.updated(
                  key(feed, generation, contextId),
                  token
                )
              ),
              Right(token)
            )
        }
        .flatMap(
          _.fold(
            message => F.raiseError[Long](new IllegalStateException(message)),
            F.pure
          )
        )

  private[krakow] def commitAccepted(
      feed: KrakowFeed,
      generation: String,
      contextId: String,
      token: Long,
      validators: KrakowResponseValidators
  ): F[Unit] =
    if !validFeed(feed) || !validGeneration(generation) ||
      !validGeneration(contextId)
    then F.raiseError(new IllegalArgumentException("invalid validator scope"))
    else
      state.update { current =>
        val validatorKey = key(feed, generation, contextId)
        if !current.activeContexts.contains(contextId) ||
          current.latest.get(validatorKey) != Some(token)
        then current
        else
          sanitize(validators) match
            case None =>
              current.copy(accepted = current.accepted - validatorKey)
            case Some(accepted) =>
              current.copy(accepted =
                current.accepted.updated(validatorKey, accepted)
              )
      }

  private[krakow] def invalidate(
      feed: KrakowFeed,
      generation: String,
      contextId: String
  ): F[Unit] =
    if !validFeed(feed) || !validGeneration(generation) ||
      !validGeneration(contextId)
    then F.unit
    else
      state.update { current =>
        if !current.activeContexts.contains(contextId) then current
        else
          val validatorKey = key(feed, generation, contextId)
          val token = if current.nextToken == Long.MaxValue then 1L
          else current.nextToken + 1L
          current.copy(
            nextToken = token,
            latest = current.latest.updated(validatorKey, token),
            accepted = current.accepted - validatorKey
          )
      }

  private[krakow] def stateCounts: F[(Int, Int, Int)] =
    state.get.map(current =>
      (current.activeContexts.size, current.latest.size, current.accepted.size)
    )

  private def sanitize(
      value: KrakowResponseValidators
  ): Option[KrakowResponseValidators] =
    Option(value)
      .map { validators =>
        KrakowResponseValidators(
          validators.etag.filter(KrakowHttpTransport.validHeaderValue),
          validators.lastModified.filter(_ != null)
        )
      }
      .filter(result => result.etag.nonEmpty || result.lastModified.nonEmpty)

  private def validFeed(feed: KrakowFeed): Boolean =
    feed != null && feed.feedKind == KrakowFeedKind.StaticSchedule &&
      KrakowProviderCatalog.feed(feed.id, feed.datasetId).exists(_ eq feed)

  private def key(
      feed: KrakowFeed,
      generation: String,
      contextId: String
  ): ValidatorKey =
    ValidatorKey(feed.datasetId, feed.id, generation, contextId)

  private def validGeneration(value: String): Boolean =
    value != null && value.nonEmpty && value.length <= 128 &&
      value.forall(ch =>
        ch.isLetterOrDigit || ch == '-' || ch == '_' || ch == '.'
      )

private[krakow] object KrakowValidatorStore:
  private val MaximumActiveContexts = 64
  private[krakow] final case class ValidatorKey(
      datasetId: toolycity.domain.DatasetId,
      feedId: FeedId,
      generation: String,
      contextId: String
  )
  private[krakow] final case class State(
      nextToken: Long,
      activeContexts: Set[String],
      latest: Map[ValidatorKey, Long],
      accepted: Map[ValidatorKey, KrakowResponseValidators]
  )

  def create[F[_]: Sync]: F[KrakowValidatorStore[F]] =
    Ref
      .of[F, State](State(0L, Set.empty, Map.empty, Map.empty))
      .map(new KrakowValidatorStore(_))

private[krakow] final case class KrakowTransportSettings(
    connectAndHeadersTimeout: FiniteDuration = 5.seconds,
    bodyIdleTimeout: FiniteDuration = 15.seconds,
    realtimeAttemptTimeout: FiniteDuration = 10.seconds,
    staticAttemptTimeout: FiniteDuration = 60.seconds,
    realtimeOperationTimeout: FiniteDuration = 30.seconds,
    staticOperationTimeout: FiniteDuration = 180.seconds,
    retryBaseDelay: FiniteDuration = 500.millis,
    maxResponseHeaderBytes: Int = 8192
)

/** Process-local, monotonic cooldown shared by every production transport. */
private[krakow] final class KrakowOriginCooldown private (
    nowNanos: () => Long
):
  private final case class State(startedAtNanos: Long, durationNanos: Long)

  private val state = new AtomicReference(State(nowNanos(), 0L))

  def extend(delay: FiniteDuration): Unit =
    val safeDelay = delay.toNanos.max(0L)
    var previous = state.get()
    var done = false
    while !done do
      val now = nowNanos()
      if safeDelay <= remainingNanos(previous, now) then done = true
      else
        val next = State(now, safeDelay)
        done = state.compareAndSet(previous, next)
        if !done then previous = state.get()

  def remaining: FiniteDuration =
    remainingNanos(state.get(), nowNanos()).nanos

  /** The successful CAS is the admission point. If an extension publishes
    * first, this retries against its deadline; if admission wins first, that
    * request is already admitted and may start while the later cooldown is
    * being published.
    */
  def admit(): Either[FiniteDuration, Unit] =
    var observed = state.get()
    var result: Option[Either[FiniteDuration, Unit]] = None
    while result.isEmpty do
      val left = remainingNanos(observed, nowNanos())
      if left > 0L then result = Some(Left(left.nanos))
      else if state.compareAndSet(observed, observed) then
        result = Some(Right(()))
      else observed = state.get()
    result.get

  private def remainingNanos(current: State, now: Long): Long =
    if current.durationNanos <= 0L then 0L
    else
      // Subtraction is wrap-safe for monotonic intervals shorter than 292 years,
      // regardless of System.nanoTime's arbitrary signed origin. If a custom
      // clock moves backwards, retaining the full delay is the safe outcome.
      val elapsed = now - current.startedAtNanos
      if elapsed <= 0L then current.durationNanos
      else if elapsed >= current.durationNanos then 0L
      else current.durationNanos - elapsed

private[krakow] object KrakowOriginCooldown:
  private val processWide = new KrakowOriginCooldown(() => System.nanoTime())
  def shared: KrakowOriginCooldown = processWide
  def isolated(): KrakowOriginCooldown =
    new KrakowOriginCooldown(() => System.nanoTime())
  private[krakow] def controlled(
      nowNanos: () => Long
  ): KrakowOriginCooldown = new KrakowOriginCooldown(nowNanos)

/** One reusable, bounded HTTP transport. The injected Client constructor is
  * private to this module and exists for deterministic local tests.
  */
private[krakow] final class KrakowHttpTransport[F[_]] private[krakow] (
    client: Client[F],
    permits: Semaphore[F],
    staticPermits: Semaphore[F],
    admitted: Ref[F, Int],
    limits: GtfsLimits,
    settings: KrakowTransportSettings,
    wallClock: F[Instant],
    sleep: FiniteDuration => F[Unit],
    jitter: FiniteDuration => F[FiniteDuration],
    originCooldown: KrakowOriginCooldown
)(using F: Async[F], clock: Clock[F]):
  import KrakowHttpTransport.*
  import KrakowTransportResult.*

  private[krakow] def completedAt: F[Instant] = wallClock

  private[krakow] def staticOperationTimeout: FiniteDuration =
    settings.staticOperationTimeout

  /** The permit covers response buffering and downstream parsing/consumption.
    */
  def fetch(
      feed: KrakowFeed,
      validatorStore: Option[KrakowValidatorStore[F]] = None,
      configurationGeneration: String = "krakow-catalog-v1",
      remainingSessionBudget: Option[FiniteDuration] = None,
      maxAttempts: Int = 2,
      maxBodyBytes: Option[Long] = None,
      validatorContextId: Option[String] = None
  ): Resource[F, KrakowTransportResult] =
    if feed == null || maxAttempts < 1 || maxAttempts > 2 ||
      maxBodyBytes.exists(value =>
        value <= 0L || (feed != null && value > maxBytes(feed))
      )
    then
      Resource.eval(
        F.raiseError(
          new IllegalArgumentException("invalid Krakow fetch limits")
        )
      )
    else if !isCatalogFeed(feed) then
      Resource.eval(clock.monotonic).flatMap { started =>
        Resource.eval(
          failed(
            feed,
            invalidPayload(feed, PayloadProblem.InvalidReference),
            Vector.empty,
            started
          )
        )
      }
    else
      Resource.eval(clock.monotonic).flatMap { started =>
        val totalBudget = remainingSessionBudget.fold(operationTimeout(feed))(
          _.min(operationTimeout(feed))
        )
        boundedAcquire(feed, started, totalBudget).flatMap {
          case None =>
            Resource.eval(
              failed(
                feed,
                ProviderError
                  .Timeout(KrakowProviderCatalog.providerId, feed.id),
                Vector.empty,
                started
              )
            )
          case Some(false) =>
            Resource.eval(
              failed(
                feed,
                ProviderError
                  .Unavailable(KrakowProviderCatalog.providerId, feed.id),
                Vector.empty,
                started
              )
            )
          case Some(true) =>
            Resource.eval(
              fetchUnderPermit(
                feed,
                validatorStore,
                configurationGeneration,
                validatorContextId,
                remainingSessionBudget,
                maxAttempts,
                maxBodyBytes,
                started
              )
            )
        }
      }

  private def admissionPermit: Resource[F, Boolean] =
    Resource.make(
      admitted.modify { count =>
        if count < KrakowHttpTransport.MaxAdmittedOperations then
          (count + 1, true)
        else (count, false)
      }
    ) { acquired =>
      if acquired then admitted.update(count => (count - 1).max(0)) else F.unit
    }

  /** Bounds every queued semaphore wait by the same operation deadline. */
  private def boundedAcquire(
      feed: KrakowFeed,
      started: FiniteDuration,
      budget: FiniteDuration
  ): Resource[F, Option[Boolean]] =
    admissionPermit.flatMap {
      case false => Resource.pure[F, Option[Boolean]](Some(false))
      case true  =>
        val staticWait =
          if feed.feedKind == KrakowFeedKind.StaticSchedule then
            acquireWithin(staticPermits, started, budget)
          else Resource.pure[F, Boolean](true)
        staticWait.flatMap {
          case false => Resource.pure[F, Option[Boolean]](None)
          case true  =>
            acquireWithin(permits, started, budget)
              .map(ok => Option.when(ok)(true))
        }
    }

  private def acquireWithin(
      semaphore: Semaphore[F],
      started: FiniteDuration,
      budget: FiniteDuration
  ): Resource[F, Boolean] =
    Resource.makeFull[F, Boolean] { poll =>
      remaining(started, budget).flatMap { available =>
        if available <= Duration.Zero then F.pure(false)
        else
          poll(semaphore.acquire.as(true))
            .timeoutTo(available, F.pure(false))
      }
    }(acquired => if acquired then semaphore.release else F.unit)

  private[krakow] def admittedOperations: F[Int] = admitted.get

  private def fetchUnderPermit(
      feed: KrakowFeed,
      validatorStore: Option[KrakowValidatorStore[F]],
      configurationGeneration: String,
      validatorContextId: Option[String],
      remainingSessionBudget: Option[FiniteDuration],
      maxAttempts: Int,
      maxBodyBytes: Option[Long],
      started: FiniteDuration
  ): F[KrakowTransportResult] =
    if feed == null then
      F.raiseError(
        new IllegalArgumentException("Krakow feed must be a catalog entry")
      )
    else if !isCatalogFeed(feed) then
      failed(
        feed,
        invalidPayload(feed, PayloadProblem.InvalidReference),
        Vector.empty,
        started
      )
    else if remainingSessionBudget.exists(_ <= Duration.Zero) then
      failed(
        feed,
        ProviderError.Timeout(KrakowProviderCatalog.providerId, feed.id),
        Vector.empty,
        started
      )
    else
      val totalBudget = remainingSessionBudget.fold(operationTimeout(feed))(
        _.min(operationTimeout(feed))
      )
      validatorStore
        .fold(F.pure(Option.empty[KrakowResponseValidators]))(
          _.current(
            feed,
            configurationGeneration,
            validatorContextId.getOrElse(configurationGeneration)
          )
        )
        .flatMap { validators =>
          loop(
            feed,
            validators,
            conditionals = validators.nonEmpty,
            fallbackUsed = false,
            attemptCount = 0,
            maxAttempts = maxAttempts,
            maxBodyBytes = maxBodyBytes.getOrElse(maxBytes(feed)),
            totalBudget = totalBudget,
            attemptTimeout = attemptTimeoutFor(feed),
            started = started,
            accumulated = Vector.empty
          )
        }

  private def loop(
      feed: KrakowFeed,
      validators: Option[KrakowResponseValidators],
      conditionals: Boolean,
      fallbackUsed: Boolean,
      attemptCount: Int,
      maxAttempts: Int,
      maxBodyBytes: Long,
      totalBudget: FiniteDuration,
      attemptTimeout: FiniteDuration,
      started: FiniteDuration,
      accumulated: Vector[KrakowHttpAttemptStatistics]
  ): F[KrakowTransportResult] =
    remaining(started, totalBudget).flatMap { available =>
      if available <= Duration.Zero then
        failed(
          feed,
          ProviderError.Timeout(KrakowProviderCatalog.providerId, feed.id),
          accumulated,
          started
        )
      else
        val remainingBodyBytes = maxBodyBytes - accumulated.foldLeft(0L) {
          (total, attempt) => total + attempt.bodyBytesRead
        }
        if remainingBodyBytes <= 0L then
          failed(feed, invalidPayload(feed), accumulated, started)
        else
          val request =
            makeRequest(feed, if conditionals then validators else None)
          awaitOriginCooldown(started, totalBudget).flatMap {
            case false =>
              failed(
                feed,
                ProviderError
                  .Timeout(KrakowProviderCatalog.providerId, feed.id),
                accumulated,
                started
              )
            case true =>
              remaining(started, totalBudget).flatMap { afterCooldown =>
                if afterCooldown <= Duration.Zero then
                  failed(
                    feed,
                    ProviderError
                      .Timeout(KrakowProviderCatalog.providerId, feed.id),
                    accumulated,
                    started
                  )
                else
                  perform(
                    feed,
                    request,
                    attemptTimeout.min(afterCooldown),
                    remainingBodyBytes
                  ).flatMap { outcome =>
                    val combined = accumulated :+ outcome.statistics
                    outcome match
                      case Attempt.Modified(bytes, responseValidators, _) =>
                        result(
                          stats =>
                            Modified(
                              new KrakowPayload(bytes),
                              responseValidators,
                              stats
                            ),
                          combined,
                          started
                        )
                      case Attempt.NotModified(_) if conditionals =>
                        result(stats => NotModified(stats), combined, started)
                      case Attempt.NotModified(_)
                          if !fallbackUsed && attemptCount + 1 < maxAttempts =>
                        loop(
                          feed,
                          validators,
                          conditionals = false,
                          fallbackUsed = true,
                          attemptCount = 1,
                          maxAttempts = maxAttempts,
                          maxBodyBytes = maxBodyBytes,
                          totalBudget = totalBudget,
                          attemptTimeout = attemptTimeout,
                          started = started,
                          accumulated = combined
                        )
                      case Attempt.NotModified(_) =>
                        failed(feed, invalidPayload(feed), combined, started)
                      case Attempt.Failed(error, retryable, retryAfter, _) =>
                        if retryable && attemptCount + 1 < maxAttempts then
                          retryDelay(retryAfter, started, totalBudget).flatMap {
                            case Some(delay) =>
                              (if retryAfter.nonEmpty then F.unit
                               else sleep(delay)) *> loop(
                                feed,
                                validators,
                                conditionals,
                                fallbackUsed,
                                attemptCount = 1,
                                maxAttempts = maxAttempts,
                                maxBodyBytes = maxBodyBytes,
                                totalBudget = totalBudget,
                                attemptTimeout = attemptTimeout,
                                started = started,
                                accumulated = combined
                              )
                            case None => failed(feed, error, combined, started)
                          }
                        else failed(feed, error, combined, started)
                  }
              }
          }
    }

  private def awaitOriginCooldown(
      started: FiniteDuration,
      budget: FiniteDuration
  ): F[Boolean] =
    def loop: F[Boolean] =
      remaining(started, budget).flatMap { available =>
        if available <= Duration.Zero then F.pure(false)
        else
          F.delay(originCooldown.admit()).flatMap {
            case Right(_)                                => F.pure(true)
            case Left(cooldown) if cooldown >= available => F.pure(false)
            case Left(cooldown) => sleep(cooldown) *> loop
          }
      }
    loop

  private def retryDelay(
      retryAfter: Option[RetryDelay],
      started: FiniteDuration,
      totalBudget: FiniteDuration
  ): F[Option[FiniteDuration]] =
    remaining(started, totalBudget).flatMap { available =>
      (retryAfter match
        case Some(value) => F.pure(value.delay)
        case None        => jitter(settings.retryBaseDelay)
      ).map { delay =>
        Option.when(delay < available)(delay.max(Duration.Zero))
      }
    }

  private def perform(
      feed: KrakowFeed,
      request: Request[F],
      timeout: FiniteDuration,
      maxBodyBytes: Long
  ): F[Attempt] =
    for
      started <- clock.monotonic
      bytesRead <- Ref.of[F, Long](0L)
      response <- requestWithDeadlines(
        feed,
        request,
        timeout,
        bytesRead,
        maxBodyBytes
      ).attempt
      ended <- clock.monotonic
      totalBytes <- bytesRead.get
      duration = (ended - started).max(Duration.Zero)
    yield response match
      case Right(value) => value.withStatistics(duration, totalBytes)
      case Left(_: BodyTooLarge.type) =>
        Attempt.Failed(
          invalidPayload(feed),
          retryable = false,
          None,
          attemptStats(None, totalBytes, duration)
        )
      case Left(error) =>
        Attempt.Failed(
          mapTransportException(feed, error),
          isTransientException(error),
          None,
          attemptStats(None, totalBytes, duration)
        )

  private def requestWithDeadlines(
      feed: KrakowFeed,
      request: Request[F],
      timeout: FiniteDuration,
      bytesRead: Ref[F, Long],
      maxBodyBytes: Long
  ): F[Attempt] =
    val responseResource = Resource.make(
      client
        .run(request)
        .allocated
        .timeoutTo(
          settings.connectAndHeadersTimeout.min(timeout),
          F.raiseError[(Response[F], F[Unit])](
            new java.util.concurrent.TimeoutException
          )
        )
    )(_._2)
    responseResource
      .use { case (response, _) =>
        handleResponse(feed, response, bytesRead, maxBodyBytes)
      }
      .timeoutTo(
        timeout,
        F.raiseError[Attempt](new java.util.concurrent.TimeoutException)
      )

  private def handleResponse(
      feed: KrakowFeed,
      response: Response[F],
      bytesRead: Ref[F, Long],
      maxBodyBytes: Long
  ): F[Attempt] =
    val code = response.status.code
    val declaredLength = contentLength(response.headers)
    if code == Status.NotModified.code then
      F.pure(Attempt.NotModified(attemptStats(Some(code), 0L, Duration.Zero)))
    else if code >= 300 && code < 400 then
      F.pure(
        Attempt.Failed(
          invalidPayload(feed),
          false,
          None,
          attemptStats(Some(code), 0L, Duration.Zero)
        )
      )
    else if code != Status.Ok.code then classifyStatus(feed, response)
    else if declaredLength.isLeft || declaredLength.toOption.flatten.exists(
        _ > maxBodyBytes
      )
    then
      F.pure(
        Attempt.Failed(
          invalidPayload(feed),
          false,
          None,
          attemptStats(Some(code), 0L, Duration.Zero)
        )
      )
    else if !supportedEncodings(response.headers) then
      F.pure(
        Attempt.Failed(
          invalidPayload(feed, PayloadProblem.UnsupportedEncoding),
          false,
          None,
          attemptStats(Some(code), 0L, Duration.Zero)
        )
      )
    else
      readBody(response, feed, bytesRead, maxBodyBytes).flatMap { bytes =>
        bytesRead.get.map { total =>
          if declaredLength.toOption.flatten.exists(
              _ != total
            ) || invalidRepresentation(feed, response, bytes)
          then
            Attempt.Failed(
              invalidPayload(feed),
              false,
              None,
              attemptStats(Some(code), total, Duration.Zero)
            )
          else
            Attempt.Modified(
              bytes,
              responseValidators(response.headers),
              attemptStats(Some(code), total, Duration.Zero)
            )
        }
      }

  private def readBody(
      response: Response[F],
      feed: KrakowFeed,
      bytesRead: Ref[F, Long],
      maxBodyBytes: Long
  ): F[Array[Byte]] =
    val output = new ByteArrayOutputStream(
      math.min(maxBodyBytes, 64L * 1024L).toInt
    )
    response.body.chunks
      .timeoutOnPull(settings.bodyIdleTimeout)
      .evalMap { chunk =>
        bytesRead.get.flatMap { current =>
          val next = current + chunk.size.toLong
          bytesRead.set(next) *>
            (if next > maxBodyBytes then F.raiseError[Unit](BodyTooLarge)
             else F.delay(output.write(chunk.toArray)))
        }
      }
      .compile
      .drain
      *> F.delay(output.toByteArray)

  private def classifyStatus(
      feed: KrakowFeed,
      response: Response[F]
  ): F[Attempt] =
    val code = response.status.code
    val stats = attemptStats(Some(code), 0L, Duration.Zero)
    if code == Status.Unauthorized.code then
      F.pure(
        Attempt.Failed(
          ProviderError.Unauthorized(KrakowProviderCatalog.providerId, feed.id),
          false,
          None,
          stats
        )
      )
    else if code == Status.Forbidden.code then
      F.pure(
        Attempt.Failed(
          ProviderError.Forbidden(KrakowProviderCatalog.providerId, feed.id),
          false,
          None,
          stats
        )
      )
    else if code == Status.NotFound.code then
      F.pure(
        Attempt.Failed(
          ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id),
          false,
          None,
          stats
        )
      )
    else if code == Status.TooManyRequests.code || code == Status.ServiceUnavailable.code
    then
      wallClock.flatMap { instant =>
        val retryAfter = parseRetryAfter(response.headers, instant)
        val error = retryAfter match
          case Some(value) =>
            ProviderError.RateLimited(
              KrakowProviderCatalog.providerId,
              feed.id,
              value.at
            )
          case None if code == Status.TooManyRequests.code =>
            ProviderError.RateLimited(
              KrakowProviderCatalog.providerId,
              feed.id,
              None
            )
          case None =>
            ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id)
        retryAfter
          .traverse_(value => F.delay(originCooldown.extend(value.delay)))
          .as(Attempt.Failed(error, retryable = true, retryAfter, stats))
      }
    else if Set(408, 500, 502, 504).contains(code) then
      F.pure(
        Attempt.Failed(
          ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id),
          true,
          None,
          stats
        )
      )
    else
      F.pure(
        Attempt.Failed(
          ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id),
          false,
          None,
          stats
        )
      )

  private def invalidRepresentation(
      feed: KrakowFeed,
      response: Response[F],
      bytes: Array[Byte]
  ): Boolean =
    val htmlType =
      response.contentType.exists(_.mediaType == MediaType.text.html)
    bytes.isEmpty || htmlType || looksLikeHtml(bytes) ||
    (feed.feedKind == KrakowFeedKind.StaticSchedule && !isZip(bytes))

  private def responseValidators(headers: Headers): KrakowResponseValidators =
    val etag = singleHeader(headers, "ETag").filter(validHeaderValue)
    val lastModified =
      singleHeader(headers, "Last-Modified").flatMap(parseHttpDate)
    KrakowResponseValidators(etag, lastModified)

  private def contentLength(headers: Headers): Either[Unit, Option[Long]] =
    headerValues(headers, "Content-Length") match
      case Vector()      => Right(None)
      case Vector(value) =>
        value.trim.toLongOption.filter(_ >= 0L).toRight(()).map(Some(_))
      case _ => Left(())

  private def supportedEncodings(headers: Headers): Boolean =
    val content = headerValues(headers, "Content-Encoding")
    val transfer = headerValues(headers, "Transfer-Encoding")
    (content.isEmpty || (content.size == 1 && content.head.trim
      .equalsIgnoreCase("identity"))) &&
    (transfer.isEmpty || (transfer.size == 1 && transfer.head.trim
      .equalsIgnoreCase("chunked")))

  private def isCatalogFeed(feed: KrakowFeed): Boolean =
    feed != null && feed.feedKind != null &&
      KrakowProviderCatalog.feed(feed.id, feed.datasetId).exists(_ eq feed) &&
      validEndpoint(feed.endpoint)

  private def validEndpoint(uri: org.http4s.Uri): Boolean =
    val authority = uri.authority
    val exactCatalogUri = KrakowProviderCatalog.feeds.exists(_.endpoint == uri)
    uri.scheme.exists(_.value.equalsIgnoreCase("https")) &&
    authority.exists { value =>
      value.host.value.equalsIgnoreCase("gtfs.ztp.krakow.pl") &&
      value.userInfo.isEmpty && value.port.forall(_ == 443)
    } && uri.authority.flatMap(_.port).forall(_ == 443) &&
    uri.query.isEmpty && uri.fragment.isEmpty && exactCatalogUri

  private def makeRequest(
      feed: KrakowFeed,
      validators: Option[KrakowResponseValidators]
  ): Request[F] =
    val conditionals = validators.toVector.flatMap { value =>
      value.etag
        .filter(validHeaderValue)
        .map(v => org.http4s.Header.Raw(CIString("If-None-Match"), v)) ++
        value.lastModified.map { at =>
          org.http4s.Header.Raw(
            CIString("If-Modified-Since"),
            DateTimeFormatter.RFC_1123_DATE_TIME.format(
              at.atZone(java.time.ZoneOffset.UTC)
            )
          )
        }
    }
    Request[F](method = Method.GET, uri = feed.endpoint)
      .withHeaders(
        Headers(
          org.http4s.Header
            .Raw(CIString("Accept-Encoding"), "identity") +: conditionals
        )
      )

  private def mapTransportException(
      feed: KrakowFeed,
      error: Throwable
  ): ProviderError =
    error match
      case _: java.util.concurrent.TimeoutException |
          _: SocketTimeoutException | _: scala.concurrent.TimeoutException =>
        ProviderError.Timeout(KrakowProviderCatalog.providerId, feed.id)
      case _ =>
        ProviderError.Unavailable(KrakowProviderCatalog.providerId, feed.id)

  private def isTransientException(error: Throwable): Boolean =
    error match
      case _: java.util.concurrent.TimeoutException |
          _: SocketTimeoutException | _: scala.concurrent.TimeoutException =>
        true
      case _: ConnectException           => true
      case _: javax.net.ssl.SSLException => false
      case _: IOException                => true
      case _                             => false

  private def operationTimeout(feed: KrakowFeed): FiniteDuration =
    if feed.feedKind == KrakowFeedKind.StaticSchedule then
      settings.staticOperationTimeout
    else settings.realtimeOperationTimeout

  private def attemptTimeoutFor(feed: KrakowFeed): FiniteDuration =
    if feed.feedKind == KrakowFeedKind.StaticSchedule then
      settings.staticAttemptTimeout
    else settings.realtimeAttemptTimeout

  private def maxBytes(feed: KrakowFeed): Long =
    if feed.feedKind == KrakowFeedKind.StaticSchedule then
      limits.maxCompressedZipBytes
    else limits.maxRealtimeBytes

  private def invalidPayload(
      feed: KrakowFeed,
      problem: PayloadProblem = PayloadProblem.Malformed
  ) =
    ProviderError.InvalidPayload(
      KrakowProviderCatalog.providerId,
      feed.id,
      problem
    )

  private def result(
      create: KrakowHttpStatistics => KrakowTransportResult,
      attempts: Vector[KrakowHttpAttemptStatistics],
      started: FiniteDuration
  ): F[KrakowTransportResult] =
    elapsed(started).map(duration =>
      create(KrakowHttpStatistics(attempts, duration))
    )

  private def failed(
      feed: KrakowFeed,
      error: ProviderError,
      attempts: Vector[KrakowHttpAttemptStatistics],
      started: FiniteDuration
  ): F[KrakowTransportResult] =
    elapsed(started).map(duration =>
      Failed(error, KrakowHttpStatistics(attempts, duration))
    )

  private def elapsed(started: FiniteDuration): F[FiniteDuration] =
    clock.monotonic.map(now => (now - started).max(Duration.Zero))

  private def remaining(
      started: FiniteDuration,
      budget: FiniteDuration
  ): F[FiniteDuration] =
    elapsed(started).map(budget - _)

  private def attemptStats(
      status: Option[Int],
      bytes: Long,
      duration: FiniteDuration
  ): KrakowHttpAttemptStatistics =
    KrakowHttpAttemptStatistics(status, bytes, duration)

private[krakow] object KrakowHttpTransport:
  private val MaxAdmittedOperations = 4
  private case object BodyTooLarge extends RuntimeException
  private final case class RetryDelay(
      delay: FiniteDuration,
      at: Option[Instant]
  )

  private sealed trait Attempt:
    def statistics: KrakowHttpAttemptStatistics
    def withStatistics(duration: FiniteDuration, bytesRead: Long): Attempt

  private object Attempt:
    final case class Modified(
        bytes: Array[Byte],
        validators: KrakowResponseValidators,
        statistics: KrakowHttpAttemptStatistics
    ) extends Attempt:
      def withStatistics(duration: FiniteDuration, bytesRead: Long): Attempt =
        copy(statistics =
          statistics.copy(bodyBytesRead = bytesRead, elapsed = duration)
        )

    final case class NotModified(statistics: KrakowHttpAttemptStatistics)
        extends Attempt:
      def withStatistics(duration: FiniteDuration, bytesRead: Long): Attempt =
        copy(statistics =
          statistics.copy(bodyBytesRead = bytesRead, elapsed = duration)
        )

    final case class Failed(
        error: ProviderError,
        retryable: Boolean,
        retryAfter: Option[RetryDelay],
        statistics: KrakowHttpAttemptStatistics
    ) extends Attempt:
      def withStatistics(duration: FiniteDuration, bytesRead: Long): Attempt =
        copy(statistics =
          statistics.copy(bodyBytesRead = bytesRead, elapsed = duration)
        )

  def resource(
      limits: GtfsLimits = GtfsLimits.defaults,
      settings: KrakowTransportSettings = KrakowTransportSettings()
  ): Resource[IO, KrakowHttpTransport[IO]] =
    require(
      validSettings(settings) && limits != null,
      "invalid Krakow HTTP transport settings"
    )
    EmberClientBuilder
      .default[IO]
      .withMaxTotal(2)
      .withMaxPerKey(_ => 2)
      .withMaxResponseHeaderSize(settings.maxResponseHeaderBytes)
      .withTimeout(settings.staticOperationTimeout)
      .withCheckEndpointAuthentication(true)
      .withServerNameIndication(true)
      .withIdleConnectionTime(15.seconds)
      .withIdleTimeInPool(30.seconds)
      .withChunkSize(16 * 1024)
      .withRetryPolicy((_, _, _) => None)
      .withMaxDrainBytes(0L)
      .withDrainTimeout(1.second)
      .build
      .flatMap { client =>
        Resource.eval(
          for
            permits <- Semaphore[IO](2L)
            staticPermits <- Semaphore[IO](1L)
            admitted <- Ref.of[IO, Int](0)
            random <- Random.scalaUtilRandom[IO]
          yield new KrakowHttpTransport[IO](
            client,
            permits,
            staticPermits,
            admitted,
            limits,
            settings,
            Clock[IO].realTimeInstant,
            IO.sleep,
            base =>
              random.nextDouble.map(value =>
                (base.toNanos.toDouble * (0.5 + value)).toLong.nanos
              ),
            KrakowOriginCooldown.shared
          )
        )
      }

  private[krakow] def injected[F[_]: Async: Clock](
      client: Client[F],
      limits: GtfsLimits,
      settings: KrakowTransportSettings,
      now: F[Instant],
      sleep: FiniteDuration => F[Unit],
      jitter: FiniteDuration => F[FiniteDuration],
      originCooldown: KrakowOriginCooldown = KrakowOriginCooldown.isolated()
  ): F[KrakowHttpTransport[F]] =
    if client == null || limits == null || !validSettings(settings) then
      Async[F].raiseError(
        new IllegalArgumentException("invalid Krakow HTTP transport settings")
      )
    else
      for
        permits <- Semaphore[F](2L)
        staticPermits <- Semaphore[F](1L)
        admitted <- Ref.of[F, Int](0)
      yield new KrakowHttpTransport(
        client,
        permits,
        staticPermits,
        admitted,
        limits,
        settings,
        now,
        sleep,
        jitter,
        originCooldown
      )

  private def validSettings(settings: KrakowTransportSettings): Boolean =
    settings != null && settings.connectAndHeadersTimeout > Duration.Zero &&
      settings.connectAndHeadersTimeout <= 5.seconds &&
      settings.bodyIdleTimeout > Duration.Zero &&
      settings.bodyIdleTimeout <= 60.seconds &&
      settings.realtimeAttemptTimeout > Duration.Zero &&
      settings.realtimeAttemptTimeout <= 10.seconds &&
      settings.staticAttemptTimeout > Duration.Zero &&
      settings.staticAttemptTimeout <= 60.seconds &&
      settings.realtimeOperationTimeout >= settings.realtimeAttemptTimeout &&
      settings.realtimeOperationTimeout <= 30.seconds &&
      settings.staticOperationTimeout >= settings.staticAttemptTimeout &&
      settings.staticOperationTimeout <= 180.seconds &&
      settings.retryBaseDelay >= Duration.Zero && settings.retryBaseDelay <= 5.seconds &&
      settings.maxResponseHeaderBytes >= 1024 && settings.maxResponseHeaderBytes <= 32768

  private def headerValues(headers: Headers, name: String): Vector[String] =
    val expected = CIString(name)
    headers.headers.collect {
      case header if header.name == expected => header.value
    }.toVector

  private def singleHeader(headers: Headers, name: String): Option[String] =
    headerValues(headers, name) match
      case Vector(value) => Some(value)
      case _             => None

  private[krakow] def validHeaderValue(value: String): Boolean =
    value != null && value.nonEmpty && value.length <= 1024 &&
      !value.exists(ch =>
        ch == '\r' || ch == '\n' || ch < ' ' || ch == 127.toChar
      )

  private def parseHttpDate(value: String): Option[Instant] =
    if !validHeaderValue(value) then None
    else
      try
        Some(
          ZonedDateTime
            .parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
            .toInstant
        )
      catch case NonFatal(_) => None

  private def parseRetryAfter(
      headers: Headers,
      now: Instant
  ): Option[RetryDelay] =
    singleHeader(headers, "Retry-After").flatMap { raw =>
      val trimmed = raw.trim
      Option
        .when(
          trimmed.nonEmpty && trimmed.forall(character =>
            character >= '0' && character <= '9'
          )
        )(BigInt(trimmed))
        .map { seconds =>
          val maximumNanos = BigInt(Long.MaxValue)
          val nanos = (seconds * BigInt(1000000000L)).min(maximumNanos).toLong
          val at =
            if seconds <= BigInt(Long.MaxValue) then
              try Some(now.plusSeconds(seconds.toLong))
              catch case NonFatal(_) => None
            else None
          RetryDelay(nanos.nanos, at)
        }
        .orElse {
          parseHttpDate(trimmed).map { at =>
            val duration = try JavaDuration.between(now, at)
            catch case NonFatal(_) => JavaDuration.ZERO
            val nanos = try duration.toNanos.max(0L)
            catch case NonFatal(_) => Long.MaxValue
            RetryDelay(nanos.nanos, Some(at))
          }
        }
    }

  private def isZip(bytes: Array[Byte]): Boolean =
    bytes.length >= 4 && bytes(0) == 0x50.toByte && bytes(1) == 0x4b.toByte &&
      bytes(2) == 0x03.toByte && bytes(3) == 0x04.toByte

  private def looksLikeHtml(bytes: Array[Byte]): Boolean =
    val text =
      new String(bytes.take(512), java.nio.charset.StandardCharsets.ISO_8859_1)
        .dropWhile(_.isWhitespace)
        .toLowerCase(Locale.ROOT)
    text.startsWith("<html") || text.startsWith("<!doctype html") ||
    text.startsWith("<?xml") || text.startsWith("<head") || text.startsWith(
      "<body"
    )
