package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import java.io.ByteArrayOutputStream
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Connection
import java.sql.DriverManager
import java.time.{Instant, LocalDate}
import java.util.UUID
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import java.util.zip.{ZipEntry, ZipOutputStream}
import munit.CatsEffectSuite
import org.http4s.Uri
import org.http4s.ember.client.EmberClientBuilder
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import scala.util.Using
import scala.util.control.NonFatal
import toolycity.domain.ScheduleVersionId
import toolycity.provider.warsaw.WarsawProviderCatalog

final class WarsawStaticScheduleRefreshServiceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private val approved = WarsawStaticScheduleRuntimeConfig
    .create(true, true, true, 24.hours)
    .fold(error => throw new IllegalStateException(error), identity)

  private final case class FakeRetryClock(
      wall: AtomicReference[Instant],
      monotonic: AtomicReference[FiniteDuration]
  )

  private def fakeRetryClock(start: Instant): FakeRetryClock =
    FakeRetryClock(
      new AtomicReference(start),
      new AtomicReference[FiniteDuration](Duration.Zero)
    )

  private def currentServiceDate: LocalDate =
    LocalDate.now(WarsawProviderCatalog.dataset.timeZone.get)

  private def advance(clock: FakeRetryClock, by: FiniteDuration): IO[Unit] =
    IO {
      clock.wall.updateAndGet(_.plusNanos(by.toNanos))
      clock.monotonic.updateAndGet(_ + by)
    }.void

  test(
    "disabled and unapproved static refresh make no request or catalog write"
  ) {
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            requests <- LocalStub
              .resource(StubReply(200, gtfsArchive("Warszawa")))
              .use { stub =>
                clientResource(2.seconds).use { client =>
                  val disabled = WarsawStaticScheduleRuntimeConfig.disabled
                  val unauthorized = WarsawStaticScheduleRuntimeConfig
                    .create(true, true, false, 24.hours)
                    .fold(
                      error => throw new IllegalStateException(error),
                      identity
                    )
                  for
                    disabledStatus <- WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        disabled,
                        metrics,
                        logger,
                        client,
                        stub.endpoint
                      )
                      .use(_.status)
                    unauthorizedStatus <- WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        unauthorized,
                        metrics,
                        logger,
                        client,
                        stub.endpoint
                      )
                      .use(_.status)
                  yield (
                    stub.requests.get(),
                    disabledStatus,
                    unauthorizedStatus
                  )
                }
              }
            catalog <- database.catalog.providerMetadata(
              WarsawProviderCatalog.providerId
            )
          yield
            assertEquals(requests._1, 0)
            assertEquals(requests._2.state, WarsawStaticScheduleState.Disabled)
            assert(requests._2.ready)
            assertEquals(
              requests._3.state,
              WarsawStaticScheduleState.AuthorizationBlocked
            )
            assert(!requests._3.ready)
            assertEquals(catalog, None)
        }
      yield result
    }
  }

  test(
    "managed refresh imports, deduplicates, preserves last good version, and retries safely"
  ) {
    val sameArchive = gtfsArchive("Warszawa WTP")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            serverResult <- LocalStub
              .resource(
                StubReply(200, sameArchive, etag = Some("v1"), honorEtag = true)
              )
              .use { stub =>
                clientResource(3.seconds)
                  .use { client =>
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(Duration.Zero, Duration.Zero),
                        maxArchiveBytes = 1024L * 1024L
                      )
                      .use { service =>
                        for
                          _ <- service.awaitInitialRefresh
                          firstStatus <- service.status
                          firstId <- activeVersion(database)
                          _ = assert(firstStatus.ready)
                          _ = assertEquals(
                            firstStatus.state,
                            WarsawStaticScheduleState.Imported
                          )
                          _ = assertEquals(firstStatus.activeVersionId, firstId)
                          countAfterFirst <- scheduleVersionCount(database)
                          attemptsAfterFirst <- scheduleAttemptCount(database)
                          firstProvenance <- versionProvenance(
                            database,
                            firstId.get
                          )
                          _ = assertEquals(
                            firstProvenance.archiveSha256,
                            Some(sha256(sameArchive))
                          )

                          _ <- service.refreshNow
                          afterNotModified <- service.status
                          _ = assertEquals(
                            afterNotModified.state,
                            WarsawStaticScheduleState.Unchanged
                          )
                          _ = assertEquals(
                            afterNotModified.activeVersionId,
                            firstId
                          )

                          _ <- stub.set(
                            StubReply(
                              200,
                              sameArchive,
                              etag = Some("same-content-new-etag")
                            )
                          )
                          _ <- service.refreshNow
                          afterChangedValidator <- service.status
                          idAfterChangedValidator <- activeVersion(database)
                          countAfterChangedValidator <- scheduleVersionCount(
                            database
                          )
                          attemptsAfterChangedValidator <- scheduleAttemptCount(
                            database
                          )
                          _ = assertEquals(idAfterChangedValidator, firstId)
                          _ = assertEquals(
                            countAfterChangedValidator,
                            countAfterFirst
                          )
                          _ = assertEquals(
                            attemptsAfterChangedValidator,
                            attemptsAfterFirst
                          )
                          _ = assertEquals(
                            afterChangedValidator.state,
                            WarsawStaticScheduleState.Unchanged
                          )

                          _ <- stub.set(
                            StubReply(
                              200,
                              gtfsArchive("Warszawa WTP revised"),
                              etag = Some("v2")
                            )
                          )
                          _ <- service.refreshNow
                          secondStatus <- service.status
                          secondId <- activeVersion(database)
                          countAfterChangedContent <- scheduleVersionCount(
                            database
                          )
                          _ = assert(secondId.exists(_ != firstId.get))
                          _ = assertEquals(
                            secondStatus.state,
                            WarsawStaticScheduleState.Imported
                          )
                          _ = assertEquals(
                            countAfterChangedContent,
                            countAfterFirst + 1L
                          )

                          provenance <- versionProvenance(
                            database,
                            secondId.get
                          )
                          _ = assertEquals(
                            provenance.sourceUri,
                            Some("https://mkuran.pl/gtfs/warsaw.zip")
                          )
                          _ = assert(
                            provenance.archiveSha256
                              .exists(_.matches("[a-f0-9]{64}"))
                          )
                          _ = assert(
                            provenance.attributions
                              .exists(_.contains("OpenStreetMap"))
                          )
                          _ = assert(provenance.terms >= 2)

                          _ <- stub.set(
                            StubReply(
                              200,
                              Array[Byte](1, 2, 3),
                              etag = Some("bad")
                            )
                          )
                          _ <- service.refreshNow
                          invalidStatus <- service.status
                          idAfterInvalid <- activeVersion(database)
                          _ = assertEquals(
                            invalidStatus.state,
                            WarsawStaticScheduleState.InvalidContent
                          )
                          _ = assert(invalidStatus.ready)
                          _ = assertEquals(idAfterInvalid, secondId)

                          malformedArchives = Vector(
                            zipArchive(
                              Vector(
                                "../agency.txt" ->
                                  "agency_id,agency_name,agency_url,agency_timezone\n"
                              )
                            ),
                            zipArchive(
                              Vector(
                                "agency.txt" -> "agency_id,agency_name\n",
                                "AGENCY.TXT" -> "agency_id,agency_name\n"
                              )
                            ),
                            zipArchive(
                              gtfsTables("Warszawa invalid calendar").updated(
                                5,
                                (
                                  "calendar.txt",
                                  "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
                                    "daily,1,1,1,1,1,1,1,20260101,20250101\n"
                                )
                              )
                            ),
                            zipArchive(Vector.empty),
                            zipArchive(gtfsTables("Warszawa partial").take(2))
                          )
                          _ <- malformedArchives.zipWithIndex.traverse_ {
                            case (bytes, index) =>
                              for
                                _ <- stub.set(
                                  StubReply(
                                    200,
                                    bytes,
                                    etag = Some(s"malformed-$index")
                                  )
                                )
                                _ <- service.refreshNow
                                status <- service.status
                                active <- activeVersion(database)
                                _ = assertEquals(
                                  status.state,
                                  WarsawStaticScheduleState.InvalidContent
                                )
                                _ = assertEquals(active, secondId)
                              yield ()
                          }

                          _ <- stub.set(
                            StubReply(
                              200,
                              Array.fill[Byte](1024 * 1024 + 1)(0),
                              etag = Some("too-large")
                            )
                          )
                          _ <- service.refreshNow
                          largeStatus <- service.status
                          idAfterLarge <- activeVersion(database)
                          _ = assertEquals(
                            largeStatus.state,
                            WarsawStaticScheduleState.InvalidContent
                          )
                          _ = assertEquals(idAfterLarge, secondId)

                          _ <- stub.set(
                            StubReply(
                              302,
                              Array.emptyByteArray,
                              location = Some("http://example.test/gtfs.zip")
                            )
                          )
                          beforeRedirect <- IO(stub.requests.get())
                          _ <- service.refreshNow
                          redirectRequests <- IO(
                            stub.requests.get() - beforeRedirect
                          )
                          redirectStatus <- service.status
                          _ = assertEquals(redirectRequests, 1)
                          _ = assertEquals(
                            redirectStatus.state,
                            WarsawStaticScheduleState.InvalidContent
                          )
                          _ = assertEquals(
                            redirectStatus.activeVersionId,
                            secondId
                          )

                          _ <- stub.set(StubReply(503, Array.emptyByteArray))
                          beforeRetry <- IO(stub.requests.get())
                          _ <- service.refreshNow
                          retryRequests <- IO(stub.requests.get() - beforeRetry)
                          retryStatus <- service.status
                          _ = assertEquals(retryRequests, 3)
                          _ = assertEquals(
                            retryStatus.state,
                            WarsawStaticScheduleState.Backoff
                          )
                          _ = assert(retryStatus.ready)
                          _ = assertEquals(
                            retryStatus.activeVersionId,
                            secondId
                          )

                          _ <- stub.set(StubReply(429, Array.emptyByteArray))
                          beforeRateLimited <- IO(stub.requests.get())
                          _ <- service.refreshNow
                          rateLimitedRequests <- IO(
                            stub.requests.get() - beforeRateLimited
                          )
                          rateLimitedStatus <- service.status
                          _ = assertEquals(rateLimitedRequests, 3)
                          _ = assertEquals(
                            rateLimitedStatus.state,
                            WarsawStaticScheduleState.Backoff
                          )
                          _ = assertEquals(
                            rateLimitedStatus.activeVersionId,
                            secondId
                          )

                          _ <- stub.set(StubReply(401, Array.emptyByteArray))
                          beforeDenied <- IO(stub.requests.get())
                          _ <- service.refreshNow
                          deniedRequests <- IO(
                            stub.requests.get() - beforeDenied
                          )
                          deniedStatus <- service.status
                          _ = assertEquals(deniedRequests, 1)
                          _ = assertEquals(
                            deniedStatus.state,
                            WarsawStaticScheduleState.AuthorizationBlocked
                          )
                          _ = assertEquals(
                            deniedStatus.activeVersionId,
                            secondId
                          )
                        yield ()
                      }
                  }
                  .map(_ => stub)
              }
            _ = assert(serverResult.requests.get() >= 10)
          yield ()
        }
      yield ()
    }
  }

  test(
    "Retry-After seconds and HTTP dates delay 429 and 503 retries until eligible"
  ) {
    val archive = gtfsArchive("Warszawa retry-after")
    val start = Instant.parse("2026-12-19T12:00:00Z")
    val cases = Vector(
      (429, "2", 2.seconds),
      (503, "Sat, 19 Dec 2026 12:00:03 GMT", 3.seconds),
      (503, "4", 4.seconds)
    )
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger
                .getLoggerFromName[IO]("toolycity-static-retry-after-test")
            )
            _ <- cases.traverse_ { (status, retryAfter, minimumDelay) =>
              val clock = fakeRetryClock(start)
              LocalStub.resource(StubReply(200, archive)).use { stub =>
                stub.observeClock(clock.wall) *>
                  stub.setSequence(
                    Vector(
                      StubReply(
                        status,
                        Array.emptyByteArray,
                        retryAfter = Some(retryAfter)
                      ),
                      StubReply(200, archive)
                    )
                  ) *> clientResource(3.seconds).use { client =>
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(1.second, 5.seconds),
                        maxArchiveBytes = 1024L * 1024L,
                        retrySleep = delay => advance(clock, delay),
                        wallClock = IO(clock.wall.get()),
                        monotonicClock = IO(clock.monotonic.get())
                      )
                      .use { service =>
                        service.awaitInitialRefresh *> service.status.flatMap {
                          current =>
                            IO {
                              val requestTimes = stub.requestTimes.get()
                              assertEquals(stub.requests.get(), 2)
                              assertEquals(requestTimes.size, 2)
                              assert(
                                !requestTimes(1).isBefore(
                                  start.plusNanos(minimumDelay.toNanos)
                                )
                              )
                              assert(current.ready)
                              assert(current.activeVersionId.nonEmpty)
                            }
                        }
                      }
                  }
              }
            }
          yield ()
        }
      yield ()
    }
  }

  test(
    "long Retry-After defers across refresh checks and invalid values use bounded fallback"
  ) {
    val archive = gtfsArchive("Warszawa deferred retry")
    val start = Instant.parse("2026-12-19T12:00:00Z")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger
                .getLoggerFromName[IO]("toolycity-static-deferred-test")
            )
            _ <- LocalStub.resource(StubReply(200, archive)).use { stub =>
              val clock = fakeRetryClock(start)
              stub.observeClock(clock.wall) *>
                stub.setSequence(
                  Vector(
                    StubReply(
                      503,
                      Array.emptyByteArray,
                      retryAfter = Some("10")
                    ),
                    StubReply(200, archive)
                  )
                ) *> clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(1.second, 5.seconds),
                      maxArchiveBytes = 1024L * 1024L,
                      retrySleep = delay => advance(clock, delay),
                      wallClock = IO(clock.wall.get()),
                      monotonicClock = IO(clock.monotonic.get())
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        initial <- service.status
                        _ <- service.refreshNow
                        earlyRequestCount <- IO(stub.requests.get())
                        _ <- advance(clock, 5.seconds)
                        _ <- service.refreshNow
                        middleRequestCount <- IO(stub.requests.get())
                        _ <- advance(clock, 5.seconds)
                        _ <- service.refreshNow
                        eligible <- service.status
                        requestTimes <- IO(stub.requestTimes.get())
                        _ <- IO {
                          assertEquals(
                            initial.state,
                            WarsawStaticScheduleState.Deferred
                          )
                          assert(!initial.ready)
                          assertEquals(initial.activeVersionId, None)
                          assertEquals(earlyRequestCount, 1)
                          assertEquals(middleRequestCount, 1)
                          assertEquals(stub.requests.get(), 2)
                          assert(
                            !requestTimes(1).isBefore(start.plusSeconds(10L))
                          )
                          assert(eligible.ready)
                          assert(eligible.activeVersionId.nonEmpty)
                        }
                      yield ()
                    }
                }
            }
            _ <- Vector(
              "-2",
              "invalid",
              "Fri, 18 Dec 2026 12:00:00 GMT"
            ).traverse_ { retryAfter =>
              val clock = fakeRetryClock(start)
              LocalStub.resource(StubReply(200, archive)).use { stub =>
                stub.observeClock(clock.wall) *>
                  stub.setSequence(
                    Vector(
                      StubReply(
                        429,
                        Array.emptyByteArray,
                        retryAfter = Some(retryAfter)
                      ),
                      StubReply(200, archive)
                    )
                  ) *> clientResource(3.seconds).use { client =>
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(1.second, 5.seconds),
                        maxArchiveBytes = 1024L * 1024L,
                        retrySleep = delay => advance(clock, delay),
                        wallClock = IO(clock.wall.get()),
                        monotonicClock = IO(clock.monotonic.get())
                      )
                      .use { service =>
                        service.awaitInitialRefresh *> service.status.flatMap {
                          current =>
                            IO {
                              val requestTimes = stub.requestTimes.get()
                              assertEquals(stub.requests.get(), 2)
                              assert(
                                !requestTimes(1).isBefore(start.plusSeconds(1L))
                              )
                              assert(current.ready)
                            }
                        }
                      }
                  }
              }
            }
            _ <- LocalStub.resource(StubReply(200, archive)).use { stub =>
              val clock = fakeRetryClock(start)
              val overflowingHeader = "9" * 1025
              stub.observeClock(clock.wall) *>
                stub.setSequence(
                  Vector(
                    StubReply(
                      429,
                      Array.emptyByteArray,
                      retryAfter = Some(overflowingHeader)
                    ),
                    StubReply(200, archive)
                  )
                ) *> clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(1.second, 5.seconds),
                      maxArchiveBytes = 1024L * 1024L,
                      retrySleep = delay => advance(clock, delay),
                      wallClock = IO(clock.wall.get()),
                      monotonicClock = IO(clock.monotonic.get())
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        before <- service.status
                        _ <- advance(clock, 500.days)
                        _ <- service.refreshNow
                        after <- service.status
                        requests <- IO(stub.requests.get())
                        _ <- IO {
                          assertEquals(
                            before.state,
                            WarsawStaticScheduleState.Deferred
                          )
                          assertEquals(
                            after.state,
                            WarsawStaticScheduleState.Deferred
                          )
                          assertEquals(requests, 1)
                        }
                      yield ()
                    }
                }
            }
          yield ()
        }
      yield ()
    }
  }

  test(
    "restart reconciles an existing active schedule while a long Retry-After is deferred"
  ) {
    val archive = gtfsArchive("Warszawa restart readiness")
    val serviceDate = new AtomicReference(currentServiceDate)
    val clock = fakeRetryClock(Instant.parse("2026-12-30T12:00:00Z"))
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger
                .getLoggerFromName[IO](
                  "toolycity-static-restart-readiness-test"
                )
            )
            activeBeforeRestart <- LocalStub
              .resource(StubReply(200, archive))
              .use { stub =>
                clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(Duration.Zero),
                      maxArchiveBytes = 1024L * 1024L,
                      serviceDate = () => serviceDate.get()
                    )
                    .use { service =>
                      service.awaitInitialRefresh *> service.status.map(
                        _.activeVersionId
                      )
                    }
                }
              }
            _ = assert(activeBeforeRestart.nonEmpty)
            _ <- LocalStub
              .resource(
                StubReply(
                  503,
                  Array.emptyByteArray,
                  retryAfter = Some("86400")
                )
              )
              .use { stub =>
                val restartClock = fakeRetryClock(clock.wall.get())
                stub.observeClock(restartClock.wall) *>
                  clientResource(3.seconds).use { client =>
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(1.second, 5.seconds),
                        maxArchiveBytes = 1024L * 1024L,
                        retrySleep = delay => advance(restartClock, delay),
                        wallClock = IO(restartClock.wall.get()),
                        monotonicClock = IO(restartClock.monotonic.get()),
                        serviceDate = () => serviceDate.get()
                      )
                      .use { service =>
                        service.awaitInitialRefresh *> service.status.flatMap {
                          status =>
                            IO {
                              assertEquals(
                                status.state,
                                WarsawStaticScheduleState.Deferred
                              )
                              assert(status.ready)
                              assertEquals(
                                status.activeVersionId,
                                activeBeforeRestart
                              )
                              assertEquals(stub.requests.get(), 1)
                            }
                        }
                      }
                  }
              }
          yield ()
        }
      yield ()
    }
  }

  test(
    "readiness expires during Retry-After deferral when the service date changes"
  ) {
    val serviceStart = currentServiceDate
    val serviceEnd = serviceStart
    val serviceDate = new AtomicReference(serviceStart)
    val archive = gtfsArchive(
      "Warszawa expiring readiness",
      serviceStart,
      serviceEnd
    )
    val clock = fakeRetryClock(Instant.parse("2026-12-30T12:00:00Z"))
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger
                .getLoggerFromName[IO](
                  "toolycity-static-expiring-readiness-test"
                )
            )
            _ <- LocalStub.resource(StubReply(200, archive)).use { stub =>
              stub.observeClock(clock.wall) *> clientResource(3.seconds).use {
                client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(1.second, 5.seconds),
                      maxArchiveBytes = 1024L * 1024L,
                      retrySleep = delay => advance(clock, delay),
                      wallClock = IO(clock.wall.get()),
                      monotonicClock = IO(clock.monotonic.get()),
                      serviceDate = () => serviceDate.get()
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        active <- service.status
                        _ <- stub.set(
                          StubReply(
                            429,
                            Array.emptyByteArray,
                            retryAfter = Some("86400")
                          )
                        )
                        _ <- service.refreshNow
                        deferred <- service.status
                        requestsBeforeDateChange <- IO(stub.requests.get())
                        _ <- IO(
                          serviceDate.set(serviceStart.plusDays(1L))
                        )
                        _ <- service.refreshNow
                        expired <- service.status
                        finalRequests <- IO(stub.requests.get())
                        _ <- IO {
                          assert(active.ready)
                          assert(active.lastSuccessAt.nonEmpty)
                          assertEquals(
                            deferred.state,
                            WarsawStaticScheduleState.Deferred
                          )
                          assert(deferred.ready)
                          assertEquals(
                            deferred.lastSuccessAt,
                            active.lastSuccessAt
                          )
                          assertEquals(requestsBeforeDateChange, 2)
                          assertEquals(
                            expired.state,
                            WarsawStaticScheduleState.Deferred
                          )
                          assert(!expired.ready)
                          assertEquals(expired.activeVersionId, None)
                          assertEquals(
                            expired.lastSuccessAt,
                            active.lastSuccessAt
                          )
                          assertEquals(finalRequests, 2)
                        }
                      yield ()
                    }
              }
            }
          yield ()
        }
      yield ()
    }
  }

  test("cancelling a Retry-After wait releases response and source ownership") {
    val archive = gtfsArchive("Warszawa retry cancellation")
    val start = Instant.parse("2026-12-19T12:00:00Z")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger
                .getLoggerFromName[IO]("toolycity-static-cancel-retry-test")
            )
            retryWaitEntered <- cats.effect.Deferred[IO, Unit]
            releaseRetryWait <- cats.effect.Deferred[IO, Unit]
            _ <- LocalStub.resource(StubReply(200, archive)).use { stub =>
              val clock = fakeRetryClock(start)
              stub.observeClock(clock.wall) *>
                stub.setSequence(
                  Vector(
                    StubReply(
                      503,
                      Array.emptyByteArray,
                      retryAfter = Some("1")
                    ),
                    StubReply(200, archive)
                  )
                ) *> clientResource(3.seconds).use { client =>
                  val serviceRun =
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(1.second),
                        maxArchiveBytes = 1024L * 1024L,
                        retrySleep = _ =>
                          retryWaitEntered
                            .complete(())
                            .void *> releaseRetryWait.get,
                        wallClock = IO(clock.wall.get()),
                        monotonicClock = IO(clock.monotonic.get())
                      )
                      .use(_ => IO.never[Unit])
                  for
                    fiber <- serviceRun.start
                    _ <- retryWaitEntered.get.timeout(10.seconds)
                    _ <- stub.awaitFirstRequestComplete
                    _ <- IO(assertEquals(stub.inFlightRequests, 0))
                    _ <- fiber.cancel
                    requestsAfterCancel <- IO(stub.requests.get())
                    concurrentAfterCancel <- IO(stub.maxConcurrent.get())
                    _ <- stub.set(StubReply(200, archive))
                    restartStatus <- clientResource(3.seconds).use {
                      restartedClient =>
                        WarsawStaticScheduleRefreshService
                          .resourceForTest(
                            database,
                            approved,
                            metrics,
                            logger,
                            restartedClient,
                            stub.endpoint,
                            retryDelays = Vector(Duration.Zero),
                            maxArchiveBytes = 1024L * 1024L
                          )
                          .use(service =>
                            service.awaitInitialRefresh *> service.status
                          )
                    }
                    _ <- IO {
                      assertEquals(requestsAfterCancel, 1)
                      assertEquals(concurrentAfterCancel, 1)
                      assertEquals(stub.requests.get(), 2)
                      assert(restartStatus.ready)
                    }
                  yield ()
                }
            }
          yield ()
        }
      yield ()
    }
  }

  test(
    "a 304 without an active schedule is followed by an unconditional recovery fetch"
  ) {
    val archive = gtfsArchive("Warszawa recovery")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            _ <- LocalStub.resource(StubReply(200, archive)).use { stub =>
              stub.setSequence(
                Vector(
                  StubReply(304, Array.emptyByteArray),
                  StubReply(200, archive, etag = Some("recovered"))
                )
              ) *> clientResource(3.seconds).use { client =>
                WarsawStaticScheduleRefreshService
                  .resourceForTest(
                    database,
                    approved,
                    metrics,
                    logger,
                    client,
                    stub.endpoint,
                    retryDelays = Vector(Duration.Zero, Duration.Zero),
                    maxArchiveBytes = 1024L * 1024L
                  )
                  .use { service =>
                    service.awaitInitialRefresh *> service.status.flatMap {
                      status =>
                        scheduleAttemptCount(database).flatMap { attempts =>
                          IO {
                            assertEquals(stub.requests.get(), 2)
                            assertEquals(
                              status.state,
                              WarsawStaticScheduleState.Imported
                            )
                            assert(status.activeVersionId.nonEmpty)
                            assertEquals(attempts, 1L)
                          }
                        }
                    }
                  }
              }
            }
          yield ()
        }
      yield ()
    }
  }

  test(
    "storage refusal preserves the last good active version and releases reservations"
  ) {
    val firstArchive = gtfsArchive("Warszawa protected")
    val changedArchive = gtfsArchive("Warszawa candidate")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            _ <- LocalStub
              .resource(
                StubReply(200, firstArchive, etag = Some("protected-v1"))
              )
              .use { stub =>
                clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(Duration.Zero, Duration.Zero),
                      maxArchiveBytes = 1024L * 1024L
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        previousActive <- activeVersion(database)
                        versionsBefore <- scheduleVersionCount(database)
                        attemptsBefore <- scheduleAttemptCount(database)
                        _ <- IntegrationServices.refreshStorageEvidence(
                          fixture.storageMeasurementPath,
                          16_000_000_001L,
                          16_000_000_001L
                        )
                        _ <- stub.set(
                          StubReply(
                            200,
                            changedArchive,
                            etag = Some("candidate-v2")
                          )
                        )
                        _ <- service.refreshNow
                        status <- service.status
                        activeAfter <- activeVersion(database)
                        versionsAfter <- scheduleVersionCount(database)
                        attemptsAfter <- scheduleAttemptCount(database)
                        activeReservations <- activeScheduleReservationCount(
                          database
                        )
                        _ = assertEquals(
                          status.state,
                          WarsawStaticScheduleState.BudgetRefused
                        )
                        _ = assert(status.ready)
                        _ = assertEquals(status.activeVersionId, previousActive)
                        _ = assertEquals(activeAfter, previousActive)
                        _ = assertEquals(versionsAfter, versionsBefore)
                        _ = assertEquals(attemptsAfter, attemptsBefore)
                        _ = assertEquals(activeReservations, 0L)
                      yield ()
                    }
                }
              }
          yield ()
        }
      yield ()
    }
  }

  test(
    "HTTP timeout is bounded and Resource shutdown cancels an in-flight initial refresh"
  ) {
    val stableArchive = gtfsArchive("Warszawa timeout baseline")
    val changedArchive = gtfsArchive("Warszawa timeout candidate")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            _ <- LocalStub
              .resource(
                StubReply(200, stableArchive, etag = Some("timeout-v1"))
              )
              .use { stub =>
                val run =
                  clientResource(300.millis).use { client =>
                    WarsawStaticScheduleRefreshService
                      .resourceForTest(
                        database,
                        approved,
                        metrics,
                        logger,
                        client,
                        stub.endpoint,
                        retryDelays = Vector(Duration.Zero, Duration.Zero),
                        maxArchiveBytes = 1024L * 1024L
                      )
                      .use { service =>
                        for
                          _ <- service.awaitInitialRefresh
                          previous <- activeVersion(database)
                          attemptsBefore <- scheduleAttemptCount(database)
                          gate <- IO.blocking(RequestGate.create())
                          _ <- stub.set(
                            StubReply(
                              200,
                              changedArchive,
                              etag = Some("timeout-v2"),
                              gate = Some(gate)
                            )
                          )
                          beforeTimeout <- IO(stub.requests.get())
                          _ <- service.refreshNow
                          timedRequests <- IO(
                            stub.requests.get() - beforeTimeout
                          )
                          status <- service.status
                          active <- activeVersion(database)
                          attemptsAfter <- scheduleAttemptCount(database)
                          _ <- IO.blocking(gate.release.countDown())
                          _ = assertEquals(timedRequests, 3)
                          _ = assertEquals(
                            status.state,
                            WarsawStaticScheduleState.Backoff
                          )
                          _ = assertEquals(active, previous)
                          _ = assertEquals(attemptsAfter, attemptsBefore)
                        yield ()
                      }
                  }
                run *> LocalStub
                  .resource(
                    StubReply(
                      200,
                      changedArchive,
                      gate = Some(RequestGate.create())
                    )
                  )
                  .use { cancelStub =>
                    clientResource(3.seconds).use { client =>
                      for
                        gate <- IO.blocking(RequestGate.create())
                        _ <- cancelStub.set(
                          StubReply(200, changedArchive, gate = Some(gate))
                        )
                        before <- scheduleAttemptCount(database)
                        _ <- WarsawStaticScheduleRefreshService
                          .resourceForTest(
                            database,
                            approved,
                            metrics,
                            logger,
                            client,
                            cancelStub.endpoint,
                            retryDelays = Vector(Duration.Zero, Duration.Zero),
                            maxArchiveBytes = 1024L * 1024L
                          )
                          .use { _ =>
                            IO.blocking(gate.entered.await(5, TimeUnit.SECONDS))
                              .flatMap { entered =>
                                IO(
                                  assert(
                                    entered,
                                    "initial refresh did not start"
                                  )
                                )
                              }
                          }
                          .guarantee(IO.blocking(gate.release.countDown()).void)
                        after <- scheduleAttemptCount(database)
                        active <- activeVersion(database)
                        _ = assertEquals(after, before)
                        _ = assert(active.nonEmpty)
                      yield ()
                    }
                  }
              }
          yield ()
        }
      yield ()
    }
  }

  test(
    "activation failure leaves the prior active schedule in place without retrying the import"
  ) {
    val firstArchive = gtfsArchive("Warszawa activation baseline")
    val changedArchive = gtfsArchive("Warszawa activation candidate")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            _ <- LocalStub
              .resource(
                StubReply(200, firstArchive, etag = Some("activation-v1"))
              )
              .use { stub =>
                clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(Duration.Zero, Duration.Zero),
                      maxArchiveBytes = 1024L * 1024L
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        previousActive <- activeVersion(database)
                        versionsBefore <- scheduleVersionCount(database)
                        attemptsBefore <- scheduleAttemptCount(database)
                        _ <- activationFailureTrigger(fixture).use { _ =>
                          for
                            _ <- stub.set(
                              StubReply(
                                200,
                                changedArchive,
                                etag = Some("activation-v2")
                              )
                            )
                            before <- IO(stub.requests.get())
                            _ <- service.refreshNow
                            requests <- IO(stub.requests.get() - before)
                            status <- service.status
                            active <- activeVersion(database)
                            versionsAfter <- scheduleVersionCount(database)
                            attemptsAfter <- scheduleAttemptCount(database)
                            _ = assertEquals(requests, 1)
                            _ = assertEquals(
                              status.state,
                              WarsawStaticScheduleState.Backoff
                            )
                            _ = assert(status.ready)
                            _ = assertEquals(active, previousActive)
                            _ = assertEquals(
                              status.activeVersionId,
                              previousActive
                            )
                            _ = assertEquals(versionsAfter, versionsBefore + 1L)
                            _ = assertEquals(attemptsAfter, attemptsBefore + 1L)
                          yield ()
                        }
                      yield ()
                    }
                }
              }
          yield ()
        }
      yield ()
    }
  }

  test(
    "initial refresh is serialized and a restart reuses the active content"
  ) {
    val stableArchive = gtfsArchive("Warszawa WTP")
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { database =>
          for
            metrics <- IntegrationServices.runtimeMetrics
            logger <- IO.pure(
              Slf4jLogger.getLoggerFromName[IO]("toolycity-static-refresh-test")
            )
            _ <- LocalStub
              .resource(
                StubReply(
                  200,
                  stableArchive,
                  etag = Some("stable"),
                  honorEtag = true
                )
              )
              .use { stub =>
                clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(Duration.Zero, Duration.Zero)
                    )
                    .use { service =>
                      for
                        _ <- service.awaitInitialRefresh
                        firstId <- activeVersion(database)
                        gate <- IO.blocking(RequestGate.create())
                        _ <- stub.set(
                          StubReply(
                            200,
                            stableArchive,
                            etag = Some("stable"),
                            honorEtag = true,
                            gate = Some(gate)
                          )
                        )
                        first <- service.refreshNow.start
                        entered <- IO.blocking(
                          gate.entered.await(5, TimeUnit.SECONDS)
                        )
                        _ = assert(
                          entered,
                          "first refresh request did not reach local HTTP stub"
                        )
                        second <- service.refreshNow.start
                        _ <- IO.blocking(gate.release.countDown())
                        _ <- first.joinWithNever
                        _ <- second.joinWithNever
                        _ = assertEquals(stub.maxConcurrent.get(), 1)
                        _ <- stub.set(
                          StubReply(
                            200,
                            stableArchive,
                            etag = Some("stable")
                          )
                        )
                      yield firstId
                    }
                }
              }
            stableId <- activeVersion(database)
            versionsBeforeRestart <- scheduleVersionCount(database)
            _ <- LocalStub
              .resource(
                StubReply(200, stableArchive, etag = Some("stable"))
              )
              .use { stub =>
                clientResource(3.seconds).use { client =>
                  WarsawStaticScheduleRefreshService
                    .resourceForTest(
                      database,
                      approved,
                      metrics,
                      logger,
                      client,
                      stub.endpoint,
                      retryDelays = Vector(Duration.Zero, Duration.Zero)
                    )
                    .use { service =>
                      service.awaitInitialRefresh *> service.refreshNow *>
                        service.status.flatMap(status =>
                          IO {
                            assertEquals(status.activeVersionId, stableId)
                            assertEquals(
                              status.state,
                              WarsawStaticScheduleState.Unchanged
                            )
                          }
                        )
                    }
                }
              }
            versionsAfterRestart <- scheduleVersionCount(database)
            _ = assertEquals(versionsAfterRestart, versionsBeforeRestart)
          yield ()
        }
      yield ()
    }
  }

  private def clientResource(timeout: FiniteDuration) =
    EmberClientBuilder
      .default[IO]
      .withMaxTotal(2)
      .withMaxPerKey(_ => 2)
      .withTimeout(timeout)
      .withRetryPolicy((_, _, _) => None)
      .build

  private def activeVersion(database: Database): IO[Option[ScheduleVersionId]] =
    database.scheduleImports.activeVersion(
      WarsawProviderCatalog.datasetId,
      LocalDate.now(WarsawProviderCatalog.dataset.timeZone.get)
    )

  private def scheduleVersionCount(database: Database): IO[Long] =
    database.transaction { connection =>
      count(
        connection,
        """SELECT count(*) FROM toolycity.schedule_version
          |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
      )
    }

  private def scheduleAttemptCount(database: Database): IO[Long] =
    database.transaction { connection =>
      count(
        connection,
        """SELECT count(*) FROM toolycity.schedule_import_attempt
          |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
      )
    }

  private def activeScheduleReservationCount(database: Database): IO[Long] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT count(*) FROM toolycity.storage_reservation
            |WHERE operation_kind = 'schedule_import' AND state = 'active'""".stripMargin
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getLong(1) else 0L
        }
      }
    }

  private def activationFailureTrigger(
      fixture: IntegrationServices.Postgres
  ): Resource[IO, Unit] =
    Resource.make(
      IO.blocking {
        Using.resource(
          DriverManager.getConnection(
            fixture.container.getJdbcUrl,
            fixture.container.getUsername,
            fixture.container.getPassword
          )
        ) { connection =>
          Using.resource(connection.createStatement()) { statement =>
            statement.execute(
              """CREATE OR REPLACE FUNCTION toolycity.test_static_activation_guard()
                |RETURNS trigger LANGUAGE plpgsql AS $$
                |BEGIN
                |  IF NEW.active_version_id IS DISTINCT FROM OLD.active_version_id THEN
                |    RAISE EXCEPTION 'injected static activation failure';
                |  END IF;
                |  RETURN NEW;
                |END
                |$$""".stripMargin
            )
            statement.execute(
              """CREATE TRIGGER test_static_activation_guard
                |BEFORE UPDATE OF active_version_id
                |ON toolycity.schedule_dataset_control
                |FOR EACH ROW EXECUTE FUNCTION toolycity.test_static_activation_guard()""".stripMargin
            )
          }
        }
      }.void
    )(_ =>
      IO.blocking {
        Using.resource(
          DriverManager.getConnection(
            fixture.container.getJdbcUrl,
            fixture.container.getUsername,
            fixture.container.getPassword
          )
        ) { connection =>
          Using.resource(connection.createStatement()) { statement =>
            statement.execute(
              "DROP TRIGGER IF EXISTS test_static_activation_guard ON toolycity.schedule_dataset_control"
            )
            statement.execute(
              "DROP FUNCTION IF EXISTS toolycity.test_static_activation_guard()"
            )
          }
        }
      }.void
    )

  private def count(connection: Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      statement.setString(1, WarsawProviderCatalog.providerId.value)
      statement.setString(2, WarsawProviderCatalog.datasetId.value)
      Using.resource(statement.executeQuery()) { result =>
        if result.next() then result.getLong(1) else 0L
      }
    }

  private final case class Provenance(
      sourceUri: Option[String],
      archiveSha256: Option[String],
      attributions: Option[String],
      terms: Int
  )

  private def versionProvenance(
      database: Database,
      versionId: ScheduleVersionId
  ): IO[Provenance] =
    database.transaction { connection =>
      val core = Using.resource(
        connection.prepareStatement(
          """SELECT source_uri, source_archive_sha256, attributions_csv
            |FROM toolycity.schedule_version
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, WarsawProviderCatalog.providerId.value)
        statement.setString(2, WarsawProviderCatalog.datasetId.value)
        statement.setString(3, versionId.value)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then
            (
              Option(result.getString(1)),
              Option(result.getString(2)),
              Option(result.getString(3))
            )
          else (None, None, None)
        }
      }
      val terms = Using.resource(
        connection.prepareStatement(
          """SELECT count(*) FROM toolycity.schedule_version_source_terms_readable
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
        )
      ) { statement =>
        statement.setString(1, WarsawProviderCatalog.providerId.value)
        statement.setString(2, WarsawProviderCatalog.datasetId.value)
        statement.setString(3, versionId.value)
        Using.resource(statement.executeQuery()) { result =>
          if result.next() then result.getInt(1) else 0
        }
      }
      Provenance(core._1, core._2, core._3, terms)
    }

  private def gtfsArchive(agencyName: String): Array[Byte] =
    zipArchive(gtfsTables(agencyName))

  private def gtfsArchive(
      agencyName: String,
      startDate: LocalDate,
      endDate: LocalDate
  ): Array[Byte] = zipArchive(gtfsTables(agencyName, startDate, endDate))

  private def gtfsTables(agencyName: String): Vector[(String, String)] =
    val startYear = LocalDate.now().getYear - 1
    val endYear = LocalDate.now().getYear + 1
    gtfsTables(
      agencyName,
      LocalDate.of(startYear, 1, 1),
      LocalDate.of(endYear, 12, 31)
    )

  private def gtfsTables(
      agencyName: String,
      startDate: LocalDate,
      endDate: LocalDate
  ): Vector[(String, String)] =
    Vector(
      (
        "agency.txt",
        "agency_id,agency_name,agency_url,agency_timezone\n" +
          s"agency,$agencyName,https://example.test,Europe/Warsaw\n"
      ),
      (
        "stops.txt",
        "stop_id,stop_name,stop_lat,stop_lon\n" +
          "stop-a,Centrum,52.2300,21.0100\n" +
          "stop-b,Dworzec,52.2400,21.0200\n"
      ),
      (
        "routes.txt",
        "route_id,agency_id,route_short_name,route_long_name,route_type\n" +
          "route,agency,7,Linia testowa,3\n"
      ),
      (
        "trips.txt",
        "route_id,service_id,trip_id\n" +
          "route,daily,trip\n"
      ),
      (
        "stop_times.txt",
        "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
          "trip,08:00:00,08:00:00,stop-a,1\n" +
          "trip,08:10:00,08:10:00,stop-b,2\n"
      ),
      (
        "calendar.txt",
        "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
          s"daily,1,1,1,1,1,1,1,${startDate.format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)},${endDate.format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)}\n"
      )
    )
  private def zipArchive(tables: Vector[(String, String)]): Array[Byte] =
    val output = new ByteArrayOutputStream()
    val zip = new ZipOutputStream(output)
    tables.foreach { case (name, value) =>
      zip.putNextEntry(new ZipEntry(name))
      zip.write(value.getBytes(StandardCharsets.UTF_8))
      zip.closeEntry()
    }
    zip.close()
    output.toByteArray

  private def sha256(bytes: Array[Byte]): String =
    java.util.HexFormat
      .of()
      .formatHex(
        MessageDigest.getInstance("SHA-256").digest(bytes)
      )

  private final case class StubReply(
      status: Int,
      body: Array[Byte],
      etag: Option[String] = None,
      honorEtag: Boolean = false,
      location: Option[String] = None,
      retryAfter: Option[String] = None,
      gate: Option[RequestGate] = None
  )

  private final case class RequestGate(
      entered: CountDownLatch,
      release: CountDownLatch
  )

  private object RequestGate:
    def create(): RequestGate =
      RequestGate(new CountDownLatch(1), new CountDownLatch(1))

  private final class LocalStub private (
      private val server: com.sun.net.httpserver.HttpServer,
      initial: StubReply
  ):
    val requests = new AtomicInteger(0)
    val requestTimes = new AtomicReference[Vector[Instant]](Vector.empty)
    val maxConcurrent = new AtomicInteger(0)
    private val firstRequestCompleted = new CountDownLatch(1)
    private val concurrent = new AtomicInteger(0)
    private val reply = new AtomicReference[StubReply](initial)
    private val sequence = new AtomicReference[Vector[StubReply]](Vector.empty)
    private val requestClock =
      new AtomicReference[AtomicReference[Instant]](null)

    val endpoint: Uri = Uri.unsafeFromString(
      s"http://127.0.0.1:${server.getAddress.getPort}/warsaw.zip"
    )

    def set(next: StubReply): IO[Unit] = IO {
      sequence.set(Vector.empty)
      reply.set(next)
    }
    def setSequence(next: Vector[StubReply]): IO[Unit] = IO {
      require(next.nonEmpty)
      reply.set(next.last)
      sequence.set(next.dropRight(1))
    }
    def observeClock(clock: AtomicReference[Instant]): IO[Unit] = IO {
      requestClock.set(clock)
    }
    def awaitFirstRequestComplete: IO[Unit] = IO.blocking {
      if !firstRequestCompleted.await(5, TimeUnit.SECONDS) then
        throw new IllegalStateException("local HTTP request did not complete")
    }
    def inFlightRequests: Int = concurrent.get()
    def stop: IO[Unit] = IO.blocking(server.stop(0))

    private[toolycity] def serve(
        exchange: com.sun.net.httpserver.HttpExchange
    ): Unit =
      requests.incrementAndGet()
      Option(requestClock.get()).foreach { clock =>
        requestTimes.updateAndGet(_ :+ clock.get())
      }
      val inFlight = concurrent.incrementAndGet()
      maxConcurrent.updateAndGet(previous => Math.max(previous, inFlight))
      val queued = sequence.getAndUpdate(values => values.drop(1))
      val current = queued.headOption.getOrElse(reply.get())
      try
        current.gate.foreach { gate =>
          gate.entered.countDown()
          gate.release.await(5, TimeUnit.SECONDS)
        }
        val requestEtag = Option(
          exchange.getRequestHeaders.getFirst("If-None-Match")
        )
        current.etag.foreach(value =>
          exchange.getResponseHeaders.add("ETag", value)
        )
        current.location.foreach(value =>
          exchange.getResponseHeaders.add("Location", value)
        )
        current.retryAfter.foreach(value =>
          exchange.getResponseHeaders.add("Retry-After", value)
        )
        if current.honorEtag && current.etag.exists(requestEtag.contains) then
          exchange.sendResponseHeaders(304, -1L)
        else if current.status == 200 then
          exchange.sendResponseHeaders(200, 0L)
          val output = exchange.getResponseBody
          output.write(current.body)
          output.flush()
        else exchange.sendResponseHeaders(current.status, -1L)
      catch case NonFatal(_) => ()
      finally
        exchange.close()
        concurrent.decrementAndGet()
        firstRequestCompleted.countDown()

  private object LocalStub:
    def resource(initial: StubReply): Resource[IO, LocalStub] =
      Resource
        .make(
          IO.blocking {
            val server = com.sun.net.httpserver.HttpServer.create(
              new InetSocketAddress("127.0.0.1", 0),
              0
            )
            val executor = Executors.newCachedThreadPool()
            server.setExecutor(executor)
            val stub = new LocalStub(server, initial)
            server
              .createContext("/warsaw.zip", exchange => stub.serve(exchange))
            server.start()
            (stub, executor)
          }
        ) { case (stub, executor) =>
          stub.stop *> IO.blocking(executor.shutdownNow()).void
        }
        .map(_._1)
