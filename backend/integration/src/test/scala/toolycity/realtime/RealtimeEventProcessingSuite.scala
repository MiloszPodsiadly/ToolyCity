package toolycity.realtime

import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all.*
import java.util.Properties
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.sql.Connection
import java.time.Instant
import munit.CatsEffectSuite
import org.apache.kafka.clients.admin.{AdminClient, OffsetSpec, RecordsToDelete}
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.testcontainers.DockerClientFactory
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using
import toolycity.{Cache, Database, IntegrationServices}
import toolycity.persistence.*

final class RealtimeEventProcessingSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  private def freshSnapshot(
      receivedAtOffsetSeconds: Long = 0L,
      observedAtOffsetSeconds: Long = 0L
  ): (
      toolycity.domain.FeedSnapshot[toolycity.domain.VehicleObservation],
      Instant
  ) =
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val observedAt = now.minusSeconds(30).plusSeconds(observedAtOffsetSeconds)
    val receivedAt = now.plusSeconds(receivedAtOffsetSeconds)
    RealtimePublisherFixtures.vehicleSnapshotAt(observedAt, receivedAt) -> now

  private def eventFor(
      snapshot: toolycity.domain.FeedSnapshot[?]
  ): RealtimeEventV1 =
    RealtimeEventV1
      .fromSnapshot(snapshot)
      .fold(
        rejection =>
          throw new IllegalArgumentException(
            s"invalid event fixture: $rejection"
          ),
        _.head
      )

  private def identity(
      event: RealtimeEventV1,
      appendedAt: Instant,
      offset: Long,
      topic: String = RealtimeEventConsumer.VehicleTopic
  ): RealtimeEventIdentity =
    RealtimeEventIdentity(
      event.eventId,
      event.logicalMeasurementId,
      event.logicalEvidenceFingerprint,
      RealtimeBrokerPosition(
        topic,
        0,
        offset,
        Some(appendedAt)
      )
    )

  private def counts(database: Database): IO[(Long, Long, Long)] =
    database.transaction { connection =>
      (
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_vehicle_observations " +
            "WHERE provider_id = 'publisher-fixture'"
        ),
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_event_receipt " +
            "WHERE provider_id = 'publisher-fixture'"
        ),
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_measurement_identity " +
            "WHERE provider_id = 'publisher-fixture'"
        )
      )
    }

  private def projectionState(database: Database): IO[(Long, Long)] =
    database.transaction { connection =>
      (
        scalar(
          connection,
          "SELECT count(*) FROM toolycity.realtime_projection_intent " +
            "WHERE provider_id = 'publisher-fixture'"
        ),
        scalar(
          connection,
          "SELECT COALESCE(max(projection_revision), 0) " +
            "FROM toolycity.realtime_latest_vehicle_state " +
            "WHERE provider_id = 'publisher-fixture'"
        )
      )
    }

  private def awaitCounts(
      database: Database,
      minimumObservations: Long,
      remainingAttempts: Int = 200
  ): IO[(Long, Long, Long)] =
    counts(database).flatMap { actual =>
      if actual._1 >= minimumObservations then IO.pure(actual)
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            "realtime consumer did not persist the expected event prefix"
          )
        )
      else
        IO.sleep(50.millis) *> awaitCounts(
          database,
          minimumObservations,
          remainingAttempts - 1
        )
    }

  private def awaitTypedCounts(
      database: Database,
      expected: Long,
      remainingAttempts: Int = 200
  ): IO[(Long, Long)] =
    database
      .transaction { connection =>
        (
          scalar(
            connection,
            """SELECT count(*) FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = 'publisher-fixture'
            |  AND capability = 'trip_updates' AND is_active""".stripMargin
          ),
          scalar(
            connection,
            """SELECT count(*) FROM toolycity.realtime_typed_entity_state
            |WHERE provider_id = 'publisher-fixture'
            |  AND capability = 'service_alerts' AND is_active""".stripMargin
          )
        )
      }
      .flatMap { actual =>
        if actual == (expected, expected) then IO.pure(actual)
        else if remainingAttempts <= 0 then
          IO.raiseError(
            new java.util.concurrent.TimeoutException(
              "typed realtime consumer did not persist both current states"
            )
          )
        else
          IO.sleep(50.millis) *> awaitTypedCounts(
            database,
            expected,
            remainingAttempts - 1
          )
      }

  private def awaitMetric(
      metrics: toolycity.RuntimeMetrics,
      expectedLine: String,
      remainingAttempts: Int = 200
  ): IO[Unit] =
    metrics.renderedMetrics.flatMap { rendered =>
      if rendered.linesIterator.contains(expectedLine) then IO.unit
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            s"realtime metric was not recorded after committed processing: $expectedLine"
          )
        )
      else
        IO.sleep(50.millis) *> awaitMetric(
          metrics,
          expectedLine,
          remainingAttempts - 1
        )
    }

  private def awaitWorkerEvent(
      metrics: toolycity.RuntimeMetrics,
      worker: String,
      event: String,
      minimum: Long,
      remainingAttempts: Int = 400
  ): IO[Long] =
    val prefix =
      s"toolycity_realtime_worker_events_total{worker=\"$worker\",event=\"$event\"} "
    metrics.renderedMetrics.flatMap { rendered =>
      val count = rendered.linesIterator
        .find(_.startsWith(prefix))
        .flatMap(_.stripPrefix(prefix).toLongOption)
        .getOrElse(0L)
      if count >= minimum then IO.pure(count)
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            s"realtime worker event did not reach $minimum: $prefix$count"
          )
        )
      else
        IO.sleep(25.millis) *>
          awaitWorkerEvent(
            metrics,
            worker,
            event,
            minimum,
            remainingAttempts - 1
          )
    }

  private def awaitEventOutcome(
      metrics: toolycity.RuntimeMetrics,
      family: String,
      outcome: String,
      minimum: Long,
      remainingAttempts: Int = 400
  ): IO[Long] =
    val prefix =
      s"toolycity_realtime_events_total{family=\"$family\",outcome=\"$outcome\"} "
    metrics.renderedMetrics.flatMap { rendered =>
      val count = rendered.linesIterator
        .find(_.startsWith(prefix))
        .flatMap(_.stripPrefix(prefix).toLongOption)
        .getOrElse(0L)
      if count >= minimum then IO.pure(count)
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            s"realtime event outcome did not reach $minimum: $prefix$count"
          )
        )
      else
        IO.sleep(25.millis) *>
          awaitEventOutcome(
            metrics,
            family,
            outcome,
            minimum,
            remainingAttempts - 1
          )
    }

  private def awaitConsumerHealthy(
      consumer: RealtimeEventConsumer,
      remainingAttempts: Int = 400
  ): IO[Unit] =
    consumer.healthy.flatMap {
      case true                           => IO.unit
      case false if remainingAttempts > 0 =>
        IO.sleep(25.millis) *> awaitConsumerHealthy(
          consumer,
          remainingAttempts - 1
        )
      case false =>
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            "realtime consumer did not return to healthy assigned/ready state"
          )
        )
    }

  private def awaitProjectionBacklog(
      database: Database,
      remainingAttempts: Int = 400
  ): IO[Unit] =
    database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
      if backlog.pendingKeys == 0L then IO.unit
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            s"realtime projection backlog did not drain: ${backlog.pendingKeys}"
          )
        )
      else
        IO.sleep(25.millis) *> awaitProjectionBacklog(
          database,
          remainingAttempts - 1
        )
    }

  private def awaitCommittedOffset(
      bootstrapServers: String,
      partition: TopicPartition,
      expectedNextOffset: Long
  ): IO[Long] = IO.blocking {
    val properties = new Properties()
    properties.put("bootstrap.servers", bootstrapServers)
    Using.resource(AdminClient.create(properties)) { admin =>
      val deadline = System.nanoTime() + 10.seconds.toNanos
      var committed = Option.empty[Long]
      while committed.forall(_ < expectedNextOffset) &&
        System.nanoTime() < deadline
      do
        val offsets = admin
          .listConsumerGroupOffsets("toolycity-realtime-consumer-v1")
          .partitionsToOffsetAndMetadata()
          .get(5L, TimeUnit.SECONDS)
        committed = Option(offsets.get(partition)).map(_.offset())
        if committed.forall(_ < expectedNextOffset) then Thread.sleep(25L)
      committed.getOrElse(-1L)
    }
  }

  private def awaitConsumerDegraded(
      consumer: RealtimeEventConsumer,
      remainingAttempts: Int = 100
  ): IO[Unit] =
    consumer.healthy.flatMap { healthy =>
      if !healthy then IO.unit
      else if remainingAttempts <= 0 then
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            "realtime consumer did not expose its failed partition worker"
          )
        )
      else
        IO.sleep(20.millis) *> awaitConsumerDegraded(
          consumer,
          remainingAttempts - 1
        )
    }

  private def awaitOffsetGap(
      consumer: RealtimeEventConsumer,
      metrics: toolycity.RuntimeMetrics,
      remainingAttempts: Int = 200
  ): IO[Unit] =
    consumer.hasOffsetGap.flatMap { detected =>
      if detected then IO.unit
      else
        metrics.renderedMetrics.flatMap { rendered =>
          if remainingAttempts <= 0 then
            IO.raiseError(
              new java.util.concurrent.TimeoutException(
                "realtime consumer did not expose a retained-offset gap: " +
                  rendered.linesIterator
                    .filter(_.startsWith("toolycity_kafka_consumer_"))
                    .mkString("; ")
              )
            )
          else
            IO.sleep(50.millis) *>
              awaitOffsetGap(consumer, metrics, remainingAttempts - 1)
        }
    }

  private def scalar(connection: Connection, sql: String): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      val result = statement.executeQuery()
      try
        if result.next() then result.getLong(1)
        else throw new IllegalStateException("count query returned no row")
      finally result.close()
    }

  private def adminStatements(
      fixture: IntegrationServices.Postgres,
      statements: String*
  ): IO[Unit] =
    IO.blocking {
      val source = fixture.database.target.dataSource(fixture.admin)
      Using.resource(source.getConnection()) { connection =>
        statements.foreach { sql =>
          Using.resource(connection.prepareStatement(sql))(_.execute())
        }
      }
    }

  private def withDatabase[A](
      use: Database => IO[A]
  ): IO[A] =
    withDatabaseFixture((database, _) => use(database))

  private def withDatabaseFixture[A](
      use: (Database, IntegrationServices.Postgres) => IO[A]
  ): IO[A] =
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          database.catalog
            .registerProviderMetadata(RealtimePublisherFixtures.metadata) *>
            use(database, fixture)
        }
      yield result
    }

  test(
    "persists typed trip and alert current state with conservative removal"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val tripSnapshot = RealtimePublisherFixtures.tripSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val republishedTripSnapshot = RealtimePublisherFixtures
      .republishedTripSnapshot(
        tripSnapshot,
        now.plusSeconds(1L),
        now.plusSeconds(2L)
      )
    val alertSnapshot = RealtimePublisherFixtures.alertSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val tripEvent = eventFor(tripSnapshot)
    val alertEvent = eventFor(alertSnapshot)
    val partialEmptyTrip = RealtimePublisherFixtures.emptyTripSnapshotAt(
      now.plusSeconds(3L),
      now.plusSeconds(4L),
      toolycity.domain.SnapshotCompleteness.Partial
    )
    val completeEmptyTrip = RealtimePublisherFixtures.emptyTripSnapshotAt(
      now.plusSeconds(5L),
      now.plusSeconds(6L)
    )
    val republishedTripEvent = eventFor(republishedTripSnapshot)
    val republishedTripIdentity = identity(
      republishedTripEvent,
      now.plusSeconds(2L),
      24L,
      RealtimeEventConsumer.TripUpdateTopic
    ).copy(logicalMeasurementId = "e" * 64)

    withDatabase { database =>
      for
        firstTrip <- database.realtime.processTripUpdateEvent(
          tripSnapshot,
          identity(
            tripEvent,
            now,
            20L,
            RealtimeEventConsumer.TripUpdateTopic
          )
        )
        replay <- database.realtime.processTripUpdateEvent(
          tripSnapshot,
          identity(
            tripEvent,
            now,
            20L,
            RealtimeEventConsumer.TripUpdateTopic
          )
        )
        republished <- database.realtime.processTripUpdateEvent(
          republishedTripSnapshot,
          republishedTripIdentity
        )
        firstAlert <- database.realtime.processServiceAlertEvent(
          alertSnapshot,
          identity(
            alertEvent,
            now,
            21L,
            RealtimeEventConsumer.ServiceAlertTopic
          )
        )
        tripCurrent <- database.realtime.readTypedCurrentState(
          tripSnapshot.scope
        )
        tripPage <- database.realtime.readTypedCurrentStatePage(
          tripSnapshot.scope,
          None,
          1
        )
        tripAfterPage <- database.realtime.readTypedCurrentStatePage(
          tripSnapshot.scope,
          tripPage.headOption.map(_.entityKey),
          1
        )
        alertCurrent <- database.realtime.readTypedCurrentState(
          alertSnapshot.scope
        )
        partialEvent = eventFor(partialEmptyTrip)
        partial <- database.realtime.processTripUpdateEvent(
          partialEmptyTrip,
          identity(
            partialEvent,
            now.plusSeconds(4L),
            25L,
            RealtimeEventConsumer.TripUpdateTopic
          )
        )
        tripAfterPartial <- database.realtime.readTypedCurrentState(
          tripSnapshot.scope
        )
        completeEvent = eventFor(completeEmptyTrip)
        removed <- database.realtime.processTripUpdateEvent(
          completeEmptyTrip,
          identity(
            completeEvent,
            now.plusSeconds(6L),
            26L,
            RealtimeEventConsumer.TripUpdateTopic
          )
        )
        tripAfterComplete <- database.realtime.readTypedCurrentState(
          tripSnapshot.scope
        )
        revision <- database.transaction { connection =>
          scalar(
            connection,
            """SELECT current_revision
              |FROM toolycity.realtime_typed_entity_state
              |WHERE provider_id = 'publisher-fixture'
              |  AND capability = 'trip_updates' AND NOT is_active""".stripMargin
          )
        }
        intent <- database.transaction { connection =>
          scalar(
            connection,
            """SELECT projection_revision
              |FROM toolycity.realtime_typed_projection_intent
              |WHERE provider_id = 'publisher-fixture'
              |  AND capability = 'trip_updates'""".stripMargin
          )
        }
        _ <- IO {
          assert(
            firstTrip.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
          )
          assertEquals(replay, RealtimeProcessingOutcome.Duplicate)
          assertEquals(
            republished,
            RealtimeProcessingOutcome.AppliedSnapshot(
              RealtimeSnapshotWriteResult(1, 0, 0, 0L)
            )
          )
          assert(
            firstAlert.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
          )
          assertEquals(tripCurrent.size, 1)
          assertEquals(tripPage.size, 1)
          assertEquals(tripAfterPage.size, 0)
          assertEquals(
            tripCurrent.head.sourceReceivedAt,
            now
          )
          assertEquals(tripCurrent.head.sourceQuality, "unresolved")
          assert(tripCurrent.head.payload.contains("missing_schedule_evidence"))
          assertEquals(alertCurrent.size, 1)
          assert(alertCurrent.head.payload.contains("Stop disruption"))
          assertEquals(
            partial,
            RealtimeProcessingOutcome.AppliedSnapshot(
              RealtimeSnapshotWriteResult(0, 0, 0, 0L)
            )
          )
          assertEquals(tripAfterPartial.size, 1)
          assert(
            removed.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
          )
          assertEquals(tripAfterComplete.size, 0)
          assertEquals(revision, 2L)
          assertEquals(intent, 2L)
        }
      yield ()
    }
  }

  test(
    "expires typed state through a revisioned tombstone and bounded cleanup"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val snapshot = RealtimePublisherFixtures.tripSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val event = eventFor(snapshot)

    withDatabase { database =>
      for
        applied <- database.realtime.processTripUpdateEvent(
          snapshot,
          identity(
            event,
            now,
            27L,
            RealtimeEventConsumer.TripUpdateTopic
          )
        )
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_typed_entity_state
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability = 'trip_updates' AND is_active""".stripMargin
            )
          )(_.executeUpdate())
        }
        expired <- database.realtime.cleanupExpiredTypedCurrentState(10)
        current <- database.realtime.readTypedCurrentState(snapshot.scope)
        tombstone <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT is_active, current_revision, source_quality,
                |       source_received_at
                |FROM toolycity.realtime_typed_entity_state
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability = 'trip_updates'""".stripMargin
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("typed state row is missing")
              (
                result.getBoolean(1),
                result.getLong(2),
                result.getString(3),
                result.getTimestamp(4).toInstant
              )
            finally result.close()
          }
        }
        retained <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT retained_rows, retained_bytes
                |FROM toolycity.realtime_typed_feed_state
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability = 'trip_updates'""".stripMargin
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("typed feed state is missing")
              result.getInt(1) -> result.getLong(2)
            finally result.close()
          }
        }
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_typed_entity_state
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability = 'trip_updates' AND NOT is_active""".stripMargin
            )
          )(_.executeUpdate())
        }
        expiredWork <- database.realtime.readRealtimeProjectionBatch(10)
        blockedByIntent <- database.realtime.cleanupExpiredTypedCurrentState(10)
        _ <- database.realtime.acknowledgeRealtimeProjections(
          expiredWork.filter {
            _.target match
              case RealtimeProjectionTarget.Typed(
                    providerId,
                    _,
                    _,
                    _,
                    capability,
                    _
                  ) =>
                providerId == "publisher-fixture" &&
                capability == "trip_updates"
              case _ => false
          }
        )
        cleaned <- database.realtime.cleanupExpiredTypedCurrentState(10)
        remaining <- database.transaction { connection =>
          scalar(
            connection,
            """SELECT count(*) FROM toolycity.realtime_typed_entity_state
              |WHERE provider_id = 'publisher-fixture'
              |  AND capability = 'trip_updates'""".stripMargin
          )
        }
        emptyBudget <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT retained_rows, retained_bytes
                |FROM toolycity.realtime_typed_feed_state
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability = 'trip_updates'""".stripMargin
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("typed feed state is missing")
              result.getInt(1) -> result.getLong(2)
            finally result.close()
          }
        }
        _ <- IO {
          assert(
            applied.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
          )
          assertEquals(expired.expiredEntities, 1)
          assertEquals(current, Vector.empty)
          assertEquals(tombstone._1, false)
          assertEquals(tombstone._2, 2L)
          assertEquals(tombstone._3, "deleted")
          assertEquals(tombstone._4, now)
          assertEquals(retained, (1, 256L))
          assertEquals(blockedByIntent.deletedTombstones, 0)
          assert(!blockedByIntent.workRemains)
          assertEquals(blockedByIntent.oldestExpiredAt, None)
          assertEquals(cleaned.deletedTombstones, 1)
          assertEquals(remaining, 0L)
          assertEquals(emptyBudget, (0, 0L))
        }
      yield ()
    }
  }

  test("reconciles vehicle, trip and alert state to Redis") {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val vehicleSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      now.minusSeconds(5L),
      now
    )
    val snapshot = RealtimePublisherFixtures.tripSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val alertSnapshot = RealtimePublisherFixtures.alertSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val vehicleEvent = eventFor(vehicleSnapshot)
    val event = eventFor(snapshot)
    val alertEvent = eventFor(alertSnapshot)

    withDatabase { database =>
      IntegrationServices.redis.use { (_, cacheConfig) =>
        Cache.resource(cacheConfig).use { redis =>
          for
            vehicleApplied <- database.realtime.processVehicleEvent(
              vehicleSnapshot,
              identity(vehicleEvent, now, 39L)
            )
            applied <- database.realtime.processTripUpdateEvent(
              snapshot,
              identity(
                event,
                now,
                41L,
                RealtimeEventConsumer.TripUpdateTopic
              )
            )
            alertApplied <- database.realtime.processServiceAlertEvent(
              alertSnapshot,
              identity(
                alertEvent,
                now,
                42L,
                RealtimeEventConsumer.ServiceAlertTopic
              )
            )
            pending <- database.realtime.readRealtimeProjectionBatch(10)
            backlog <- database.realtime.realtimeProjectionBacklog
            _ <- IO {
              assert(
                vehicleApplied.isInstanceOf[RealtimeProcessingOutcome.Applied]
              )
              assert(
                applied.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
              )
              assert(
                alertApplied
                  .isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
              )
              assertEquals(pending.size, 3)
              assertEquals(backlog.pendingKeys, 3L)
            }
            staleTripWork = pending.find {
              case RealtimeProjectionWork(
                    RealtimeProjectionTarget.Typed(
                      _,
                      _,
                      _,
                      _,
                      "trip_updates",
                      _
                    ),
                    _,
                    _,
                    _,
                    _,
                    _
                  ) =>
                true
              case _ => false
            }.get
            emptyTrip = RealtimePublisherFixtures.emptyTripSnapshotAt(
              now.plusSeconds(1L),
              now.plusSeconds(2L)
            )
            emptyTripEvent = eventFor(emptyTrip)
            _ <- database.realtime.processTripUpdateEvent(
              emptyTrip,
              identity(
                emptyTripEvent,
                now.plusSeconds(2L),
                43L,
                RealtimeEventConsumer.TripUpdateTopic
              )
            )
            oldAck <- database.realtime.acknowledgeRealtimeProjection(
              staleTripWork
            )
            latestPending <- database.realtime.readRealtimeProjectionBatch(10)
            latestTripWork = latestPending
              .find(_.target == staleTripWork.target)
              .get
            _ <- IO {
              assert(!oldAck)
              assertEquals(latestPending.size, 3)
              assertEquals(
                latestTripWork.requestedAt,
                staleTripWork.requestedAt
              )
            }
            _ <- latestPending.traverse_ { work =>
              val (revisionKey, valueKey) =
                RealtimeProjectionWorker.redisKeys(work.target)
              val legacyRevisionKey = revisionKey.replace(":v2:", ":v1:")
              val legacyValueKey = valueKey.replace(":v2:", ":v1:")
              redis.set(legacyRevisionKey, f"${Long.MaxValue}%019d") *>
                redis.set(legacyValueKey, "legacy-stale-v1")
            }
            _ <- RealtimeProjectionWorker
              .resource(
                database,
                redis,
                Slf4jLogger.getLoggerFromName[IO]("toolycity.test-projector")
              )
              .use { worker =>
                def awaitValue(key: String, remaining: Int): IO[String] =
                  redis.get(key).flatMap {
                    case Some(value)           => IO.pure(value)
                    case None if remaining > 0 =>
                      IO.sleep(25.millis) *> awaitValue(key, remaining - 1)
                    case None =>
                      IO.raiseError(
                        new java.util.concurrent.TimeoutException(
                          "Redis projection did not become visible"
                        )
                      )
                  }
                def legacyValuesPreserved: IO[Unit] =
                  latestPending
                    .traverse { work =>
                      val (revisionKey, valueKey) =
                        RealtimeProjectionWorker.redisKeys(work.target)
                      val legacyRevisionKey =
                        revisionKey.replace(":v2:", ":v1:")
                      val legacyValueKey = valueKey.replace(":v2:", ":v1:")
                      (redis.get(legacyRevisionKey), redis.get(legacyValueKey))
                        .mapN((revision, value) => (revision, value))
                    }
                    .flatMap { values =>
                      IO(
                        assert(
                          values.forall(
                            _ ==
                              (
                                Some(f"${Long.MaxValue}%019d"),
                                Some("legacy-stale-v1")
                              )
                          )
                        )
                      )
                    }
                def awaitRevision(
                    key: String,
                    expected: String,
                    remaining: Int
                ): IO[Option[String]] =
                  redis.get(key).flatMap {
                    case value @ Some(revision) if revision == expected =>
                      IO.pure(value)
                    case _ if remaining > 0 =>
                      IO.sleep(25.millis) *>
                        awaitRevision(key, expected, remaining - 1)
                    case value => IO.pure(value)
                  }
                def awaitHealthy(remaining: Int): IO[Boolean] =
                  worker.healthy.flatMap {
                    case true                   => IO.pure(true)
                    case false if remaining > 0 =>
                      IO.sleep(25.millis) *> awaitHealthy(remaining - 1)
                    case false => IO.pure(false)
                  }
                for
                  overlappingWorker <- RealtimeProjectionWorker
                    .resource(
                      database,
                      redis,
                      Slf4jLogger.getLoggerFromName[IO](
                        "toolycity.overlapping-test-projector"
                      )
                    )
                    .use(_ => IO.unit)
                    .attempt
                  _ <- IO(
                    assert(
                      overlappingWorker.left.toOption.exists(
                        _.getMessage
                          .contains("another realtime projection worker")
                      )
                    )
                  )
                  _ <- legacyValuesPreserved
                  values <- latestPending.traverse { work =>
                    val (revisionKey, payloadKey) =
                      RealtimeProjectionWorker.redisKeys(work.target)
                    val payload =
                      work.payload.traverse(_ => awaitValue(payloadKey, 100))
                    val revision = awaitRevision(
                      revisionKey,
                      f"${work.revision}%019d",
                      100
                    )
                    (payload, revision)
                      .mapN((payload, revision) => (work, payload, revision))
                  }
                  _ <- awaitProjectionBacklog(database)
                  after <- database.realtime.readRealtimeProjectionBatch(10)
                  backlogAfter <- database.realtime.realtimeProjectionBacklog
                  healthy <- awaitHealthy(100)
                  typedSourceTimes = values
                    .filter(_._1.target match
                      case RealtimeProjectionTarget.Typed(_, _, _, _, _, _) =>
                        true
                      case _ => false)
                    .flatMap { case (_, value, _) =>
                      value.toVector.flatMap { payload =>
                        "\"sourceReceivedAt\"\\s*:\\s*\"([^\"]+)\"".r
                          .findFirstMatchIn(payload)
                          .flatMap { matched =>
                            scala.util
                              .Try(
                                java.time.OffsetDateTime
                                  .parse(matched.group(1))
                                  .toInstant
                              )
                              .toOption
                          }
                      }
                    }
                  _ <- IO {
                    assert(
                      !values.exists(
                        _._2.exists(_.contains("missing_schedule_evidence"))
                      )
                    )
                    assert(
                      values.exists(_._2.exists(_.contains("Stop disruption")))
                    )
                    assert(values.exists(_._2.exists(_.contains("longitude"))))
                    val deletedTrip =
                      values.find(_._1.target == staleTripWork.target).get
                    assertEquals(deletedTrip._2, None)
                    assertEquals(
                      deletedTrip._3,
                      Some(f"${staleTripWork.revision + 1L}%019d")
                    )
                    assertEquals(typedSourceTimes, Vector(now))
                    values.foreach { case (work, _, revision) =>
                      assertEquals(
                        revision,
                        Some(f"${work.revision}%019d")
                      )
                    }
                    assert(after.isEmpty)
                    assertEquals(backlogAfter.pendingKeys, 0L)
                    assert(healthy)
                  }
                yield ()
              }
          yield ()
        }
      }
    }
  }

  test(
    "equal Redis revisions skip healthy writes and repair incorrect payloads"
  ) {
    IntegrationServices.redis.use { (_, cacheConfig) =>
      Cache.resource(cacheConfig).use { redis =>
        val target = RealtimeProjectionTarget.Vehicle(
          "publisher-fixture",
          "dataset",
          "repair-test",
          "vehicle-noop"
        )
        val (revisionKey, payloadKey) =
          RealtimeProjectionWorker.redisKeys(target)
        val markerTtlSeconds = 3600L
        val payloadTtlMillis = 5000L

        def applyWrite(
            revision: Long,
            payload: Option[String],
            ttlMillis: Long
        ): IO[Long] =
          redis.eval(
            RealtimeProjectionWorker.revisionSafeWrite,
            dev.profunktor.redis4cats.effects.ScriptOutputType.Integer,
            List(revisionKey, payloadKey),
            List(
              f"$revision%019d",
              markerTtlSeconds.toString,
              if payload.nonEmpty && ttlMillis > 0L then "1" else "0",
              ttlMillis.toString,
              payload.getOrElse(""),
              "1000",
              "120000"
            )
          )

        def pttl(key: String): IO[Long] =
          redis.eval(
            "return redis.call('PTTL', KEYS[1])",
            dev.profunktor.redis4cats.effects.ScriptOutputType.Integer,
            List(key),
            List.empty
          )

        for
          first <- applyWrite(1L, Some("canonical-payload"), payloadTtlMillis)
          markerBefore <- pttl(revisionKey)
          payloadBefore <- pttl(payloadKey)
          _ <- IO.sleep(250.millis)
          unchanged <- applyWrite(
            1L,
            Some("canonical-payload"),
            payloadTtlMillis
          )
          markerAfter <- pttl(revisionKey)
          payloadAfter <- pttl(payloadKey)
          _ <- redis.set(payloadKey, "corrupt-payload")
          repaired <- applyWrite(
            1L,
            Some("canonical-payload"),
            payloadTtlMillis
          )
          repairedPayload <- redis.get(payloadKey)
          markerAfterRepair <- pttl(revisionKey)
          payloadAfterRepair <- pttl(payloadKey)
          expired <- applyWrite(1L, None, 0L)
          expiredPayload <- redis.get(payloadKey)
          unchangedTombstone <- applyWrite(1L, None, 0L)
          newer <- applyWrite(2L, Some("newer-payload"), payloadTtlMillis)
          stale <- applyWrite(1L, Some("stale-payload"), payloadTtlMillis)
          currentPayload <- redis.get(payloadKey)
          _ <- IO {
            assertEquals(first, 1L)
            assertEquals(unchanged, 3L)
            assert(markerBefore - markerAfter >= 200L)
            assert(markerBefore - markerAfter < 1000L)
            assert(payloadBefore - payloadAfter >= 200L)
            assert(payloadBefore - payloadAfter < 1000L)
            assertEquals(repaired, 2L)
            assertEquals(repairedPayload, Some("canonical-payload"))
            assert(markerAfterRepair < markerAfter)
            assert(payloadAfterRepair > 4000L)
            assertEquals(expired, 2L)
            assertEquals(expiredPayload, None)
            assertEquals(unchangedTombstone, 3L)
            assertEquals(newer, 1L)
            assertEquals(stale, 0L)
            assertEquals(currentPayload, Some("newer-payload"))
          }
        yield ()
      }
    }
  }

  test(
    "projection queue preserves first pending age and fairly serves three families"
  ) {
    withDatabase { database =>
      val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
      val firstPendingAt = now.minusSeconds(10L)
      val sourceReceivedAt = now.minusSeconds(30L)
      val vehicleCount = 18
      val typedCountPerFamily = 12
      val vehicles = Vector.tabulate(vehicleCount) { index =>
        val suffix = f"$index%02d"
        RealtimePublisherFixtures.vehicleSnapshotAt(
          sourceReceivedAt.minusSeconds(5L),
          sourceReceivedAt,
          vehicleValue = s"fair-vehicle-$suffix",
          entityValue = s"fair-vehicle-entity-$suffix"
        )
      }
      val trips = Vector.tabulate(typedCountPerFamily) { index =>
        val receivedAt = sourceReceivedAt.plusMillis(index.toLong + 1L)
        RealtimePublisherFixtures.tripSnapshotAt(
          receivedAt,
          receivedAt,
          entityValue = s"fair-trip-entity-${f"$index%02d"}",
          updateMode = toolycity.domain.SnapshotUpdateMode.Delta
        )
      }
      val alerts = Vector.tabulate(typedCountPerFamily) { index =>
        val receivedAt = sourceReceivedAt.plusMillis(index.toLong + 1L)
        RealtimePublisherFixtures.alertSnapshotAt(
          receivedAt,
          receivedAt,
          entityValue = s"fair-alert-entity-${f"$index%02d"}",
          updateMode = toolycity.domain.SnapshotUpdateMode.Delta
        )
      }
      val hotVehicle = RealtimePublisherFixtures.vehicleSnapshotAt(
        sourceReceivedAt.minusSeconds(5L),
        sourceReceivedAt,
        vehicleValue = "fair-hot-vehicle",
        entityValue = "fair-hot-vehicle-entity"
      )
      val hotTrip = RealtimePublisherFixtures.tripSnapshotAt(
        sourceReceivedAt.plusSeconds(1L),
        sourceReceivedAt.plusSeconds(1L),
        entityValue = "fair-hot-trip-entity",
        updateMode = toolycity.domain.SnapshotUpdateMode.Delta
      )
      val hotAlert = RealtimePublisherFixtures.alertSnapshotAt(
        sourceReceivedAt.plusSeconds(1L),
        sourceReceivedAt.plusSeconds(1L),
        entityValue = "fair-hot-alert-entity",
        updateMode = toolycity.domain.SnapshotUpdateMode.Delta
      )

      def processVehicle(
          snapshot: toolycity.domain.FeedSnapshot[
            toolycity.domain.VehicleObservation
          ],
          offset: Long
      ): IO[Unit] =
        val event = eventFor(snapshot)
        database.realtime
          .processVehicleEvent(snapshot, identity(event, now, offset))
          .void

      def processTrip(
          snapshot: toolycity.domain.FeedSnapshot[toolycity.domain.TripUpdate],
          offset: Long
      ): IO[Unit] =
        val event = eventFor(snapshot)
        database.realtime
          .processTripUpdateEvent(
            snapshot,
            identity(event, now, offset, RealtimeEventConsumer.TripUpdateTopic)
          )
          .void

      def processAlert(
          snapshot: toolycity.domain.FeedSnapshot[
            toolycity.domain.ServiceAlert
          ],
          offset: Long
      ): IO[Unit] =
        val event = eventFor(snapshot)
        database.realtime
          .processServiceAlertEvent(
            snapshot,
            identity(
              event,
              now,
              offset,
              RealtimeEventConsumer.ServiceAlertTopic
            )
          )
          .void

      def acknowledgeBatch(batch: Vector[RealtimeProjectionWork]): IO[Unit] =
        database.realtime.acknowledgeRealtimeProjections(batch).flatMap {
          acknowledgements =>
            if acknowledgements.forall(_ == true) then IO.unit
            else
              IO.raiseError(
                new IllegalStateException(
                  "fairness test failed to acknowledge current work"
                )
              )
        }

      def isHotVehicle(work: RealtimeProjectionWork): Boolean =
        work.target match
          case RealtimeProjectionTarget.Vehicle(_, _, _, vehicleId) =>
            vehicleId == "fair-hot-vehicle"
          case _ => false

      def isHotTyped(work: RealtimeProjectionWork, id: String): Boolean =
        work.target match
          case RealtimeProjectionTarget.Typed(_, _, _, _, _, entityKey) =>
            entityKey.endsWith(s":${id.length}:$id")
          case _ => false

      val vehicleUpdates = Vector.tabulate(8) { index =>
        val receivedAt = now.plusMillis(index.toLong + 1L)
        RealtimePublisherFixtures.vehicleSnapshotAt(
          receivedAt.minusSeconds(5L),
          receivedAt,
          vehicleValue = "fair-hot-vehicle",
          entityValue = "fair-hot-vehicle-entity"
        )
      }
      val tripUpdates = Vector.tabulate(8) { index =>
        val receivedAt = now.plusMillis(index.toLong + 1L)
        RealtimePublisherFixtures.tripSnapshotAt(
          receivedAt,
          receivedAt,
          entityValue = "fair-hot-trip-entity",
          updateMode = toolycity.domain.SnapshotUpdateMode.Delta
        )
      }
      val alertUpdates = Vector.tabulate(8) { index =>
        val receivedAt = now.plusMillis(index.toLong + 1L)
        RealtimePublisherFixtures.alertSnapshotAt(
          receivedAt,
          receivedAt,
          entityValue = "fair-hot-alert-entity",
          updateMode = toolycity.domain.SnapshotUpdateMode.Delta
        )
      }

      for
        _ <- vehicles.zipWithIndex.traverse_ { case (snapshot, index) =>
          processVehicle(snapshot, index.toLong)
        }
        _ <- trips.zipWithIndex.traverse_ { case (snapshot, index) =>
          processTrip(snapshot, index.toLong)
        }
        _ <- alerts.zipWithIndex.traverse_ { case (snapshot, index) =>
          processAlert(snapshot, index.toLong)
        }
        _ <- processVehicle(hotVehicle, 100L)
        _ <- processTrip(hotTrip, 100L)
        _ <- processAlert(hotAlert, 100L)
        setFirstPendingAge <- database.transaction { connection =>
          val vehicleRows = Using.resource(
            connection.prepareStatement(
              "UPDATE toolycity.realtime_projection_intent " +
                "SET requested_at = ? WHERE provider_id = 'publisher-fixture'"
            )
          ) { statement =>
            statement.setTimestamp(
              1,
              java.sql.Timestamp.from(firstPendingAt)
            )
            statement.executeUpdate()
          }
          val typedRows = Using.resource(
            connection.prepareStatement(
              "UPDATE toolycity.realtime_typed_projection_intent " +
                "SET requested_at = ? WHERE provider_id = 'publisher-fixture'"
            )
          ) { statement =>
            statement.setTimestamp(
              1,
              java.sql.Timestamp.from(firstPendingAt)
            )
            statement.executeUpdate()
          }
          vehicleRows -> typedRows
        }
        _ <- vehicleUpdates.zipWithIndex.traverse_ { case (snapshot, index) =>
          processVehicle(snapshot, 101L + index)
        }
        _ <- tripUpdates.zipWithIndex.traverse_ { case (snapshot, index) =>
          processTrip(snapshot, 101L + index)
        }
        _ <- alertUpdates.zipWithIndex.traverse_ { case (snapshot, index) =>
          processAlert(snapshot, 101L + index)
        }
        duplicateVehicle <- database.realtime.processVehicleEvent(
          vehicleUpdates.last,
          identity(eventFor(vehicleUpdates.last), now, 108L)
        )
        firstBatch <- database.realtime.readRealtimeProjectionBatch(12)
        _ <- acknowledgeBatch(firstBatch)
        secondBatch <- database.realtime.readRealtimeProjectionBatch(12)
        _ <- acknowledgeBatch(secondBatch)
        thirdBatch <- database.realtime.readRealtimeProjectionBatch(12)
        _ <- acknowledgeBatch(thirdBatch)
        fourthBatch <- database.realtime.readRealtimeProjectionBatch(64)
        _ <- acknowledgeBatch(fourthBatch)
        allPending = firstBatch ++ secondBatch ++ thirdBatch ++ fourthBatch
        remaining <- database.realtime.readRealtimeProjectionBatch(64)
        newReceivedAt = now.plusSeconds(1L)
        _ <- processVehicle(
          RealtimePublisherFixtures.vehicleSnapshotAt(
            newReceivedAt.minusSeconds(5L),
            newReceivedAt,
            vehicleValue = "fair-hot-vehicle",
            entityValue = "fair-hot-vehicle-entity"
          ),
          200L
        )
        _ <- processTrip(
          RealtimePublisherFixtures.tripSnapshotAt(
            newReceivedAt,
            newReceivedAt,
            entityValue = "fair-hot-trip-entity",
            updateMode = toolycity.domain.SnapshotUpdateMode.Delta
          ),
          200L
        )
        _ <- processAlert(
          RealtimePublisherFixtures.alertSnapshotAt(
            newReceivedAt,
            newReceivedAt,
            entityValue = "fair-hot-alert-entity",
            updateMode = toolycity.domain.SnapshotUpdateMode.Delta
          ),
          200L
        )
        newIntents <- database.realtime.readRealtimeProjectionBatch(10)
        _ <- IO {
          assertEquals(
            setFirstPendingAge,
            (vehicleCount + 1, typedCountPerFamily * 2 + 2)
          )
          assertEquals(duplicateVehicle, RealtimeProcessingOutcome.Duplicate)
          assertEquals(firstBatch.size, 12)
          val firstBatchCounts = firstBatch
            .groupBy {
              case RealtimeProjectionWork(
                    RealtimeProjectionTarget.Vehicle(_, _, _, _),
                    _,
                    _,
                    _,
                    _,
                    _
                  ) =>
                "vehicle"
              case RealtimeProjectionWork(
                    RealtimeProjectionTarget.Typed(_, _, _, _, capability, _),
                    _,
                    _,
                    _,
                    _,
                    _
                  ) =>
                capability
            }
            .view
            .mapValues(_.size)
            .toMap
          assertEquals(firstBatchCounts.getOrElse("vehicle", 0), 4)
          assertEquals(firstBatchCounts.getOrElse("trip_updates", 0), 4)
          assertEquals(firstBatchCounts.getOrElse("service_alerts", 0), 4)
          assertEquals(secondBatch.size, 12)
          assertEquals(thirdBatch.size, 12)
          assertEquals(fourthBatch.size, 9)
          assertEquals(
            allPending.size,
            vehicleCount + typedCountPerFamily * 2 + 3
          )
          assert(allPending.forall(_.requestedAt == firstPendingAt))
          assertEquals(allPending.map(_.target).distinct.size, allPending.size)
          assertEquals(allPending.count(isHotVehicle), 1)
          assertEquals(
            allPending.count(isHotTyped(_, "fair-hot-trip-entity")),
            1
          )
          assertEquals(
            allPending.count(isHotTyped(_, "fair-hot-alert-entity")),
            1
          )
          assertEquals(allPending.find(isHotVehicle).get.intentRevision, 9L)
          assertEquals(
            allPending
              .find(isHotTyped(_, "fair-hot-trip-entity"))
              .get
              .intentRevision,
            21L
          )
          assertEquals(
            allPending
              .find(isHotTyped(_, "fair-hot-alert-entity"))
              .get
              .intentRevision,
            21L
          )
          assert(firstBatch.exists(isHotVehicle))
          assert(fourthBatch.exists(isHotTyped(_, "fair-hot-trip-entity")))
          assert(fourthBatch.exists(isHotTyped(_, "fair-hot-alert-entity")))
          assert(remaining.isEmpty)
          assertEquals(newIntents.size, 3)
          assert(newIntents.forall(_.requestedAt.isAfter(firstPendingAt)))
        }
      yield ()
    }
  }

  test(
    "typed revisions survive purge and reappearance with V1 and lost V2 markers"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val tripSnapshot = RealtimePublisherFixtures.tripSnapshotAt(
      now.minusSeconds(1L),
      now
    )
    val alertSnapshot = RealtimePublisherFixtures.alertSnapshotAt(
      now.minusSeconds(1L),
      now
    )

    withDatabase { database =>
      IntegrationServices.redis.use { (_, cacheConfig) =>
        Cache.resource(cacheConfig).use { redis =>
          def awaitProjection(
              target: RealtimeProjectionTarget,
              revision: Long,
              payloadExpected: Boolean,
              remaining: Int
          ): IO[Option[String]] =
            val (revisionKey, valueKey) =
              RealtimeProjectionWorker.redisKeys(target)
            (redis.get(revisionKey), redis.get(valueKey)).tupled.flatMap {
              case (Some(actual), payload)
                  if actual == f"$revision%019d" &&
                    payload.nonEmpty == payloadExpected =>
                IO.pure(payload)
              case _ if remaining > 0 =>
                IO.sleep(25.millis) *>
                  awaitProjection(
                    target,
                    revision,
                    payloadExpected,
                    remaining - 1
                  )
              case state =>
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    s"Redis did not project $target at revision $revision: $state"
                  )
                )
            }

          def awaitEmptyBacklog(remaining: Int): IO[Unit] =
            database.realtime.realtimeProjectionBacklog.flatMap { backlog =>
              if backlog.pendingKeys == 0L then IO.unit
              else if remaining <= 0 then
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    "typed projection intents did not drain"
                  )
                )
              else IO.sleep(25.millis) *> awaitEmptyBacklog(remaining - 1)
            }

          for
            tripApplied <- database.realtime.processTripUpdateEvent(
              tripSnapshot,
              identity(
                eventFor(tripSnapshot),
                now,
                81L,
                RealtimeEventConsumer.TripUpdateTopic
              )
            )
            alertApplied <- database.realtime.processServiceAlertEvent(
              alertSnapshot,
              identity(
                eventFor(alertSnapshot),
                now,
                82L,
                RealtimeEventConsumer.ServiceAlertTopic
              )
            )
            initialWork <- database.realtime.readRealtimeProjectionBatch(10)
            tripWork = initialWork
              .find(_.target match
                case RealtimeProjectionTarget
                      .Typed(_, _, _, _, "trip_updates", _) =>
                  true
                case _ => false)
              .get
            alertWork = initialWork
              .find(_.target match
                case RealtimeProjectionTarget
                      .Typed(_, _, _, _, "service_alerts", _) =>
                  true
                case _ => false)
              .get
            _ <- IO {
              assert(
                tripApplied.isInstanceOf[
                  RealtimeProcessingOutcome.AppliedSnapshot
                ]
              )
              assert(
                alertApplied.isInstanceOf[
                  RealtimeProcessingOutcome.AppliedSnapshot
                ]
              )
              assertEquals(tripWork.revision, 1L)
              assertEquals(alertWork.revision, 1L)
            }
            _ <- Vector(tripWork, alertWork).traverse_ { work =>
              val (revisionKey, valueKey) =
                RealtimeProjectionWorker.redisKeys(work.target)
              val legacyRevisionKey = revisionKey.replace(":v2:", ":v1:")
              val legacyValueKey = valueKey.replace(":v2:", ":v1:")
              redis.set(legacyRevisionKey, f"${Long.MaxValue}%019d") *>
                redis.set(legacyValueKey, "old-v1-value")
            }
            _ <- RealtimeProjectionWorker
              .resource(
                database,
                redis,
                Slf4jLogger
                  .getLoggerFromName[IO]("toolycity.typed-revision-test")
              )
              .use { _ =>
                for
                  firstTrip <- awaitProjection(tripWork.target, 1L, true, 200)
                  firstAlert <- awaitProjection(alertWork.target, 1L, true, 200)
                  _ <- awaitEmptyBacklog(200)
                  _ <- IO {
                    assert(firstTrip.exists(_.contains("tripReference")))
                    assert(firstAlert.exists(_.contains("Stop disruption")))
                  }
                  emptyTrip = RealtimePublisherFixtures.emptyTripSnapshotAt(
                    now.plusSeconds(1L),
                    now.plusSeconds(2L)
                  )
                  emptyAlert = RealtimePublisherFixtures.emptyAlertSnapshotAt(
                    now.plusSeconds(1L),
                    now.plusSeconds(2L)
                  )
                  _ <- database.realtime.processTripUpdateEvent(
                    emptyTrip,
                    identity(
                      eventFor(emptyTrip),
                      now.plusSeconds(2L),
                      83L,
                      RealtimeEventConsumer.TripUpdateTopic
                    )
                  )
                  _ <- database.realtime.processServiceAlertEvent(
                    emptyAlert,
                    identity(
                      eventFor(emptyAlert),
                      now.plusSeconds(2L),
                      84L,
                      RealtimeEventConsumer.ServiceAlertTopic
                    )
                  )
                  deletedTrip <- awaitProjection(
                    tripWork.target,
                    2L,
                    false,
                    200
                  )
                  deletedAlert <- awaitProjection(
                    alertWork.target,
                    2L,
                    false,
                    200
                  )
                  _ <- IO {
                    assertEquals(deletedTrip, None)
                    assertEquals(deletedAlert, None)
                  }
                  _ <- awaitEmptyBacklog(200)
                  _ <- database.transaction { connection =>
                    Using.resource(
                      connection.prepareStatement(
                        """UPDATE toolycity.realtime_typed_entity_state
                          |SET expires_at = clock_timestamp() - interval '1 second'
                          |WHERE provider_id = 'publisher-fixture' AND NOT is_active""".stripMargin
                      )
                    )(_.executeUpdate())
                  }
                  purged <- database.realtime.cleanupExpiredTypedCurrentState(
                    10
                  )
                  _ <- IO(assertEquals(purged.deletedTombstones, 2))
                  (tripRevisionKey, tripValueKey) =
                    RealtimeProjectionWorker.redisKeys(tripWork.target)
                  _ <- redis.del(tripRevisionKey).void *>
                    redis.del(tripValueKey).void
                  reappearedTrip = RealtimePublisherFixtures.tripSnapshotAt(
                    now.plusSeconds(3L),
                    now.plusSeconds(4L)
                  )
                  reappearedAlert = RealtimePublisherFixtures.alertSnapshotAt(
                    now.plusSeconds(3L),
                    now.plusSeconds(4L)
                  )
                  _ <- database.realtime.processTripUpdateEvent(
                    reappearedTrip,
                    identity(
                      eventFor(reappearedTrip),
                      now.plusSeconds(4L),
                      85L,
                      RealtimeEventConsumer.TripUpdateTopic
                    )
                  )
                  _ <- database.realtime.processServiceAlertEvent(
                    reappearedAlert,
                    identity(
                      eventFor(reappearedAlert),
                      now.plusSeconds(4L),
                      86L,
                      RealtimeEventConsumer.ServiceAlertTopic
                    )
                  )
                  nextTrip <- awaitProjection(tripWork.target, 3L, true, 200)
                  nextAlert <- awaitProjection(alertWork.target, 3L, true, 200)
                  _ <- awaitEmptyBacklog(200)
                  legacyTrip <- redis.get(
                    RealtimeProjectionWorker
                      .redisKeys(tripWork.target)
                      ._1
                      .replace(":v2:", ":v1:")
                  )
                  legacyAlert <- redis.get(
                    RealtimeProjectionWorker
                      .redisKeys(alertWork.target)
                      ._1
                      .replace(":v2:", ":v1:")
                  )
                  _ <- IO {
                    assert(nextTrip.exists(_.contains("tripReference")))
                    assert(nextAlert.exists(_.contains("Stop disruption")))
                    assertEquals(legacyTrip, Some(f"${Long.MaxValue}%019d"))
                    assertEquals(legacyAlert, Some(f"${Long.MaxValue}%019d"))
                  }
                yield ()
              }
          yield ()
        }
      }
    }
  }

  test("serializes concurrent logical measurement replays") {
    val brokerTime = Instant
      .now()
      .truncatedTo(
        java.time.temporal.ChronoUnit.MICROS
      )
    val observedAt = brokerTime.minusSeconds(30)
    val firstSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      observedAt,
      brokerTime
    )
    val firstEvent = eventFor(firstSnapshot)
    val repackedSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      observedAt,
      brokerTime.plusSeconds(1L)
    )
    val repackedEvent = eventFor(repackedSnapshot)
    assertNotEquals(firstEvent.eventId, repackedEvent.eventId)
    assertEquals(
      firstEvent.logicalMeasurementId,
      repackedEvent.logicalMeasurementId
    )
    assertEquals(
      firstEvent.logicalEvidenceFingerprint,
      repackedEvent.logicalEvidenceFingerprint
    )

    withDatabase { database =>
      val attempts = Vector(
        (firstSnapshot, firstEvent, brokerTime, 0L),
        (
          repackedSnapshot,
          repackedEvent,
          brokerTime.plusSeconds(1L),
          1L
        )
      )
      for
        outcomes <- attempts.parTraverse {
          case (snapshot, event, timestamp, offset) =>
            database.realtime.processVehicleEvent(
              snapshot,
              identity(event, timestamp, offset)
            )
        }
        exactReplay <- database.realtime.processVehicleEvent(
          firstSnapshot,
          identity(firstEvent, brokerTime, 0L)
        )
        actual <- counts(database)
        projection <- projectionState(database)
        _ = assertEquals(
          outcomes.count(_.isInstanceOf[RealtimeProcessingOutcome.Applied]),
          1
        )
        _ = assertEquals(
          outcomes.count(_ == RealtimeProcessingOutcome.Duplicate),
          1
        )
        _ = assertEquals(exactReplay, RealtimeProcessingOutcome.Duplicate)
        _ = assertEquals(actual, (1L, 2L, 1L))
        _ = assertEquals(projection, (1L, 1L))
      yield ()
    }
  }

  test("retains stale history without changing the current projection") {
    val (currentSnapshot, brokerTime) = freshSnapshot()
    val (olderSnapshot, _) = freshSnapshot(observedAtOffsetSeconds = -120L)
    val currentEvent = eventFor(currentSnapshot)
    val olderEvent = eventFor(olderSnapshot)

    withDatabase { database =>
      for
        current <- database.realtime.processVehicleEvent(
          currentSnapshot,
          identity(currentEvent, brokerTime, 0L)
        )
        older <- database.realtime.processVehicleEvent(
          olderSnapshot,
          identity(olderEvent, brokerTime.plusSeconds(1L), 1L)
        )
        actual <- counts(database)
        projection <- projectionState(database)
        _ = assert(current.isInstanceOf[RealtimeProcessingOutcome.Applied])
        _ = assertEquals(older, RealtimeProcessingOutcome.Stale)
        _ = assertEquals(actual, (2L, 2L, 2L))
        _ = assertEquals(projection, (1L, 1L))
      yield ()
    }
  }

  test(
    "persists an event identity conflict without applying changed evidence"
  ) {
    val (snapshot, brokerTime) = freshSnapshot()
    val event = eventFor(snapshot)
    val firstIdentity = identity(event, brokerTime, 0L)
    val changed = firstIdentity.copy(
      canonicalFingerprint = "f" * 64,
      position = firstIdentity.position.copy(offset = 1L)
    )

    withDatabase { database =>
      for
        first <- database.realtime.processVehicleEvent(snapshot, firstIdentity)
        conflict <- database.realtime.processVehicleEvent(snapshot, changed)
        actual <- counts(database)
        _ = assert(first.isInstanceOf[RealtimeProcessingOutcome.Applied])
        _ = assertEquals(conflict, RealtimeProcessingOutcome.Conflict)
        _ = assertEquals(actual, (1L, 2L, 1L))
      yield ()
    }
  }

  test("keeps colliding event identities isolated by admitted scope") {
    val observedAt = Instant
      .now()
      .truncatedTo(
        java.time.temporal.ChronoUnit.MICROS
      )
      .minusSeconds(30)
    val receivedAt = observedAt.plusSeconds(30)
    val busSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      observedAt,
      receivedAt,
      Some(toolycity.domain.TransportMode.Bus)
    )
    val tramSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      observedAt,
      receivedAt.plusSeconds(1L),
      Some(toolycity.domain.TransportMode.Tram)
    )
    val busEvent = eventFor(busSnapshot)
    val brokerTime = receivedAt.plusSeconds(1L)
    val busIdentity = identity(busEvent, brokerTime, 0L)
    val collidingTramIdentity = busIdentity.copy(
      position = busIdentity.position.copy(offset = 1L)
    )

    withDatabase { database =>
      for
        first <- database.realtime.processVehicleEvent(busSnapshot, busIdentity)
        second <- database.realtime.processVehicleEvent(
          tramSnapshot,
          collidingTramIdentity
        )
        actual <- counts(database)
        _ = assert(first.isInstanceOf[RealtimeProcessingOutcome.Applied])
        _ = assertEquals(second, RealtimeProcessingOutcome.Stale)
        _ = assertEquals(actual, (2L, 2L, 2L))
      yield ()
    }
  }

  test("racing duplicate deliveries produce one canonical observation") {
    val (snapshot, brokerTime) = freshSnapshot()
    val event = eventFor(snapshot)
    val eventIdentity = identity(event, brokerTime, 0L)

    withDatabase { database =>
      for
        results <- Vector
          .fill(2)(
            database.realtime.processVehicleEvent(snapshot, eventIdentity)
          )
          .parSequence
        actual <- counts(database)
        _ = assertEquals(
          results.count(_.isInstanceOf[RealtimeProcessingOutcome.Applied]),
          1
        )
        _ = assertEquals(
          results.count(_ == RealtimeProcessingOutcome.Duplicate),
          1
        )
        _ = assertEquals(actual, (1L, 1L, 1L))
      yield ()
    }
  }

  test("rejects expired broker replay and too-old source evidence durably") {
    val (oldBrokerSnapshot, now) = freshSnapshot()
    val oldBrokerEvent = eventFor(oldBrokerSnapshot)
    val (oldSourceSnapshot, _) =
      freshSnapshot(observedAtOffsetSeconds = -10_000L)
    val oldSourceEvent = eventFor(oldSourceSnapshot)

    withDatabase { database =>
      for
        oldBroker <- database.realtime.processVehicleEvent(
          oldBrokerSnapshot,
          identity(oldBrokerEvent, now.minusSeconds(3L * 60L * 60L), 0L)
        )
        oldSource <- database.realtime.processVehicleEvent(
          oldSourceSnapshot,
          identity(oldSourceEvent, now, 1L)
        )
        actual <- counts(database)
        _ = assertEquals(oldBroker, RealtimeProcessingOutcome.ExpiredReplay)
        _ = assertEquals(oldSource, RealtimeProcessingOutcome.ExpiredReplay)
        _ = assertEquals(actual, (0L, 2L, 0L))
      yield ()
    }
  }

  test("persists bounded poison evidence and returns duplicate on replay") {
    withDatabase { database =>
      val position = RealtimeBrokerPosition(
        RealtimeEventConsumer.VehicleTopic,
        1,
        5L,
        Some(Instant.now())
      )
      val digest = "a" * 64
      for
        first <- database.realtime.recordTerminalRejection(
          position,
          "malformed_message",
          digest
        )
        replay <- database.realtime.recordTerminalRejection(
          position,
          "malformed_message",
          digest
        )
        retained <- database.transaction(connection =>
          scalar(
            connection,
            "SELECT count(*) FROM toolycity.realtime_terminal_rejection"
          )
        )
        _ = assertEquals(first, RealtimeTerminalRejectionOutcome.Recorded)
        _ = assertEquals(replay, RealtimeTerminalRejectionOutcome.Duplicate)
        _ = assertEquals(retained, 1L)
      yield ()
    }
  }

  test(
    "classifies only permanent persistence rejections for durable terminal evidence"
  ) {
    val terminal = Vector(
      RealtimePersistenceRejectionKind.ControlledValidation,
      RealtimePersistenceRejectionKind.UnsupportedCapability,
      RealtimePersistenceRejectionKind.UnsupportedSnapshotMutation,
      RealtimePersistenceRejectionKind.SnapshotTooLarge,
      RealtimePersistenceRejectionKind.IncompleteSnapshot,
      RealtimePersistenceRejectionKind.MissingAdmittedScope,
      RealtimePersistenceRejectionKind.TimestampPrecision,
      RealtimePersistenceRejectionKind.MissingStableEntityKey
    )
    val retryable = Vector(
      RealtimePersistenceRejectionKind.PartitionOutOfRange,
      RealtimePersistenceRejectionKind.TripEvidenceUnavailable,
      RealtimePersistenceRejectionKind.TypedStateCapacityExceeded,
      RealtimePersistenceRejectionKind.InvalidStoredData
    )

    terminal.foreach(kind =>
      assert(
        RealtimeEventConsumer.terminalCategory(kind).nonEmpty,
        s"$kind should create durable terminal evidence"
      )
    )
    retryable.foreach(kind =>
      assertEquals(RealtimeEventConsumer.terminalCategory(kind), None)
    )
  }

  test(
    "durably rejects a scope revoked after cached authorization and resumes when restored"
  ) {
    withDatabaseFixture { (database, fixture) =>
      val (revokedSnapshot, brokerTime) = freshSnapshot(
        receivedAtOffsetSeconds = 0L,
        observedAtOffsetSeconds = 1L
      )
      val (restoredSnapshot, restoredBrokerTime) = freshSnapshot(
        receivedAtOffsetSeconds = 0L,
        observedAtOffsetSeconds = 2L
      )
      val revokedEvent = eventFor(revokedSnapshot)
      val restoredEvent = eventFor(restoredSnapshot)
      val revokedPosition = RealtimeBrokerPosition(
        RealtimeEventConsumer.VehicleTopic,
        0,
        0L,
        Some(brokerTime)
      )
      val restoredPosition = revokedPosition.copy(
        offset = 1L,
        appendedAt = Some(restoredBrokerTime)
      )

      for
        cache <- BoundedTtlCache.create(
          capacity = 128,
          ttl = 30.seconds,
          clock = IO.monotonic,
          loader = database.catalog.providerMetadata
        )
        cached <- cache.get(RealtimePublisherFixtures.providerId)
        _ <- IO(assert(cached.nonEmpty, "fixture metadata was not cached"))
        _ <- adminStatements(
          fixture,
          "UPDATE toolycity.catalog_provider " +
            "SET operational_state = 'disabled' " +
            "WHERE provider_id = 'publisher-fixture'"
        )
        rejected <- RealtimeEventConsumer.processEvent(
          database,
          cache,
          revokedEvent,
          revokedPosition,
          "d" * 64
        )
        afterRejection <- counts(database)
        rejectionRows <- database.transaction { connection =>
          scalar(
            connection,
            "SELECT count(*) FROM toolycity.realtime_terminal_rejection " +
              "WHERE category = 'catalog_rejected' AND offset_value = 0"
          )
        }
        _ <- adminStatements(
          fixture,
          "UPDATE toolycity.catalog_provider " +
            "SET operational_state = 'healthy' " +
            "WHERE provider_id = 'publisher-fixture'"
        )
        resumed <- RealtimeEventConsumer.processEvent(
          database,
          cache,
          restoredEvent,
          restoredPosition,
          "e" * 64
        )
        afterResume <- counts(database)
        _ <- IO {
          assertEquals(rejected, "rejected")
          assertEquals(afterRejection, (0L, 0L, 0L))
          assertEquals(rejectionRows, 1L)
          assertEquals(resumed, "applied")
          assertEquals(afterResume, (1L, 1L, 1L))
        }
      yield ()
    }
  }

  test("rolls receipt and logical identity back with a failed observation") {
    val (snapshot, brokerTime) = freshSnapshot()
    val event = eventFor(snapshot)
    withDatabaseFixture { (database, fixture) =>
      for
        _ <- adminStatements(
          fixture,
          """CREATE FUNCTION toolycity.test_realtime_event_abort()
            |RETURNS trigger LANGUAGE plpgsql AS $$
            |BEGIN RAISE EXCEPTION 'injected test failure'; END $$""".stripMargin,
          """CREATE TRIGGER test_realtime_event_abort
            |BEFORE INSERT ON toolycity.realtime_vehicle_observations
            |FOR EACH ROW EXECUTE FUNCTION toolycity.test_realtime_event_abort()""".stripMargin
        )
        failed <- database.realtime
          .processVehicleEvent(snapshot, identity(event, brokerTime, 0L))
          .attempt
        afterFailure <- counts(database)
        _ <- adminStatements(
          fixture,
          "DROP TRIGGER test_realtime_event_abort ON toolycity.realtime_vehicle_observations",
          "DROP FUNCTION toolycity.test_realtime_event_abort()"
        )
        _ = assert(failed.isLeft)
        _ = assertEquals(afterFailure, (0L, 0L, 0L))
        recovered <- database.realtime.processVehicleEvent(
          snapshot,
          identity(event, brokerTime, 0L)
        )
        afterRecovery <- counts(database)
        _ = assert(recovered.isInstanceOf[RealtimeProcessingOutcome.Applied])
        _ = assertEquals(afterRecovery, (1L, 1L, 1L))
      yield ()
    }
  }

  test("a full terminal reserve denies new terminal records") {
    withDatabase { database =>
      val position = RealtimeBrokerPosition(
        RealtimeEventConsumer.VehicleTopic,
        0,
        0L,
        Some(Instant.now())
      )
      val shard = 0
      for
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_receipt_budget
                |SET retained_rows = ?, retained_bytes = ?,
                |    retained_terminal_rejection_rows = ?
                |WHERE shard_id = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(
              1,
              RealtimeReceiptLimits.TerminalRejectionRowsPerShard
            )
            statement.setLong(
              2,
              RealtimeReceiptLimits.TerminalRejectionRowsPerShard.toLong *
                RealtimeReceiptLimits.RowBytes
            )
            statement.setInt(
              3,
              RealtimeReceiptLimits.TerminalRejectionRowsPerShard
            )
            statement.setInt(4, shard)
            statement.executeUpdate()
          }
        }
        failed <- database.realtime
          .recordTerminalRejection(position, "malformed_message", "a" * 64)
          .attempt
        _ = assert(
          failed.swap.toOption.exists(
            _.isInstanceOf[RealtimeReceiptCapacityExceeded]
          )
        )
        retained <- database.transaction(connection =>
          scalar(
            connection,
            "SELECT count(*) FROM toolycity.realtime_terminal_rejection"
          )
        )
        _ = assertEquals(retained, 0L)
      yield ()
    }
  }

  test("vehicle capacity cannot consume terminal rejection reserve") {
    val (snapshot, brokerTime) = freshSnapshot()
    val event = eventFor(snapshot)
    val eventIdentity = identity(event, brokerTime, 0L)
    val shard = RealtimeReceiptLimits.shard(event.eventId)
    val rejectionPosition = RealtimeBrokerPosition(
      RealtimeEventConsumer.VehicleTopic,
      0,
      shard.toLong,
      Some(brokerTime)
    )

    withDatabase { database =>
      for
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_receipt_budget
                |SET retained_rows = ?, retained_bytes = ?,
                |    retained_vehicle_rows = ?
                |WHERE shard_id = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, RealtimeReceiptLimits.VehicleRowsPerShard)
            statement.setLong(
              2,
              RealtimeReceiptLimits.VehicleRowsPerShard.toLong *
                RealtimeReceiptLimits.RowBytes
            )
            statement.setInt(3, RealtimeReceiptLimits.VehicleRowsPerShard)
            statement.setInt(4, shard)
            statement.executeUpdate()
          }
        }
        denied <- database.realtime
          .processVehicleEvent(snapshot, eventIdentity)
          .attempt
        rejection <- database.realtime.recordTerminalRejection(
          rejectionPosition,
          "malformed_message",
          "a" * 64
        )
        budget <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT retained_rows, retained_vehicle_rows,
                |       retained_terminal_rejection_rows
                |FROM toolycity.realtime_receipt_budget WHERE shard_id = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, shard)
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("receipt budget row is missing")
              (
                result.getInt(1),
                result.getInt(2),
                result.getInt(3)
              )
            finally result.close()
          }
        }
        _ <- IO {
          assert(
            denied.swap.toOption.exists(
              _.isInstanceOf[RealtimeReceiptCapacityExceeded]
            )
          )
          assertEquals(rejection, RealtimeTerminalRejectionOutcome.Recorded)
          assertEquals(
            budget,
            (
              RealtimeReceiptLimits.VehicleRowsPerShard + 1,
              RealtimeReceiptLimits.VehicleRowsPerShard,
              1
            )
          )
        }
      yield ()
    }
  }

  test("receipt cleanup fairly reclaims expired event and rejection rows") {
    val (snapshot, brokerTime) = freshSnapshot()
    val event = eventFor(snapshot)
    val eventIdentity = identity(event, brokerTime, 0L)
    val shard = RealtimeReceiptLimits.shard(event.eventId)
    val expiredPosition = RealtimeBrokerPosition(
      RealtimeEventConsumer.VehicleTopic,
      0,
      shard.toLong,
      Some(brokerTime)
    )
    val retainedPosition = expiredPosition.copy(offset = shard.toLong + 16L)

    withDatabase { database =>
      for
        _ <- database.realtime.processVehicleEvent(snapshot, eventIdentity)
        _ <- database.realtime.recordTerminalRejection(
          expiredPosition,
          "malformed_message",
          "b" * 64
        )
        _ <- database.realtime.recordTerminalRejection(
          retainedPosition,
          "malformed_message",
          "c" * 64
        )
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_event_receipt
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, shard)
            statement.executeUpdate()
          }
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_measurement_identity
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, shard)
            statement.executeUpdate()
          }
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_terminal_rejection
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = ? AND offset_value = ?""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, shard)
            statement.setLong(2, expiredPosition.offset)
            statement.executeUpdate()
          }
        }
        cleaned <- database.realtime.cleanupReceiptShard(shard, maximumRows = 3)
        counts <- database.transaction { connection =>
          (
            scalar(
              connection,
              "SELECT count(*) FROM toolycity.realtime_event_receipt"
            ),
            scalar(
              connection,
              "SELECT count(*) FROM toolycity.realtime_measurement_identity"
            ),
            scalar(
              connection,
              "SELECT count(*) FROM toolycity.realtime_terminal_rejection"
            ),
            Using.resource(
              connection.prepareStatement(
                """SELECT retained_rows, retained_bytes,
                  |       retained_vehicle_rows, retained_terminal_rejection_rows
                  |FROM toolycity.realtime_receipt_budget WHERE shard_id = ?""".stripMargin
              )
            ) { statement =>
              statement.setInt(1, shard)
              val result = statement.executeQuery()
              try
                if !result.next() then
                  throw new IllegalStateException(
                    "receipt budget row is missing"
                  )
                (
                  result.getInt(1),
                  result.getLong(2),
                  result.getInt(3),
                  result.getInt(4)
                )
              finally result.close()
            }
          )
        }
        _ <- IO {
          assertEquals(cleaned.deletedRows, 3)
          assertEquals(
            cleaned.deletedBytes,
            3L * RealtimeReceiptLimits.RowBytes
          )
          assert(!cleaned.workRemains)
          assertEquals(counts._1, 0L)
          assertEquals(counts._2, 0L)
          assertEquals(counts._3, 1L)
          assertEquals(
            counts._4,
            (1, RealtimeReceiptLimits.RowBytes, 0, 1)
          )
        }
      yield ()
    }
  }

  test("receipt cleanup reports locked expiry and drains bounded backlog") {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val shardZeroPositions = Vector.tabulate(7)(index =>
      RealtimeBrokerPosition(
        RealtimeEventConsumer.VehicleTopic,
        0,
        index.toLong * RealtimeReceiptLimits.Shards,
        Some(now)
      )
    )
    val shardOnePosition = RealtimeBrokerPosition(
      RealtimeEventConsumer.VehicleTopic,
      0,
      1L,
      Some(now)
    )

    withDatabase { database =>
      for
        _ <- (shardZeroPositions :+ shardOnePosition).traverse_(position =>
          database.realtime.recordTerminalRejection(
            position,
            "malformed_message",
            "d" * 64
          )
        )
        initiallyClean <- database.realtime.cleanupReceiptShard(0, 2)
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_terminal_rejection
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard IN (0, 1)""".stripMargin
            )
          )(_.executeUpdate())
        }
        firstBatch <- database.realtime.cleanupReceiptShard(0, 2)
        afterFirst <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT min(expires_at) FROM toolycity.realtime_terminal_rejection
                |WHERE capacity_shard = 0""".stripMargin
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then None
              else Option(result.getTimestamp(1)).map(_.toInstant)
            finally result.close()
          }
        }
        secondBatch <- database.realtime.cleanupReceiptShard(0, 2)
        thirdBatch <- database.realtime.cleanupReceiptShard(0, 2)
        finalBatch <- database.realtime.cleanupReceiptShard(0, 2)
        otherShard <- database.realtime.cleanupReceiptShard(1, 2)
        finalBudget <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT retained_rows, retained_bytes,
                |       retained_terminal_rejection_rows
                |FROM toolycity.realtime_receipt_budget WHERE shard_id IN (0, 1)
                |ORDER BY shard_id""".stripMargin
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              val rows = Vector.newBuilder[(Int, Long, Int)]
              while result.next() do
                rows += ((
                  result.getInt(1),
                  result.getLong(2),
                  result.getInt(3)
                ))
              rows.result()
            finally result.close()
          }
        }
        _ <- IO {
          assertEquals(initiallyClean.deletedRows, 0)
          assert(!initiallyClean.workRemains)
          assertEquals(initiallyClean.oldestExpiredAt, None)
          assertEquals(firstBatch.deletedRows, 2)
          assert(firstBatch.workRemains)
          assertEquals(firstBatch.oldestExpiredAt, afterFirst)
          assertEquals(secondBatch.deletedRows, 2)
          assert(secondBatch.workRemains)
          assertEquals(thirdBatch.deletedRows, 2)
          assert(thirdBatch.workRemains)
          assertEquals(finalBatch.deletedRows, 1)
          assert(!finalBatch.workRemains)
          assertEquals(finalBatch.oldestExpiredAt, None)
          assertEquals(otherShard.deletedRows, 1)
          assert(!otherShard.workRemains)
          assertEquals(finalBudget, Vector((0, 0L, 0), (0, 0L, 0)))
        }
        lockedPosition <- IO.pure(
          RealtimeBrokerPosition(
            RealtimeEventConsumer.VehicleTopic,
            0,
            2L,
            Some(now)
          )
        )
        _ <- database.realtime.recordTerminalRejection(
          lockedPosition,
          "malformed_message",
          "e" * 64
        )
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_terminal_rejection
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = 2 AND offset_value = ?""".stripMargin
            )
          ) { statement =>
            statement.setLong(1, lockedPosition.offset)
            statement.executeUpdate()
          }
        }
        locked <- IO.delay(new CountDownLatch(1))
        releaseLock <- IO.delay(new CountDownLatch(1))
        holder <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT offset_value FROM toolycity.realtime_terminal_rejection
                |WHERE capacity_shard = 2 AND offset_value = ? FOR UPDATE""".stripMargin
            )
          ) { statement =>
            statement.setLong(1, lockedPosition.offset)
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("locked receipt is missing")
              locked.countDown()
              if !releaseLock.await(10, TimeUnit.SECONDS) then
                throw new java.util.concurrent.TimeoutException(
                  "receipt cleanup lock was not released"
                )
            finally result.close()
          }
        }.start
        _ <- IO.blocking(locked.await(10, TimeUnit.SECONDS)).flatMap {
          case true  => IO.unit
          case false =>
            IO.raiseError(
              new java.util.concurrent.TimeoutException(
                "receipt row lock was not acquired"
              )
            )
        }
        whileLocked <- database.realtime
          .cleanupReceiptShard(2, 2)
          .guarantee(IO.delay(releaseLock.countDown()))
        _ <- holder.joinWithNever
        afterUnlock <- database.realtime.cleanupReceiptShard(2, 2)
        _ <- IO {
          assertEquals(whileLocked.deletedRows, 0)
          assert(whileLocked.workRemains)
          assert(whileLocked.oldestExpiredAt.nonEmpty)
          assertEquals(afterUnlock.deletedRows, 1)
          assert(!afterUnlock.workRemains)
          assertEquals(afterUnlock.oldestExpiredAt, None)
        }
      yield ()
    }
  }

  test(
    "receipt cleanup rolls back accounting and races safely with admission"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val firstExpired = RealtimeBrokerPosition(
      RealtimeEventConsumer.VehicleTopic,
      0,
      16L,
      Some(now)
    )
    val racedExpired = firstExpired.copy(offset = 32L)
    val concurrentActive = firstExpired.copy(offset = 0L)

    withDatabaseFixture { (database, fixture) =>
      for
        _ <- database.realtime.recordTerminalRejection(
          firstExpired,
          "malformed_message",
          "f" * 64
        )
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_terminal_rejection
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = 0 AND offset_value = 16""".stripMargin
            )
          )(_.executeUpdate())
        }
        _ <- adminStatements(
          fixture,
          """CREATE FUNCTION toolycity.test_receipt_cleanup_abort()
            |RETURNS trigger LANGUAGE plpgsql AS $$
            |BEGIN
            |  RAISE EXCEPTION 'injected receipt cleanup rollback';
            |END
            |$$""".stripMargin,
          """CREATE TRIGGER test_receipt_cleanup_abort
            |BEFORE UPDATE OF retained_rows ON toolycity.realtime_receipt_budget
            |FOR EACH ROW EXECUTE FUNCTION toolycity.test_receipt_cleanup_abort()""".stripMargin
        )
        failed <- database.realtime.cleanupReceiptShard(0, 10).attempt
        rolledBack <- database.transaction { connection =>
          (
            scalar(
              connection,
              """SELECT count(*) FROM toolycity.realtime_terminal_rejection
                |WHERE capacity_shard = 0""".stripMargin
            ),
            Using.resource(
              connection.prepareStatement(
                """SELECT retained_rows, retained_bytes,
                  |       retained_terminal_rejection_rows
                  |FROM toolycity.realtime_receipt_budget WHERE shard_id = 0""".stripMargin
              )
            ) { statement =>
              val result = statement.executeQuery()
              try
                if !result.next() then
                  throw new IllegalStateException("receipt budget is missing")
                (result.getInt(1), result.getLong(2), result.getInt(3))
              finally result.close()
            }
          )
        }
        _ <- adminStatements(
          fixture,
          "DROP TRIGGER test_receipt_cleanup_abort ON toolycity.realtime_receipt_budget",
          "DROP FUNCTION toolycity.test_receipt_cleanup_abort()"
        )
        recovered <- database.realtime.cleanupReceiptShard(0, 10)
        _ <- database.realtime.recordTerminalRejection(
          racedExpired,
          "malformed_message",
          "1" * 64
        )
        _ <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              """UPDATE toolycity.realtime_terminal_rejection
                |SET expires_at = clock_timestamp() - interval '1 second'
                |WHERE capacity_shard = 0 AND offset_value = 32""".stripMargin
            )
          )(_.executeUpdate())
        }
        rowLockAcquired <- IO.delay(new CountDownLatch(1))
        releaseRowLock <- IO.delay(new CountDownLatch(1))
        budgetLock <- database.transaction { connection =>
          Using.resource(
            connection.prepareStatement(
              "SELECT shard_id FROM toolycity.realtime_receipt_budget WHERE shard_id = 0 FOR UPDATE"
            )
          ) { statement =>
            val result = statement.executeQuery()
            try
              if !result.next() then
                throw new IllegalStateException("receipt budget row is missing")
              rowLockAcquired.countDown()
              if !releaseRowLock.await(10, TimeUnit.SECONDS) then
                throw new java.util.concurrent.TimeoutException(
                  "receipt admission race lock was not released"
                )
            finally result.close()
          }
        }.start
        _ <- IO.blocking(rowLockAcquired.await(10, TimeUnit.SECONDS)).flatMap {
          case true  => IO.unit
          case false =>
            IO.raiseError(
              new java.util.concurrent.TimeoutException(
                "receipt budget lock was not acquired"
              )
            )
        }
        writer <- database.realtime
          .recordTerminalRejection(
            concurrentActive,
            "malformed_message",
            "2" * 64
          )
          .start
        cleaner <- database.realtime
          .cleanupReceiptShard(0, 10)
          .guarantee(IO.delay(releaseRowLock.countDown()))
          .start
        _ <- IO.sleep(100.millis)
        _ <- IO.delay(releaseRowLock.countDown())
        _ <- budgetLock.joinWithNever
        admitted <- writer.joinWithNever
        racingCleanup <- cleaner.joinWithNever
        finalState <- database.transaction { connection =>
          (
            scalar(
              connection,
              """SELECT count(*) FROM toolycity.realtime_terminal_rejection
                |WHERE capacity_shard = 0""".stripMargin
            ),
            Using.resource(
              connection.prepareStatement(
                """SELECT budget.retained_rows, budget.retained_bytes,
                  |       budget.retained_terminal_rejection_rows,
                  |       (SELECT count(*) FROM toolycity.realtime_terminal_rejection
                  |        WHERE capacity_shard = budget.shard_id)
                  |FROM toolycity.realtime_receipt_budget AS budget
                  |WHERE budget.shard_id = 0""".stripMargin
              )
            ) { statement =>
              val result = statement.executeQuery()
              try
                if !result.next() then
                  throw new IllegalStateException("receipt budget is missing")
                (
                  result.getInt(1),
                  result.getLong(2),
                  result.getInt(3),
                  result.getLong(4)
                )
              finally result.close()
            }
          )
        }
        _ <- IO {
          assert(failed.isLeft)
          assertEquals(rolledBack, (1L, (1, RealtimeReceiptLimits.RowBytes, 1)))
          assertEquals(recovered.deletedRows, 1)
          assertEquals(admitted, RealtimeTerminalRejectionOutcome.Recorded)
          assertEquals(racingCleanup.deletedRows, 1)
          assert(!racingCleanup.workRemains)
          assertEquals(
            finalState,
            (1L, (1, RealtimeReceiptLimits.RowBytes, 1, 1L))
          )
        }
      yield ()
    }
  }

  test("consumer supervisor retries only known temporary dependency failures") {
    val policy = RealtimeEventConsumer.SupervisorRetryPolicy(
      1.second,
      4.seconds,
      0.25
    )
    val capacityFailure = new RealtimeReceiptCapacityExceeded
    val typedCapacityFailure = new RealtimePersistenceRejected(
      RealtimePersistenceRejectionKind.TypedStateCapacityExceeded
    )
    val evidenceFailure = new RealtimePersistenceRejected(
      RealtimePersistenceRejectionKind.TripEvidenceUnavailable
    )
    val permanentFailure = new RealtimePersistenceRejected(
      RealtimePersistenceRejectionKind.InvalidStoredData
    )

    IO {
      assertEquals(policy.delayAfter(0, 0.5), 1.second)
      assertEquals(policy.delayAfter(1, 0.5), 2.seconds)
      assertEquals(policy.delayAfter(8, 0.5), 4.seconds)
      assertEquals(policy.delayAfter(8, 0.0), 3.seconds)
      assertEquals(policy.delayAfter(8, 1.0), 4.seconds)
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(
          new org.apache.kafka.common.errors.TimeoutException("temporary")
        ),
        RealtimeEventConsumer.WorkerFailureClass.KafkaDependency
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(
          new java.sql.SQLTransientConnectionException("pool unavailable")
        ),
        RealtimeEventConsumer.WorkerFailureClass.DatabaseDependency
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(
          new RuntimeException(new java.net.ConnectException("database down"))
        ),
        RealtimeEventConsumer.WorkerFailureClass.DatabaseDependency
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(capacityFailure),
        RealtimeEventConsumer.WorkerFailureClass.ReceiptCapacity
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(typedCapacityFailure),
        RealtimeEventConsumer.WorkerFailureClass.RealtimeCapacity
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(evidenceFailure),
        RealtimeEventConsumer.WorkerFailureClass.RealtimeCapacity
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(permanentFailure),
        RealtimeEventConsumer.WorkerFailureClass.Fatal
      )
      assertEquals(
        RealtimeEventConsumer.classifyWorkerFailure(
          new IllegalArgumentException("invalid configuration")
        ),
        RealtimeEventConsumer.WorkerFailureClass.Fatal
      )
    }
  }

  test(
    "worker backoff resets after verified readiness and cancels in backoff"
  ) {
    val logger =
      Slf4jLogger.getLoggerFromName[IO]("toolycity-realtime-supervisor-test")
    val policy = RealtimeEventConsumer.SupervisorRetryPolicy(
      1.millis,
      4.millis,
      0.0
    )

    for
      healthy <- Ref.of[IO, Boolean](false)
      attempts <- Ref.of[IO, Int](0)
      delays <- Ref.of[IO, Vector[FiniteDuration]](Vector.empty)
      fiber <- RealtimeEventConsumer
        .superviseWorker(
          "consumer",
          markReady =>
            attempts.updateAndGet(_ + 1).flatMap {
              case 1 => IO.raiseError(new RealtimeReceiptCapacityExceeded)
              case 2 =>
                markReady *> IO.raiseError(new RealtimeReceiptCapacityExceeded)
              case _ => markReady *> IO.never
            },
          healthy,
          logger,
          None,
          policy,
          delay => delays.update(_ :+ delay),
          IO.pure(0.5)
        )
        .start
      _ <- {
        def awaitReady(remaining: Int): IO[Unit] =
          (attempts.get, healthy.get)
            .mapN((count, value) => count >= 3 && value)
            .flatMap {
              case true                   => IO.unit
              case false if remaining > 0 =>
                IO.cede *> awaitReady(remaining - 1)
              case false =>
                IO.raiseError(
                  new java.util.concurrent.TimeoutException(
                    "fake consumer did not reach ready state"
                  )
                )
            }
        awaitReady(10000)
      }
      recordedDelays <- delays.get
      _ <- fiber.cancel
      _ <- IO {
        assertEquals(recordedDelays, Vector(1.millis, 1.millis))
      }
      backoffHealth <- Ref.of[IO, Boolean](false)
      backoffAttempts <- Ref.of[IO, Int](0)
      sleeping <- Deferred[IO, Unit]
      backoffFiber <- RealtimeEventConsumer
        .superviseWorker(
          "consumer",
          _ =>
            backoffAttempts.update(_ + 1) *>
              IO.raiseError(new RealtimeReceiptCapacityExceeded),
          backoffHealth,
          logger,
          None,
          policy,
          _ => sleeping.complete(()).void *> IO.never,
          IO.pure(0.5)
        )
        .start
      _ <- sleeping.get
      backoffStillDegraded <- backoffHealth.get
      _ <- backoffFiber.cancel
      attemptsAfterShutdown <- backoffAttempts.get
      _ <- IO {
        assertEquals(backoffStillDegraded, false)
        assertEquals(attemptsAfterShutdown, 1)
      }
    yield ()
  }

  test("fatal worker errors fail closed without restarting") {
    val logger =
      Slf4jLogger.getLoggerFromName[IO](
        "toolycity-realtime-fatal-supervisor-test"
      )
    for
      healthy <- Ref.of[IO, Boolean](false)
      attempts <- Ref.of[IO, Int](0)
      _ <- RealtimeEventConsumer.superviseWorker(
        "consumer",
        _ =>
          attempts.update(_ + 1) *>
            IO.raiseError(
              new IllegalArgumentException("invalid configuration")
            ),
        healthy,
        logger,
        None,
        RealtimeEventConsumer.SupervisorRetryPolicy(1.millis, 2.millis, 0.0),
        IO.sleep,
        IO.pure(0.5)
      )
      actualAttempts <- attempts.get
      stillHealthy <- healthy.get
      _ <- IO {
        assertEquals(actualAttempts, 1)
        assertEquals(stillHealthy, false)
      }
    yield ()
  }

  test("consumer recovers after a prolonged temporary database outage") {
    IntegrationServices.kafka.use { kafka =>
      IntegrationServices.redis.use { (_, cacheConfig) =>
        withDatabaseFixture { (database, fixture) =>
          Cache.resource(cacheConfig).use { redis =>
            val bootstrap = kafka.getBootstrapServers
            val now = Instant
              .now()
              .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            val firstSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
              now.minusSeconds(60L),
              now
            )
            val secondSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
              now.minusSeconds(30L),
              now
            )
            val logger = Slf4jLogger.getLoggerFromName[IO](
              "toolycity-realtime-consumer-test"
            )
            val projectionLogger = Slf4jLogger.getLoggerFromName[IO](
              "toolycity-realtime-projection-recovery-test"
            )
            val retryPolicy = RealtimeEventConsumer.SupervisorRetryPolicy(
              10.millis,
              40.millis,
              0.0
            )

            for
              metrics <- IntegrationServices.runtimeMetrics
              _ <- toolycity.KafkaTopicLifecycle.initializeTopics(bootstrap)
              _ <- adminStatements(
                fixture,
                """CREATE FUNCTION toolycity.test_realtime_consumer_abort()
                  |RETURNS trigger LANGUAGE plpgsql AS $$
                  |BEGIN RAISE EXCEPTION USING ERRCODE = '08006', MESSAGE = 'injected temporary consumer outage'; END $$""".stripMargin,
                """CREATE TRIGGER test_realtime_consumer_abort
                  |BEFORE INSERT ON toolycity.realtime_vehicle_observations
                  |FOR EACH ROW EXECUTE FUNCTION toolycity.test_realtime_consumer_abort()""".stripMargin
              )
              result <- RealtimeProjectionWorker
                .resource(database, redis, projectionLogger, Some(metrics))
                .use { _ =>
                  RealtimeEventConsumer
                    .resourceWithRetry(
                      bootstrap,
                      database,
                      logger,
                      Some(metrics),
                      retryPolicy,
                      IO.sleep,
                      IO.pure(0.5)
                    )
                    .use { consumer =>
                      for
                        outcomes <- RealtimeEventPublisher
                          .resource(
                            bootstrap,
                            RealtimeSnapshotAdmission
                              .fromCatalog(database.catalog),
                            RealtimeKafkaStorageAdmission.fixedTopicBudget
                          )
                          .use { publisher =>
                            publisher.publish(firstSnapshot).flatMap { first =>
                              publisher
                                .publish(secondSnapshot)
                                .map(second => Vector(first, second))
                            }
                          }
                        failures <- awaitWorkerEvent(
                          metrics,
                          "consumer",
                          "temporary_failure",
                          7L
                        )
                        eventRetries <- awaitEventOutcome(
                          metrics,
                          "vehicle",
                          "retried",
                          7L
                        )
                        beforeRecovery <- counts(database)
                        _ <- adminStatements(
                          fixture,
                          "DROP TRIGGER test_realtime_consumer_abort ON toolycity.realtime_vehicle_observations",
                          "DROP FUNCTION toolycity.test_realtime_consumer_abort()"
                        )
                        afterRecovery <- awaitCounts(database, 2L)
                        _ <- awaitConsumerHealthy(consumer)
                        _ <- awaitWorkerEvent(
                          metrics,
                          "consumer",
                          "recovered",
                          1L
                        )
                        _ <- awaitProjectionBacklog(database)
                        projection <- projectionState(database)
                        partition = new TopicPartition(
                          RealtimeEventConsumer.VehicleTopic,
                          outcomes.head.events.head.acknowledgement.partition
                        )
                        expectedNextOffset = outcomes
                          .flatMap(_.events)
                          .map(_.acknowledgement.offset)
                          .max + 1L
                        committed <- awaitCommittedOffset(
                          bootstrap,
                          partition,
                          expectedNextOffset
                        )
                        _ <- IO {
                          assertEquals(outcomes.size, 2)
                          assertEquals(
                            outcomes
                              .map(_.events.head.acknowledgement.partition)
                              .distinct
                              .size,
                            1
                          )
                          assert(failures >= 7L)
                          assert(eventRetries >= 7L)
                          assertEquals(beforeRecovery, (0L, 0L, 0L))
                          assertEquals(afterRecovery, (2L, 2L, 2L))
                          assertEquals(projection, (0L, 2L))
                          assertEquals(committed, expectedNextOffset)
                        }
                      yield ()
                    }
                }
            yield result
          }
        }
      }
    }
  }

  test("consumer persists TripUpdate and Alert events from Kafka") {
    IntegrationServices.kafka.use { kafka =>
      withDatabaseFixture { (database, _) =>
        val now =
          Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
        val tripSnapshot = RealtimePublisherFixtures.tripSnapshotAt(
          now.minusSeconds(1L),
          now
        )
        val alertSnapshot = RealtimePublisherFixtures.alertSnapshotAt(
          now.minusSeconds(1L),
          now
        )
        val logger =
          Slf4jLogger.getLoggerFromName[IO]("toolycity-typed-consumer-test")

        for
          _ <- toolycity.KafkaTopicLifecycle.initializeTopics(
            kafka.getBootstrapServers
          )
          (results, currentCounts) <- RealtimeEventConsumer
            .resource(kafka.getBootstrapServers, database, logger)
            .use { _ =>
              RealtimeEventPublisher
                .resource(
                  kafka.getBootstrapServers,
                  RealtimeSnapshotAdmission.fromCatalog(database.catalog),
                  RealtimeKafkaStorageAdmission.fixedTopicBudget
                )
                .use { publisher =>
                  for
                    trip <- publisher.publish(tripSnapshot)
                    alert <- publisher.publish(alertSnapshot)
                    current <- awaitTypedCounts(database, 1L)
                  yield (Vector(trip, alert), current)
                }
            }
          trip <- database.realtime.readTypedCurrentState(tripSnapshot.scope)
          alert <- database.realtime.readTypedCurrentState(alertSnapshot.scope)
          receipts <- database.transaction { connection =>
            scalar(
              connection,
              """SELECT count(*) FROM toolycity.realtime_event_receipt
                |WHERE provider_id = 'publisher-fixture'
                |  AND capability IN ('trip_updates', 'service_alerts')
                |  AND outcome = 'applied'""".stripMargin
            )
          }
          _ <- IO {
            assertEquals(results.size, 2)
            assertEquals(results.map(_.events.size), Vector(1, 1))
            assertEquals(currentCounts, (1L, 1L))
            assertEquals(trip.size, 1)
            assertEquals(alert.size, 1)
            assert(trip.head.payload.contains("tripReference"))
            assert(alert.head.payload.contains("Stop disruption"))
            assertEquals(receipts, 2L)
          }
        yield ()
      }
    }
  }

  test(
    "Kafka to PostgreSQL to Redis recovers after Redis outage for all families"
  ) {
    IntegrationServices.kafka.use { kafka =>
      IntegrationServices.redis.use { (cacheContainer, cacheConfig) =>
        withDatabaseFixture { (database, _) =>
          Cache.resource(cacheConfig).use { redis =>
            val now =
              Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
            val vehicleSnapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
              now.minusSeconds(5L),
              now
            )
            val tripSnapshot = RealtimePublisherFixtures.tripSnapshotAt(
              now.minusSeconds(1L),
              now
            )
            val alertSnapshot = RealtimePublisherFixtures.alertSnapshotAt(
              now.minusSeconds(1L),
              now
            )
            val logger =
              Slf4jLogger.getLoggerFromName[IO]("toolycity-realtime-e2e-test")
            val pausedRedis = Resource.make(IO.blocking {
              DockerClientFactory
                .instance()
                .client()
                .pauseContainerCmd(cacheContainer.getContainerId)
                .exec()
            })(_ =>
              IO.blocking {
                DockerClientFactory
                  .instance()
                  .client()
                  .unpauseContainerCmd(cacheContainer.getContainerId)
                  .exec()
              }.void
            )

            for
              metrics <- IntegrationServices.runtimeMetrics
              _ <- toolycity.KafkaTopicLifecycle.initializeTopics(
                kafka.getBootstrapServers
              )
              published <- RealtimeEventConsumer
                .resource(
                  kafka.getBootstrapServers,
                  database,
                  logger,
                  Some(metrics)
                )
                .use { consumer =>
                  for
                    outcomes <- RealtimeEventPublisher
                      .resource(
                        kafka.getBootstrapServers,
                        RealtimeSnapshotAdmission.fromCatalog(database.catalog),
                        RealtimeKafkaStorageAdmission.fromStorageController(
                          database.storageAdmission
                        ),
                        Some(metrics)
                      )
                      .use { publisher =>
                        for
                          vehicle <- publisher.publish(vehicleSnapshot)
                          trip <- publisher.publish(tripSnapshot)
                          alert <- publisher.publish(alertSnapshot)
                        yield Vector(vehicle, trip, alert)
                      }
                    _ <- awaitCounts(database, 1L)
                    _ <- awaitTypedCounts(database, 1L)
                    _ <- awaitMetric(
                      metrics,
                      "toolycity_realtime_events_total{family=\"vehicle\",outcome=\"applied\"} 1"
                    )
                    _ <- awaitMetric(
                      metrics,
                      "toolycity_realtime_events_total{family=\"trip_update\",outcome=\"applied\"} 1"
                    )
                    _ <- awaitMetric(
                      metrics,
                      "toolycity_realtime_events_total{family=\"service_alert\",outcome=\"applied\"} 1"
                    )
                    _ <- awaitMetric(
                      metrics,
                      "toolycity_kafka_consumer_assigned_partitions 15"
                    )
                    _ <- awaitMetric(
                      metrics,
                      "toolycity_kafka_consumer_lag_records 0"
                    )
                    offsetGap <- consumer.hasOffsetGap
                    _ <- IO(assertEquals(offsetGap, false))
                  yield outcomes
                }
              pending <- database.realtime.readRealtimeProjectionBatch(10)
              _ <- IO {
                assertEquals(published.map(_.events.size), Vector(1, 1, 1))
                assertEquals(pending.size, 3)
              }
              simulatedCrash = pending.find(_.payload.nonEmpty).get
              (revisionKey, valueKey) =
                RealtimeProjectionWorker.redisKeys(simulatedCrash.target)
              _ <- redis.set(revisionKey, f"${simulatedCrash.revision}%019d")
              _ <- simulatedCrash.payload.traverse_(redis.set(valueKey, _))
              projector = RealtimeProjectionWorker
                .resourceWithReconciliationInterval(
                  database,
                  redis,
                  logger,
                  100.millis,
                  Some(metrics)
                )
              _ <- pausedRedis.use { _ =>
                projector.use { worker =>
                  def awaitFailure(remaining: Int): IO[Unit] =
                    worker.failures.flatMap { failures =>
                      if failures > 0L then IO.unit
                      else if remaining <= 0 then
                        IO.raiseError(
                          new java.util.concurrent.TimeoutException(
                            "projection worker did not expose Redis failure"
                          )
                        )
                      else IO.sleep(50.millis) *> awaitFailure(remaining - 1)
                    }

                  awaitFailure(200) *>
                    database.realtime.realtimeProjectionBacklog.flatMap(
                      backlog => IO(assertEquals(backlog.pendingKeys, 3L))
                    )
                }
              } *> projector.use { worker =>
                def awaitRecovery(remaining: Int): IO[Unit] =
                  (
                    worker.healthy,
                    database.realtime.realtimeProjectionBacklog
                  ).mapN((healthy, backlog) => (healthy, backlog.pendingKeys))
                    .flatMap {
                      case (true, 0L)          => IO.unit
                      case _ if remaining <= 0 =>
                        IO.raiseError(
                          new java.util.concurrent.TimeoutException(
                            "projection worker did not recover Redis backlog"
                          )
                        )
                      case _ =>
                        IO.sleep(50.millis) *> awaitRecovery(remaining - 1)
                    }

                def valuesPresent(remaining: Int): IO[Unit] =
                  pending
                    .traverse { work =>
                      val (_, valueKey) =
                        RealtimeProjectionWorker.redisKeys(work.target)
                      redis.get(valueKey)
                    }
                    .flatMap { values =>
                      if values.forall(_.nonEmpty) then IO.unit
                      else if remaining <= 0 then
                        IO.raiseError(
                          new java.util.concurrent.TimeoutException(
                            "periodic PostgreSQL reconciliation did not rebuild the cleared Redis cache"
                          )
                        )
                      else IO.sleep(50.millis) *> valuesPresent(remaining - 1)
                    }

                awaitRecovery(400) *>
                  pending.traverse_ { work =>
                    val (revisionKey, valueKey) =
                      RealtimeProjectionWorker.redisKeys(work.target)
                    redis.del(revisionKey).void *> redis.del(valueKey).void
                  } *> valuesPresent(400)
              }
              projected <- pending.traverse { work =>
                val (_, key) = RealtimeProjectionWorker.redisKeys(work.target)
                redis.get(key)
              }
              after <- database.realtime.realtimeProjectionBacklog
              rendered <- metrics.renderedMetrics
              _ <- IO {
                assertEquals(after.pendingKeys, 0L)
                assert(projected.flatten.exists(_.contains("longitude")))
                assert(projected.flatten.exists(_.contains("tripReference")))
                assert(projected.flatten.exists(_.contains("Stop disruption")))
                assert(projected.flatten.exists(_.contains("sourceReceivedAt")))
                assert(
                  rendered.contains(
                    "toolycity_realtime_events_total{family=\"vehicle\",outcome=\"applied\"} 1"
                  )
                )
                assert(
                  rendered.contains(
                    "toolycity_realtime_events_total{family=\"trip_update\",outcome=\"consumed\"} 1"
                  )
                )
                assert(
                  rendered.contains(
                    "toolycity_realtime_projection_operations_total{outcome=\"failed\"} 1"
                  )
                )
                def projectionCount(outcome: String): Long =
                  val prefix =
                    s"toolycity_realtime_projection_operations_total{outcome=\"$outcome\"} "
                  rendered.linesIterator
                    .collectFirst {
                      case line if line.startsWith(prefix) =>
                        line.substring(prefix.length).toLong
                    }
                    .getOrElse(0L)
                assert(projectionCount("reconciled") >= 1L)
                assert(
                  projectionCount("projected") +
                    projectionCount("reconciled") +
                    projectionCount("superseded") >= 3L
                )
                assert(
                  rendered.contains("toolycity_kafka_consumer_offset_gap 0")
                )
              }
            yield ()
          }
        }
      }
    }
  }

  test("reports a committed Kafka offset outside the retained window") {
    IntegrationServices.kafka.use { kafka =>
      withDatabase { database =>
        val now = Instant
          .now()
          .truncatedTo(
            java.time.temporal.ChronoUnit.MICROS
          )
        val snapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
          now.minusSeconds(30L),
          now
        )
        val logger =
          Slf4jLogger.getLoggerFromName[IO]("toolycity-offset-gap-test")
        val bootstrap = kafka.getBootstrapServers

        for
          _ <- toolycity.KafkaTopicLifecycle.initializeTopics(bootstrap)
          metrics <- IntegrationServices.runtimeMetrics
          published <- RealtimeEventPublisher
            .resource(
              bootstrap,
              RealtimeSnapshotAdmission.fromCatalog(database.catalog),
              RealtimeKafkaStorageAdmission.fixedTopicBudget
            )
            .use(_.publish(snapshot))
          _ <- RealtimeEventConsumer
            .resource(bootstrap, database, logger, Some(metrics))
            .use { _ =>
              awaitCounts(database, 1L) *> awaitMetric(
                metrics,
                "toolycity_realtime_events_total{family=\"vehicle\",outcome=\"applied\"} 1"
              )
            }
          offsets <- IO.blocking {
            val partition = new TopicPartition(
              RealtimeEventConsumer.VehicleTopic,
              published.events.head.acknowledgement.partition
            )
            val properties = new Properties()
            properties.put("bootstrap.servers", bootstrap)
            Using.resource(AdminClient.create(properties)) { admin =>
              val staleOffset = new java.util.HashMap[
                TopicPartition,
                OffsetAndMetadata
              ]()
              staleOffset.put(partition, new OffsetAndMetadata(0L))
              admin
                .alterConsumerGroupOffsets(
                  "toolycity-realtime-consumer-v1",
                  staleOffset
                )
                .all()
                .get(10L, TimeUnit.SECONDS)
              val deletedRecords = new java.util.HashMap[
                TopicPartition,
                RecordsToDelete
              ]()
              deletedRecords.put(partition, RecordsToDelete.beforeOffset(1L))
              admin
                .deleteRecords(deletedRecords)
                .all()
                .get(10L, TimeUnit.SECONDS)
              val earliestRequest = new java.util.HashMap[
                TopicPartition,
                OffsetSpec
              ]()
              earliestRequest.put(partition, OffsetSpec.earliest())
              val earliest = admin
                .listOffsets(earliestRequest)
                .all()
                .get(10L, TimeUnit.SECONDS)
                .get(partition)
                .offset()
              val committed = admin
                .listConsumerGroupOffsets("toolycity-realtime-consumer-v1")
                .partitionsToOffsetAndMetadata()
                .get(10L, TimeUnit.SECONDS)
                .get(partition)
                .offset()
              earliest -> committed
            }
          }
          _ <- IO(assertEquals(offsets, (1L, 0L)))
          _ <- RealtimeEventConsumer
            .resource(bootstrap, database, logger, Some(metrics))
            .use { consumer =>
              for
                _ <- awaitOffsetGap(consumer, metrics)
                healthy <- consumer.healthy
                rendered <- metrics.renderedMetrics
                _ <- IO {
                  assertEquals(healthy, false)
                  assert(
                    rendered.contains("toolycity_kafka_consumer_offset_gap 1")
                  )
                  assert(
                    rendered.contains(
                      "toolycity_kafka_consumer_offset_gaps_total 1"
                    )
                  )
                }
              yield ()
            }
        yield ()
      }
    }
  }
