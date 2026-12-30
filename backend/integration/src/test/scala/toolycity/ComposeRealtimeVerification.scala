package toolycity

import cats.effect.IO
import cats.syntax.all.*
import dev.profunktor.redis4cats.RedisCommands
import java.sql.{Connection, Timestamp}
import java.time.Instant
import java.time.temporal.ChronoUnit
import java.util.Properties
import java.util.UUID
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.admin.AdminClient
import org.apache.kafka.common.TopicPartition
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.realtime.{
  RealtimeEventPublisher,
  RealtimeEventV1,
  RealtimeKafkaStorageAdmission,
  RealtimePublisherFixtures,
  RealtimeSnapshotAdmission
}

/** Test-owned driver for the isolated, packaged Compose backend. */
private[toolycity] object ComposeRealtimeVerification:
  private val VehicleTopic = "toolycity.vehicle.observed.v1"
  private val ConsumerGroup = "toolycity-realtime-consumer-v1"
  private val RedisPayloadKeyPattern = "toolycity:realtime:v2:g*:*:value"

  private final case class Receipt(
      topic: String,
      partition: Int,
      offset: Long,
      outcome: String
  )

  private final case class ProjectionState(
      revision: Long,
      observations: Long,
      pendingIntents: Long
  )

  def verify(
      databaseConfig: DatabaseConfig,
      messaging: MessagingConfig
  ): IO[Unit] =
    val now = Instant.now().truncatedTo(ChronoUnit.MICROS)
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val vehicleId = s"compose-smoke-$suffix"
    val snapshot = RealtimePublisherFixtures.vehicleSnapshotAt(
      now.minusSeconds(1L),
      now,
      vehicleValue = vehicleId,
      entityValue = s"compose-entity-$suffix"
    )
    val event = RealtimeEventV1
      .fromSnapshot(snapshot)
      .fold(
        rejection =>
          throw new IllegalStateException(
            s"Compose smoke snapshot is invalid: $rejection"
          ),
        _.head
      )
    val providerId = RealtimePublisherFixtures.providerId.value
    val namespaceValue = RealtimePublisherFixtures.datasetId.value

    Database.resource(databaseConfig).use { database =>
      Cache.resource(messaging.cache).use { redis =>
        for
          _ <- database.catalog.registerProviderMetadata(
            RealtimePublisherFixtures.metadata
          )
          keysBefore <- redis.keys(RedisPayloadKeyPattern).map(_.toSet)
          publication <- RealtimeEventPublisher
            .resource(
              messaging.broker.toString,
              RealtimeSnapshotAdmission.fromCatalog(database.catalog),
              RealtimeKafkaStorageAdmission.fromStorageController(
                database.storageAdmission,
                messaging.topicReplicationFactor
              )
            )
            .use(_.publish(snapshot))
          published <- IO.fromEither(
            publication.events match
              case Vector(single) if single.eventId == event.eventId =>
                Right(single)
              case other =>
                Left(
                  new IllegalStateException(
                    s"Compose publisher acknowledged unexpected events: ${other.size}"
                  )
                )
          )
          acknowledgement = published.acknowledgement
          _ <- IO.raiseUnless(
            acknowledgement.topic == VehicleTopic &&
              acknowledgement.partition >= 0 && acknowledgement.offset >= 0L
          )(
            new IllegalStateException(
              "Compose publisher returned an invalid Kafka acknowledgement"
            )
          )
          receipts <- awaitValue("durable realtime receipt")(
            readReceipts(database, providerId, event.eventId)
              .map(rows => Option.when(rows.nonEmpty)(rows))
          )
          projection <- awaitValue("durable vehicle projection")(
            readProjectionState(
              database,
              providerId,
              namespaceValue,
              vehicleId,
              now
            ).map(_.filter(_.observations == 1L))
          )
          _ <- awaitValue("drained realtime projection intent")(
            readProjectionState(
              database,
              providerId,
              namespaceValue,
              vehicleId,
              now
            ).map(_.filter(_.pendingIntents == 0L))
          )
          committed <- awaitCommittedOffset(
            messaging.broker.toString,
            new TopicPartition(
              acknowledgement.topic,
              acknowledgement.partition
            ),
            acknowledgement.offset + 1L
          )
          redisProjection <- awaitRedisProjection(
            redis,
            keysBefore,
            vehicleId,
            projection.revision
          )
          _ <- IO {
            if receipts.size != 1 then
              throw new IllegalStateException(
                s"Compose event has ${receipts.size} durable receipts"
              )
            val receipt = receipts.head
            if receipt != Receipt(
                acknowledgement.topic,
                acknowledgement.partition,
                acknowledgement.offset,
                "applied"
              )
            then
              throw new IllegalStateException(
                "Compose durable receipt does not match the Kafka acknowledgement"
              )
            if committed < acknowledgement.offset + 1L then
              throw new IllegalStateException(
                "Compose consumer did not commit the acknowledged Kafka offset"
              )
            if redisProjection._1 != f"${projection.revision}%019d" ||
              !redisProjection._2.contains(vehicleId)
            then
              throw new IllegalStateException(
                "Compose Redis projection does not match the durable revision and vehicle"
              )
          }
          _ <- IO.println(
            "Packaged Compose Kafka acknowledgement, durable receipt, committed offset and revision-fenced Redis projection PASS"
          )
        yield ()
      }
    }

  private def readReceipts(
      database: Database,
      providerId: String,
      eventId: String
  ): IO[Vector[Receipt]] = database.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        """SELECT topic, partition_id, offset_value, outcome
          |FROM toolycity.realtime_event_receipt
          |WHERE provider_id = ? AND event_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setString(1, providerId)
      statement.setString(2, eventId)
      Using.resource(statement.executeQuery()) { result =>
        val receipts = Vector.newBuilder[Receipt]
        while result.next() do
          receipts += Receipt(
            result.getString(1),
            result.getInt(2),
            result.getLong(3),
            result.getString(4)
          )
        receipts.result()
      }
    }
  }

  private def readProjectionState(
      database: Database,
      providerId: String,
      namespaceValue: String,
      vehicleId: String,
      receivedAt: Instant
  ): IO[Option[ProjectionState]] = database.transaction { connection =>
    Using.resource(
      connection.prepareStatement(
        """SELECT state.projection_revision,
          |  (SELECT count(*) FROM toolycity.realtime_vehicle_observations AS observation
          |   WHERE observation.provider_id = state.provider_id
          |     AND observation.vehicle_namespace_kind = state.namespace_kind
          |     AND observation.vehicle_namespace_value = state.namespace_value
          |     AND observation.vehicle_id = state.vehicle_id
          |     AND observation.received_at = ?),
          |  (SELECT count(*) FROM toolycity.realtime_projection_intent AS intent
          |   WHERE intent.provider_id = state.provider_id
          |     AND intent.namespace_kind = state.namespace_kind
          |     AND intent.namespace_value = state.namespace_value
          |     AND intent.vehicle_id = state.vehicle_id)
          |FROM toolycity.realtime_latest_vehicle_state AS state
          |WHERE state.provider_id = ? AND state.namespace_kind = 'dataset'
          |  AND state.namespace_value = ? AND state.vehicle_id = ?""".stripMargin
      )
    ) { statement =>
      statement.setTimestamp(1, Timestamp.from(receivedAt))
      statement.setString(2, providerId)
      statement.setString(3, namespaceValue)
      statement.setString(4, vehicleId)
      Using.resource(statement.executeQuery()) { result =>
        Option.when(result.next())(
          ProjectionState(
            result.getLong(1),
            result.getLong(2),
            result.getLong(3)
          )
        )
      }
    }
  }

  private def awaitRedisProjection(
      redis: RedisCommands[IO, String, String],
      keysBefore: Set[String],
      vehicleId: String,
      expectedRevision: Long
  ): IO[(String, String)] =
    awaitValue("revision-fenced Redis observation") {
      redis.keys(RedisPayloadKeyPattern).flatMap { keys =>
        keys.filter(key =>
          key.endsWith(":value") && !keysBefore.contains(key)
        ) match
          case Nil             => IO.pure(None)
          case valueKey :: Nil =>
            val revisionKey = valueKey.stripSuffix("value") + "revision"
            (redis.get(revisionKey), redis.get(valueKey)).mapN {
              (revision, payload) =>
                Option.when(
                  revision.contains(f"$expectedRevision%019d") &&
                    payload.exists(_.contains(vehicleId))
                )((revision.get, payload.get))
            }
          case other =>
            IO.raiseError(
              new IllegalStateException(
                s"Compose event produced ${other.size} new Redis projection keys"
              )
            )
      }
    }

  private def awaitCommittedOffset(
      bootstrapServers: String,
      partition: TopicPartition,
      expectedNextOffset: Long
  ): IO[Long] = IO.blocking {
    val properties = new Properties()
    properties.put("bootstrap.servers", bootstrapServers)
    properties.put("request.timeout.ms", "5000")
    properties.put("default.api.timeout.ms", "5000")
    Using.resource(AdminClient.create(properties)) { admin =>
      val deadline = System.nanoTime() + 20.seconds.toNanos
      var committed = Option.empty[Long]
      while committed.forall(_ < expectedNextOffset) &&
        System.nanoTime() < deadline
      do
        val offsets = admin
          .listConsumerGroupOffsets(ConsumerGroup)
          .partitionsToOffsetAndMetadata()
          .get(5L, TimeUnit.SECONDS)
        committed = Option(offsets.get(partition)).map(_.offset())
        if committed.forall(_ < expectedNextOffset) then Thread.sleep(100L)
      committed
        .filter(_ >= expectedNextOffset)
        .getOrElse(
          throw new java.util.concurrent.TimeoutException(
            "Compose consumer did not commit the published offset"
          )
        )
    }
  }

  private def awaitValue[A](
      description: String,
      remainingAttempts: Int = 200
  )(read: => IO[Option[A]]): IO[A] =
    read.flatMap {
      case Some(value)                   => IO.pure(value)
      case None if remainingAttempts > 0 =>
        IO.sleep(100.millis) *>
          awaitValue(description, remainingAttempts - 1)(read)
      case None =>
        IO.raiseError(
          new java.util.concurrent.TimeoutException(
            s"Timed out waiting for $description"
          )
        )
    }
