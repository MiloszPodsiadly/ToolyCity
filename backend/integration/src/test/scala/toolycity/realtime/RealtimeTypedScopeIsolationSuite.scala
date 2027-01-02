package toolycity.realtime

import cats.effect.IO
import java.time.Instant
import munit.CatsEffectSuite
import toolycity.{Database, IntegrationServices}
import toolycity.domain.*
import toolycity.persistence.*

final class RealtimeTypedScopeIsolationSuite extends CatsEffectSuite:
  private def right[A](value: Either[?, A]): A =
    value.fold(error => fail(error.toString), result => result)

  private def eventFor(snapshot: FeedSnapshot[?]): RealtimeEventV1 =
    RealtimeEventV1
      .fromSnapshot(snapshot)
      .fold(
        rejection => throw new IllegalArgumentException(rejection.toString),
        _.head
      )

  private def identity(
      event: RealtimeEventV1,
      appendedAt: Instant,
      offset: Long
  ): RealtimeEventIdentity =
    RealtimeEventIdentity(
      event.eventId,
      event.logicalMeasurementId,
      event.logicalEvidenceFingerprint,
      RealtimeBrokerPosition(
        RealtimeEventConsumer.ServiceAlertTopic,
        0,
        offset,
        Some(appendedAt)
      )
    )

  private def withDatabase[A](use: Database => IO[A]): IO[A] =
    IntegrationServices.postgres.use { fixture =>
      for
        _ <- IntegrationServices.migrate(fixture)
        result <- Database.resource(fixture.database).use { database =>
          database.catalog
            .registerProviderMetadata(RealtimePublisherFixtures.metadata) *>
            use(database)
        }
      yield result
    }

  test(
    "typed alert rows share the identity-scope key across regional network and mode scopes"
  ) {
    val now = Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)
    val regionA = right(RegionId.from("typed-alert-region-a"))
    val regionB = right(RegionId.from("typed-alert-region-b"))
    val networkA = right(NetworkId.from("typed-alert-network-a"))
    val networkB = right(NetworkId.from("typed-alert-network-b"))
    val scopeA = RealtimePublisherFixtures.alertScope(regionA, networkA, None)
    val scopeB = RealtimePublisherFixtures.alertScope(
      regionB,
      networkB,
      Some(TransportMode.Bus)
    )
    val snapshotA = RealtimePublisherFixtures.alertSnapshotForScopeAt(
      scopeA,
      now.minusSeconds(2L),
      now.minusSeconds(1L),
      text = "Region A alert"
    )
    val snapshotB = RealtimePublisherFixtures.alertSnapshotForScopeAt(
      scopeB,
      now,
      now.plusSeconds(1L),
      text = "Region B alert"
    )
    val restoredSnapshotA = RealtimePublisherFixtures.alertSnapshotForScopeAt(
      scopeA,
      now.plusSeconds(2L),
      now.plusSeconds(3L),
      text = "Region A restored alert"
    )
    val regionAValue = right(Region.from(regionA, Some("Region A")))
    val regionBValue = right(Region.from(regionB, Some("Region B")))
    val networkAValue = right(Network.from(networkA, Some("Network A")))
    val networkBValue = right(Network.from(networkB, Some("Network B")))

    assertNotEquals(scopeA, scopeB)
    assertEquals(scopeA.feedId, scopeB.feedId)
    assertEquals(scopeA.datasetId, scopeB.datasetId)
    assertEquals(scopeA.identityNamespace, scopeB.identityNamespace)

    withDatabase { database =>
      for
        _ <- database.catalog.putRegion(regionAValue)
        _ <- database.catalog.putRegion(regionBValue)
        _ <- database.catalog.putNetwork(networkAValue)
        _ <- database.catalog.putNetwork(networkBValue)
        first <- database.realtime.processServiceAlertEvent(
          snapshotA,
          identity(eventFor(snapshotA), now.minusSeconds(1L), 90L)
        )
        second <- database.realtime.processServiceAlertEvent(
          snapshotB,
          identity(eventFor(snapshotB), now.plusSeconds(1L), 91L)
        )
        readA <- database.realtime.readTypedCurrentSnapshotPage(
          scopeA,
          None,
          10
        )
        readB <- database.realtime.readTypedCurrentSnapshotPage(
          scopeB,
          None,
          10
        )
        restored <- database.realtime.processServiceAlertEvent(
          restoredSnapshotA,
          identity(eventFor(restoredSnapshotA), now.plusSeconds(3L), 92L)
        )
        restoredA <- database.realtime.readTypedCurrentSnapshotPage(
          scopeA,
          None,
          10
        )
        staleB <- database.realtime.readTypedCurrentSnapshotPage(
          scopeB,
          None,
          10
        )
        _ <- IO {
          assert(first.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot])
          assert(second.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot])
          assert(
            restored.isInstanceOf[RealtimeProcessingOutcome.AppliedSnapshot]
          )
          assertEquals(readA.values.size, 1)
          assertEquals(readB.values.size, 1)
          assert(readA.feedState.exists(_.scopeAmbiguous))
          assert(readB.feedState.exists(!_.scopeAmbiguous))
          assert(readA.values.head.payload.contains("Region B alert"))
          assert(readB.values.head.payload.contains("Region B alert"))
          assert(!readA.values.head.payload.contains("Region A alert"))
          assert(restoredA.feedState.exists(!_.scopeAmbiguous))
          assert(staleB.feedState.exists(_.scopeAmbiguous))
          assert(
            restoredA.values.head.payload.contains("Region A restored alert")
          )
          assert(staleB.values.head.payload.contains("Region A restored alert"))
        }
      yield ()
    }
  }
