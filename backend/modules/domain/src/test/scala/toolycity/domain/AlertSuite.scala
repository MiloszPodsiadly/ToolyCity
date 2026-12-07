package toolycity.domain

import java.time.Instant
import munit.FunSuite

final class AlertSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private val providerId = right(ProviderId.from("alert-test-provider"))
  private val datasetId = right(
    DatasetId.from(providerId, "alert-test-dataset")
  )
  private val namespace = SourceNamespace.forDataset(datasetId)
  private val feedId = right(FeedId.from(providerId, "alerts-feed"))
  private val source = right(
    RealtimeSourceContext.from(datasetId, namespace, feedId)
  )
  private val metadata = right(
    ObservationMetadata.from(
      source,
      ObservationIdentityEvidence.NoStableId,
      None,
      None,
      None,
      Instant.parse("2026-12-07T10:00:00Z")
    )
  )

  test(
    "service alert retains independent selectors and source-defined cause/effect"
  ) {
    val alertId = right(AlertId.from(namespace, "alert-001"))
    val networkId = right(NetworkId.from("test-network"))
    val routeId = right(RouteId.from(namespace, "route-01"))
    val stopId = right(StopId.from(namespace, "stop-01"))
    val firstSelector = right(
      AlertSelector.from(
        Vector(AlertTarget.Network(networkId), AlertTarget.Route(routeId))
      )
    )
    val secondSelector =
      right(AlertSelector.from(Vector(AlertTarget.Stop(stopId))))
    val start = Instant.parse("2026-12-07T08:00:00Z")
    val period = right(AlertActivePeriod.from(Some(start), None))
    val text =
      right(LocalizedText.from(Some("pl"), "Komunikat źródłowy\nDruga linia"))
    val alert = right(
      ServiceAlert.from(
        metadata,
        Some(alertId),
        Vector(period),
        Vector(text),
        Some(AlertCause.Other("provider-cause-9")),
        Some(AlertEffect.Unknown),
        Some(Vector(firstSelector, secondSelector))
      )
    )

    assertEquals(alert.activePeriods.head.start, Some(start))
    assertEquals(alert.activePeriods.head.end, None)
    assertEquals(alert.text.head.language, Some("pl"))
    assertEquals(alert.text.head.value, "Komunikat źródłowy\nDruga linia")
    assertEquals(alert.selectors.map(_.map(_.targets.size)), Some(Vector(2, 1)))
    assertEquals(alert.cause, Some(AlertCause.Other("provider-cause-9")))
    assertEquals(alert.effect, Some(AlertEffect.Unknown))
    assertEquals(alert.metadata.source, source)
    assertEquals(alert.metadata.observedAt, None)
    assertEquals(alert.metadata.publishedAt, None)
    assertEquals(alert.metadata.receivedAt, metadata.receivedAt)
  }

  test(
    "unknown alert coverage remains absent instead of gaining default values"
  ) {
    val alert = right(
      ServiceAlert.from(
        metadata,
        None,
        Vector.empty,
        Vector.empty,
        None,
        None,
        None
      )
    )

    assertEquals(alert.id, None)
    assertEquals(alert.activePeriods, Vector.empty)
    assertEquals(alert.text, Vector.empty)
    assertEquals(alert.cause, None)
    assertEquals(alert.effect, None)
    assertEquals(alert.selectors, None)
  }

  test("active periods and selectors reject malformed values") {
    val earlier = Instant.parse("2026-12-07T08:00:00Z")
    val later = Instant.parse("2026-12-07T09:00:00Z")
    assert(AlertActivePeriod.from(Some(later), Some(earlier)).isLeft)
    assert(AlertSelector.from(Vector.empty).isLeft)
    assert(AlertSelector.from(Vector(null)).isLeft)
    assert(LocalizedText.from(None, " \t ").isLeft)

    val otherProvider = right(ProviderId.from("another-alert-provider"))
    val otherDataset =
      right(DatasetId.from(otherProvider, "other-alert-dataset"))
    val foreignRoute =
      right(RouteId.from(SourceNamespace.forDataset(otherDataset), "route-01"))
    val selector =
      right(AlertSelector.from(Vector(AlertTarget.Route(foreignRoute))))
    assert(
      ServiceAlert
        .from(
          metadata,
          None,
          Vector.empty,
          Vector.empty,
          None,
          None,
          Some(Vector(selector))
        )
        .isLeft
    )
    assert(
      ServiceAlert
        .from(
          metadata,
          None,
          Vector.empty,
          Vector.empty,
          None,
          None,
          Some(null)
        )
        .isLeft
    )
    assert(
      ServiceAlert
        .from(
          metadata,
          None,
          Vector.empty,
          Vector.empty,
          None,
          None,
          Some(Vector.empty)
        )
        .isLeft
    )
    assert(
      ServiceAlert
        .from(
          metadata,
          None,
          Vector.empty,
          Vector.empty,
          None,
          None,
          Some(Vector(null))
        )
        .isLeft
    )
    assert(
      ServiceAlert
        .from(
          metadata,
          None,
          Vector.empty,
          Vector.empty,
          Some(AlertCause.Other(null)),
          None,
          None
        )
        .isLeft
    )
  }
