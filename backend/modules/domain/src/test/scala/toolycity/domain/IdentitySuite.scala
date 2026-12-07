package toolycity.domain

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll
import scala.compiletime.testing.typeChecks

final class IdentitySuite extends ScalaCheckSuite:
  private val safeIdentifier: Gen[String] =
    val first = Gen.oneOf(
      ('a' to 'z') ++ ('A' to 'Z') ++ ('0' to '9') ++ Seq('Ż', '中', '-', '_',
        ':')
    )
    val rest = Gen.listOf(
      Gen.oneOf(
        ('a' to 'z') ++ ('0' to '9') ++ Seq('Ż', 'ø', '中', ' ', '.', '-', '_',
          '/', ':')
      )
    )
    for
      initial <- first
      suffix <- rest
    yield (initial :: suffix).mkString

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def provider(value: String): ProviderId = right(
    ProviderId.from(value)
  )

  private def dataset(providerValue: String, datasetValue: String): DatasetId =
    right(DatasetId.from(provider(providerValue), datasetValue))

  test(
    "platform identifiers reject empty, whitespace-only and control-character values"
  ) {
    assertEquals(
      RegionId.from(""),
      Left(InvalidIdentifier("region id", IdentifierProblem.Empty))
    )
    assertEquals(
      CityId.from(" \t"),
      Left(InvalidIdentifier("city id", IdentifierProblem.WhitespaceOnly))
    )

    val invalid = RouteId.from(
      SourceNamespace.forDataset(dataset("provider-a", "static-a")),
      "line\nsecret"
    )
    assertEquals(
      invalid,
      Left(
        InvalidIdentifier(
          "route id",
          IdentifierProblem.ContainsControlCharacter
        )
      )
    )
    assert(!invalid.swap.toOption.get.message.contains("secret"))
    assertEquals(
      ProviderId.from(null),
      Left(InvalidIdentifier("provider id", IdentifierProblem.Empty))
    )
  }

  test("scoped identifiers reject missing providers and namespaces") {
    val nullProvider = null.asInstanceOf[ProviderId]
    val nullDataset = null.asInstanceOf[DatasetId]

    assert(DatasetId.from(nullProvider, "dataset").isLeft)
    assert(IdentityAuthorityId.from(nullProvider, "authority").isLeft)
    assert(FeedId.from(nullProvider, "feed").isLeft)
    assert(ScheduleVersionId.from(nullDataset, "version").isLeft)
    assert(AgencyId.from(null, "agency").isLeft)
    assert(RouteId.from(null, "route").isLeft)
    assert(ScopedSourceId.from[EntityKind.Stop](null, "stop", "Stop").isLeft)
    assertEquals(
      InconsistentReference("provider feed").message,
      "provider feed is inconsistent with its declared context"
    )
  }

  test(
    "source identifiers preserve leading zeroes, case, punctuation and Unicode"
  ) {
    val namespace =
      SourceNamespace.forDataset(dataset("provider-Ż", "static:2026/A"))
    val raw = "00Ab-Ż中:/"

    assertEquals(right(RouteId.from(namespace, raw)).value, raw)
    assertEquals(right(StopId.from(namespace, raw)).value, raw)
    val route: Any = right(RouteId.from(namespace, raw))
    val trip: Any = right(TripId.from(namespace, raw))
    assertNotEquals(route, trip)
  }

  test(
    "source identifiers remain distinct across provider and dataset scopes"
  ) {
    val krakowStatic =
      SourceNamespace.forDataset(dataset("test-krakow-provider", "static-main"))
    val krakowRealtime = SourceNamespace.forDataset(
      dataset("test-krakow-provider", "realtime-positions")
    )
    val otherProvider =
      SourceNamespace.forDataset(dataset("test-warsaw-provider", "static-main"))

    assertNotEquals(
      right(RouteId.from(krakowStatic, "001")),
      right(RouteId.from(krakowRealtime, "001"))
    )
    assertNotEquals(
      right(RouteId.from(krakowStatic, "001")),
      right(RouteId.from(otherProvider, "001"))
    )
  }

  test(
    "declared stable identity authority keeps vehicle identity independent of feed"
  ) {
    val providerId = provider("test-warsaw-provider")
    val authorityId =
      right(IdentityAuthorityId.from(providerId, "fleet-reference"))
    val namespace = SourceNamespace.forIdentityAuthority(authorityId)
    val fleetReference = "000741"
    val positionsFeed = right(FeedId.from(providerId, "positions"))
    val combinedFeed = right(FeedId.from(providerId, "combined"))

    assertNotEquals(positionsFeed, combinedFeed)
    assertEquals(
      right(VehicleId.from(namespace, fleetReference)),
      right(VehicleId.from(namespace, fleetReference))
    )
    assertEquals(
      right(VehicleId.from(namespace, fleetReference)).value,
      fleetReference
    )
  }

  test(
    "structured namespaces avoid separator collisions and version IDs stay dataset-scoped"
  ) {
    val left = dataset("provider:a", "dataset")
    val rightSide = dataset("provider", "a:dataset")
    val versionLeft = right(ScheduleVersionId.from(left, "v1"))
    val versionRight = right(ScheduleVersionId.from(rightSide, "v1"))

    assertNotEquals(left, rightSide)
    assertNotEquals(versionLeft, versionRight)
    assertNotEquals(
      right(FeedId.from(provider("provider:a"), "001")),
      right(FeedId.from(provider("provider"), "001"))
    )
  }

  property(
    "valid provider-local identifiers round-trip without normalization"
  ) {
    forAll(safeIdentifier) { raw =>
      val namespace = SourceNamespace.forDataset(
        dataset("property-provider", "property-dataset")
      )
      assertEquals(right(AgencyId.from(namespace, raw)).value, raw)
      assertEquals(right(OperatorId.from(namespace, raw)).value, raw)
      assertEquals(right(RouteId.from(namespace, raw)).value, raw)
      assertEquals(right(StopId.from(namespace, raw)).value, raw)
      assertEquals(right(StopAreaId.from(namespace, raw)).value, raw)
      assertEquals(right(TripId.from(namespace, raw)).value, raw)
      assertEquals(right(VehicleId.from(namespace, raw)).value, raw)
      assertEquals(right(ServiceId.from(namespace, raw)).value, raw)
      assertEquals(right(ShapeId.from(namespace, raw)).value, raw)
      assertEquals(right(AlertId.from(namespace, raw)).value, raw)
    }
  }

  property("equal scoped identifiers have equal values and hashes") {
    forAll(safeIdentifier) { raw =>
      val namespace = SourceNamespace.forDataset(
        dataset("property-provider", "property-dataset")
      )
      val first = right(RouteId.from(namespace, raw))
      val second = right(RouteId.from(namespace, raw))
      assertEquals(first, second)
      assertEquals(first.hashCode(), second.hashCode())
    }
  }

  property("provider and dataset scope isolate the same local identifier") {
    forAll(safeIdentifier, safeIdentifier) { (providerValue, datasetValue) =>
      val localId = "001"
      val base = right(
        RouteId.from(
          SourceNamespace.forDataset(dataset(providerValue, datasetValue)),
          localId
        )
      )
      val anotherDataset = right(
        RouteId.from(
          SourceNamespace.forDataset(
            dataset(providerValue, s"$datasetValue-different")
          ),
          localId
        )
      )
      val anotherProvider = right(
        RouteId.from(
          SourceNamespace.forDataset(
            dataset(s"$providerValue-different", datasetValue)
          ),
          localId
        )
      )
      assertNotEquals(base, anotherDataset)
      assertNotEquals(base, anotherProvider)
    }
  }

  test("route IDs cannot be assigned to trip IDs") {
    assert(!typeChecks("""
      import toolycity.domain.*
      val route: RouteId = ???
      val trip: TripId = route
    """))
  }
