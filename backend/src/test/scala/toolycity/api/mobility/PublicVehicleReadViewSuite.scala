package toolycity.api.mobility

import cats.effect.{Deferred, IO}
import cats.syntax.all.*
import fs2.concurrent.SignallingRef
import java.time.Instant
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.persistence.LatestVehiclePosition

final class PublicVehicleReadViewSuite extends CatsEffectSuite:
  private def right[A](value: Either[?, A]): A =
    value.fold(error => fail(error.toString), identity)

  test(
    "501-row generation serves a complete small viewport and detail lookup"
  ) {
    val provider = right(ProviderId.from("view-provider"))
    val dataset = right(DatasetId.from(provider, "positions"))
    val entries = (0 until 501).toVector.map { index =>
      val vehicleId = right(VehicleId.from(dataset, s"vehicle-$index"))
      val publicId = right(PublicVehicleId.encode(vehicleId))
      val longitude =
        if index < 2 then 21.01 + index * 0.01 else 22.0 + index * 0.001
      val vehicle = ApiVehicle(
        publicId,
        "warsaw",
        "view-network",
        vehicleId.value,
        ApiMobilitySource(
          provider.value,
          dataset.value,
          "positions",
          "dataset",
          dataset.value,
          Some("Public transport operator")
        ),
        ApiCoordinate(longitude, 52.05),
        "2026-12-30T10:00:00Z",
        "2026-12-30T10:00:01Z",
        None,
        "observed"
      )
      PublicVehicleReadEntry(
        vehicle,
        Instant.parse("2026-12-30T10:00:01Z"),
        s"fingerprint-$index"
      )
    }
    val generation = makeGeneration(entries)

    val selected = generation.inViewport(21.0, 52.0, 21.1, 52.1, 2)

    assertEquals(entries.size, 501)
    assertEquals(
      selected.map(_.map(_.vehicle.id)),
      Right(entries.take(2).map(_.vehicle.id).sorted)
    )
    assertEquals(
      generation.byPublicId.get(entries.head.vehicle.id).map(_.vehicle),
      Some(entries.head.vehicle)
    )
    assertEquals(
      generation.inViewport(21.0, 52.0, 21.1, 52.1, 1),
      Left(())
    )
  }

  test(
    "viewport selection keeps inclusive cell boundaries and stable identity order"
  ) {
    val first = entry("provider-one", "same-native-id", 21.0, 52.0)
    val second = entry("provider-two", "same-native-id", 21.1, 52.1)
    val outside = entry("provider-one", "outside", 21.1001, 52.1)
    val generation = makeGeneration(Vector(second, outside, first))

    val selected = right(generation.inViewport(21.0, 52.0, 21.1, 52.1, 2))

    assertEquals(selected.map(_.vehicle.id), selected.map(_.vehicle.id).sorted)
    assertEquals(selected.size, 2)
    assertNotEquals(first.vehicle.id, second.vehicle.id)
    assert(selected.exists(_ eq first))
    assert(selected.exists(_ eq second))
    assert(!selected.exists(_ eq outside))
  }

  test("five regional generations retain the bounded skewed population") {
    val counts = Vector(
      "warsaw" -> 3000,
      "krakow" -> 1500,
      "gdansk" -> 1000,
      "poznan" -> 1000,
      "gzm" -> 1500
    )
    val generations = counts.map { (region, count) =>
      val values = (0 until count).toVector.map(index =>
        entry(
          s"provider-$region",
          s"vehicle-$index",
          20.0 + (index % 100) * 0.001,
          52.0 + (index % 100) * 0.001,
          region
        )
      )
      region -> makeGeneration(values)
    }

    assertEquals(
      generations.map(_._2.entries.size),
      Vector(3000, 1500, 1000, 1000, 1500)
    )
    assertEquals(
      generations.map(_._2.entries.map(_.vehicle.id).distinct.size),
      Vector(3000, 1500, 1000, 1000, 1500)
    )
    assert(
      generations.forall(_._2.inViewport(20.0, 52.0, 20.1, 52.1, 99).isLeft)
    )
  }

  test(
    "unchanged source evidence reuses prepared DTOs without revision mapping"
  ) {
    val prepared = entry("provider-reuse", "vehicle", 21.0, 52.0)
    val provider = right(ProviderId.from("provider-reuse"))
    val dataset = right(DatasetId.from(provider, "positions"))
    val feed = right(FeedId.from(provider, "vehicle-feed"))
    val vehicleId = right(VehicleId.from(dataset, "vehicle"))
    val position = right(
      GeoPosition.from(52.0, 21.0).toEither.left.map(_.head)
    )
    val observedAt = Instant.parse("2026-12-30T10:00:00Z")
    val receivedAt = Instant.parse("2026-12-30T10:00:01Z")
    val source = LatestVehiclePosition(
      vehicleId,
      position,
      observedAt,
      receivedAt,
      None,
      PositionEvidence.Observed,
      dataset,
      feed,
      Some(right(RegionId.from("warsaw"))),
      Some(right(NetworkId.from("network-warsaw")))
    )
    val generation = makeGeneration(Vector(prepared)).copy(
      scopeGeneration = 7L,
      sourcePositions = Vector(source)
    )

    val reused = PublicVehicleReadView.reusableEntries(
      Some(generation),
      7L,
      Vector.empty,
      Vector(source)
    )
    val changedSource = source.copy(observedAt = observedAt.plusSeconds(1))

    val publicId = right(PublicVehicleId.encode(vehicleId))
    assert(reused.get(publicId).exists(_ eq prepared))
    assertEquals(
      PublicVehicleReadView.reusableEntries(
        Some(generation),
        8L,
        Vector.empty,
        Vector(source)
      ),
      Map.empty
    )
    assertEquals(
      PublicVehicleReadView.reusableEntries(
        Some(generation),
        7L,
        Vector.empty,
        Vector(changedSource)
      ),
      Map.empty
    )
  }

  test("quiet and empty regions lose readiness after the evidence age") {
    assert(PublicVehicleReadView.validationIsFresh(10.seconds, 15.seconds))
    assert(
      !PublicVehicleReadView.validationIsFresh(
        10.seconds,
        15.seconds + 1.nanosecond
      )
    )
  }

  test(
    "generation refresh reuses unchanged entries and rebuilds only changed IDs"
  ) {
    val provider = right(ProviderId.from("provider-incremental"))
    val dataset = right(DatasetId.from(provider, "positions"))
    val feed = right(FeedId.from(provider, "vehicle-feed"))
    val region = right(RegionId.from("warsaw"))
    val network = right(NetworkId.from("network-warsaw"))
    val point = right(GeoPosition.from(52.0, 21.0).toEither.left.map(_.head))
    val observedAt = Instant.parse("2026-12-30T10:00:00Z")
    val receivedAt = observedAt.plusSeconds(1L)
    val source = LatestVehiclePosition(
      right(VehicleId.from(dataset, "unchanged")),
      point,
      observedAt,
      receivedAt,
      None,
      PositionEvidence.Observed,
      dataset,
      feed,
      Some(region),
      Some(network)
    )
    val changed = source.copy(
      vehicleId = right(VehicleId.from(dataset, "changed"))
    )
    val added = source.copy(
      vehicleId = right(VehicleId.from(dataset, "added"))
    )
    val unchangedEntry = entry("provider-incremental", "unchanged", 21.0, 52.0)
    val changedEntry = entry("provider-incremental", "changed", 21.0, 52.0)
    val previous = makeGeneration(Vector(unchangedEntry, changedEntry)).copy(
      scopeGeneration = 9L,
      sourcePositions = Vector(source, changed)
    )
    val changedNow = changed.copy(observedAt = observedAt.plusSeconds(2L))
    val reusable = PublicVehicleReadView.reusableEntries(
      Some(previous),
      9L,
      Vector.empty,
      Vector(source, changedNow, added)
    )

    assertEquals(reusable.keySet, Set(unchangedEntry.vehicle.id))
    assert(reusable(unchangedEntry.vehicle.id) eq unchangedEntry)
    assert(!reusable.contains(changedEntry.vehicle.id))
    assert(!reusable.contains(right(PublicVehicleId.encode(added.vehicleId))))
  }

  test("expired vehicle entries are removed individually at the exact TTL") {
    val expired = entry("provider-expiry", "expired", 21.0, 52.0).copy(
      receivedAt = Instant.parse("2026-12-30T10:00:00Z")
    )
    val current = entry("provider-expiry", "current", 21.1, 52.1).copy(
      receivedAt = Instant.parse("2026-12-30T10:00:01Z")
    )
    val initial = makeGeneration(Vector(expired, current))
    val atBoundary = Instant.parse("2026-12-30T10:05:00Z")

    val afterExpiry = PublicVehicleReadView
      .withoutExpiredEntries(initial, atBoundary)
      .getOrElse(fail("expired vehicle was not removed at the TTL boundary"))

    assertEquals(afterExpiry.revision, initial.revision + 1L)
    assertEquals(
      afterExpiry.entries.map(_.vehicle.id),
      Vector(current.vehicle.id)
    )
    assertEquals(afterExpiry.byPublicId.keySet, Set(current.vehicle.id))
    assertEquals(
      afterExpiry.byCell.valuesIterator.flatten.toVector,
      Vector(current)
    )
    val initialSnapshot = ApiVehicleSnapshot(
      1,
      "warsaw",
      "bbox=20,50,22,54;limit=10",
      "cursor-before",
      initial.capturedAt.toString,
      complete = true,
      status = "available",
      Vector(expired.vehicle, current.vehicle)
    )
    val currentSnapshot = initialSnapshot.copy(
      snapshotCursor = "cursor-after",
      asOf = afterExpiry.capturedAt.toString,
      vehicles = Vector(current.vehicle)
    )
    val expiredDelta = PublicMobilityReader
      .vehicleDelta(
        "warsaw",
        initialSnapshot.snapshotCursor,
        initial.entries
          .map(entry => entry.vehicle.id -> entry.fingerprint)
          .toMap,
        currentSnapshot,
        afterExpiry
      )
      .getOrElse(fail("expiry did not produce an SSE membership delta"))

    assertEquals(expiredDelta.fromCursor, "cursor-before")
    assertEquals(expiredDelta.toCursor, "cursor-after")
    assertEquals(expiredDelta.upserts, Vector.empty)
    assertEquals(expiredDelta.removedVehicleIds, Vector(expired.vehicle.id))
    assertEquals(
      PublicMobilityReader.vehicleDelta(
        "warsaw",
        currentSnapshot.snapshotCursor,
        currentSnapshot.vehicles
          .map(vehicle =>
            vehicle.id -> afterExpiry.byPublicId(vehicle.id).fingerprint
          )
          .toMap,
        currentSnapshot,
        afterExpiry
      ),
      None
    )
  }

  test("region changes do not emit updates from unrelated regions") {
    val generation = makeGeneration(
      Vector(entry("provider-atomic", "vehicle", 21.0, 52.0))
    ).copy(epoch = "published-epoch", revision = 1L)
    for
      warsaw <- SignallingRef[IO, PublicVehicleRegionState](
        PublicVehicleRegionState(PublicVehicleRegionStatus.Starting, 0L, None)
      )
      krakow <- SignallingRef[IO, PublicVehicleRegionState](
        PublicVehicleRegionState(PublicVehicleRegionStatus.Starting, 0L, None)
      )
      subscribed <- Deferred[IO, Unit]
      warsawId = right(RegionId.from("warsaw"))
      changes = PublicVehicleReadView
        .regionChanges(Map("warsaw" -> warsaw, "krakow" -> krakow), warsawId)
        .evalTap(_ => subscribed.complete(()).void)
        .take(2)
        .compile
        .toVector
      fiber <- changes.start
      _ <- subscribed.get
      _ <- krakow.set(
        PublicVehicleRegionState(PublicVehicleRegionStatus.Available, 1L, None)
      )
      _ <- warsaw.set(
        PublicVehicleRegionState(
          PublicVehicleRegionStatus.Available,
          1L,
          Some(generation),
          Some(20.seconds)
        )
      )
      observed <- fiber.joinWithNever
    yield
      assertEquals(
        observed.map(_.status),
        Vector(
          PublicVehicleRegionStatus.Starting,
          PublicVehicleRegionStatus.Available
        )
      )
      assertEquals(observed.map(_.revision), Vector(0L, 1L))
      assertEquals(observed(1).generation.map(_.epoch), Some("published-epoch"))
      assertEquals(observed(1).validatedAt, Some(20.seconds))
  }

  private def entry(
      providerValue: String,
      nativeId: String,
      longitude: Double,
      latitude: Double,
      region: String = "warsaw"
  ): PublicVehicleReadEntry =
    val provider = right(ProviderId.from(providerValue))
    val dataset = right(DatasetId.from(provider, "positions"))
    val vehicleId = right(VehicleId.from(dataset, nativeId))
    val publicId = right(PublicVehicleId.encode(vehicleId))
    PublicVehicleReadEntry(
      ApiVehicle(
        publicId,
        region,
        s"network-$region",
        nativeId,
        ApiMobilitySource(
          provider.value,
          dataset.value,
          "positions",
          "dataset",
          dataset.value,
          None
        ),
        ApiCoordinate(longitude, latitude),
        "2026-12-30T10:00:00Z",
        "2026-12-30T10:00:01Z",
        None,
        "observed"
      ),
      Instant.parse("2026-12-30T10:00:01Z"),
      s"$providerValue/$nativeId/$longitude/$latitude"
    )

  private def makeGeneration(
      entries: Vector[PublicVehicleReadEntry]
  ): PublicVehicleRegionGeneration =
    val ordered = entries.sortBy(_.vehicle.id)
    PublicVehicleRegionGeneration(
      "test-epoch",
      1L,
      1L,
      Instant.parse("2026-12-30T10:00:02Z"),
      Vector.empty,
      ordered,
      ordered.map(value => value.vehicle.id -> value).toMap,
      ordered.groupBy(value =>
        PublicVehicleReadView.cell(
          value.vehicle.position.longitude,
          value.vehicle.position.latitude
        )
      )
    )
