package toolycity.api.mobility

import java.time.Instant

import cats.effect.{Deferred, IO, Ref}
import fs2.Stream
import io.circe.syntax.*
import munit.CatsEffectSuite
import toolycity.api.ApiProblemKind
import toolycity.domain.*

final class PublicMobilitySuite extends CatsEffectSuite:
  private def right[A](value: Either[?, A]): A =
    value.fold(error => fail(error.toString), identity)

  test("frequency departure windows use interval overlap semantics") {
    val from = Instant.parse("2026-12-30T08:30:00Z")
    val until = Instant.parse("2026-12-30T09:30:00Z")

    assert(
      PublicMobilityReader.departureWithinHorizon(
        Instant.parse("2026-12-30T08:00:00Z"),
        Some(Instant.parse("2026-12-30T09:00:00Z")),
        from,
        until
      )
    )
    assert(
      !PublicMobilityReader.departureWithinHorizon(
        Instant.parse("2026-12-30T08:00:00Z"),
        Some(from),
        from,
        until
      )
    )
    assert(
      PublicMobilityReader.departureWithinHorizon(
        until,
        Some(Instant.parse("2026-12-30T10:00:00Z")),
        from,
        until
      )
    )
    assert(
      !PublicMobilityReader.departureWithinHorizon(
        Instant.parse("2026-12-30T08:00:00Z"),
        None,
        from,
        until
      )
    )
  }

  test(
    "alert cursor progress keeps untouched sources and uses PostgreSQL order"
  ) {
    val previous = Map("source-a" -> "a9", "source-b" -> "b7")
    val next = PublicMobilityReader.advanceAlertAfter(
      previous,
      Vector("source-a" -> "b1", "source-a" -> "b2")
    )
    val supplementary = new String(Character.toChars(0x10000))

    assertEquals(next, Map("source-a" -> "b2", "source-b" -> "b7"))
    assert(
      PublicMobilityReader.compareDatabaseText(supplementary, "\uE000") > 0
    )
    assertEquals(
      PublicMobilityReader.alertSourceStatus(Vector("complete"), true, 0),
      "complete"
    )
    assertEquals(
      PublicMobilityReader.alertSourceStatus(Vector("complete"), false, 0),
      "complete_empty"
    )
    assertEquals(
      PublicMobilityReader.alertSourceStatus(Vector("partial"), false, 0),
      "partial"
    )
  }

  test("vehicle identifiers preserve provider and namespace identity") {
    val provider = right(ProviderId.from("provider-one"))
    val otherProvider = right(ProviderId.from("provider-two"))
    val dataset = right(DatasetId.from(provider, "feed"))
    val authority = right(IdentityAuthorityId.from(provider, "feed"))
    val otherDataset = right(DatasetId.from(otherProvider, "feed"))
    val ids = Vector(
      right(VehicleId.from(dataset, "vehicle-1")),
      right(VehicleId.from(authority, "vehicle-1")),
      right(VehicleId.from(otherDataset, "vehicle-1"))
    )

    val encoded = ids.map(id => right(PublicVehicleId.encode(id)))

    assertEquals(encoded.distinct.size, ids.size)
    assertEquals(encoded.map(PublicVehicleId.parse), ids.map(Right(_)))
    assert(PublicVehicleId.parse(encoded.head + "=").isLeft)
    assert(PublicVehicleId.parse("v1.!invalid").isLeft)
    assert(PublicVehicleId.parse("v1." + "a" * 513).isLeft)
    val oversizedVehicle = right(VehicleId.from(ids.head.namespace, "x" * 600))
    assert(PublicVehicleId.encode(oversizedVehicle).isLeft)
  }

  test("static identifiers are canonical and stable across schedule versions") {
    val provider = right(ProviderId.from("provider-one"))
    val otherProvider = right(ProviderId.from("provider-two"))
    val dataset = right(DatasetId.from(provider, "schedule"))
    val otherDataset = right(DatasetId.from(provider, "other-schedule"))
    val first = right(PublicStaticId.encode(provider, dataset, "stop-1"))
    val sameAcrossVersions =
      right(PublicStaticId.encode(provider, dataset, "stop-1"))
    val other = right(PublicStaticId.encode(provider, otherDataset, "stop-1"))
    val decoded = right(PublicStaticId.parse(first))

    assertEquals(first, sameAcrossVersions)
    assertNotEquals(first, other)
    assertEquals(decoded.providerId, provider)
    assertEquals(decoded.datasetId, dataset)
    assertEquals(decoded.stopId.value, "stop-1")
    assert(PublicStaticId.parse(first + "=").isLeft)
    assert(PublicStaticId.parse("s1.!invalid").isLeft)
    assert(PublicStaticId.parse("s1." + "a" * 513).isLeft)
    assert(PublicStaticId.encode(provider, dataset, "x" * 600).isLeft)
    assert(PublicStaticId.encode(otherProvider, dataset, "stop-1").isLeft)
  }

  test("SSE slot releases on canceled setup and transfers to body finalizer") {
    for
      releases <- Ref.of[IO, Int](0)
      setupEntered <- Deferred[IO, Unit]
      canceled <- PublicMobilityReader
        .withStreamSlot(
          IO.pure(true),
          releases.update(_ + 1),
          setupEntered.complete(()) *> IO.never[
            Either[ApiProblemKind, Stream[IO, Int]]
          ]
        )(identity)
        .start
      _ <- setupEntered.get
      _ <- canceled.cancel
      afterCanceledSetup <- releases.get
      prepared <- PublicMobilityReader.withStreamSlot(
        IO.pure(true),
        releases.update(_ + 1),
        IO.pure(Right(Stream.emit(1).covary[IO]))
      )(_.onFinalize(releases.update(_ + 1)))
      beforeBody <- releases.get
      emitted <- prepared.toOption.get.compile.toVector
      afterBody <- releases.get
      bodyStarted <- Deferred[IO, Unit]
      active <- PublicMobilityReader.withStreamSlot(
        IO.pure(true),
        releases.update(_ + 1),
        IO.pure(
          Right(
            Stream
              .eval(bodyStarted.complete(()) *> IO.never[Int])
              .covary[IO]
          )
        )
      )(_.onFinalize(releases.update(_ + 1)))
      bodyFiber <- active.toOption.get.compile.drain.start
      _ <- bodyStarted.get
      _ <- bodyFiber.cancel
      afterCanceledBody <- releases.get
      unavailable <- PublicMobilityReader.withStreamSlot(
        IO.pure(true),
        releases.update(_ + 1),
        IO.pure(Left(ApiProblemKind.EvidenceUnavailable))
      )(identity)
      afterUnavailable <- releases.get
      rejected <- PublicMobilityReader.withStreamSlot(
        IO.pure(false),
        releases.update(_ + 1),
        IO.pure(Right(Stream.emit(2).covary[IO]))
      )(_.onFinalize(releases.update(_ + 1)))
      afterRejected <- releases.get
    yield
      assertEquals(afterCanceledSetup, 1)
      assertEquals(beforeBody, 1)
      assertEquals(emitted, Vector(1))
      assertEquals(afterBody, 2)
      assertEquals(afterCanceledBody, 3)
      assertEquals(unavailable, Left(ApiProblemKind.EvidenceUnavailable))
      assertEquals(afterUnavailable, 4)
      assertEquals(rejected, Left(ApiProblemKind.RateLimited))
      assertEquals(afterRejected, 4)
  }

  test("viewport decoding enforces finite ordered WGS84 bounds and area caps") {
    val bounds = right(PublicSpatialRequest.viewport("20.9,52.1,21.1,52.3"))
    assertEquals(bounds.west.value, 20.9)
    assertEquals(bounds.south.value, 52.1)
    assertEquals(bounds.east.value, 21.1)
    assertEquals(bounds.north.value, 52.3)

    Vector(
      "20.9,52.1,21.1",
      "20.9,52.1,20.9,52.3",
      "21.1,52.1,20.9,52.3",
      "20.9,52.3,21.1,52.1",
      "NaN,52.1,21.1,52.3",
      "Infinity,52.1,21.1,52.3",
      "20.9,-91,21.1,52.3",
      "-180,-90,180,90",
      "20.9,52.1,21.1,52.3,"
    ).foreach(value =>
      assert(PublicSpatialRequest.viewport(value).isLeft, value)
    )
  }

  test(
    "nearby decoding keeps longitude and latitude distinct and bounds radius"
  ) {
    val (position, radius) =
      right(PublicSpatialRequest.nearby("21.0122", "52.2297", None))
    assertEquals(position.longitude.value, 21.0122)
    assertEquals(position.latitude.value, 52.2297)
    assertEquals(radius.metres, PublicSpatialRequest.DefaultNearbyRadiusMetres)

    val custom = right(PublicSpatialRequest.nearby("21", "52", Some("2500")))
    assertEquals(custom._2.metres, 2500.0)
    Vector(
      ("181", "52", None),
      ("21", "91", None),
      ("21", "52", Some("NaN")),
      ("21", "52", Some("Infinity")),
      ("21", "52", Some((NearbyRadius.maximumMetres + 1).toString))
    ).foreach { (longitude, latitude, radiusRaw) =>
      assert(PublicSpatialRequest.nearby(longitude, latitude, radiusRaw).isLeft)
    }
  }

  test("limits and cursors have bounded canonical request sizes") {
    assertEquals(
      PublicSpatialRequest.limit(None),
      Right(PublicSpatialRequest.DefaultLimit)
    )
    assertEquals(PublicSpatialRequest.limit(Some("1")), Right(1))
    assertEquals(PublicSpatialRequest.limit(Some("500")), Right(500))
    Vector("0", "-1", "501", "many", "1.5", "").foreach { value =>
      assert(PublicSpatialRequest.limit(Some(value)).isLeft)
    }

    assertEquals(PublicSpatialRequest.cursor(None), Right(None))
    assertEquals(
      PublicSpatialRequest.cursor(Some("c1.payload")),
      Right(Some("c1.payload"))
    )
    assert(PublicSpatialRequest.cursor(Some("x" * 8193)).isLeft)
    assert(PublicSpatialRequest.cursor(Some("")).isLeft)
    assertEquals(PublicSpatialRequest.streamLimit(None), Right(100))
    assertEquals(PublicSpatialRequest.streamLimit(Some("100")), Right(100))
    assert(PublicSpatialRequest.streamLimit(Some("101")).isLeft)
  }

  test(
    "vehicle snapshot reducer replaces views and applies exact scoped deltas"
  ) {
    val first = vehicle("provider-one/feed/vehicle-one", "vehicle-one")
    val second = vehicle("provider-one/feed/vehicle-two", "vehicle-two")
    val initial = ApiVehicleSnapshot(
      1,
      "warsaw",
      "bbox=20.9,52.1,21.1,52.3;limit=100",
      "cursor-one",
      "2026-12-30T10:00:00Z",
      complete = true,
      status = "available",
      Vector(first)
    )
    val start = right(ApiVehicleSnapshotReducer.snapshot(initial))
    val delta = ApiVehicleDelta(
      1,
      "warsaw",
      initial.filter,
      "cursor-one",
      "cursor-two",
      "2026-12-30T10:00:01Z",
      Vector(second),
      Vector(first.id)
    )
    val updated = right(ApiVehicleSnapshotReducer.delta(start, delta))

    assertEquals(updated.cursor, "cursor-two")
    assertEquals(updated.vehicles, Vector(second))
    assertEquals(
      ApiVehicleSnapshotReducer.delta(updated, delta),
      Right(updated)
    )
    assertEquals(
      ApiVehicleSnapshotReducer.delta(
        start,
        delta.copy(toCursor = delta.fromCursor)
      ),
      Left(ApiVehicleReductionError.InvalidFrame)
    )
    assertEquals(
      ApiVehicleSnapshotReducer.delta(
        updated,
        delta.copy(toCursor = "cursor-three", fromCursor = "cursor-one")
      ),
      Left(ApiVehicleReductionError.CursorGap)
    )
    assertEquals(
      ApiVehicleSnapshotReducer.delta(updated, delta.copy(regionId = "krakow")),
      Left(ApiVehicleReductionError.ScopeMismatch)
    )
    assert(
      ApiVehicleSnapshotReducer.snapshot(initial.copy(complete = false)).isLeft
    )
    assert(
      ApiVehicleSnapshotReducer
        .delta(
          updated,
          delta.copy(removedVehicleIds = Vector(second.id))
        )
        .isLeft
    )
  }

  test("SSE framing has bounded fields and compact typed JSON payloads") {
    val payload = ApiVehicleStreamControl(
      1,
      "warsaw",
      "bbox=20.9,52.1,21.1,52.3;limit=100",
      "source_unavailable"
    )
    val frame = right(
      ApiVehicleSseFrame.event(
        "Y3Vyc29y",
        "resync_required",
        payload.asJson.noSpaces
      )
    )

    assert(frame.startsWith("id: Y3Vyc29y\nevent: resync_required\ndata: {"))
    assert(frame.endsWith("\n\n"))
    assertEquals(
      ApiVehicleSseFrame.comment("keepalive"),
      Right(": keepalive\n\n")
    )
    assert(ApiVehicleSseFrame.event("bad\nid", "snapshot", "{}").isLeft)
    assert(ApiVehicleSseFrame.event("id", "delta", "{}\r\nforged").isLeft)
  }

  private def vehicle(id: String, nativeId: String): ApiVehicle =
    val source = ApiMobilitySource(
      "provider-one",
      "feed",
      "positions",
      "dataset",
      "feed",
      None
    )
    ApiVehicle(
      id,
      "warsaw",
      "network-one",
      nativeId,
      source,
      ApiCoordinate(21.0, 52.0),
      "2026-12-30T10:00:00Z",
      "2026-12-30T10:00:01Z",
      None,
      "observed"
    )
