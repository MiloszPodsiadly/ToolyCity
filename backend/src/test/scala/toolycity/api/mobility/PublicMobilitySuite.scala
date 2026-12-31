package toolycity.api.mobility

import java.time.Instant

import cats.effect.{Deferred, IO, Ref}
import cats.effect.std.Semaphore
import fs2.Stream
import io.circe.Json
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
    val fractionalFrom = Instant.parse("2026-12-30T08:30:00.500Z")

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
    assert(
      PublicMobilityReader.departureWithinHorizon(
        Instant.parse("2026-12-30T08:30:00Z"),
        Some(Instant.parse("2026-12-30T08:30:01Z")),
        fractionalFrom,
        until
      )
    )
    assert(
      !PublicMobilityReader.departureWithinHorizon(
        Instant.parse("2026-12-30T08:30:00Z"),
        Some(fractionalFrom),
        fractionalFrom,
        until
      )
    )
  }

  test(
    "shared public database slots bound checkout work and release on cancellation"
  ) {
    for
      slots <- Semaphore[IO](1L)
      entered <- Deferred[IO, Unit]
      active <- PublicMobilityReader
        .withDatabaseReadSlot(
          slots,
          entered.complete(()) *> IO.never[Either[ApiProblemKind, Unit]]
        )
        .start
      _ <- entered.get
      rejected <- PublicMobilityReader.withDatabaseReadSlot(
        slots,
        IO.pure(Right(()))
      )
      _ <- active.cancel
      recovered <- PublicMobilityReader.withDatabaseReadSlot(
        slots,
        IO.pure(Right(()))
      )
    yield
      assertEquals(rejected, Left(ApiProblemKind.RateLimited))
      assertEquals(recovered, Right(()))
  }

  test("static pages require one active version for every expected dataset") {
    val firstProvider = right(ProviderId.from("static-provider-one"))
    val secondProvider = right(ProviderId.from("static-provider-two"))
    val firstDataset = right(DatasetId.from(firstProvider, "schedule"))
    val secondDataset = right(DatasetId.from(secondProvider, "schedule"))
    val firstVersion = right(ScheduleVersionId.from(firstDataset, "v1"))
    val secondVersion = right(ScheduleVersionId.from(secondDataset, "v1"))

    assert(
      PublicMobilityReader.activeVersionsCover(
        Vector(firstDataset, secondDataset),
        Vector(firstVersion, secondVersion)
      )
    )
    assert(
      !PublicMobilityReader.activeVersionsCover(
        Vector(firstDataset, secondDataset),
        Vector(firstVersion)
      )
    )
    assert(
      !PublicMobilityReader.activeVersionsCover(
        Vector(firstDataset, secondDataset),
        Vector(firstVersion, firstVersion)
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

  test("local alert IDs remain distinct across providers") {
    val firstProvider = right(ProviderId.from("alerts-provider-one"))
    val secondProvider = right(ProviderId.from("alerts-provider-two"))
    val firstDataset = right(DatasetId.from(firstProvider, "alerts"))
    val secondDataset = right(DatasetId.from(secondProvider, "alerts"))
    val first =
      right(PublicScopedId.encode(firstProvider, firstDataset, "alert-1"))
    val second =
      right(PublicScopedId.encode(secondProvider, secondDataset, "alert-1"))

    assertNotEquals(first, second)
    assertEquals(
      PublicScopedId.parse(first).map(_.providerId),
      Right(firstProvider)
    )
    assertEquals(
      PublicScopedId.parse(second).map(_.providerId),
      Right(secondProvider)
    )
  }

  test("alert selectors preserve regional and dataset scope") {
    val provider = right(ProviderId.from("selector-provider"))
    val dataset = right(DatasetId.from(provider, "alerts"))
    val feed = right(FeedId.from(provider, "service-alerts"))
    val region = right(RegionId.from("selector-region"))
    val network = right(NetworkId.from("selector-network"))
    val otherNetwork = right(NetworkId.from("other-network"))
    val scope = right(
      toolycity.api.catalog.PublicReadScope.from(
        provider,
        dataset,
        feed,
        SourceNamespace.forDataset(dataset),
        TransitCapability.ServiceAlerts,
        region,
        network
      )
    )
    val sourceReference = Json.obj(
      "namespace" -> Json.obj(
        "kind" -> Json.fromString("dataset"),
        "value" -> Json.fromString(dataset.value)
      ),
      "value" -> Json.fromString("native-id")
    )
    val scopedReferences = Vector("agency", "route", "stop").map(kind =>
      Json.obj("kind" -> Json.fromString(kind), "id" -> sourceReference)
    ) :+ Json.obj(
      "kind" -> Json.fromString("trip"),
      "reference" -> Json.obj(
        "namespace" -> sourceReference.hcursor.downField("namespace").focus.get,
        "tripId" -> Json.obj("value" -> Json.fromString("trip-1"))
      )
    )
    val decoded = scopedReferences.map(target =>
      PublicMobilityReader.decodeAlertReference(target, scope)
    )
    val wrongDataset = Json.obj(
      "kind" -> Json.fromString("route"),
      "id" -> Json.obj(
        "namespace" -> Json.obj(
          "kind" -> Json.fromString("dataset"),
          "value" -> Json.fromString("other-dataset")
        ),
        "value" -> Json.fromString("route-1")
      )
    )
    val wrongNetwork = Json.obj(
      "kind" -> Json.fromString("network"),
      "id" -> Json.fromString(otherNetwork.value)
    )
    val matchingNetwork = Json.obj(
      "kind" -> Json.fromString("network"),
      "id" -> Json.fromString(network.value)
    )
    val matchingNetworkDecoded = PublicMobilityReader.decodeAlertReference(
      matchingNetwork,
      scope
    )

    assert(decoded.forall(_.exists(_._2)))
    assertEquals(
      decoded.flatten.flatMap(_._1).map(_.kind),
      Vector("agency", "route", "stop", "trip")
    )
    assert(matchingNetworkDecoded.exists(_._2))
    assert(
      PublicMobilityReader.decodeAlertReference(wrongDataset, scope).isEmpty
    )
    val wrongNetworkDecoded = PublicMobilityReader.decodeAlertReference(
      wrongNetwork,
      scope
    )
    assert(wrongNetworkDecoded.exists(!_._2))
    assert(
      !PublicMobilityReader.alertSelectorsAreRelevant(
        Some(Vector(Vector(wrongNetwork))),
        wrongNetworkDecoded.toVector
      )
    )
    assert(
      PublicMobilityReader.alertSelectorsAreRelevant(None, Vector.empty)
    )
    assert(
      !PublicMobilityReader.alertSelectorsAreRelevant(
        Some(Vector.empty),
        Vector.empty
      )
    )
  }

  test("alert cursors cannot change the authorized regional scopes") {
    val currentScopes = Vector("provider|dataset|feed|scope-a")
    assert(
      PublicMobilityReader.alertCursorScopeMatches(
        "region-a",
        currentScopes,
        "region-a",
        currentScopes
      )
    )
    assert(
      !PublicMobilityReader.alertCursorScopeMatches(
        "region-b",
        currentScopes,
        "region-a",
        currentScopes
      )
    )
    assert(
      !PublicMobilityReader.alertCursorScopeMatches(
        "region-a",
        currentScopes,
        "region-a",
        Vector("provider|dataset|feed|scope-b")
      )
    )
  }

  test("public geometry selectors round trip only in their dataset") {
    val provider = right(ProviderId.from("geometry-provider"))
    val otherProvider = right(ProviderId.from("other-geometry-provider"))
    val dataset = right(DatasetId.from(provider, "schedule"))
    val otherDataset = right(DatasetId.from(otherProvider, "schedule"))
    val shape = right(PublicScopedId.encode(provider, dataset, "shape-1"))
    val direction = right(
      PublicScopedId.encode(provider, dataset, "direction-1")
    )
    val foreignShape = right(
      PublicScopedId.encode(otherProvider, otherDataset, "shape-1")
    )

    assertEquals(
      PublicMobilityReader.parsePublicScopedNativeId(shape, provider, dataset),
      Right("shape-1")
    )
    assertEquals(
      PublicMobilityReader.parsePublicScopedNativeId(
        direction,
        provider,
        dataset
      ),
      Right("direction-1")
    )
    assert(
      PublicMobilityReader
        .parsePublicScopedNativeId(foreignShape, provider, dataset)
        .isLeft
    )
    assert(
      PublicMobilityReader
        .parsePublicScopedNativeId("shape-1", provider, dataset)
        .isLeft
    )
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
