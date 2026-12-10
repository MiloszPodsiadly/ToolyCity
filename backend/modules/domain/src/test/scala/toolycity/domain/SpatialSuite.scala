package toolycity.domain

import munit.FunSuite

final class SpatialSuite extends FunSuite:
  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  test("WGS84 axes accept their boundaries and validate independent failures") {
    assert(Latitude.from(-90.0).isRight)
    assert(Latitude.from(90.0).isRight)
    assert(Longitude.from(-180.0).isRight)
    assert(Longitude.from(180.0).isRight)
    assert(GeoPosition.from(0.0, 0.0).isValid)

    val errors = GeoPosition.from(Double.NaN, 181.0).toEither.swap.toOption.get
    val values: List[DomainError] = errors.toChain.toList
    assertEquals(
      values,
      List(
        InvalidGeoPosition("latitude", GeoPositionProblem.NotFinite),
        InvalidGeoPosition("longitude", GeoPositionProblem.OutOfRange)
      )
    )
    assert(
      GeoPosition
        .from(Double.PositiveInfinity, Double.NegativeInfinity)
        .isInvalid
    )
  }

  test("bearing and speed retain explicit units and reject invalid values") {
    assert(Bearing.from(0.0).isRight)
    assert(Bearing.from(359.999).isRight)
    assert(Bearing.from(360.0).isLeft)
    assert(Bearing.from(Double.NaN).isLeft)
    assertEquals(right(Speed.fromMetresPerSecond(12.5)).metresPerSecond, 12.5)
    assert(Speed.fromMetresPerSecond(-0.1).isLeft)
    assert(Speed.fromMetresPerSecond(Double.PositiveInfinity).isLeft)
  }

  test("sequence numbers retain the complete nonnegative Long range") {
    assertEquals(right(StopSequence.from(Long.MaxValue)).value, Long.MaxValue)
    assertEquals(right(ShapeSequence.from(Long.MaxValue)).value, Long.MaxValue)
    assert(StopSequence.from(-1).isLeft)
    assert(ShapeSequence.from(-1).isLeft)
  }

  test("shape distances preserve known and unknown units") {
    assertEquals(
      right(ShapeDistance.from(125.0, DistanceUnit.Metres)).unit,
      DistanceUnit.Metres
    )
    assertEquals(
      right(
        ShapeDistance.from(0.75, DistanceUnit.Unknown("source-unit-x"))
      ).unit,
      DistanceUnit.Unknown("source-unit-x")
    )
    assert(ShapeDistance.from(Double.NaN, DistanceUnit.Metres).isLeft)
    assert(ShapeDistance.from(-1.0, DistanceUnit.Metres).isLeft)
  }

  test("nearby search radii are finite, nonnegative and capped in metres") {
    assertEquals(right(NearbyRadius.fromMetres(0.0)).metres, 0.0)
    assertEquals(
      right(NearbyRadius.fromMetres(NearbyRadius.maximumMetres)).metres,
      NearbyRadius.maximumMetres
    )
    assert(NearbyRadius.fromMetres(-1.0).isLeft)
    assert(NearbyRadius.fromMetres(Double.NaN).isLeft)
    assert(NearbyRadius.fromMetres(Double.PositiveInfinity).isLeft)
    assert(NearbyRadius.fromMetres(NearbyRadius.maximumMetres + 1.0).isLeft)
  }

  test(
    "bounding boxes reject reversed axes and unsupported antimeridian crossing"
  ) {
    val south = right(Latitude.from(-10.0))
    val north = right(Latitude.from(10.0))
    val west = right(Longitude.from(-20.0))
    val east = right(Longitude.from(20.0))
    assert(BoundingBox.from(south, west, north, east).isRight)
    assert(BoundingBox.from(north, west, south, east).isLeft)
    assert(BoundingBox.from(south, east, north, west).isLeft)
    assert(BoundingBox.from(null, west, north, east).isLeft)
    assert(BoundingBox.from(south, null, north, east).isLeft)
    assert(BoundingBox.from(south, west, null, east).isLeft)
    assert(BoundingBox.from(south, west, north, null).isLeft)
  }
