package toolycity.domain

import cats.data.ValidatedNec
import cats.syntax.all.*

final class Latitude private (val value: Double):
  override def equals(other: Any): Boolean =
    other match
      case that: Latitude => java.lang.Double.compare(value, that.value) == 0
      case _              => false

  override def hashCode(): Int = java.lang.Double.hashCode(value)

object Latitude:
  def from(value: Double): Either[DomainError, Latitude] =
    validate(value).toEither.leftMap(_.head)

  private[domain] def validate(
      value: Double
  ): ValidatedNec[DomainError, Latitude] =
    if !java.lang.Double.isFinite(value) then
      InvalidGeoPosition("latitude", GeoPositionProblem.NotFinite).invalidNec
    else if value < -90.0 || value > 90.0 then
      InvalidGeoPosition("latitude", GeoPositionProblem.OutOfRange).invalidNec
    else new Latitude(value).validNec

final class Longitude private (val value: Double):
  override def equals(other: Any): Boolean =
    other match
      case that: Longitude => java.lang.Double.compare(value, that.value) == 0
      case _               => false

  override def hashCode(): Int = java.lang.Double.hashCode(value)

object Longitude:
  def from(value: Double): Either[DomainError, Longitude] =
    validate(value).toEither.leftMap(_.head)

  private[domain] def validate(
      value: Double
  ): ValidatedNec[DomainError, Longitude] =
    if !java.lang.Double.isFinite(value) then
      InvalidGeoPosition("longitude", GeoPositionProblem.NotFinite).invalidNec
    else if value < -180.0 || value > 180.0 then
      InvalidGeoPosition("longitude", GeoPositionProblem.OutOfRange).invalidNec
    else new Longitude(value).validNec

final class GeoPosition private (
    val latitude: Latitude,
    val longitude: Longitude
):
  override def equals(other: Any): Boolean =
    other match
      case that: GeoPosition =>
        latitude == that.latitude && longitude == that.longitude
      case _ => false

  override def hashCode(): Int = (latitude, longitude).hashCode()

object GeoPosition:
  def from(
      latitude: Double,
      longitude: Double
  ): ValidatedNec[DomainError, GeoPosition] =
    (Latitude.validate(latitude), Longitude.validate(longitude))
      .mapN(new GeoPosition(_, _))

enum BearingProblem:
  case NotFinite
  case OutOfRange

final case class InvalidBearing(problem: BearingProblem) extends DomainError:
  override def message: String =
    problem match
      case BearingProblem.NotFinite  => "bearing must be finite"
      case BearingProblem.OutOfRange =>
        "bearing must be in the range [0, 360) degrees"

final class Bearing private (val degrees: Double):
  override def equals(other: Any): Boolean =
    other match
      case that: Bearing => java.lang.Double.compare(degrees, that.degrees) == 0
      case _             => false

  override def hashCode(): Int = java.lang.Double.hashCode(degrees)

object Bearing:
  def from(degrees: Double): Either[DomainError, Bearing] =
    if !java.lang.Double.isFinite(degrees) then
      Left(InvalidBearing(BearingProblem.NotFinite))
    else if degrees < 0.0 || degrees >= 360.0 then
      Left(InvalidBearing(BearingProblem.OutOfRange))
    else Right(new Bearing(degrees))

final class Speed private (val metresPerSecond: Double):
  override def equals(other: Any): Boolean =
    other match
      case that: Speed =>
        java.lang.Double.compare(metresPerSecond, that.metresPerSecond) == 0
      case _ => false

  override def hashCode(): Int = java.lang.Double.hashCode(metresPerSecond)

object Speed:
  def fromMetresPerSecond(value: Double): Either[DomainError, Speed] =
    if !java.lang.Double.isFinite(value) then
      Left(InvalidSpatialValue("speed", SpatialValueProblem.NotFinite))
    else if value < 0.0 then
      Left(InvalidSpatialValue("speed", SpatialValueProblem.Negative))
    else Right(new Speed(value))

final class StopSequence private (val value: Long):
  override def equals(other: Any): Boolean =
    other match
      case that: StopSequence => value == that.value
      case _                  => false

  override def hashCode(): Int = java.lang.Long.hashCode(value)

object StopSequence:
  def from(value: Long): Either[DomainError, StopSequence] =
    if value < 0 then
      Left(InvalidSpatialValue("stop sequence", SpatialValueProblem.Negative))
    else Right(new StopSequence(value))

final class ShapeSequence private (val value: Long):
  override def equals(other: Any): Boolean =
    other match
      case that: ShapeSequence => value == that.value
      case _                   => false

  override def hashCode(): Int = java.lang.Long.hashCode(value)

object ShapeSequence:
  def from(value: Long): Either[DomainError, ShapeSequence] =
    if value < 0 then
      Left(InvalidSpatialValue("shape sequence", SpatialValueProblem.Negative))
    else Right(new ShapeSequence(value))

enum DistanceUnit:
  case Metres
  case Kilometres
  case Unknown(sourceCode: String)

object DistanceUnit:
  private[domain] def containsNullValue(value: DistanceUnit): Boolean =
    value match
      case Unknown(sourceCode) => sourceCode == null
      case _                   => false

final class ShapeDistance private (val value: Double, val unit: DistanceUnit):
  override def equals(other: Any): Boolean =
    other match
      case that: ShapeDistance =>
        java.lang.Double.compare(value, that.value) == 0 && unit == that.unit
      case _ => false

  override def hashCode(): Int =
    (java.lang.Double.hashCode(value), unit).hashCode()

object ShapeDistance:
  def from(
      value: Double,
      unit: DistanceUnit
  ): Either[DomainError, ShapeDistance] =
    if unit == null || DistanceUnit.containsNullValue(unit) then
      Left(
        InvalidSpatialValue(
          "shape distance unit",
          SpatialValueProblem.OutOfRange
        )
      )
    else if !java.lang.Double.isFinite(value) then
      Left(InvalidSpatialValue("shape distance", SpatialValueProblem.NotFinite))
    else if value < 0.0 then
      Left(InvalidSpatialValue("shape distance", SpatialValueProblem.Negative))
    else Right(new ShapeDistance(value, unit))

final class NearbyRadius private (val metres: Double):
  override def equals(other: Any): Boolean =
    other match
      case that: NearbyRadius =>
        java.lang.Double.compare(metres, that.metres) == 0
      case _ => false

  override def hashCode(): Int = java.lang.Double.hashCode(metres)

object NearbyRadius:
  val maximumMetres: Double = 50000.0

  def fromMetres(value: Double): Either[DomainError, NearbyRadius] =
    if !java.lang.Double.isFinite(value) then
      Left(InvalidSpatialValue("nearby radius", SpatialValueProblem.NotFinite))
    else if value < 0.0 then
      Left(InvalidSpatialValue("nearby radius", SpatialValueProblem.Negative))
    else if value > maximumMetres then
      Left(InvalidSpatialValue("nearby radius", SpatialValueProblem.OutOfRange))
    else Right(new NearbyRadius(value))

final class BoundingBox private (
    val south: Latitude,
    val west: Longitude,
    val north: Latitude,
    val east: Longitude
):
  override def equals(other: Any): Boolean =
    other match
      case that: BoundingBox =>
        south == that.south && west == that.west && north == that.north && east == that.east
      case _ => false

  override def hashCode(): Int = (south, west, north, east).hashCode()

object BoundingBox:
  def from(
      south: Latitude,
      west: Longitude,
      north: Latitude,
      east: Longitude
  ): Either[DomainError, BoundingBox] =
    if south == null || west == null || north == null || east == null then
      Left(InvalidBoundingBox(BoundingBoxProblem.MissingAxis))
    else if south.value > north.value then
      Left(InvalidBoundingBox(BoundingBoxProblem.SouthAfterNorth))
    else if west.value > east.value then
      Left(
        InvalidBoundingBox(BoundingBoxProblem.AntimeridianCrossingUnsupported)
      )
    else Right(new BoundingBox(south, west, north, east))
