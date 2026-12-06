package toolycity

import io.circe.{HCursor, Json}
import io.circe.jawn.{parse as parseJson}

enum MeasurementCompleteness:
  case Complete, Partial, Unavailable, Invalid

final case class StorageMeasurement(
    completeness: MeasurementCompleteness,
    observedAllocatedBytes: Option[Long],
    allocatedBytes: Map[String, Long],
    unavailableSources: Map[String, String],
    invalidSources: Map[String, String]
)

object StorageMeasurement:
  private val schema = "toolycity.storage-usage.v1"
  private val expectedSources = Set(
    "postgres_volume",
    "kafka_volume",
    "postgres_logs",
    "kafka_logs",
    "redis_logs",
    "backend_logs",
    "migrate_logs"
  )

  def parse(input: String): Either[String, StorageMeasurement] =
    parseJson(input).left.map(_.toString).flatMap(decode)

  private def decode(json: Json): Either[String, StorageMeasurement] =
    val cursor = json.hcursor
    for
      actualSchema <- cursor.get[String]("schema").left.map(_.getMessage)
      _ <- Either.cond(actualSchema == schema, (), "unsupported storage schema")
      completenessName <- cursor
        .get[String]("completeness")
        .left
        .map(_.getMessage)
      completeness <- decodeCompleteness(completenessName)
      observed <- requiredOptionalLong(cursor, "observed_allocated_bytes")
      allocated <- cursor
        .get[Map[String, Long]]("allocated_bytes")
        .left
        .map(_.getMessage)
      unavailable <- cursor
        .get[Map[String, String]]("unavailable_sources")
        .left
        .map(_.getMessage)
      invalid <- cursor
        .get[Map[String, String]]("invalid_sources")
        .left
        .map(_.getMessage)
      measurement = StorageMeasurement(
        completeness,
        observed,
        allocated,
        unavailable,
        invalid
      )
      _ <- validate(measurement)
    yield measurement

  private def decodeCompleteness(
      value: String
  ): Either[String, MeasurementCompleteness] =
    value match
      case "complete"    => Right(MeasurementCompleteness.Complete)
      case "partial"     => Right(MeasurementCompleteness.Partial)
      case "unavailable" => Right(MeasurementCompleteness.Unavailable)
      case "invalid"     => Right(MeasurementCompleteness.Invalid)
      case _             => Left("invalid storage completeness")

  private def requiredOptionalLong(
      cursor: HCursor,
      key: String
  ): Either[String, Option[Long]] =
    cursor
      .get[Json](key)
      .left
      .map(_.getMessage)
      .flatMap { json =>
        if json.isNull then Right(None)
        else
          json.asNumber.flatMap(_.toLong) match
            case Some(value) => Right(Some(value))
            case None        => Left(s"$key must be an integer or null")
      }

  private def validate(
      measurement: StorageMeasurement
  ): Either[String, Unit] =
    val measured = measurement.allocatedBytes.keySet
    val unavailable = measurement.unavailableSources.keySet
    val invalid = measurement.invalidSources.keySet -- Set(
      "observed_allocated_bytes"
    )
    val known = measured ++ unavailable ++ invalid
    val overlaps =
      measured.intersect(unavailable) ++ measured.intersect(invalid) ++
        unavailable.intersect(invalid)

    if measurement.allocatedBytes.values.exists(_ < 0) then
      Left("allocated byte counts must be non-negative")
    else if (known -- expectedSources).nonEmpty || overlaps.nonEmpty then
      Left("measurement sources are unknown or contradictory")
    else
      val total =
        try
          Option.when(measurement.allocatedBytes.nonEmpty)(
            measurement.allocatedBytes.values.foldLeft(0L)(Math.addExact)
          )
        catch case _: ArithmeticException => None

      measurement.completeness match
        case MeasurementCompleteness.Complete =>
          if measured != expectedSources ||
            measurement.unavailableSources.nonEmpty ||
            measurement.invalidSources.nonEmpty
          then Left("complete measurements require all sources")
          else validateTotal(measurement.observedAllocatedBytes, total)
        case MeasurementCompleteness.Partial =>
          if measured.isEmpty || unavailable.isEmpty ||
            measurement.invalidSources.nonEmpty || known != expectedSources
          then
            Left(
              "partial measurements require measured and unavailable sources"
            )
          else validateTotal(measurement.observedAllocatedBytes, total)
        case MeasurementCompleteness.Unavailable =>
          Either.cond(
            measured.isEmpty &&
              measurement.observedAllocatedBytes.isEmpty &&
              unavailable == expectedSources &&
              measurement.invalidSources.isEmpty,
            (),
            "unavailable measurements cannot contain observed bytes"
          )
        case MeasurementCompleteness.Invalid =>
          if measurement.invalidSources.isEmpty || known != expectedSources then
            Left("invalid measurements require a reason for every source")
          else if measurement.allocatedBytes.isEmpty then
            Either.cond(
              measurement.observedAllocatedBytes.isEmpty,
              (),
              "invalid measurements without observed sources cannot have a total"
            )
          else if total.isEmpty then
            Either.cond(
              measurement.observedAllocatedBytes.isEmpty &&
                measurement.invalidSources.contains("observed_allocated_bytes"),
              (),
              "overflowed totals must be marked invalid"
            )
          else validateTotal(measurement.observedAllocatedBytes, total)

  private def validateTotal(
      observed: Option[Long],
      total: Option[Long]
  ): Either[String, Unit] =
    Either.cond(
      observed.nonEmpty && observed == total,
      (),
      "observed byte total does not match allocated sources"
    )
