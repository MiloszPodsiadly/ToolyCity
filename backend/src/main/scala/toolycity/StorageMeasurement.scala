package toolycity

import io.circe.{ACursor, HCursor, Json}
import io.circe.jawn.{parse as parseJson}
import java.nio.charset.StandardCharsets
import java.time.{DateTimeException, Duration, Instant}
import java.time.temporal.ChronoUnit

enum MeasurementCompleteness:
  case Complete, Partial, Unavailable, Invalid

enum StorageMeasurementParseKind:
  case Invalid, Stale, Future

final case class StorageMeasurementParseFailure(
    kind: StorageMeasurementParseKind,
    message: String
)

final case class StorageSpaceAvailability(
    status: String,
    availableBytes: Option[Long],
    coveredVolumes: Int,
    expectedVolumes: Int,
    unavailableSources: Map[String, String]
)

final case class HostStorageMeasurement(
    status: String,
    allocatedBytes: Option[Long],
    reason: String
)

final case class StorageMeasurement(
    completeness: MeasurementCompleteness,
    observedAllocatedBytes: Option[Long],
    allocatedBytes: Map[String, Long],
    unavailableSources: Map[String, String],
    invalidSources: Map[String, String],
    sampledAt: Instant,
    projectName: String,
    storageIdentity: String,
    expectedSources: Set[String],
    allocatedBytesByService: Map[String, Long] = Map.empty,
    coverageStatus: String,
    inventoryStatus: String,
    spaceAvailability: StorageSpaceAvailability,
    hostStorage: HostStorageMeasurement,
    coveredGrowthWatermark: Option[Long] = None,
    databaseIncarnationId: Option[String] = None,
    persistentInventoryIdentity: Option[String] = None,
    legacyIdentityReconciliation: Boolean = false
)

object StorageMeasurement:
  private val schema = "toolycity.storage-usage.v2"
  private val schemaVersion = 2
  private val maxInputBytes = 64 * 1024
  private val maxSources = 128
  private val maxAge = Duration.ofMinutes(5)
  private val sourcePattern = "[a-z][a-z0-9_]{0,63}"
  private val projectPattern = "[a-z0-9][a-z0-9_-]{0,62}"
  private val identityPattern = "[0-9a-f]{64}"
  private val databaseIncarnationPattern =
    "[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
  private val reservedSources = Set("compose_inventory")

  def parse(
      input: String,
      now: Instant = Instant.now()
  ): Either[String, StorageMeasurement] =
    parseDetailed(input, now).left.map(_.message)

  def parseDetailed(
      input: String,
      now: Instant = Instant.now()
  ): Either[StorageMeasurementParseFailure, StorageMeasurement] =
    if input.getBytes(StandardCharsets.UTF_8).length > maxInputBytes then
      Left(
        StorageMeasurementParseFailure(
          StorageMeasurementParseKind.Invalid,
          "storage measurement exceeds the supported size"
        )
      )
    else
      parseJson(input).left
        .map(_ =>
          StorageMeasurementParseFailure(
            StorageMeasurementParseKind.Invalid,
            "storage measurement is not valid JSON"
          )
        )
        .flatMap { json =>
          val sampledAt = json.hcursor
            .get[String]("sampled_at_utc")
            .left
            .map(_ =>
              StorageMeasurementParseFailure(
                StorageMeasurementParseKind.Invalid,
                "storage sample timestamp is missing"
              )
            )
            .flatMap(
              parseTimestamp(_).left.map(message =>
                StorageMeasurementParseFailure(
                  StorageMeasurementParseKind.Invalid,
                  message
                )
              )
            )
          sampledAt
            .flatMap(validateFreshnessDetailed(_, now))
            .flatMap(_ =>
              decode(json, now).left.map(message =>
                StorageMeasurementParseFailure(
                  StorageMeasurementParseKind.Invalid,
                  message
                )
              )
            )
        }

  private def decode(
      json: Json,
      now: Instant
  ): Either[String, StorageMeasurement] =
    val cursor = json.hcursor
    val coverage = cursor.downField("coverage")
    val space = cursor.downField("available_space")
    val hostStorage = cursor.downField("host_wide_vhdx")
    for
      actualSchema <- cursor
        .get[String]("schema")
        .left
        .map(_ => "storage schema is missing")
      _ <- Either.cond(actualSchema == schema, (), "unsupported storage schema")
      actualVersion <- cursor
        .get[Int]("schema_version")
        .left
        .map(_ => "storage schema version is missing")
      _ <- Either.cond(
        actualVersion == schemaVersion,
        (),
        "unsupported storage schema version"
      )
      sampledAtText <- cursor
        .get[String]("sampled_at_utc")
        .left
        .map(_ => "storage sample timestamp is missing")
      sampledAt <- parseTimestamp(sampledAtText)
      _ <- validateFreshness(sampledAt, now)
      coveredGrowthWatermark <- optionalLong(
        cursor,
        "covered_growth_watermark"
      )
      databaseIncarnationId <- optionalString(
        cursor,
        "database_incarnation_id"
      )
      persistentInventoryIdentity <- optionalString(
        cursor,
        "persistent_inventory_identity"
      )
      legacyIdentityReconciliation <- optionalBoolean(
        cursor,
        "legacy_identity_reconciliation"
      )
      projectName <- cursor
        .get[String]("project_name")
        .left
        .map(_ => "Compose project identity is missing")
      _ <- Either.cond(
        projectName.matches(projectPattern),
        (),
        "Compose project identity is invalid"
      )
      storageIdentity <- cursor
        .get[String]("storage_identity")
        .left
        .map(_ => "storage identity is missing")
      _ <- Either.cond(
        storageIdentity.matches(identityPattern),
        (),
        "storage identity is invalid"
      )
      completenessName <- cursor
        .get[String]("completeness")
        .left
        .map(_ => "storage completeness is missing")
      completeness <- decodeCompleteness(completenessName)
      observed <- requiredOptionalLong(cursor, "observed_allocated_bytes")
      expectedList <- cursor
        .get[List[String]]("expected_sources")
        .left
        .map(_ => "expected storage sources are missing")
      expected = expectedList.toSet
      _ <- Either.cond(
        expectedList.nonEmpty && expectedList.size == expected.size &&
          expectedList.size <= maxSources && expected.forall(
            _.matches(sourcePattern)
          ),
        (),
        "expected storage source inventory is invalid"
      )
      allocatedByService <- cursor
        .get[Option[Map[String, Long]]]("allocated_bytes_by_service")
        .left
        .map(_ => "service storage allocations are invalid")
        .map(_.getOrElse(Map.empty))
      allocated <- cursor
        .get[Map[String, Long]]("allocated_bytes")
        .left
        .map(_ => "allocated storage sources are invalid")
      unavailable <- cursor
        .get[Map[String, String]]("unavailable_sources")
        .left
        .map(_ => "unavailable storage sources are invalid")
      invalid <- cursor
        .get[Map[String, String]]("invalid_sources")
        .left
        .map(_ => "invalid storage sources are invalid")
      coverageStatus <- coverage
        .get[String]("status")
        .left
        .map(_ => "storage coverage status is missing")
      measuredCount <- coverage
        .get[Int]("measured_sources")
        .left
        .map(_ => "storage coverage count is invalid")
      expectedCount <- coverage
        .get[Int]("expected_sources")
        .left
        .map(_ => "storage coverage count is invalid")
      inventoryStatus <- coverage
        .get[String]("inventory_status")
        .left
        .map(_ => "storage inventory status is missing")
      availabilityStatus <- space
        .get[String]("status")
        .left
        .map(_ => "filesystem availability status is missing")
      availableBytes <- requiredOptionalLong(space, "bytes")
      coveredVolumes <- space
        .get[Int]("covered_volumes")
        .left
        .map(_ => "filesystem availability coverage is invalid")
      expectedVolumes <- space
        .get[Int]("expected_volumes")
        .left
        .map(_ => "filesystem availability coverage is invalid")
      unavailableSpaceSources <- space
        .get[Map[String, String]]("unavailable_sources")
        .left
        .map(_ => "filesystem availability sources are invalid")
      hostStorageStatus <- hostStorage
        .get[String]("status")
        .left
        .map(_ => "host storage status is missing")
      hostStorageBytes <- requiredOptionalLong(hostStorage, "bytes")
      hostStorageReason <- hostStorage
        .get[String]("reason")
        .left
        .map(_ => "host storage scope is missing")
      measurement = StorageMeasurement(
        completeness,
        observed,
        allocated,
        unavailable,
        invalid,
        sampledAt,
        projectName,
        storageIdentity,
        expected,
        allocatedByService,
        coverageStatus,
        inventoryStatus,
        StorageSpaceAvailability(
          availabilityStatus,
          availableBytes,
          coveredVolumes,
          expectedVolumes,
          unavailableSpaceSources
        ),
        HostStorageMeasurement(
          hostStorageStatus,
          hostStorageBytes,
          hostStorageReason
        ),
        coveredGrowthWatermark,
        databaseIncarnationId,
        persistentInventoryIdentity,
        legacyIdentityReconciliation
      )
      _ <- validate(measurement, measuredCount, expectedCount)
    yield measurement

  private def parseTimestamp(value: String): Either[String, Instant] =
    try Right(Instant.parse(value).truncatedTo(ChronoUnit.MICROS))
    catch
      case _: DateTimeException => Left("storage sample timestamp is invalid")

  private def validateFreshness(
      sampledAt: Instant,
      now: Instant
  ): Either[String, Unit] =
    if sampledAt.isAfter(now) then
      Left("storage sample timestamp is in the future")
    else if Duration.between(sampledAt, now).compareTo(maxAge) > 0 then
      Left("storage measurement is stale")
    else Right(())

  private def validateFreshnessDetailed(
      sampledAt: Instant,
      now: Instant
  ): Either[StorageMeasurementParseFailure, Unit] =
    if sampledAt.isAfter(now) then
      Left(
        StorageMeasurementParseFailure(
          StorageMeasurementParseKind.Future,
          "storage sample timestamp is in the future"
        )
      )
    else if Duration.between(sampledAt, now).compareTo(maxAge) > 0 then
      Left(
        StorageMeasurementParseFailure(
          StorageMeasurementParseKind.Stale,
          "storage measurement is stale"
        )
      )
    else Right(())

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
      cursor: ACursor,
      key: String
  ): Either[String, Option[Long]] =
    cursor
      .get[Json](key)
      .left
      .map(_ => s"$key is missing")
      .flatMap { json =>
        if json.isNull then Right(None)
        else
          json.asNumber.flatMap(_.toLong) match
            case Some(value) => Right(Some(value))
            case None        => Left(s"$key must be an integer or null")
      }

  private def optionalLong(
      cursor: HCursor,
      key: String
  ): Either[String, Option[Long]] =
    cursor.get[Json](key) match
      case Left(_)                    => Right(None)
      case Right(json) if json.isNull => Right(None)
      case Right(json)                =>
        json.asNumber.flatMap(_.toLong) match
          case Some(value) => Right(Some(value))
          case None        => Left(s"$key must be an integer or null")

  private def optionalString(
      cursor: HCursor,
      key: String
  ): Either[String, Option[String]] =
    cursor
      .get[Option[String]](key)
      .left
      .map(_ => s"$key is invalid")

  private def optionalBoolean(
      cursor: HCursor,
      key: String
  ): Either[String, Boolean] =
    cursor
      .get[Option[Boolean]](key)
      .left
      .map(_ => s"$key is invalid")
      .map(_.getOrElse(false))

  private def validate(
      measurement: StorageMeasurement,
      measuredCount: Int,
      expectedCount: Int
  ): Either[String, Unit] =
    val measured = measurement.allocatedBytes.keySet
    val unavailable = measurement.unavailableSources.keySet
    val invalid = measurement.invalidSources.keySet
    val reserved = reservedSources ++ Set("observed_allocated_bytes")
    val classifiedExpected = (measured ++ unavailable ++ invalid) -- reserved
    val overlaps =
      measured.intersect(unavailable) ++ measured.intersect(invalid) ++
        unavailable.intersect(invalid)

    if measurement.allocatedBytes.values.exists(_ < 0) then
      Left("allocated byte counts must be non-negative")
    else if measurement.coveredGrowthWatermark.exists(_ < 0) then
      Left("covered growth watermark must be non-negative")
    else if measurement.databaseIncarnationId.exists(id =>
        !id.matches(databaseIncarnationPattern)
      ) || measurement.persistentInventoryIdentity.exists(identity =>
        !identity.matches(identityPattern)
      )
    then Left("persistent storage identity is invalid")
    else if measurement.allocatedBytesByService.values.exists(_ < 0) ||
      measurement.allocatedBytesByService.keys.exists(name =>
        !Set("postgres", "kafka", "redis", "logs").contains(name)
      )
    then Left("service storage allocations are invalid")
    else if measurement.observedAllocatedBytes.exists(total =>
        measurement.allocatedBytesByService.values.exists(_ > total)
      )
    then Left("service storage allocation exceeds the project total")
    else if measurement.unavailableSources.values.exists(_.isEmpty) ||
      measurement.invalidSources.values.exists(_.isEmpty)
    then Left("storage source status must include a reason")
    else if (measured ++ unavailable ++ invalid).exists(source =>
        !source.matches(sourcePattern) && !reserved.contains(source)
      ) || overlaps.nonEmpty || classifiedExpected != measurement.expectedSources
    then Left("measurement sources are unknown or contradictory")
    else if measuredCount != measured.size || expectedCount != measurement.expectedSources.size
    then Left("storage coverage does not match the source inventory")
    else if measurement.coverageStatus != completenessName(
        measurement.completeness
      )
    then Left("storage coverage status contradicts completeness")
    else if measurement.inventoryStatus != "complete" &&
      measurement.inventoryStatus != "partial"
    then Left("storage inventory status is invalid")
    else if measurement.completeness == MeasurementCompleteness.Complete &&
      measurement.inventoryStatus != "complete"
    then Left("complete measurements require a complete mount inventory")
    else if measurement.spaceAvailability.availableBytes.exists(_ < 0) then
      Left("available filesystem bytes must be non-negative")
    else if measurement.spaceAvailability.expectedVolumes <= 0 ||
      measurement.spaceAvailability.coveredVolumes < 0 ||
      measurement.spaceAvailability.coveredVolumes >
        measurement.spaceAvailability.expectedVolumes
    then Left("filesystem availability coverage is invalid")
    else if !validAvailability(measurement.spaceAvailability) then
      Left("filesystem availability status contradicts coverage")
    else if measurement.hostStorage.status != "available" &&
      measurement.hostStorage.status != "unavailable"
    then Left("host storage status is invalid")
    else if measurement.hostStorage.allocatedBytes.exists(_ < 0) ||
      measurement.hostStorage.reason.isEmpty ||
      (measurement.hostStorage.status == "available") !=
        measurement.hostStorage.allocatedBytes.nonEmpty
    then Left("host storage scope is inconsistent")
    else
      val total =
        try
          Option.when(measurement.allocatedBytes.nonEmpty)(
            measurement.allocatedBytes.values.foldLeft(0L)(Math.addExact)
          )
        catch case _: ArithmeticException => None

      measurement.completeness match
        case MeasurementCompleteness.Complete =>
          if measured != measurement.expectedSources ||
            measurement.unavailableSources.nonEmpty ||
            measurement.invalidSources.nonEmpty ||
            measurement.coveredGrowthWatermark.isEmpty ||
            measurement.databaseIncarnationId.isEmpty ||
            measurement.persistentInventoryIdentity.isEmpty
          then Left("complete measurements require every physical source")
          else validateTotal(measurement.observedAllocatedBytes, total)
        case MeasurementCompleteness.Partial =>
          if measured.isEmpty || invalid.nonEmpty ||
            unavailable.isEmpty
          then
            Left(
              "partial measurements require measured and unavailable sources"
            )
          else validateTotal(measurement.observedAllocatedBytes, total)
        case MeasurementCompleteness.Unavailable =>
          Either.cond(
            measured.isEmpty &&
              measurement.observedAllocatedBytes.isEmpty &&
              invalid.isEmpty &&
              (unavailable intersect measurement.expectedSources) ==
              measurement.expectedSources &&
              (invalid intersect measurement.expectedSources).isEmpty,
            (),
            "unavailable measurements cannot contain physical bytes"
          )
        case MeasurementCompleteness.Invalid =>
          if invalid.isEmpty then
            Left("invalid measurements require an invalid source")
          else if measurement.allocatedBytes.isEmpty then
            Either.cond(
              measurement.observedAllocatedBytes.isEmpty,
              (),
              "invalid measurements without observed sources cannot have a total"
            )
          else if total.isEmpty then
            Either.cond(
              measurement.observedAllocatedBytes.isEmpty &&
                invalid.contains("observed_allocated_bytes"),
              (),
              "overflowed totals must be marked invalid"
            )
          else validateTotal(measurement.observedAllocatedBytes, total)

  private def completenessName(value: MeasurementCompleteness): String =
    value.toString.toLowerCase(java.util.Locale.ROOT)

  private def validAvailability(value: StorageSpaceAvailability): Boolean =
    val failedCount = value.expectedVolumes - value.coveredVolumes
    val errorsValid = value.unavailableSources.size == failedCount &&
      value.unavailableSources.keys.forall(_.matches(sourcePattern)) &&
      value.unavailableSources.values.forall(_.nonEmpty)
    value.status match
      case "available" =>
        value.availableBytes.nonEmpty &&
        value.coveredVolumes == value.expectedVolumes && errorsValid
      case "partial" =>
        value.availableBytes.nonEmpty &&
        value.coveredVolumes > 0 && value.coveredVolumes < value.expectedVolumes &&
        errorsValid
      case "unavailable" =>
        value.availableBytes.isEmpty && value.coveredVolumes == 0 && errorsValid
      case _ => false

  private def validateTotal(
      observed: Option[Long],
      total: Option[Long]
  ): Either[String, Unit] =
    Either.cond(
      observed.nonEmpty && observed == total,
      (),
      "observed byte total does not match allocated sources"
    )
