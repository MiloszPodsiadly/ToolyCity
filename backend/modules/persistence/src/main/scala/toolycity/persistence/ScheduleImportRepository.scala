package toolycity.persistence

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import java.security.MessageDigest
import java.sql.{Connection, PreparedStatement, ResultSet, Types}
import java.time.{DayOfWeek, LocalDate}
import java.util.HexFormat
import java.util.UUID
import scala.concurrent.duration.FiniteDuration
import scala.util.Using
import toolycity.domain.*

enum ScheduleImportPhase:
  case Staging
  case Materializing
  case Ready
  case Failed

enum StorageAdmissionFailureKind:
  case MeasurementUnavailable
  case MeasurementStale
  case MeasurementIncomplete
  case MeasurementInvalid
  case CapacityLimited
  case InvalidRequest
  case IdentityMismatch
  case IntegrityViolation

  def recoverable: Boolean =
    this match
      case MeasurementUnavailable | MeasurementStale | MeasurementIncomplete |
          CapacityLimited =>
        true
      case MeasurementInvalid | InvalidRequest | IdentityMismatch |
          IntegrityViolation =>
        false

final class ScheduleImportFailure(
    val code: String,
    message: String,
    val storageAdmissionFailure: Option[StorageAdmissionFailureKind] = None
) extends IllegalStateException(message)

final class ScheduleImportInProgress
    extends IllegalStateException(
      "an equivalent schedule import is in progress; retry after it completes"
    )

final case class ScheduleImportOwner(
    providerId: ProviderId,
    datasetId: DatasetId,
    feedId: FeedId,
    purpose: AdmissionPurpose,
    regionId: Option[RegionId] = None,
    networkId: Option[NetworkId] = None
)

private[toolycity] final case class ScheduleImportReuse(
    versionId: ScheduleVersionId,
    receiptRequired: Boolean
)

private[toolycity] final case class ScheduleImportReceipt(
    versionId: ScheduleVersionId,
    created: Boolean
)

sealed trait ScheduleImportEntity

object ScheduleImportEntity:
  final case class AgencyValue(value: Agency) extends ScheduleImportEntity
  final case class OperatorValue(value: Operator) extends ScheduleImportEntity
  final case class RouteValue(value: Route) extends ScheduleImportEntity
  final case class StopAreaValue(value: StopArea) extends ScheduleImportEntity
  final case class StopValue(value: Stop) extends ScheduleImportEntity
  final case class TripValue(value: Trip) extends ScheduleImportEntity
  final case class CalendarValue(value: ServiceCalendar)
      extends ScheduleImportEntity
  final case class ShapeValue(value: RouteShape) extends ScheduleImportEntity

final case class ScheduleImportRecord(
    kind: String,
    sourceId: String,
    identity: Array[Byte],
    approximateBytes: Long,
    sqlRows: Int,
    entity: ScheduleImportEntity,
    children: Int,
    sqlParameters: Int
)

final class ScheduleImportRepository private (
    transactions: JdbcTransactionRunner,
    schedules: ScheduleRepository
):
  private val CurrentContentIdentityVersion = 3
  private val PreAccessibilityContentIdentityVersion = 1
  private val PreProvenanceContentIdentityVersion = 2
  private val SupportedContentIdentityVersions = Set(
    PreAccessibilityContentIdentityVersion,
    PreProvenanceContentIdentityVersion,
    CurrentContentIdentityVersion
  )

  private[toolycity] def importOwnerLock(
      attemptId: UUID
  ): Resource[IO, Boolean] =
    transactions.advisoryLock(s"toolycity:schedule-import:$attemptId")

  private[toolycity] def importContentAddressedLocks(
      attemptId: UUID,
      owner: ScheduleImportOwner,
      contentIdentity: Array[Byte]
  ): Resource[IO, Boolean] =
    if attemptId == null || owner == null || contentIdentity == null ||
      contentIdentity.length != 32
    then
      Resource.eval(
        IO.raiseError(
          ScheduleImportFailure(
            "invalid_schedule",
            "content-addressed import identity is invalid"
          )
        )
      )
    else
      val content = HexFormat.of().formatHex(contentIdentity)
      transactions.advisoryLocks(
        Vector(
          s"toolycity:schedule-import:$attemptId",
          s"toolycity:schedule-content:${owner.providerId.value}:${owner.datasetId.value}:${encodePurpose(owner.purpose)}:$content"
        )
      )

  private[toolycity] def completedSourceVersion(
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      expectedContentIdentity: Array[Byte],
      maxCompletedReuseReceiptsPerDataset: Int =
        ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset
  ): IO[Option[ScheduleImportReuse]] =
    if attemptId == null || owner == null || version == null ||
      expectedContentIdentity == null || expectedContentIdentity.length != 32 ||
      maxCompletedReuseReceiptsPerDataset <= 0 ||
      maxCompletedReuseReceiptsPerDataset >
        ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "content-addressed import identity is invalid"
        )
      )
    else
      transactions.transaction { connection =>
        if version.datasetId != owner.datasetId ||
          owner.providerId != owner.datasetId.providerId ||
          owner.feedId == null || owner.feedId.providerId != owner.providerId ||
          owner.purpose == null
        then
          throw ScheduleImportFailure(
            "invalid_schedule",
            "schedule owner is inconsistent"
          )
        findSourceAttempt(connection, "attempt_id = ?")(
          _.setObject(1, attemptId)
        ) match
          case Some(_) =>
            val lockedOwner = lockControlThenAttempt(
              connection,
              attemptId,
              Set("staging", "ready", "active", "superseded", "failed"),
              Set("staging", "validating", "materializing", "complete")
            )
            if lockedOwner != owner then
              throw ScheduleImportFailure(
                "content_conflict",
                "attempt ownership conflicts"
              )
            validateCatalogAdmission(connection, owner)
            validateVersionTimezone(connection, version)
            val lockedAttempt = findSourceAttempt(connection, "attempt_id = ?")(
              _.setObject(1, attemptId)
            ).getOrElse(
              throw ScheduleImportFailure(
                "interrupted",
                "schedule import attempt is unavailable"
              )
            )
            requireSameSourceRequest(lockedAttempt, owner, version)
            reusableTarget(
              connection,
              lockedAttempt,
              owner,
              version,
              expectedContentIdentity
            ).map(ScheduleImportReuse(_, receiptRequired = false))
          case None =>
            lockExistingControlRow(connection, owner)
            validateCatalogAdmission(connection, owner)
            validateVersionTimezone(connection, version)
            val sourceStatus = sourceAttemptStatus(connection, owner, version)
            if sourceStatus._1 > 0L then
              val distinctResults = scalarLong(
                connection,
                """SELECT count(DISTINCT content_version_id)
                  |FROM toolycity.schedule_import_attempt
                  |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
                  |  AND admission_purpose = ? AND requested_version_id = ?
                  |  AND state IN ('ready', 'active', 'superseded')
                  |  AND phase = 'complete' AND content_version_id IS NOT NULL""".stripMargin
              )(statement => bindSourceRequest(statement, owner, version))
              if distinctResults != 1L then
                throw ScheduleImportFailure(
                  "content_conflict",
                  "archive fingerprint maps to conflicting schedule versions"
                )
              val attempt = findSourceAttempt(
                connection,
                "provider_id = ? AND dataset_id = ? AND feed_id = ? AND admission_purpose = ? AND requested_version_id = ? AND state IN ('ready', 'active', 'superseded') AND phase = 'complete'",
                forUpdate = true
              )(statement => bindSourceRequest(statement, owner, version))
                .getOrElse(
                  throw ScheduleImportFailure(
                    "interrupted",
                    "completed archive evidence is unavailable"
                  )
                )
              requireSameSourceRequest(attempt, owner, version)
              reusableTarget(
                connection,
                attempt,
                owner,
                version,
                expectedContentIdentity
              ).map { canonicalVersionId =>
                requireReuseReceiptCapacity(
                  connection,
                  owner.datasetId,
                  maxCompletedReuseReceiptsPerDataset
                )
                ScheduleImportReuse(
                  canonicalVersionId,
                  receiptRequired = true
                )
              }
            else if sourceStatus._2 > 0L then throw new ScheduleImportInProgress
            else if sourceStatus._3 > 0L then
              throw ScheduleImportFailure(
                "interrupted",
                "a previous import of this archive failed and requires cleanup"
              )
            else
              val canonicalTarget = existingCanonicalVersion(
                connection,
                owner,
                expectedContentIdentity
              )
              canonicalTarget.foreach(targetId =>
                verifyReusableTargetEvidence(
                  connection,
                  targetId,
                  owner,
                  expectedContentIdentity
                )
              )
              if canonicalTarget.nonEmpty then
                requireReuseReceiptCapacity(
                  connection,
                  owner.datasetId,
                  maxCompletedReuseReceiptsPerDataset
                )
              None
      }

  private[toolycity] def recordCompletedSourceVersionReceipt(
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      expectedContentIdentity: Array[Byte],
      expectedVersionId: ScheduleVersionId,
      reservationId: UUID,
      fenceEpoch: Long,
      maxCompletedReuseReceiptsPerDataset: Int
  ): IO[Option[ScheduleImportReceipt]] =
    if attemptId == null || owner == null || version == null ||
      expectedContentIdentity == null || expectedContentIdentity.length != 32 ||
      expectedVersionId == null || reservationId == null || fenceEpoch <= 0L ||
      maxCompletedReuseReceiptsPerDataset <= 0 ||
      maxCompletedReuseReceiptsPerDataset >
        ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "content-addressed import identity is invalid"
        )
      )
    else
      transactions.transaction { connection =>
        if version.datasetId != owner.datasetId ||
          owner.providerId != owner.datasetId.providerId ||
          owner.feedId == null || owner.feedId.providerId != owner.providerId ||
          owner.purpose == null || expectedVersionId.datasetId != owner.datasetId
        then
          throw ScheduleImportFailure(
            "invalid_schedule",
            "schedule owner is inconsistent"
          )

        findSourceAttempt(connection, "attempt_id = ?")(
          _.setObject(1, attemptId)
        ) match
          case Some(_) =>
            val lockedOwner = lockControlThenAttempt(
              connection,
              attemptId,
              Set("staging", "ready", "active", "superseded", "failed"),
              Set("staging", "validating", "materializing", "complete")
            )
            if lockedOwner != owner then
              throw ScheduleImportFailure(
                "content_conflict",
                "attempt ownership conflicts"
              )
            validateCatalogAdmission(connection, owner)
            validateVersionTimezone(connection, version)
            val lockedAttempt = findSourceAttempt(connection, "attempt_id = ?")(
              _.setObject(1, attemptId)
            ).getOrElse(
              throw ScheduleImportFailure(
                "interrupted",
                "schedule import attempt is unavailable"
              )
            )
            requireSameSourceRequest(lockedAttempt, owner, version)
            reusableTarget(
              connection,
              lockedAttempt,
              owner,
              version,
              expectedContentIdentity
            ).map { existingVersionId =>
              if existingVersionId != expectedVersionId then
                throw ScheduleImportFailure(
                  "content_conflict",
                  "attempt resolves to a different canonical schedule version"
                )
              ScheduleImportReceipt(existingVersionId, created = false)
            }
          case None =>
            lockExistingControlRow(connection, owner)
            validateCatalogAdmission(connection, owner)
            validateVersionTimezone(connection, version)
            val sourceStatus = sourceAttemptStatus(connection, owner, version)
            if sourceStatus._1 == 0L then
              if sourceStatus._2 > 0L then throw new ScheduleImportInProgress
              else if sourceStatus._3 > 0L then
                throw ScheduleImportFailure(
                  "interrupted",
                  "a previous import of this archive failed and requires cleanup"
                )
              else None
            else
              val distinctResults = scalarLong(
                connection,
                """SELECT count(DISTINCT content_version_id)
                  |FROM toolycity.schedule_import_attempt
                  |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
                  |  AND admission_purpose = ? AND requested_version_id = ?
                  |  AND state IN ('ready', 'active', 'superseded')
                  |  AND phase = 'complete' AND content_version_id IS NOT NULL""".stripMargin
              )(statement => bindSourceRequest(statement, owner, version))
              if distinctResults != 1L then
                throw ScheduleImportFailure(
                  "content_conflict",
                  "archive fingerprint maps to conflicting schedule versions"
                )
              val source = findSourceAttempt(
                connection,
                "provider_id = ? AND dataset_id = ? AND feed_id = ? AND admission_purpose = ? AND requested_version_id = ? AND state IN ('ready', 'active', 'superseded') AND phase = 'complete'",
                forUpdate = true
              )(statement => bindSourceRequest(statement, owner, version))
                .getOrElse(
                  throw ScheduleImportFailure(
                    "interrupted",
                    "completed archive evidence is unavailable"
                  )
                )
              requireSameSourceRequest(source, owner, version)
              val canonicalVersionId = reusableTarget(
                connection,
                source,
                owner,
                version,
                expectedContentIdentity
              ).getOrElse(
                throw ScheduleImportFailure(
                  "interrupted",
                  "completed archive evidence is unavailable"
                )
              )
              if canonicalVersionId != expectedVersionId then
                throw ScheduleImportFailure(
                  "content_conflict",
                  "archive fingerprint resolved to a different canonical version"
                )
              requireReuseReceiptCapacity(
                connection,
                owner.datasetId,
                maxCompletedReuseReceiptsPerDataset
              )
              StorageReservationGate.consume(
                connection,
                reservationId,
                "schedule_import",
                attemptId.toString,
                fenceEpoch,
                1L,
                8192L
              )
              insertCompletedReceipt(
                connection,
                attemptId,
                owner,
                version,
                expectedContentIdentity,
                CurrentContentIdentityVersion,
                canonicalVersionId
              )
              pinReadyVersionRetentionAge(connection, owner, canonicalVersionId)
              Some(ScheduleImportReceipt(canonicalVersionId, created = true))
      }

  private[toolycity] def begin(
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      maxConcurrentAttempts: Int,
      reservationId: UUID,
      fenceEpoch: Long
  ): IO[ScheduleImportPhase] =
    transactions.transaction { connection =>
      val existing = findAttempt(connection, attemptId)
      existing match
        case Some(
              (
                providerId,
                datasetId,
                requestedVersionId,
                feedId,
                purpose,
                _,
                _
              )
            ) =>
          if providerId != owner.providerId.value ||
            datasetId != owner.datasetId.value ||
            requestedVersionId != version.id.value ||
            feedId != owner.feedId.value || purpose != encodePurpose(
              owner.purpose
            )
          then
            throw ScheduleImportFailure(
              "content_conflict",
              "attempt ownership conflicts"
            )
          val lockedOwner = lockControlThenAttempt(
            connection,
            attemptId,
            Set("staging", "ready", "active", "superseded", "failed"),
            Set("staging", "validating", "materializing", "complete")
          )
          if lockedOwner != owner then
            throw ScheduleImportFailure(
              "content_conflict",
              "attempt ownership conflicts"
            )
          validateCatalogAdmission(connection, owner)
          validateVersionTimezone(connection, version)
          val lockedAttempt = findSourceAttempt(connection, "attempt_id = ?")(
            _.setObject(1, attemptId)
          ).getOrElse(
            throw ScheduleImportFailure(
              "interrupted",
              "schedule import attempt is unavailable"
            )
          )
          requireSameSourceRequest(lockedAttempt, owner, version)
          decodePhase(lockedAttempt.phase, lockedAttempt.state)
        case None =>
          if version.datasetId != owner.datasetId ||
            owner.providerId != owner.datasetId.providerId ||
            owner.feedId.providerId != owner.providerId
          then
            throw ScheduleImportFailure(
              "invalid_schedule",
              "schedule owner is inconsistent"
            )
          ensureControlRow(connection, owner)
          lockControl(connection, owner)
          validateCatalogAdmission(connection, owner)
          validateVersionTimezone(connection, version)
          val activeAttempts = scalarLong(
            connection,
            """SELECT count(*) FROM toolycity.schedule_import_attempt
              |WHERE provider_id = ? AND dataset_id = ? AND state = 'staging'""".stripMargin
          ) { statement =>
            statement.setString(1, owner.providerId.value)
            statement.setString(2, owner.datasetId.value)
          }
          if maxConcurrentAttempts <= 0 || activeAttempts >= maxConcurrentAttempts
          then
            throw ScheduleImportFailure(
              "limit_exceeded",
              "concurrent schedule import limit reached"
            )
          val sourceTermsRows = version.sourceProvenance.fold(0L)(
            _.terms.size.toLong
          )
          val sourceProvenanceBytes = version.sourceProvenance.fold(0L)(
            _.estimatedStorageBytes
          )
          StorageReservationGate.consume(
            connection,
            reservationId,
            "schedule_import",
            attemptId.toString,
            fenceEpoch,
            Math.addExact(1L, sourceTermsRows),
            Math.addExact(8192L, sourceProvenanceBytes)
          )
          insertAttempt(connection, attemptId, owner, version)
          schedules.putVersion(connection, version)
          execute(
            connection,
            """UPDATE toolycity.schedule_import_attempt attempt
              |SET time_zone_id = version.time_zone_id
              |FROM toolycity.schedule_version version
              |WHERE attempt.attempt_id = ? AND version.provider_id = attempt.provider_id
              |AND version.dataset_id = attempt.dataset_id AND version.version_id = attempt.requested_version_id""".stripMargin
          )(_.setObject(1, attemptId))
          execute(
            connection,
            """UPDATE toolycity.schedule_version
              |SET materializing_attempt_id = ?
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
          ) { statement =>
            statement.setObject(1, attemptId)
            statement.setString(2, owner.providerId.value)
            statement.setString(3, owner.datasetId.value)
            statement.setString(4, version.id.value)
          }
          ScheduleImportPhase.Staging
    }

  private[toolycity] def append(
      attemptId: UUID,
      records: Vector[ScheduleImportRecord],
      maxTotalRecords: Long,
      maxTotalSqlRows: Long,
      maxTotalBytes: Long,
      reservationId: UUID,
      fenceEpoch: Long
  ): IO[Unit] =
    if records == null || records.exists(_ == null) then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule import batch contains an invalid record"
        )
      )
    else if maxTotalRecords <= 0L || maxTotalSqlRows <= 0L || maxTotalBytes <= 0L
    then
      IO.raiseError(
        ScheduleImportFailure(
          "limit_exceeded",
          "schedule import totals must be positive"
        )
      )
    else if records.isEmpty then IO.unit
    else
      transactions.transaction { connection =>
        val owner = lockControlThenAttempt(
          connection,
          attemptId,
          Set("staging"),
          Set("staging")
        )
        validateCatalogAdmission(connection, owner)
        records.foreach(validateRecordEnvelope)
        val distinct = distinctRecords(records)
        val versionId = requestVersionId(connection, attemptId)
        distinct.foreach(record =>
          validateOwnership(owner.datasetId, versionId, record.entity)
        )
        val added = distinct.filterNot(record =>
          existingIdentity(connection, attemptId, record) match
            case Some(value) if MessageDigest.isEqual(value, record.identity) =>
              true
            case Some(_) =>
              throw ScheduleImportFailure(
                "content_conflict",
                "a source record changed during retry"
              )
            case None => false
        )
        val rows = added.flatMap(stageRows(attemptId, _))
        val current = queryOne(
          connection,
          """SELECT record_count, sql_row_count, estimated_bytes
          |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
        )(_.setObject(1, attemptId))(result =>
          (result.getLong(1), result.getLong(2), result.getLong(3))
        ).getOrElse(
          throw ScheduleImportFailure(
            "interrupted",
            "schedule import attempt is unavailable"
          )
        )
        val nextRecords = checkedAdd(current._1, added.size.toLong)
        val nextRows = checkedAdd(current._2, rows.size.toLong)
        val addedBytes = added.foldLeft(0L)((total, record) =>
          checkedAdd(total, record.approximateBytes)
        )
        val nextBytes = checkedAdd(current._3, addedBytes)
        if nextRecords > maxTotalRecords || nextRows > maxTotalSqlRows || nextBytes > maxTotalBytes
        then
          throw ScheduleImportFailure(
            "limit_exceeded",
            "schedule import exceeds its configured total limit"
          )
        if added.nonEmpty then
          val stagingBytes = checkedAdd(
            addedBytes,
            Math.multiplyExact(
              rows.size.toLong,
              StorageReservationGate.ScheduleRowOverheadBytes
            )
          )
          StorageReservationGate.consume(
            connection,
            reservationId,
            "schedule_import",
            attemptId.toString,
            fenceEpoch,
            rows.size.toLong,
            stagingBytes,
            "staging"
          )
        rows.groupBy(_.table).foreach { (table, tableRows) =>
          val columns = tableRows.head.columns
          if tableRows.exists(_.columns != columns) then
            throw ScheduleImportFailure(
              "invalid_schedule",
              "staging row layout is inconsistent"
            )
          batchInsert(connection, table, columns, tableRows.map(_.values))
        }
        if added.nonEmpty then
          execute(
            connection,
            """UPDATE toolycity.schedule_import_attempt
            |SET record_count = record_count + ?, sql_row_count = sql_row_count + ?,
            |    estimated_bytes = estimated_bytes + ?, updated_at = clock_timestamp()
            |WHERE attempt_id = ? AND state = 'staging' AND phase = 'staging'""".stripMargin
          ) { statement =>
            statement.setLong(1, added.size.toLong)
            statement.setLong(2, rows.size.toLong)
            statement.setLong(3, addedBytes)
            statement.setObject(4, attemptId)
            if statement.executeUpdate() != 1 then
              throw ScheduleImportFailure(
                "interrupted",
                "schedule import attempt is no longer writable"
              )
          }
      }

  private[toolycity] def complete(
      attemptId: UUID,
      allowEmpty: Boolean,
      materializationPageRows: Int,
      reservationId: UUID,
      fenceEpoch: Long,
      beforeMaterializationPage: IO[Unit],
      expectedContentIdentity: Option[Array[Byte]] = None,
      maxCompletedReuseReceiptsPerDataset: Int =
        ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset
  ): IO[Option[ScheduleVersionId]] =
    if materializationPageRows <= 0 ||
      maxCompletedReuseReceiptsPerDataset <= 0 ||
      maxCompletedReuseReceiptsPerDataset >
        ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset
    then
      IO.raiseError(
        ScheduleImportFailure(
          "limit_exceeded",
          "materialization and reuse receipt limits must be valid"
        )
      )
    else
      prepare(
        attemptId,
        allowEmpty,
        reservationId,
        fenceEpoch,
        expectedContentIdentity,
        maxCompletedReuseReceiptsPerDataset
      ).flatMap {
        case CompleteResult.Ready(versionId)       => IO.pure(Some(versionId))
        case CompleteResult.Materialize(versionId) =>
          materialize(
            attemptId,
            materializationPageRows,
            reservationId,
            fenceEpoch,
            beforeMaterializationPage
          ) *> finalizeReady(
            attemptId,
            reservationId,
            fenceEpoch
          ).as(Some(versionId))
      }

  def resultVersion(attemptId: UUID): IO[Option[ScheduleVersionId]] =
    transactions.transaction { connection =>
      queryOne(
        connection,
        """SELECT attempt.provider_id, attempt.dataset_id, attempt.content_version_id
          |FROM toolycity.schedule_import_attempt AS attempt
          |JOIN toolycity.schedule_version_readable AS version
          |  ON version.provider_id = attempt.provider_id
          | AND version.dataset_id = attempt.dataset_id
          | AND version.version_id = attempt.content_version_id
          |WHERE attempt.attempt_id = ? AND attempt.state IN ('ready', 'active', 'superseded')""".stripMargin
      )(_.setObject(1, attemptId)) { result =>
        val provider = ProviderId
          .from(result.getString(1))
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored provider id is invalid"
              ),
            identity
          )
        val dataset = DatasetId
          .from(provider, result.getString(2))
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored dataset id is invalid"
              ),
            identity
          )
        versionIdFor(dataset, result.getString(3))
      }
    }

  def usage(attemptId: UUID): IO[(Long, Long)] =
    transactions.transaction { connection =>
      queryOne(
        connection,
        """SELECT sql_row_count, estimated_bytes
          |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
      )(_.setObject(1, attemptId))(result =>
        (result.getLong(1), result.getLong(2))
      )
        .getOrElse(
          throw ScheduleImportFailure(
            "interrupted",
            "schedule import attempt is unavailable"
          )
        )
    }

  private[toolycity] def fail(attemptId: UUID, code: String): IO[Unit] =
    val safeCode =
      if Set(
          "provider_error",
          "stream_error",
          "limit_exceeded",
          "invalid_schedule",
          "empty_schedule",
          "content_conflict",
          "storage_rejected",
          "interrupted"
        ).contains(code)
      then code
      else "stream_error"
    transactions.transaction { connection =>
      findAttempt(connection, attemptId).foreach {
        case (provider, dataset, _, _, _, _, state) =>
          if state == "staging" then
            val owner = ownerFrom(connection, provider, dataset, attemptId)
            lockControl(connection, owner)
            execute(
              connection,
              """UPDATE toolycity.schedule_import_attempt
              |SET state = 'failed', failure_code = ?, updated_at = clock_timestamp()
              |WHERE attempt_id = ? AND state = 'staging'""".stripMargin
            ) { statement =>
              statement.setString(1, safeCode)
              statement.setObject(2, attemptId)
            }
            execute(
              connection,
              """UPDATE toolycity.schedule_version
              |SET visibility_state = 'failed', retired_at = clock_timestamp()
              |WHERE materializing_attempt_id = ? AND visibility_state = 'staging'""".stripMargin
            )(_.setObject(1, attemptId))
      }
    }

  private[toolycity] def activate(
      versionId: ScheduleVersionId,
      serviceDate: LocalDate
  ): IO[Unit] =
    transactions.transaction { connection =>
      val owner = ScheduleImportOwner(
        versionId.datasetId.providerId,
        versionId.datasetId,
        null,
        AdmissionPurpose.Production
      )
      ensureControlRow(connection, owner)
      lockControl(connection, owner)
      val target = queryOne(
        connection,
        """SELECT visibility_state, effective_start, effective_end, content_identity,
          |activated_for_service_date, materializing_attempt_id
          |FROM toolycity.schedule_version
          |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
          |FOR UPDATE""".stripMargin
      ) { statement =>
        statement.setString(1, versionId.datasetId.providerId.value)
        statement.setString(2, versionId.datasetId.value)
        statement.setString(3, versionId.value)
      } { result =>
        (
          result.getString(1),
          Option(result.getObject(2, classOf[LocalDate])),
          Option(result.getObject(3, classOf[LocalDate])),
          result.getBytes(4),
          Option(result.getObject(5, classOf[LocalDate])),
          Option(result.getObject(6, classOf[UUID]))
        )
      }.getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "schedule version is unavailable"
        )
      )
      val eligibleState = target._1 == "ready" || target._1 == "active"
      val eligible =
        eligibleState && target._2.exists(!_.isAfter(serviceDate)) &&
          target._3.exists(!_.isBefore(serviceDate)) && target._4 != null
      if !eligible then
        throw ScheduleImportFailure(
          "invalid_schedule",
          "schedule version is not eligible for the requested service date"
        )
      validateVersionCatalogAdmission(connection, versionId)
      val materializingAttemptId = target._6.getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "schedule version has no canonical materializing attempt"
        )
      )
      val materializer = queryOne(
        connection,
        """SELECT provider_id, dataset_id, content_version_id,
          |admission_purpose, state, phase, completed_at
          |FROM toolycity.schedule_import_attempt
          |WHERE attempt_id = ? FOR UPDATE""".stripMargin
      )(_.setObject(1, materializingAttemptId))(result =>
        (
          result.getString(1),
          result.getString(2),
          Option(result.getString(3)),
          result.getString(4),
          result.getString(5),
          result.getString(6),
          Option(result.getObject(7, classOf[java.time.OffsetDateTime]))
        )
      ).getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "canonical materializing attempt is unavailable"
        )
      )
      if materializer._1 != versionId.datasetId.providerId.value ||
        materializer._2 != versionId.datasetId.value ||
        materializer._3 != Some(versionId.value) ||
        materializer._4 != "production" ||
        materializer._5 != target._1 || materializer._6 != "complete" ||
        materializer._7.isEmpty
      then
        throw ScheduleImportFailure(
          "invalid_schedule",
          "canonical materializing attempt is inconsistent with the schedule version"
        )
      val previous = queryOne(
        connection,
        """SELECT active_version_id, active_attempt_id, revision FROM toolycity.schedule_dataset_control
          |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
      ) { statement =>
        statement.setString(1, versionId.datasetId.providerId.value)
        statement.setString(2, versionId.datasetId.value)
      }(result =>
        (
          Option(result.getString(1)),
          Option(result.getObject(2, classOf[UUID])),
          result.getLong(3)
        )
      ).getOrElse((None, None, 0L))
      if target._1 == "active" &&
        (previous._1 != Some(versionId.value) ||
          previous._2 != Some(materializingAttemptId))
      then
        throw ScheduleImportFailure(
          "invalid_schedule",
          "active schedule control does not reference its canonical materializer"
        )
      val nextRevision = try Math.addExact(previous._3, 1L)
      catch
        case _: ArithmeticException =>
          throw ScheduleImportFailure(
            "limit_exceeded",
            "schedule activation revision limit reached"
          )
      if target._1 == "active" then
        if target._5.exists(serviceDate.isBefore) then
          execute(
            connection,
            """UPDATE toolycity.schedule_version
              |SET activated_for_service_date = ?, activation_revision = ?
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
              |AND visibility_state = 'active'""".stripMargin
          ) { statement =>
            statement.setObject(1, serviceDate)
            statement.setLong(2, nextRevision)
            statement.setString(3, versionId.datasetId.providerId.value)
            statement.setString(4, versionId.datasetId.value)
            statement.setString(5, versionId.value)
          }
        execute(
          connection,
          """UPDATE toolycity.schedule_dataset_control
            |SET active_service_date = ?, revision = ?, updated_at = clock_timestamp()
            |WHERE provider_id = ? AND dataset_id = ? AND active_version_id = ?""".stripMargin
        ) { statement =>
          statement.setObject(1, serviceDate)
          statement.setLong(2, nextRevision)
          statement.setString(3, versionId.datasetId.providerId.value)
          statement.setString(4, versionId.datasetId.value)
          statement.setString(5, versionId.value)
        }
      else
        previous._1.filter(_ != versionId.value).foreach { oldVersion =>
          execute(
            connection,
            """UPDATE toolycity.schedule_version
            |SET visibility_state = 'superseded', retired_at = clock_timestamp()
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND visibility_state = 'active'""".stripMargin
          ) { statement =>
            statement.setString(1, versionId.datasetId.providerId.value)
            statement.setString(2, versionId.datasetId.value)
            statement.setString(3, oldVersion)
          }
        }
        previous._2.foreach { oldAttempt =>
          execute(
            connection,
            """UPDATE toolycity.schedule_import_attempt SET state = 'superseded', updated_at = clock_timestamp()
              |WHERE attempt_id = ? AND state = 'active'""".stripMargin
          )(_.setObject(1, oldAttempt))
        }
        execute(
          connection,
          """UPDATE toolycity.schedule_version
            |SET visibility_state = 'active', activated_for_service_date = ?, activation_revision = ?
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND visibility_state = 'ready'""".stripMargin
        ) { statement =>
          statement.setObject(1, serviceDate)
          statement.setLong(2, nextRevision)
          statement.setString(3, versionId.datasetId.providerId.value)
          statement.setString(4, versionId.datasetId.value)
          statement.setString(5, versionId.value)
          if statement.executeUpdate() != 1 then
            throw ScheduleImportFailure(
              "content_conflict",
              "schedule version changed during activation"
            )
        }
        execute(
          connection,
          """UPDATE toolycity.schedule_import_attempt SET state = 'active', updated_at = clock_timestamp()
            |WHERE attempt_id = ? AND state = 'ready' AND phase = 'complete'
            |AND provider_id = ? AND dataset_id = ? AND content_version_id = ?
            |AND admission_purpose = 'production'""".stripMargin
        ) { statement =>
          statement.setObject(1, materializingAttemptId)
          statement.setString(2, versionId.datasetId.providerId.value)
          statement.setString(3, versionId.datasetId.value)
          statement.setString(4, versionId.value)
          if statement.executeUpdate() != 1 then
            throw ScheduleImportFailure(
              "content_conflict",
              "schedule import changed during activation"
            )
        }
        execute(
          connection,
          """UPDATE toolycity.schedule_dataset_control
            |SET active_version_id = ?, active_attempt_id = ?, active_service_date = ?,
            |    revision = ?, updated_at = clock_timestamp()
            |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
        ) { statement =>
          statement.setString(1, versionId.value)
          statement.setObject(2, materializingAttemptId)
          statement.setObject(3, serviceDate)
          statement.setLong(4, nextRevision)
          statement.setString(5, versionId.datasetId.providerId.value)
          statement.setString(6, versionId.datasetId.value)
        }
    }

  def activeVersion(
      datasetId: DatasetId,
      serviceDate: LocalDate
  ): IO[Option[ScheduleVersionId]] =
    transactions.transaction { connection =>
      queryOne(
        connection,
        """SELECT version.version_id
          |FROM toolycity.schedule_version_readable AS version
          |WHERE version.provider_id = ? AND version.dataset_id = ?
          |  AND version.visibility_state IN ('active', 'superseded')
          |  AND version.activated_for_service_date <= ?
          |  AND version.effective_start <= ? AND version.effective_end >= ?
          |ORDER BY version.activation_revision DESC, version.version_id COLLATE "C" DESC
          |LIMIT 1""".stripMargin
      ) { statement =>
        statement.setString(1, datasetId.providerId.value)
        statement.setString(2, datasetId.value)
        statement.setObject(3, serviceDate)
        statement.setObject(4, serviceDate)
        statement.setObject(5, serviceDate)
      } { result =>
        ScheduleVersionId
          .from(datasetId, result.getString(1))
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored active version id is invalid"
              ),
            identity
          )
      }
    }

  /** Selects active versions and any date-eligible versions matching the
    * publisher label from one PostgreSQL statement snapshot.
    */
  def versionSelections(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionLabel: Option[String]
  ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
    versionSelectionsWithin(datasetId, tripReferences, sourceVersionLabel, None)

  def versionSelections(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionLabel: Option[String],
      timeout: FiniteDuration
  ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
    versionSelectionsWithin(
      datasetId,
      tripReferences,
      sourceVersionLabel,
      Some(timeout)
    )

  private def versionSelectionsWithin(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionLabel: Option[String],
      timeout: Option[FiniteDuration]
  ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
    if datasetId == null || tripReferences == null || sourceVersionLabel == null ||
      tripReferences.exists(reference =>
        reference == null || reference._1 == null ||
          reference._2.namespace != SourceNamespace.forDataset(datasetId)
      ) || sourceVersionLabel.exists(_.isEmpty) || tripReferences.size > 20000
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule version selection input is invalid"
        )
      )
    else
      val references = tripReferences.distinct.sortBy { case (date, tripId) =>
        (date.toString, tripId.value)
      }
      if references.isEmpty then IO.pure(Map.empty)
      else
        val read
            : Connection => Map[(LocalDate, TripId), ScheduleVersionSelection] =
          connection =>
            val requestedReferences = references
              .map(_ => "(CAST(? AS date), CAST(? AS text) COLLATE \"C\")")
              .mkString(", ")
            val labelSelection = sourceVersionLabel match
              case Some(_) =>
                """LEFT JOIN LATERAL (
                |  SELECT version.version_id
                |  FROM toolycity.schedule_version_readable AS version
                |  WHERE version.provider_id = ? AND version.dataset_id = ?
                |    AND version.visibility_state IN ('active', 'superseded')
                |    AND version.source_version_label = ?
                |    AND version.activated_for_service_date <= requested.service_date
                |    AND version.effective_start <= requested.service_date
                |    AND version.effective_end >= requested.service_date
                |    AND EXISTS (
                |      SELECT 1
                |      FROM toolycity.schedule_trip_readable AS trip
                |      WHERE trip.provider_id = version.provider_id
                |        AND trip.dataset_id = version.dataset_id
                |        AND trip.version_id = version.version_id
                |        AND trip.trip_id = requested.trip_id
                |    )
                |  ORDER BY version.version_id COLLATE "C"
                |  LIMIT 2
                |) AS matching ON TRUE""".stripMargin
              case None =>
                "LEFT JOIN LATERAL (SELECT NULL::text AS version_id) AS matching ON TRUE"
            val sql =
              s"""WITH requested(service_date, trip_id) AS (VALUES $requestedReferences)
               |SELECT requested.service_date, requested.trip_id,
               |       active.version_id, matching.version_id
               |FROM requested
               |LEFT JOIN LATERAL (
               |  SELECT version.version_id
               |  FROM toolycity.schedule_version_readable AS version
               |  WHERE version.provider_id = ? AND version.dataset_id = ?
               |    AND version.visibility_state IN ('active', 'superseded')
               |    AND version.activated_for_service_date <= requested.service_date
               |    AND version.effective_start <= requested.service_date
               |    AND version.effective_end >= requested.service_date
               |  ORDER BY version.activation_revision DESC,
               |           version.version_id COLLATE "C" DESC
               |  LIMIT 1
               |) AS active ON TRUE
               |$labelSelection
               |ORDER BY requested.service_date, requested.trip_id,
               |         matching.version_id""".stripMargin
            Using.Manager { use =>
              val statement = use(connection.prepareStatement(sql))
              var parameter = 1
              references.foreach { case (date, tripId) =>
                statement.setObject(parameter, date)
                statement.setString(parameter + 1, tripId.value)
                parameter += 2
              }
              statement.setString(parameter, datasetId.providerId.value)
              statement.setString(parameter + 1, datasetId.value)
              parameter += 2
              sourceVersionLabel.foreach { label =>
                statement.setString(parameter, datasetId.providerId.value)
                statement.setString(parameter + 1, datasetId.value)
                statement.setString(parameter + 2, label)
              }
              JdbcTransactionRunner.applyReadDeadline(connection)
              JdbcTransactionRunner.registerReadStatement(statement)
              val result = use(statement.executeQuery())
              val active = scala.collection.mutable.Map.empty[
                (LocalDate, TripId),
                Option[ScheduleVersionId]
              ]
              val matching = scala.collection.mutable.Map
                .empty[
                  (LocalDate, TripId),
                  Vector[ScheduleVersionId]
                ]
                .withDefaultValue(Vector.empty)
              while result.next() do
                val date = result.getObject(1, classOf[LocalDate])
                val tripId = TripId
                  .from(
                    SourceNamespace.forDataset(datasetId),
                    result.getString(2)
                  )
                  .fold(
                    _ =>
                      throw ScheduleImportFailure(
                        "invalid_schedule",
                        "stored trip id is invalid"
                      ),
                    identity
                  )
                val key = date -> tripId
                val activeId =
                  Option(result.getString(3)).map(decodeVersionId(datasetId, _))
                val matchingId =
                  Option(result.getString(4)).map(decodeVersionId(datasetId, _))
                active.update(key, activeId)
                matchingId.foreach { id =>
                  val current = matching(key)
                  if !current.contains(id) then
                    matching.update(key, current :+ id)
                }
              JdbcTransactionRunner.clearReadStatement(statement)
              references.map { reference =>
                reference -> ScheduleVersionSelection(
                  active.getOrElse(reference, None),
                  matching(reference).take(2)
                )
              }.toMap
            }.get
        timeout.fold(transactions.transaction(read))(value =>
          transactions.readTransaction(value)(read)
        )

  private def decodeVersionId(
      datasetId: DatasetId,
      value: String
  ): ScheduleVersionId =
    ScheduleVersionId
      .from(datasetId, value)
      .fold(
        _ =>
          throw ScheduleImportFailure(
            "invalid_schedule",
            "stored schedule version id is invalid"
          ),
        identity
      )

  private def prepare(
      attemptId: UUID,
      allowEmpty: Boolean,
      reservationId: UUID,
      fenceEpoch: Long,
      expectedContentIdentity: Option[Array[Byte]],
      maxCompletedReuseReceiptsPerDataset: Int
  ): IO[CompleteResult] = transactions.transaction { connection =>
    val owner = lockControlThenAttempt(
      connection,
      attemptId,
      Set("staging"),
      Set("staging", "materializing", "complete")
    )
    validateCatalogAdmission(connection, owner)
    val (phase, versionId, identity, recordCount) = queryOne(
      connection,
      """SELECT phase, content_version_id, content_identity, record_count
        |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
    )(_.setObject(1, attemptId))(result =>
      (
        result.getString(1),
        Option(result.getString(2)),
        Option(result.getBytes(3)),
        result.getLong(4)
      )
    ).getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is unavailable"
      )
    )
    if phase != "complete" then
      StorageReservationGate.assertActive(
        connection,
        reservationId,
        "schedule_import",
        attemptId.toString,
        fenceEpoch
      )
    if phase == "complete" then
      requireExpectedContentIdentity(identity, expectedContentIdentity)
      val id = versionId.getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "completed import has no schedule version"
        )
      )
      CompleteResult.Ready(versionIdFor(owner.datasetId, id))
    else if phase == "materializing" then
      requireExpectedContentIdentity(identity, expectedContentIdentity)
      val id = versionId.getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "materializing import has no schedule version"
        )
      )
      CompleteResult.Materialize(versionIdFor(owner.datasetId, id))
    else
      if recordCount == 0L && !allowEmpty then
        throw ScheduleImportFailure(
          "empty_schedule",
          "empty schedules are not enabled for this source"
        )
      validateStage(connection, attemptId)
      val contentIdentity = calculateContentIdentity(connection, attemptId)
      requireExpectedContentIdentity(
        Some(contentIdentity),
        expectedContentIdentity
      )
      val existing = existingCanonicalVersion(
        connection,
        owner,
        contentIdentity
      ).map(_.value)
      val currentVersion = requestVersionId(connection, attemptId)
      existing match
        case Some(existingId) if existingId != currentVersion.value =>
          val canonicalId = versionIdFor(owner.datasetId, existingId)
          verifyReusableTargetEvidence(
            connection,
            canonicalId,
            owner,
            contentIdentity
          )
          requireReuseReceiptCapacity(
            connection,
            owner.datasetId,
            maxCompletedReuseReceiptsPerDataset
          )
          execute(
            connection,
            """UPDATE toolycity.schedule_version
              |SET visibility_state = 'failed', retired_at = clock_timestamp()
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND visibility_state = 'staging'""".stripMargin
          ) { statement =>
            statement.setString(1, owner.providerId.value)
            statement.setString(2, owner.datasetId.value)
            statement.setString(3, currentVersion.value)
          }
          execute(
            connection,
            """UPDATE toolycity.schedule_import_attempt
              |SET phase = 'complete', state = 'ready', content_identity = ?,
              |    content_version_id = ?, completed_at = clock_timestamp(), updated_at = clock_timestamp()
              |WHERE attempt_id = ?""".stripMargin
          ) { statement =>
            statement.setBytes(1, contentIdentity)
            statement.setString(2, existingId)
            statement.setObject(3, attemptId)
          }
          pinReadyVersionRetentionAge(connection, owner, canonicalId)
          CompleteResult.Ready(canonicalId)
        case _ =>
          execute(
            connection,
            """UPDATE toolycity.schedule_import_attempt
              |SET phase = 'materializing', content_identity = ?, content_version_id = ?, updated_at = clock_timestamp()
              |WHERE attempt_id = ? AND state = 'staging'""".stripMargin
          ) { statement =>
            statement.setBytes(1, contentIdentity)
            statement.setString(2, currentVersion.value)
            statement.setObject(3, attemptId)
          }
          execute(
            connection,
            """INSERT INTO toolycity.schedule_import_materialization (attempt_id, table_name)
              |VALUES (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?),
              |       (?, ?), (?, ?), (?, ?), (?, ?), (?, ?), (?, ?)""".stripMargin
          ) { statement =>
            val names = MaterializationStep.steps.map(_.name)
            names.zipWithIndex.foreach { (name, index) =>
              statement.setObject(index * 2 + 1, attemptId)
              statement.setString(index * 2 + 2, name)
            }
          }
          CompleteResult.Materialize(currentVersion)
  }

  private def materialize(
      attemptId: UUID,
      pageRows: Int,
      reservationId: UUID,
      fenceEpoch: Long,
      beforePage: IO[Unit]
  ): IO[Unit] =
    MaterializationStep.steps.traverse_(step =>
      materializeStep(
        attemptId,
        step,
        pageRows,
        reservationId,
        fenceEpoch,
        beforePage
      )
    )

  private def materializeStep(
      attemptId: UUID,
      step: MaterializationStep,
      pageRows: Int,
      reservationId: UUID,
      fenceEpoch: Long,
      beforePage: IO[Unit]
  ): IO[Unit] =
    def page: IO[Boolean] = transactions.transaction { connection =>
      val owner = lockControlThenAttempt(
        connection,
        attemptId,
        Set("staging"),
        Set("materializing")
      )
      validateCatalogAdmission(connection, owner)
      val lastRowId = scalarLong(
        connection,
        """SELECT last_row_id FROM toolycity.schedule_import_materialization
          |WHERE attempt_id = ? AND table_name = ?""".stripMargin
      ) { statement =>
        statement.setObject(1, attemptId)
        statement.setString(2, step.name)
      }
      val nextLast = queryOne(
        connection,
        s"""SELECT max(row_id) FROM (
           | SELECT row_id FROM toolycity.${step.sourceTable}
           | WHERE attempt_id = ? AND row_id > ? ORDER BY row_id LIMIT ?
           |) page""".stripMargin
      ) { statement =>
        statement.setObject(1, attemptId)
        statement.setLong(2, lastRowId)
        statement.setInt(3, pageRows)
      }(result =>
        Option(result.getObject(1)).map(_ => result.getLong(1))
      ).flatten
      nextLast match
        case None           => false
        case Some(boundary) =>
          StorageReservationGate.assertActive(
            connection,
            reservationId,
            "schedule_import",
            attemptId.toString,
            fenceEpoch
          )
          val insertedRows = scalarLong(
            connection,
            s"""SELECT count(*) FROM toolycity.${step.sourceTable}
              |WHERE attempt_id = ? AND row_id > ? AND row_id <= ?""".stripMargin
          ) { statement =>
            statement.setObject(1, attemptId)
            statement.setLong(2, lastRowId)
            statement.setLong(3, boundary)
          }
          execute(
            connection,
            s"""INSERT INTO toolycity.${step.targetTable}
               |(provider_id, dataset_id, version_id, ${step.targetColumns})
               |SELECT attempt.provider_id, attempt.dataset_id, attempt.requested_version_id, ${step.sourceColumns}
               |FROM toolycity.${step.sourceTable} AS source
               |JOIN toolycity.schedule_import_attempt AS attempt USING (attempt_id)
               |WHERE source.attempt_id = ? AND source.row_id > ? AND source.row_id <= ?
               |ORDER BY source.row_id""".stripMargin
          ) { statement =>
            statement.setObject(1, attemptId)
            statement.setLong(2, lastRowId)
            statement.setLong(3, boundary)
          }
          val (totalSqlRows, totalEstimatedBytes) = queryOne(
            connection,
            """SELECT sql_row_count, estimated_bytes
              |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
          )(_.setObject(1, attemptId))(result =>
            (result.getLong(1), result.getLong(2))
          ).getOrElse(
            throw ScheduleImportFailure(
              "interrupted",
              "schedule import attempt is unavailable"
            )
          )
          val materializedPayloadBytes =
            if totalSqlRows <= 0L then 0L
            else
              val rowCount = insertedRows.toLong
              val base = Math.multiplyExact(
                totalEstimatedBytes / totalSqlRows,
                rowCount
              )
              val remainderBytes = Math.multiplyExact(
                totalEstimatedBytes % totalSqlRows,
                rowCount
              )
              checkedAdd(
                base,
                (remainderBytes + totalSqlRows - 1L) / totalSqlRows
              )
          val materializedBytes = checkedAdd(
            materializedPayloadBytes,
            Math.multiplyExact(
              insertedRows.toLong,
              StorageReservationGate.ScheduleRowOverheadBytes
            )
          )
          StorageReservationGate.consume(
            connection,
            reservationId,
            "schedule_import",
            attemptId.toString,
            fenceEpoch,
            insertedRows.toLong,
            materializedBytes,
            "materialization"
          )
          execute(
            connection,
            """UPDATE toolycity.schedule_import_materialization
              |SET last_row_id = ? WHERE attempt_id = ? AND table_name = ?""".stripMargin
          ) { statement =>
            statement.setLong(1, boundary)
            statement.setObject(2, attemptId)
            statement.setString(3, step.name)
          }
          true
    }
    beforePage *> page.flatMap {
      case true =>
        IO.defer(
          materializeStep(
            attemptId,
            step,
            pageRows,
            reservationId,
            fenceEpoch,
            beforePage
          )
        )
      case false => IO.unit
    }

  private def finalizeReady(
      attemptId: UUID,
      reservationId: UUID,
      fenceEpoch: Long
  ): IO[Unit] =
    transactions.transaction { connection =>
      val owner = lockControlThenAttempt(
        connection,
        attemptId,
        Set("staging"),
        Set("materializing")
      )
      validateCatalogAdmission(connection, owner)
      StorageReservationGate.assertActive(
        connection,
        reservationId,
        "schedule_import",
        attemptId.toString,
        fenceEpoch
      )
      verifyMaterialized(connection, attemptId)
      val contentIdentity = queryOne(
        connection,
        "SELECT content_identity FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
      )(_.setObject(1, attemptId))(result => result.getBytes(1))
        .getOrElse(
          throw ScheduleImportFailure(
            "invalid_schedule",
            "schedule import identity is missing"
          )
        )
      execute(
        connection,
        """UPDATE toolycity.schedule_version
          |SET content_identity = ?, visibility_state = 'ready'
          |WHERE materializing_attempt_id = ? AND visibility_state = 'staging'""".stripMargin
      ) { statement =>
        if owner.purpose == AdmissionPurpose.ControlledValidation then
          statement.setNull(1, java.sql.Types.VARBINARY)
        else statement.setBytes(1, contentIdentity)
        statement.setObject(2, attemptId)
        if statement.executeUpdate() != 1 then
          throw ScheduleImportFailure(
            "content_conflict",
            "schedule version changed during materialization"
          )
      }
      execute(
        connection,
        """UPDATE toolycity.schedule_import_attempt
          |SET phase = 'complete', state = 'ready', completed_at = clock_timestamp(), updated_at = clock_timestamp()
          |WHERE attempt_id = ? AND state = 'staging' AND phase = 'materializing'""".stripMargin
      ) { statement =>
        statement.setObject(1, attemptId)
        if statement.executeUpdate() != 1 then
          throw ScheduleImportFailure(
            "interrupted",
            "schedule import attempt changed during finalization"
          )
      }
    }

  private def validateStage(connection: Connection, attemptId: UUID): Unit =
    val missingReferenceQueries = Vector(
      """SELECT 1 FROM toolycity.schedule_import_staged_route child
        |LEFT JOIN toolycity.schedule_import_staged_agency parent
        | ON parent.attempt_id = child.attempt_id AND parent.agency_id = child.agency_id
        |WHERE child.attempt_id = ? AND child.agency_id IS NOT NULL AND parent.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_stop child
        |LEFT JOIN toolycity.schedule_import_staged_stop_area parent
        | ON parent.attempt_id = child.attempt_id AND parent.stop_area_id = child.parent_area_id
        |WHERE child.attempt_id = ? AND child.parent_area_id IS NOT NULL AND parent.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_calendar_weekly child
        |LEFT JOIN toolycity.schedule_import_staged_calendar parent
        | ON parent.attempt_id = child.attempt_id AND parent.service_id = child.service_id
        |WHERE child.attempt_id = ? AND parent.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_calendar_exception child
        |LEFT JOIN toolycity.schedule_import_staged_calendar parent
        | ON parent.attempt_id = child.attempt_id AND parent.service_id = child.service_id
        |WHERE child.attempt_id = ? AND parent.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_shape_point child
        |LEFT JOIN toolycity.schedule_import_staged_shape parent
        | ON parent.attempt_id = child.attempt_id AND parent.shape_id = child.shape_id
        |WHERE child.attempt_id = ? AND parent.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_trip trip
        |LEFT JOIN toolycity.schedule_import_staged_route route
        | ON route.attempt_id = trip.attempt_id AND route.route_id = trip.route_id
        |LEFT JOIN toolycity.schedule_import_staged_calendar calendar
        | ON calendar.attempt_id = trip.attempt_id AND calendar.service_id = trip.service_id
        |LEFT JOIN toolycity.schedule_import_staged_shape shape
        | ON shape.attempt_id = trip.attempt_id AND shape.shape_id = trip.shape_id
        |WHERE trip.attempt_id = ? AND (route.row_id IS NULL OR calendar.row_id IS NULL
        | OR (trip.shape_id IS NOT NULL AND shape.row_id IS NULL)) LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_stop_time child
        |LEFT JOIN toolycity.schedule_import_staged_trip trip
        | ON trip.attempt_id = child.attempt_id AND trip.trip_id = child.trip_id
        |LEFT JOIN toolycity.schedule_import_staged_stop stop
        | ON stop.attempt_id = child.attempt_id AND stop.stop_id = child.stop_id
        |WHERE child.attempt_id = ? AND (trip.row_id IS NULL OR stop.row_id IS NULL) LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_frequency child
        |LEFT JOIN toolycity.schedule_import_staged_trip trip
        | ON trip.attempt_id = child.attempt_id AND trip.trip_id = child.trip_id
        |WHERE child.attempt_id = ? AND trip.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_trip trip
        |LEFT JOIN toolycity.schedule_import_staged_stop_time stop_time
        | ON stop_time.attempt_id = trip.attempt_id AND stop_time.trip_id = trip.trip_id
        |WHERE trip.attempt_id = ? AND stop_time.row_id IS NULL LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_trip trip
        |JOIN toolycity.schedule_import_attempt attempt USING (attempt_id)
        |WHERE trip.attempt_id = ? AND trip.schedule_timezone_evidence IS NOT NULL
        |AND attempt.time_zone_id IS NOT NULL AND trip.schedule_timezone_evidence <> attempt.time_zone_id
        |LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_agency agency
        |JOIN toolycity.schedule_import_attempt attempt USING (attempt_id)
        |WHERE agency.attempt_id = ? AND agency.time_zone_id IS NOT NULL
        |AND attempt.time_zone_id IS NOT NULL AND agency.time_zone_id <> attempt.time_zone_id
        |LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_agency first_agency
        |JOIN toolycity.schedule_import_staged_agency next_agency
        | ON next_agency.attempt_id = first_agency.attempt_id
        |AND next_agency.row_id > first_agency.row_id
        |WHERE first_agency.attempt_id = ?
        |AND first_agency.time_zone_id IS NOT NULL AND next_agency.time_zone_id IS NOT NULL
        |AND first_agency.time_zone_id <> next_agency.time_zone_id
        |LIMIT 1""",
      """SELECT 1 FROM toolycity.schedule_import_staged_trip trip
        |JOIN toolycity.schedule_import_staged_agency agency USING (attempt_id)
        |WHERE trip.attempt_id = ? AND trip.schedule_timezone_evidence IS NOT NULL
        |AND agency.time_zone_id IS NOT NULL
        |AND trip.schedule_timezone_evidence <> agency.time_zone_id
        |LIMIT 1""",
      s"""SELECT 1 FROM toolycity.schedule_import_staged_shape_point
         |WHERE attempt_id = ? GROUP BY shape_id
         |HAVING count(*) > ${ScheduleRepository.MaxRouteShapePoints}
         |LIMIT 1"""
    ).map(_.stripMargin)
    if missingReferenceQueries.exists(sql =>
        exists(connection, sql)(_.setObject(1, attemptId))
      )
    then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule contains an unresolved or inconsistent reference"
      )

  private def verifyMaterialized(
      connection: Connection,
      attemptId: UUID
  ): Unit =
    MaterializationStep.steps.foreach { step =>
      val stagedLastRowId = scalarLong(
        connection,
        s"""SELECT COALESCE(max(row_id), 0) FROM toolycity.${step.sourceTable}
           |WHERE attempt_id = ?""".stripMargin
      )(_.setObject(1, attemptId))
      val materializedLastRowId = scalarLong(
        connection,
        """SELECT last_row_id FROM toolycity.schedule_import_materialization
          |WHERE attempt_id = ? AND table_name = ?""".stripMargin
      ) { statement =>
        statement.setObject(1, attemptId)
        statement.setString(2, step.name)
      }
      // Each page inserts its target rows and advances this cursor in one transaction.
      // Comparing it with the immutable staging table proves completion without granting
      // the importer role direct reads from the schedule tables.
      if stagedLastRowId != materializedLastRowId then
        throw ScheduleImportFailure(
          "invalid_schedule",
          "schedule materialization is incomplete"
        )
    }

  private def calculateContentIdentity(
      connection: Connection,
      attemptId: UUID
  ): Array[Byte] =
    if connection.getAutoCommit then
      throw new IllegalStateException(
        "content identity requires a transaction for bounded JDBC fetching"
      )
    val digest = MessageDigest.getInstance("SHA-256")
    val metadata = queryOne(
      connection,
      """SELECT attempt.provider_id, attempt.dataset_id,
        |attempt.source_version_label, attempt.effective_start,
        |attempt.effective_end, attempt.time_zone_id,
        |version.source_uri, version.attributions_csv,
        |version.licenses_csv
        |FROM toolycity.schedule_import_attempt AS attempt
        |JOIN toolycity.schedule_version AS version
        |  ON version.provider_id = attempt.provider_id
        | AND version.dataset_id = attempt.dataset_id
        | AND version.version_id = attempt.requested_version_id
        |WHERE attempt.attempt_id = ?""".stripMargin
    )(_.setObject(1, attemptId))(result =>
      Vector(
        Option(result.getString(1)),
        Option(result.getString(2)),
        Option(result.getString(3)),
        Option(result.getObject(4, classOf[LocalDate])).map(_.toString),
        Option(result.getObject(5, classOf[LocalDate])).map(_.toString),
        Option(result.getString(6)),
        Option(result.getString(7)),
        Option(result.getString(8)),
        Option(result.getString(9))
      )
    ).getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import metadata is unavailable"
      )
    )
    metadata.foreach(value => updateDigest(digest, value.getOrElse("")))
    val terms = Using.resource(
      connection.prepareStatement(
        """SELECT terms.terms_uri, terms.applies_to, terms.terms_version,
          |terms.publisher_declared
          |FROM toolycity.schedule_version_source_terms AS terms
          |JOIN toolycity.schedule_import_attempt AS attempt
          |  ON attempt.provider_id = terms.provider_id
          | AND attempt.dataset_id = terms.dataset_id
          | AND attempt.requested_version_id = terms.version_id
          |WHERE attempt.attempt_id = ? ORDER BY terms.term_ordinal""".stripMargin
      )
    ) { statement =>
      statement.setObject(1, attemptId)
      Using.resource(statement.executeQuery()) { result =>
        val values =
          Vector.newBuilder[(String, String, Option[String], Boolean)]
        while result.next() do
          values += ((
            result.getString(1),
            result.getString(2),
            Option(result.getString(3)),
            result.getBoolean(4)
          ))
        values.result()
      }
    }
    updateDigest(digest, terms.size.toString)
    terms.foreach { case (uri, appliesTo, version, publisherDeclared) =>
      updateDigest(digest, uri)
      updateDigest(digest, appliesTo)
      updateDigest(digest, version.getOrElse(""))
      updateDigest(digest, publisherDeclared.toString)
    }
    Using.resource(
      connection.prepareStatement(
        """SELECT record_kind, source_id, record_identity
        |FROM toolycity.schedule_import_record_identity
        |WHERE attempt_id = ? ORDER BY record_kind COLLATE "C", source_id COLLATE "C" """.stripMargin,
        ResultSet.TYPE_FORWARD_ONLY,
        ResultSet.CONCUR_READ_ONLY
      )
    ) { statement =>
      statement.setObject(1, attemptId)
      statement.setFetchSize(ScheduleImportRepository.ContentIdentityFetchSize)
      Using.resource(statement.executeQuery()) { result =>
        while result.next() do
          updateDigest(digest, result.getString(1))
          updateDigest(digest, result.getString(2))
          val identity = result.getBytes(3)
          digest.update(identity)
      }
    }
    digest.digest()

  private def requireExpectedContentIdentity(
      actual: Option[Array[Byte]],
      expected: Option[Array[Byte]]
  ): Unit =
    expected.foreach { expectedIdentity =>
      if !actual.exists(identity =>
          MessageDigest.isEqual(identity, expectedIdentity)
        )
      then
        throw ScheduleImportFailure(
          "content_conflict",
          "preflight identity does not match staged schedule content"
        )
    }

  private def insertAttempt(
      connection: Connection,
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.schedule_import_attempt
        |(attempt_id, provider_id, dataset_id, requested_version_id, feed_id,
        | admission_purpose, source_version_label, published_at, retrieved_at,
        | effective_start, effective_end, time_zone_id,
        | content_identity_version, state, phase, region_id, network_id)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 3, 'staging', 'staging', ?, ?)""".stripMargin
    ) { statement =>
      statement.setObject(1, attemptId)
      statement.setString(2, owner.providerId.value)
      statement.setString(3, owner.datasetId.value)
      statement.setString(4, version.id.value)
      statement.setString(5, owner.feedId.value)
      statement.setString(6, encodePurpose(owner.purpose))
      setOptionalString(statement, 7, version.sourceVersionLabel)
      setOptionalInstant(statement, 8, version.publishedAt)
      setOptionalInstant(statement, 9, version.retrievedAt)
      version.effectivePeriod match
        case Some(period) =>
          statement.setObject(10, period.start)
          statement.setObject(11, period.end)
        case None =>
          statement.setNull(10, Types.DATE)
          statement.setNull(11, Types.DATE)
      setOptionalString(statement, 12, version.timeZone.map(_.getId))
      setOptionalString(statement, 13, owner.regionId.map(_.value))
      setOptionalString(statement, 14, owner.networkId.map(_.value))
    }

  private def insertCompletedReceipt(
      connection: Connection,
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      contentIdentity: Array[Byte],
      contentIdentityVersion: Int,
      canonicalVersionId: ScheduleVersionId
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.schedule_import_attempt
        |(attempt_id, provider_id, dataset_id, requested_version_id, feed_id,
        | admission_purpose, source_version_label, published_at, retrieved_at,
        | effective_start, effective_end, time_zone_id, content_identity_version,
        | state, phase, content_identity, content_version_id, completed_at, updated_at,
        | region_id, network_id)
        |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ready', 'complete', ?, ?,
        |        clock_timestamp(), clock_timestamp(), ?, ?)""".stripMargin
    ) { statement =>
      statement.setObject(1, attemptId)
      statement.setString(2, owner.providerId.value)
      statement.setString(3, owner.datasetId.value)
      statement.setString(4, version.id.value)
      statement.setString(5, owner.feedId.value)
      statement.setString(6, encodePurpose(owner.purpose))
      setOptionalString(statement, 7, version.sourceVersionLabel)
      setOptionalInstant(statement, 8, version.publishedAt)
      setOptionalInstant(statement, 9, version.retrievedAt)
      version.effectivePeriod match
        case Some(period) =>
          statement.setObject(10, period.start)
          statement.setObject(11, period.end)
        case None =>
          statement.setNull(10, Types.DATE)
          statement.setNull(11, Types.DATE)
      setOptionalString(statement, 12, version.timeZone.map(_.getId))
      statement.setInt(13, contentIdentityVersion)
      statement.setBytes(14, contentIdentity)
      statement.setString(15, canonicalVersionId.value)
      setOptionalString(statement, 16, owner.regionId.map(_.value))
      setOptionalString(statement, 17, owner.networkId.map(_.value))
    }

  private def findAttempt(
      connection: Connection,
      attemptId: UUID
  ): Option[(String, String, String, String, String, String, String)] =
    queryOne(
      connection,
      """SELECT provider_id, dataset_id, requested_version_id, feed_id,
        |admission_purpose, phase, state
        |FROM toolycity.schedule_import_attempt WHERE attempt_id = ?""".stripMargin
    )(_.setObject(1, attemptId))(result =>
      (
        result.getString(1),
        result.getString(2),
        result.getString(3),
        result.getString(4),
        result.getString(5),
        result.getString(6),
        result.getString(7)
      )
    )

  private def lockAttempt(
      connection: Connection,
      attemptId: UUID,
      allowedStates: Set[String],
      allowedPhases: Set[String]
  ): ScheduleImportOwner =
    val row = queryOne(
      connection,
      """SELECT provider_id, dataset_id, feed_id, admission_purpose, state, phase
        |FROM toolycity.schedule_import_attempt WHERE attempt_id = ? FOR UPDATE""".stripMargin
    )(_.setObject(1, attemptId))(result =>
      (
        result.getString(1),
        result.getString(2),
        result.getString(3),
        result.getString(4),
        result.getString(5),
        result.getString(6)
      )
    ).getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is unavailable"
      )
    )
    if !allowedStates.contains(row._5) || !allowedPhases.contains(row._6) then
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is not in a writable phase"
      )
    ownerFrom(connection, row._1, row._2, attemptId)

  /** Schedule lifecycle transactions take the dataset control row before an
    * attempt row, then may enter the storage order (budget row, reservation).
    * Storage-only controller operations never acquire lifecycle rows afterward.
    */
  private def lockControlThenAttempt(
      connection: Connection,
      attemptId: UUID,
      allowedStates: Set[String],
      allowedPhases: Set[String]
  ): ScheduleImportOwner =
    val identity = findAttempt(connection, attemptId).getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is unavailable"
      )
    )
    val owner = ownerFrom(connection, identity._1, identity._2, attemptId)
    ensureControlRow(connection, owner)
    lockControl(connection, owner)
    val lockedOwner = lockAttempt(
      connection,
      attemptId,
      allowedStates,
      allowedPhases
    )
    if lockedOwner != owner then
      throw ScheduleImportFailure(
        "content_conflict",
        "attempt ownership changed while acquiring its lock"
      )
    lockedOwner

  private def ownerFrom(
      connection: Connection,
      provider: String,
      dataset: String,
      attemptId: UUID
  ): ScheduleImportOwner =
    queryOne(
      connection,
      """SELECT feed_id, admission_purpose, region_id, network_id
        |FROM toolycity.schedule_import_attempt
        |WHERE attempt_id = ?""".stripMargin
    )(_.setObject(1, attemptId)) { result =>
      val providerId = ProviderId
        .from(provider)
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "stored provider id is invalid"
            ),
          identity
        )
      val datasetId = DatasetId
        .from(providerId, dataset)
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "stored dataset id is invalid"
            ),
          identity
        )
      val feedId = FeedId
        .from(providerId, result.getString(1))
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "stored feed id is invalid"
            ),
          identity
        )
      val purpose = result.getString(2) match
        case "production"            => AdmissionPurpose.Production
        case "controlled_validation" => AdmissionPurpose.ControlledValidation
        case _                       =>
          throw ScheduleImportFailure(
            "invalid_schedule",
            "stored import purpose is invalid"
          )
      val regionId = Option(result.getString(3)).map { value =>
        RegionId
          .from(value)
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored schedule region is invalid"
              ),
            identity
          )
      }
      val networkId = Option(result.getString(4)).map { value =>
        NetworkId
          .from(value)
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored schedule network is invalid"
              ),
            identity
          )
      }
      ScheduleImportOwner(
        providerId,
        datasetId,
        feedId,
        purpose,
        regionId,
        networkId
      )
    }.getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is unavailable"
      )
    )

  private def ensureControlRow(
      connection: Connection,
      owner: ScheduleImportOwner
  ): Unit =
    execute(
      connection,
      """INSERT INTO toolycity.schedule_dataset_control (provider_id, dataset_id)
        |VALUES (?, ?) ON CONFLICT DO NOTHING""".stripMargin
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
    }

  private def lockControl(
      connection: Connection,
      owner: ScheduleImportOwner
  ): Unit =
    exists(
      connection,
      """SELECT 1 FROM toolycity.schedule_dataset_control
        |WHERE provider_id = ? AND dataset_id = ? FOR UPDATE""".stripMargin
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
    }

  private def requestVersionId(
      connection: Connection,
      attemptId: UUID
  ): ScheduleVersionId =
    queryOne(
      connection,
      "SELECT provider_id, dataset_id, requested_version_id FROM toolycity.schedule_import_attempt WHERE attempt_id = ?"
    )(_.setObject(1, attemptId))(result =>
      val provider = ProviderId
        .from(result.getString(1))
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "stored provider id is invalid"
            ),
          identity
        )
      val dataset = DatasetId
        .from(provider, result.getString(2))
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "stored dataset id is invalid"
            ),
          identity
        )
      versionIdFor(dataset, result.getString(3))
    ).getOrElse(
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import attempt is unavailable"
      )
    )

  private def existingIdentity(
      connection: Connection,
      attemptId: UUID,
      record: ScheduleImportRecord
  ): Option[Array[Byte]] =
    queryOne(
      connection,
      """SELECT record_identity FROM toolycity.schedule_import_record_identity
        |WHERE attempt_id = ? AND record_kind = ? AND source_id = ?""".stripMargin
    ) { statement =>
      statement.setObject(1, attemptId)
      statement.setString(2, record.kind)
      statement.setString(3, record.sourceId)
    }(_.getBytes(1))

  private def distinctRecords(
      records: Vector[ScheduleImportRecord]
  ): Vector[ScheduleImportRecord] =
    val byKey = scala.collection.mutable.LinkedHashMap
      .empty[(String, String), ScheduleImportRecord]
    records.foreach { record =>
      val key = record.kind -> record.sourceId
      byKey.get(key) match
        case Some(existing)
            if !MessageDigest.isEqual(existing.identity, record.identity) =>
          throw ScheduleImportFailure(
            "content_conflict",
            "a source record changed within one batch"
          )
        case Some(_) => ()
        case None    => byKey.put(key, record)
    }
    byKey.values.toVector

  private def validateRecordEnvelope(record: ScheduleImportRecord): Unit =
    if record.kind == null || record.kind.isEmpty || record.sourceId == null ||
      record.sourceId.isEmpty || record.identity == null ||
      record.identity.length != 32 || record.approximateBytes < 0L ||
      record.sqlRows < 0 || record.children < 0 || record.sqlParameters < 0 ||
      record.entity == null
    then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule import record metadata is invalid"
      )

  private def checkedAdd(left: Long, right: Long): Long =
    try Math.addExact(left, right)
    catch
      case _: ArithmeticException =>
        throw ScheduleImportFailure(
          "limit_exceeded",
          "schedule import exceeds its configured total limit"
        )

  private def validateOwnership(
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      entity: ScheduleImportEntity
  ): Unit =
    val namespace = SourceNamespace.forDataset(datasetId)
    val owned = entity match
      case ScheduleImportEntity.AgencyValue(value) =>
        value.id.namespace == namespace
      case ScheduleImportEntity.OperatorValue(value) =>
        value.id.namespace == namespace
      case ScheduleImportEntity.RouteValue(value) =>
        value.id.namespace == namespace &&
        value.directionId.forall(_.namespace == namespace) &&
        value.agencyId.forall(_.namespace == namespace)
      case ScheduleImportEntity.StopAreaValue(value) =>
        value.id.namespace == namespace
      case ScheduleImportEntity.StopValue(value) =>
        value.id.namespace == namespace &&
        value.parentAreaId.forall(_.namespace == namespace)
      case ScheduleImportEntity.CalendarValue(value) =>
        value.scheduleVersionId == versionId &&
        value.serviceId.namespace == namespace
      case ScheduleImportEntity.ShapeValue(value) =>
        value.scheduleVersionId == versionId &&
        value.id.namespace == namespace
      case ScheduleImportEntity.TripValue(value) =>
        value.scheduleVersionId == versionId &&
        value.id.namespace == namespace &&
        value.routeId.namespace == namespace &&
        value.serviceId.namespace == namespace &&
        value.directionId.forall(_.namespace == namespace) &&
        value.shapeId.forall(_.namespace == namespace) &&
        value.stopTimes.forall(_.stopId.namespace == namespace)
    if !owned then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule record belongs to a different dataset or version"
      )

  private def validateVersionTimezone(
      connection: Connection,
      version: ScheduleVersion
  ): Unit =
    val catalogTimezone = queryOne(
      connection,
      """SELECT time_zone FROM toolycity.catalog_dataset
        |WHERE provider_id = ? AND dataset_id = ?""".stripMargin
    ) { statement =>
      statement.setString(1, version.datasetId.providerId.value)
      statement.setString(2, version.datasetId.value)
    }(result => Option(result.getString(1))).flatten
    if catalogTimezone != version.timeZone.map(_.getId) then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule version timezone does not match its catalog dataset"
      )

  private def findSourceAttempt(
      connection: Connection,
      predicate: String,
      forUpdate: Boolean = false
  )(bind: PreparedStatement => Unit): Option[SourceImportAttempt] =
    queryOne(
      connection,
      s"""SELECT provider_id, dataset_id, requested_version_id, feed_id,
         |admission_purpose, state, phase, source_version_label,
         |published_at, effective_start, effective_end, time_zone_id,
         |content_identity, content_version_id, content_identity_version
         |FROM toolycity.schedule_import_attempt
         |WHERE $predicate
         |ORDER BY completed_at ASC NULLS LAST, attempt_id ASC
         |LIMIT 1 ${if forUpdate then "FOR UPDATE" else ""}""".stripMargin
    )(bind) { result =>
      SourceImportAttempt(
        result.getString(1),
        result.getString(2),
        result.getString(3),
        result.getString(4),
        result.getString(5),
        result.getString(6),
        result.getString(7),
        Option(result.getString(8)),
        Option(result.getObject(9, classOf[java.time.OffsetDateTime]))
          .map(_.toInstant),
        Option(result.getObject(10, classOf[LocalDate])),
        Option(result.getObject(11, classOf[LocalDate])),
        Option(result.getString(12)),
        Option(result.getBytes(13)),
        Option(result.getString(14)),
        result.getInt(15)
      )
    }

  private def requireSameSourceRequest(
      attempt: SourceImportAttempt,
      owner: ScheduleImportOwner,
      version: ScheduleVersion
  ): Unit =
    val metadataMatches =
      attempt.sourceVersionLabel == version.sourceVersionLabel &&
        attempt.publishedAt == version.publishedAt &&
        attempt.effectiveStart == version.effectivePeriod.map(_.start) &&
        attempt.effectiveEnd == version.effectivePeriod.map(_.end) &&
        attempt.timeZoneId == version.timeZone.map(_.getId)
    if attempt.providerId != owner.providerId.value ||
      attempt.datasetId != owner.datasetId.value ||
      attempt.requestedVersionId != version.id.value ||
      attempt.feedId != owner.feedId.value ||
      attempt.purpose != encodePurpose(owner.purpose) || !metadataMatches
    then
      throw ScheduleImportFailure(
        "content_conflict",
        "archive fingerprint conflicts with its recorded import identity"
      )

  private def sourceAttemptStatus(
      connection: Connection,
      owner: ScheduleImportOwner,
      version: ScheduleVersion
  ): (Long, Long, Long) =
    queryOne(
      connection,
      """SELECT
        |count(*) FILTER (WHERE state IN ('ready', 'active', 'superseded')
        |  AND phase = 'complete' AND content_identity IS NOT NULL
        |  AND content_version_id IS NOT NULL),
        |count(*) FILTER (WHERE state = 'staging'),
        |count(*) FILTER (WHERE state = 'failed')
        |FROM toolycity.schedule_import_attempt
        |WHERE provider_id = ? AND dataset_id = ? AND feed_id = ?
        |  AND admission_purpose = ? AND requested_version_id = ?""".stripMargin
    )(statement => bindSourceRequest(statement, owner, version))(result =>
      (result.getLong(1), result.getLong(2), result.getLong(3))
    ).getOrElse((0L, 0L, 0L))

  private def completedReuseReceiptCount(
      connection: Connection,
      datasetId: DatasetId
  ): Long =
    scalarLong(
      connection,
      """SELECT count(*)
        |FROM toolycity.schedule_import_attempt AS receipt
        |JOIN toolycity.schedule_version AS version
        |  ON version.provider_id = receipt.provider_id
        | AND version.dataset_id = receipt.dataset_id
        | AND version.version_id = receipt.content_version_id
        |WHERE receipt.provider_id = ? AND receipt.dataset_id = ?
        |  AND receipt.state IN ('ready', 'active', 'superseded')
        |  AND receipt.phase = 'complete'
        |  AND receipt.content_identity IS NOT NULL
        |  AND receipt.attempt_id IS DISTINCT FROM version.materializing_attempt_id""".stripMargin
    ) { statement =>
      statement.setString(1, datasetId.providerId.value)
      statement.setString(2, datasetId.value)
    }

  private def requireReuseReceiptCapacity(
      connection: Connection,
      datasetId: DatasetId,
      maximum: Int
  ): Unit =
    if completedReuseReceiptCount(connection, datasetId) >= maximum then
      throw ScheduleImportFailure(
        "limit_exceeded",
        "completed schedule reuse receipt limit reached for dataset"
      )

  private def existingCanonicalVersion(
      connection: Connection,
      owner: ScheduleImportOwner,
      contentIdentity: Array[Byte]
  ): Option[ScheduleVersionId] =
    owner.purpose match
      case AdmissionPurpose.ControlledValidation => None
      case AdmissionPurpose.Production           =>
        queryOne(
          connection,
          """SELECT version_id FROM toolycity.schedule_version
            |WHERE provider_id = ? AND dataset_id = ? AND content_identity = ?
            |AND visibility_state IN ('ready', 'active', 'superseded')
            |ORDER BY version_id
            |LIMIT 1""".stripMargin
        ) { statement =>
          statement.setString(1, owner.providerId.value)
          statement.setString(2, owner.datasetId.value)
          statement.setBytes(3, contentIdentity)
        }(result => versionIdFor(owner.datasetId, result.getString(1)))

  private def pinReadyVersionRetentionAge(
      connection: Connection,
      owner: ScheduleImportOwner,
      versionId: ScheduleVersionId
  ): Unit =
    val _ = queryOne(
      connection,
      "SELECT toolycity.pin_ready_schedule_retention_age(?, ?, ?)"
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
      statement.setString(3, versionId.value)
    }(_.getBoolean(1))
    ()

  private def bindSourceRequest(
      statement: PreparedStatement,
      owner: ScheduleImportOwner,
      version: ScheduleVersion
  ): Unit =
    statement.setString(1, owner.providerId.value)
    statement.setString(2, owner.datasetId.value)
    statement.setString(3, owner.feedId.value)
    statement.setString(4, encodePurpose(owner.purpose))
    statement.setString(5, version.id.value)

  private def reusableTarget(
      connection: Connection,
      attempt: SourceImportAttempt,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      expectedContentIdentity: Array[Byte]
  ): Option[ScheduleVersionId] =
    if attempt.state == "failed" then
      throw ScheduleImportFailure(
        "interrupted",
        "a previous import of this archive failed and requires cleanup"
      )
    else if attempt.state == "staging" then
      if attempt.phase == "materializing" &&
        !attempt.contentIdentity.exists(identity =>
          MessageDigest.isEqual(identity, expectedContentIdentity)
        )
      then
        throw ScheduleImportFailure(
          "content_conflict",
          "schedule content changed while an import was materializing"
        )
      None
    else if !Set("ready", "active", "superseded")(attempt.state) ||
      attempt.phase != "complete"
    then
      throw ScheduleImportFailure(
        "interrupted",
        "schedule import has not completed successfully"
      )
    else
      val storedIdentity = attempt.contentIdentity.getOrElse(
        throw ScheduleImportFailure(
          "invalid_schedule",
          "completed archive evidence has no normalized identity"
        )
      )
      if !SupportedContentIdentityVersions(attempt.contentIdentityVersion) then
        throw ScheduleImportFailure(
          "content_conflict",
          "archive fingerprint uses an unsupported normalized identity format"
        )
      if !MessageDigest.isEqual(storedIdentity, expectedContentIdentity)
      then
        throw ScheduleImportFailure(
          "content_conflict",
          "archive fingerprint maps to different normalized schedule content"
        )
      val targetId = attempt.contentVersionId
        .map(versionIdFor(owner.datasetId, _))
        .getOrElse(
          throw ScheduleImportFailure(
            "invalid_schedule",
            "completed archive evidence has no canonical schedule version"
          )
        )
      verifyReusableTargetEvidence(
        connection,
        targetId,
        owner,
        expectedContentIdentity
      )
      val targetExists = owner.purpose match
        case AdmissionPurpose.Production =>
          schedules.findVersion(connection, targetId).nonEmpty
        case AdmissionPurpose.ControlledValidation => true
      if !targetExists then
        throw ScheduleImportFailure(
          "invalid_schedule",
          "completed archive evidence does not resolve to an authorized readable version"
        )
      Some(targetId)

  private def verifyReusableTargetEvidence(
      connection: Connection,
      targetId: ScheduleVersionId,
      owner: ScheduleImportOwner,
      expectedContentIdentity: Array[Byte]
  ): Unit =
    val targetEvidence = queryOne(
      connection,
      """SELECT source.provider_id, source.dataset_id,
        |source.admission_purpose, source.state, source.phase,
        |source.content_version_id, source.content_identity_version,
        |source.content_identity, source.completed_at,
        |version.visibility_state, version.content_identity
        |FROM toolycity.schedule_version AS version
        |JOIN toolycity.schedule_import_attempt AS source
        |  ON source.attempt_id = version.materializing_attempt_id
        |WHERE version.provider_id = ? AND version.dataset_id = ?
        |  AND version.version_id = ?
        |  AND version.visibility_state IN ('ready', 'active', 'superseded')""".stripMargin
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
      statement.setString(3, targetId.value)
    }(result =>
      (
        result.getString(1),
        result.getString(2),
        result.getString(3),
        result.getString(4),
        result.getString(5),
        result.getString(6),
        result.getInt(7),
        Option(result.getBytes(8)),
        Option(
          result.getObject(9, classOf[java.time.OffsetDateTime])
        ),
        result.getString(10),
        Option(result.getBytes(11))
      )
    )
    val evidence = targetEvidence.getOrElse(
      throw ScheduleImportFailure(
        "invalid_schedule",
        "completed archive evidence does not resolve to an eligible schedule version"
      )
    )
    if evidence._1 != owner.providerId.value ||
      evidence._2 != owner.datasetId.value ||
      evidence._3 != encodePurpose(owner.purpose)
    then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "completed archive evidence does not resolve to an authorized schedule version"
      )
    if !Set("ready", "active", "superseded")(evidence._4) ||
      evidence._4 != evidence._10 || evidence._5 != "complete" ||
      evidence._6 != targetId.value ||
      evidence._9.isEmpty ||
      !SupportedContentIdentityVersions(evidence._7)
    then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "canonical schedule materializer evidence is incomplete"
      )
    val sourceIdentityMatches = evidence._8.exists(value =>
      MessageDigest.isEqual(value, expectedContentIdentity)
    )
    val targetIdentityMatches = owner.purpose match
      case AdmissionPurpose.Production =>
        evidence._11.exists(value =>
          MessageDigest.isEqual(value, expectedContentIdentity)
        )
      case AdmissionPurpose.ControlledValidation => evidence._11.isEmpty
    if !sourceIdentityMatches || !targetIdentityMatches then
      throw ScheduleImportFailure(
        "content_conflict",
        "canonical schedule content identity does not match current normalized content"
      )

  private def lockExistingControlRow(
      connection: Connection,
      owner: ScheduleImportOwner
  ): Unit =
    queryOne(
      connection,
      """SELECT revision FROM toolycity.schedule_dataset_control
        |WHERE provider_id = ? AND dataset_id = ? FOR UPDATE""".stripMargin
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
    }(_.getLong(1))
    ()

  private def validateCatalogAdmission(
      connection: Connection,
      owner: ScheduleImportOwner
  ): Unit =
    if owner.feedId == null || owner.purpose == null then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule source is no longer admitted"
      )
    val scopeLocked = queryOne(
      connection,
      "SELECT toolycity.lock_schedule_import_scope(?, ?, ?)"
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
      statement.setString(3, owner.feedId.value)
    }(_.getBoolean(1)).getOrElse(false)
    if !scopeLocked then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule source is no longer admitted"
      )
    val admitted = scalarLong(
      connection,
      """SELECT count(*)
        |FROM toolycity.catalog_provider AS provider
        |JOIN toolycity.catalog_dataset AS dataset
        |  ON dataset.provider_id = provider.provider_id
        |JOIN toolycity.catalog_feed AS feed
        |  ON feed.provider_id = provider.provider_id
        |JOIN toolycity.catalog_feed_identity_scope AS identity_scope
        |  ON identity_scope.provider_id = feed.provider_id
        | AND identity_scope.feed_id = feed.feed_id
        |JOIN toolycity.catalog_feed_identity_scope_dataset AS scope_dataset
        |  ON scope_dataset.provider_id = identity_scope.provider_id
        | AND scope_dataset.feed_id = identity_scope.feed_id
        | AND scope_dataset.scope_id = identity_scope.scope_id
        | AND scope_dataset.namespace_kind = identity_scope.namespace_kind
        | AND scope_dataset.namespace_value = identity_scope.namespace_value
        |JOIN toolycity.catalog_feed_capability AS capability
        |  ON capability.provider_id = feed.provider_id
        | AND capability.feed_id = feed.feed_id
        |WHERE provider.provider_id = ? AND dataset.dataset_id = ?
        |  AND feed.feed_id = ?
        |  AND dataset.source_format IN ('gtfs_schedule', 'json')
        |  AND provider.operational_state NOT IN ('unavailable', 'disabled')
        |  AND ((provider.region_coverage_kind = 'provider_wide' AND ? IS NULL)
        |    OR (provider.region_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND (SELECT count(*) FROM toolycity.catalog_provider_region_coverage AS declared_region
        |        WHERE declared_region.provider_id = provider.provider_id) = 1
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_provider_region_coverage AS region
        |        WHERE region.provider_id = provider.provider_id AND region.region_id = ?)))
        |  AND ((provider.network_coverage_kind = 'provider_wide' AND ? IS NULL)
        |    OR (provider.network_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND (SELECT count(*) FROM toolycity.catalog_provider_network_coverage AS declared_network
        |        WHERE declared_network.provider_id = provider.provider_id) = 1
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_provider_network_coverage AS network
        |        WHERE network.provider_id = provider.provider_id AND network.network_id = ?)))
        |  AND feed.feed_kind = 'static_schedule'
        |  AND feed.source_format IN ('gtfs_schedule', 'json')
        |  AND feed.update_semantics = 'not_applicable'
        |  AND identity_scope.namespace_kind = 'dataset'
        |  AND identity_scope.namespace_value = dataset.dataset_id
        |  AND scope_dataset.dataset_id = dataset.dataset_id
        |  AND capability.capability = 'static_schedule'
        |  AND capability.support = 'supported'
        |  AND ((capability.region_coverage_kind = 'provider_wide' AND ? IS NULL)
        |    OR (capability.region_coverage_kind = 'subset' AND ? IS NOT NULL
        |      AND (SELECT count(*) FROM toolycity.catalog_feed_capability_region AS declared_region
        |        WHERE declared_region.provider_id = capability.provider_id
        |          AND declared_region.feed_id = capability.feed_id
        |          AND declared_region.capability = capability.capability) = 1
        |      AND EXISTS (SELECT 1 FROM toolycity.catalog_feed_capability_region AS region
        |        WHERE region.provider_id = capability.provider_id
        |          AND region.feed_id = capability.feed_id
        |          AND region.capability = capability.capability
        |          AND region.region_id = ?)))
        |  AND capability.mode_coverage_kind = 'provider_wide'
        |  AND ((? = 'production' AND provider.certification = 'verified')
        |    OR (? = 'controlled_validation'
        |      AND provider.certification IN ('proposed', 'verified')))""".stripMargin
    ) { statement =>
      statement.setString(1, owner.providerId.value)
      statement.setString(2, owner.datasetId.value)
      statement.setString(3, owner.feedId.value)
      setOptionalString(statement, 4, owner.regionId.map(_.value))
      setOptionalString(statement, 5, owner.regionId.map(_.value))
      setOptionalString(statement, 6, owner.regionId.map(_.value))
      setOptionalString(statement, 7, owner.networkId.map(_.value))
      setOptionalString(statement, 8, owner.networkId.map(_.value))
      setOptionalString(statement, 9, owner.networkId.map(_.value))
      setOptionalString(statement, 10, owner.regionId.map(_.value))
      setOptionalString(statement, 11, owner.regionId.map(_.value))
      setOptionalString(statement, 12, owner.regionId.map(_.value))
      val purpose = encodePurpose(owner.purpose)
      statement.setString(13, purpose)
      statement.setString(14, purpose)
    }
    if admitted != 1L then
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule source is no longer admitted"
      )

  private def validateVersionCatalogAdmission(
      connection: Connection,
      versionId: ScheduleVersionId
  ): Unit =
    val feed = queryOne(
      connection,
      """SELECT attempt.feed_id, attempt.region_id, attempt.network_id
        |FROM toolycity.schedule_version AS version
        |JOIN toolycity.schedule_import_attempt AS attempt
        |  ON attempt.attempt_id = version.materializing_attempt_id
        |WHERE version.provider_id = ? AND version.dataset_id = ?
        |  AND version.version_id = ? AND attempt.admission_purpose = 'production'""".stripMargin
    ) { statement =>
      statement.setString(1, versionId.datasetId.providerId.value)
      statement.setString(2, versionId.datasetId.value)
      statement.setString(3, versionId.value)
    }(result =>
      (
        result.getString(1),
        Option(result.getString(2)),
        Option(result.getString(3))
      )
    ).getOrElse(
      throw ScheduleImportFailure(
        "invalid_schedule",
        "schedule version is not available for production"
      )
    )
    val owner = ScheduleImportOwner(
      versionId.datasetId.providerId,
      versionId.datasetId,
      FeedId
        .from(versionId.datasetId.providerId, feed._1)
        .fold(
          _ =>
            throw ScheduleImportFailure(
              "invalid_schedule",
              "schedule feed identity is invalid"
            ),
          identity
        ),
      AdmissionPurpose.Production,
      feed._2.map(value =>
        RegionId
          .from(value)
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored schedule region is invalid"
              ),
            identity
          )
      ),
      feed._3.map(value =>
        NetworkId
          .from(value)
          .fold(
            _ =>
              throw ScheduleImportFailure(
                "invalid_schedule",
                "stored schedule network is invalid"
              ),
            identity
          )
      )
    )
    validateCatalogAdmission(connection, owner)

  private def decodePhase(phase: String, state: String): ScheduleImportPhase =
    (state, phase) match
      case ("staging", "staging")       => ScheduleImportPhase.Staging
      case ("staging", "materializing") => ScheduleImportPhase.Materializing
      case ("ready" | "active" | "superseded", "complete") =>
        ScheduleImportPhase.Ready
      case ("failed", _) => ScheduleImportPhase.Failed
      case _             =>
        throw ScheduleImportFailure(
          "invalid_schedule",
          "stored import lifecycle state is invalid"
        )

  private def versionIdFor(
      datasetId: DatasetId,
      value: String
  ): ScheduleVersionId =
    ScheduleVersionId
      .from(datasetId, value)
      .fold(
        _ =>
          throw ScheduleImportFailure(
            "invalid_schedule",
            "stored schedule version id is invalid"
          ),
        identity
      )

  private def stageRows(
      attemptId: UUID,
      record: ScheduleImportRecord
  ): Vector[StageRow] =
    val attempt = attemptId
    val identityRow = StageRow(
      "schedule_import_record_identity",
      Vector("attempt_id", "record_kind", "source_id", "record_identity"),
      Vector(attempt, record.kind, record.sourceId, record.identity)
    )
    val content = record.entity match
      case ScheduleImportEntity.AgencyValue(value) =>
        Vector(
          StageRow(
            "schedule_import_staged_agency",
            Vector("attempt_id", "agency_id", "name", "time_zone_id"),
            Vector(
              attempt,
              value.id.value,
              value.name,
              value.timeZone.map(_.getId)
            )
          )
        )
      case ScheduleImportEntity.OperatorValue(value) =>
        Vector(
          StageRow(
            "schedule_import_staged_operator",
            Vector("attempt_id", "operator_id", "name"),
            Vector(attempt, value.id.value, value.name)
          )
        )
      case ScheduleImportEntity.RouteValue(value) =>
        val (mode, code) = modeValue(value.mode)
        Vector(
          StageRow(
            "schedule_import_staged_route",
            Vector(
              "attempt_id",
              "route_id",
              "name",
              "short_name",
              "mode",
              "mode_source_code",
              "direction_id",
              "agency_id"
            ),
            Vector(
              attempt,
              value.id.value,
              value.name,
              value.shortName,
              mode,
              code,
              value.directionId.map(_.value),
              value.agencyId.map(_.value)
            )
          )
        )
      case ScheduleImportEntity.StopAreaValue(value) =>
        val (boarding, code) = value.wheelchairBoarding
          .map(accessibilityValue)
          .getOrElse((None, None))
        Vector(
          StageRow(
            "schedule_import_staged_stop_area",
            Vector(
              "attempt_id",
              "stop_area_id",
              "name",
              "latitude",
              "longitude",
              "wheelchair_boarding",
              "wheelchair_boarding_code"
            ),
            Vector(
              attempt,
              value.id.value,
              value.name,
              value.position.map(_.latitude.value),
              value.position.map(_.longitude.value),
              boarding,
              code
            )
          )
        )
      case ScheduleImportEntity.StopValue(value) =>
        val (status, code) = value.wheelchairBoarding
          .map(accessibilityValue)
          .getOrElse((None, None))
        Vector(
          StageRow(
            "schedule_import_staged_stop",
            Vector(
              "attempt_id",
              "stop_id",
              "name",
              "latitude",
              "longitude",
              "parent_area_id",
              "wheelchair_boarding",
              "wheelchair_boarding_code"
            ),
            Vector(
              attempt,
              value.id.value,
              value.name,
              value.position.map(_.latitude.value),
              value.position.map(_.longitude.value),
              value.parentAreaId.map(_.value),
              status,
              code
            )
          )
        )
      case ScheduleImportEntity.CalendarValue(value) =>
        val parent = StageRow(
          "schedule_import_staged_calendar",
          Vector("attempt_id", "service_id"),
          Vector(attempt, value.serviceId.value)
        )
        val weekly = value.weekly.toVector.map { week =>
          val days = DayOfWeek.values().toVector.map(week.daysOfWeek.contains)
          StageRow(
            "schedule_import_staged_calendar_weekly",
            Vector(
              "attempt_id",
              "service_id",
              "start_date",
              "end_date",
              "monday",
              "tuesday",
              "wednesday",
              "thursday",
              "friday",
              "saturday",
              "sunday"
            ),
            Vector(
              attempt,
              value.serviceId.value,
              week.startDate.value,
              week.endDate.value
            ) ++ days
          )
        }
        val exceptions = value.exceptions.map { exception =>
          val kind = exception.exception match
            case ServiceException.Added   => "added"
            case ServiceException.Removed => "removed"
          StageRow(
            "schedule_import_staged_calendar_exception",
            Vector(
              "attempt_id",
              "service_id",
              "service_date",
              "exception_kind"
            ),
            Vector(attempt, value.serviceId.value, exception.date.value, kind)
          )
        }
        Vector(parent) ++ weekly ++ exceptions
      case ScheduleImportEntity.ShapeValue(value) =>
        val parent = StageRow(
          "schedule_import_staged_shape",
          Vector("attempt_id", "shape_id"),
          Vector(attempt, value.id.value)
        )
        val points = value.points.map { point =>
          val (distance, unit, code) =
            point.distance.map(distanceValue).getOrElse((None, None, None))
          StageRow(
            "schedule_import_staged_shape_point",
            Vector(
              "attempt_id",
              "shape_id",
              "sequence",
              "latitude",
              "longitude",
              "distance",
              "distance_unit",
              "distance_unit_code"
            ),
            Vector(
              attempt,
              value.id.value,
              point.sequence.value,
              point.position.latitude.value,
              point.position.longitude.value,
              distance,
              unit,
              code
            )
          )
        }
        Vector(parent) ++ points
      case ScheduleImportEntity.TripValue(value) =>
        val parent = StageRow(
          "schedule_import_staged_trip",
          Vector(
            "attempt_id",
            "trip_id",
            "route_id",
            "service_id",
            "direction_id",
            "headsign",
            "shape_id",
            "schedule_timezone_evidence"
          ),
          Vector(
            attempt,
            value.id.value,
            value.routeId.value,
            value.serviceId.value,
            value.directionId.map(_.value),
            value.headsign,
            value.shapeId.map(_.value),
            value.scheduleTimezone.map(_.getId)
          )
        )
        val stopTimes = value.stopTimes.map { stopTime =>
          val (pickup, pickupCode) =
            stopTime.pickupRule.map(accessRuleValue).getOrElse((None, None))
          val (dropOff, dropOffCode) =
            stopTime.dropOffRule.map(accessRuleValue).getOrElse((None, None))
          StageRow(
            "schedule_import_staged_stop_time",
            Vector(
              "attempt_id",
              "trip_id",
              "sequence",
              "stop_id",
              "arrival_seconds",
              "departure_seconds",
              "timepoint_precision",
              "pickup_rule",
              "pickup_rule_code",
              "drop_off_rule",
              "drop_off_rule_code"
            ),
            Vector(
              attempt,
              value.id.value,
              stopTime.sequence.value,
              stopTime.stopId.value,
              stopTime.arrival.map(_.seconds),
              stopTime.departure.map(_.seconds),
              stopTime.precision.map(precisionValue),
              pickup,
              pickupCode,
              dropOff,
              dropOffCode
            )
          )
        }
        val frequencies = value.frequencyWindows.zipWithIndex.map {
          (window, index) =>
            val semantics = window.semantics match
              case FrequencySemantics.HeadwayBased         => "headway_based"
              case FrequencySemantics.ExactHeadwaySchedule =>
                "exact_headway_schedule"
            StageRow(
              "schedule_import_staged_frequency",
              Vector(
                "attempt_id",
                "trip_id",
                "window_sequence",
                "start_seconds",
                "end_seconds",
                "headway_seconds",
                "semantics"
              ),
              Vector(
                attempt,
                value.id.value,
                index.toLong,
                window.start.seconds,
                window.end.seconds,
                window.headwaySeconds,
                semantics
              )
            )
        }
        Vector(parent) ++ stopTimes ++ frequencies
    Vector(identityRow) ++ content

  private def modeValue(value: TransportMode): (String, Option[String]) =
    value match
      case TransportMode.Tram        => ("tram", None)
      case TransportMode.Metro       => ("metro", None)
      case TransportMode.Rail        => ("rail", None)
      case TransportMode.Bus         => ("bus", None)
      case TransportMode.Ferry       => ("ferry", None)
      case TransportMode.CableCar    => ("cable_car", None)
      case TransportMode.Gondola     => ("gondola", None)
      case TransportMode.Funicular   => ("funicular", None)
      case TransportMode.Trolleybus  => ("trolleybus", None)
      case TransportMode.Other(code) => ("other", Some(code))
      case TransportMode.Unknown     => ("unknown", None)

  private def accessibilityValue(
      value: AccessibilityStatus
  ): (Option[String], Option[String]) = value match
    case AccessibilityStatus.Accessible    => (Some("accessible"), None)
    case AccessibilityStatus.NotAccessible => (Some("not_accessible"), None)
    case AccessibilityStatus.InheritedFromParent => (Some("inherited"), None)
    case AccessibilityStatus.Unknown             => (Some("unknown"), None)
    case AccessibilityStatus.Other(code)         => (Some("other"), Some(code))

  private def accessRuleValue(
      value: StopTimeAccessRule
  ): (Option[String], Option[String]) = value match
    case StopTimeAccessRule.Regular        => (Some("regular"), None)
    case StopTimeAccessRule.NotAvailable   => (Some("not_available"), None)
    case StopTimeAccessRule.ArrangeByPhone => (Some("arrange_by_phone"), None)
    case StopTimeAccessRule.CoordinateWithDriver =>
      (Some("coordinate_with_driver"), None)
    case StopTimeAccessRule.Unknown     => (Some("unknown"), None)
    case StopTimeAccessRule.Other(code) => (Some("other"), Some(code))

  private def precisionValue(value: TimepointPrecision): String = value match
    case TimepointPrecision.Exact       => "exact"
    case TimepointPrecision.Approximate => "approximate"

  private def distanceValue(
      value: ShapeDistance
  ): (Option[Double], Option[String], Option[String]) =
    value.unit match
      case DistanceUnit.Metres     => (Some(value.value), Some("metres"), None)
      case DistanceUnit.Kilometres =>
        (Some(value.value), Some("kilometres"), None)
      case DistanceUnit.Unknown(code) =>
        (Some(value.value), Some("unknown"), Some(code))

  private def batchInsert(
      connection: Connection,
      table: String,
      columns: Vector[String],
      rows: Vector[Vector[Any]]
  ): Unit =
    if rows.nonEmpty then
      val sql =
        s"INSERT INTO toolycity.$table (${columns.mkString(", ")}) VALUES (${columns.map(_ => "?").mkString(", ")}) ON CONFLICT DO NOTHING"
      Using.resource(connection.prepareStatement(sql)) { statement =>
        rows.foreach { values =>
          values.zipWithIndex.foreach { (value, index) =>
            setAny(statement, index + 1, value)
          }
          statement.addBatch()
        }
        statement.executeBatch()
      }

  private def updateDigest(digest: MessageDigest, value: String): Unit =
    val bytes = value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    digest.update(java.nio.ByteBuffer.allocate(4).putInt(bytes.length).array())
    digest.update(bytes)

  private def execute(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Unit =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      bind(statement)
      statement.executeUpdate()
      ()
    }

  private def exists(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Boolean =
    queryOne(connection, sql)(bind)(_ => true).getOrElse(false)

  private def scalarLong(connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  ): Long =
    queryOne(connection, sql)(bind)(_.getLong(1)).getOrElse(0L)

  private def queryOne[A](connection: Connection, sql: String)(
      bind: PreparedStatement => Unit
  )(read: ResultSet => A): Option[A] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      bind(statement)
      val result = use(statement.executeQuery())
      if result.next() then Some(read(result)) else None
    }.get

  private def setAny(
      statement: PreparedStatement,
      index: Int,
      value: Any
  ): Unit = value match
    case None               => statement.setNull(index, Types.NULL)
    case Some(actual)       => setAny(statement, index, actual)
    case value: String      => statement.setString(index, value)
    case value: Int         => statement.setInt(index, value)
    case value: Long        => statement.setLong(index, value)
    case value: Double      => statement.setDouble(index, value)
    case value: Boolean     => statement.setBoolean(index, value)
    case value: LocalDate   => statement.setObject(index, value)
    case value: UUID        => statement.setObject(index, value)
    case value: Array[Byte] => statement.setBytes(index, value)
    case null               => statement.setNull(index, Types.NULL)
    case other              =>
      throw ScheduleImportFailure(
        "invalid_schedule",
        s"unsupported staged value ${other.getClass.getSimpleName}"
      )

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit =
    value match
      case Some(actual) => statement.setString(index, actual)
      case None         => statement.setNull(index, Types.VARCHAR)

  private def setOptionalInstant(
      statement: PreparedStatement,
      index: Int,
      value: Option[java.time.Instant]
  ): Unit =
    value match
      case Some(actual) =>
        statement.setObject(
          index,
          java.time.OffsetDateTime.ofInstant(actual, java.time.ZoneOffset.UTC)
        )
      case None => statement.setNull(index, Types.TIMESTAMP_WITH_TIMEZONE)

  private def encodePurpose(value: AdmissionPurpose): String = value match
    case AdmissionPurpose.Production           => "production"
    case AdmissionPurpose.ControlledValidation => "controlled_validation"

private final case class StageRow(
    table: String,
    columns: Vector[String],
    values: Vector[Any]
)

private enum CompleteResult:
  case Ready(versionId: ScheduleVersionId)
  case Materialize(versionId: ScheduleVersionId)

private final case class SourceImportAttempt(
    providerId: String,
    datasetId: String,
    requestedVersionId: String,
    feedId: String,
    purpose: String,
    state: String,
    phase: String,
    sourceVersionLabel: Option[String],
    publishedAt: Option[java.time.Instant],
    effectiveStart: Option[LocalDate],
    effectiveEnd: Option[LocalDate],
    timeZoneId: Option[String],
    contentIdentity: Option[Array[Byte]],
    contentVersionId: Option[String],
    contentIdentityVersion: Int
)

private final case class MaterializationStep(
    name: String,
    sourceTable: String,
    targetTable: String,
    targetColumns: String,
    sourceColumns: String
)

private object MaterializationStep:
  val steps: Vector[MaterializationStep] = Vector(
    MaterializationStep(
      "agency",
      "schedule_import_staged_agency",
      "schedule_agency",
      "agency_id, name, time_zone_id",
      "source.agency_id, source.name, source.time_zone_id"
    ),
    MaterializationStep(
      "operator",
      "schedule_import_staged_operator",
      "schedule_operator",
      "operator_id, name",
      "source.operator_id, source.name"
    ),
    MaterializationStep(
      "route",
      "schedule_import_staged_route",
      "schedule_route",
      "route_id, name, short_name, mode, mode_source_code, direction_id, agency_id",
      "source.route_id, source.name, source.short_name, source.mode, source.mode_source_code, source.direction_id, source.agency_id"
    ),
    MaterializationStep(
      "stop_area",
      "schedule_import_staged_stop_area",
      "schedule_stop_area",
      "stop_area_id, name, latitude, longitude, wheelchair_boarding, wheelchair_boarding_code",
      "source.stop_area_id, source.name, source.latitude, source.longitude, source.wheelchair_boarding, source.wheelchair_boarding_code"
    ),
    MaterializationStep(
      "stop",
      "schedule_import_staged_stop",
      "schedule_stop",
      "stop_id, name, latitude, longitude, parent_area_id, wheelchair_boarding, wheelchair_boarding_code",
      "source.stop_id, source.name, source.latitude, source.longitude, source.parent_area_id, source.wheelchair_boarding, source.wheelchair_boarding_code"
    ),
    MaterializationStep(
      "calendar",
      "schedule_import_staged_calendar",
      "schedule_service_calendar",
      "service_id",
      "source.service_id"
    ),
    MaterializationStep(
      "calendar_weekly",
      "schedule_import_staged_calendar_weekly",
      "schedule_calendar_weekly",
      "service_id, start_date, end_date, monday, tuesday, wednesday, thursday, friday, saturday, sunday",
      "source.service_id, source.start_date, source.end_date, source.monday, source.tuesday, source.wednesday, source.thursday, source.friday, source.saturday, source.sunday"
    ),
    MaterializationStep(
      "calendar_exception",
      "schedule_import_staged_calendar_exception",
      "schedule_calendar_exception",
      "service_id, service_date, exception_kind",
      "source.service_id, source.service_date, source.exception_kind"
    ),
    MaterializationStep(
      "shape",
      "schedule_import_staged_shape",
      "schedule_route_shape",
      "shape_id, line_geometry",
      """source.shape_id, (
        |SELECT CASE WHEN count(*) >= 2 THEN ST_MakeLine(
        |  ST_SetSRID(ST_MakePoint(point.longitude, point.latitude), 4326)
        |  ORDER BY point.sequence
        |) END
        |FROM toolycity.schedule_import_staged_shape_point AS point
        |WHERE point.attempt_id = source.attempt_id
        |  AND point.shape_id = source.shape_id
        |)""".stripMargin
    ),
    MaterializationStep(
      "shape_point",
      "schedule_import_staged_shape_point",
      "schedule_shape_point",
      "shape_id, sequence, latitude, longitude, distance, distance_unit, distance_unit_code",
      "source.shape_id, source.sequence, source.latitude, source.longitude, source.distance, source.distance_unit, source.distance_unit_code"
    ),
    MaterializationStep(
      "trip",
      "schedule_import_staged_trip",
      "schedule_trip",
      "trip_id, route_id, service_id, direction_id, headsign, shape_id",
      "source.trip_id, source.route_id, source.service_id, source.direction_id, source.headsign, source.shape_id"
    ),
    MaterializationStep(
      "stop_time",
      "schedule_import_staged_stop_time",
      "schedule_stop_time",
      "trip_id, sequence, stop_id, arrival_seconds, departure_seconds, timepoint_precision, pickup_rule, pickup_rule_code, drop_off_rule, drop_off_rule_code",
      "source.trip_id, source.sequence, source.stop_id, source.arrival_seconds, source.departure_seconds, source.timepoint_precision, source.pickup_rule, source.pickup_rule_code, source.drop_off_rule, source.drop_off_rule_code"
    ),
    MaterializationStep(
      "frequency",
      "schedule_import_staged_frequency",
      "schedule_frequency_window",
      "trip_id, window_sequence, start_seconds, end_seconds, headway_seconds, semantics",
      "source.trip_id, source.window_sequence, source.start_seconds, source.end_seconds, source.headway_seconds, source.semantics"
    )
  )

object ScheduleImportRepository:
  private val ContentIdentityFetchSize = 1000
  val MaximumCompletedReuseReceiptsPerDataset = 1000

  def apply(
      transactions: JdbcTransactionRunner,
      schedules: ScheduleRepository
  ): ScheduleImportRepository =
    new ScheduleImportRepository(transactions, schedules)
