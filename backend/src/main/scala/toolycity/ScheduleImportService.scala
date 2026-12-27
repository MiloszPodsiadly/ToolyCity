package toolycity

import cats.effect.{IO, Outcome, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.io.{DataOutputStream, OutputStream}
import java.security.MessageDigest
import java.time.{DayOfWeek, LocalDate}
import java.util.Arrays
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.gtfs.GtfsArchiveIdentity
import toolycity.persistence.*
import toolycity.provider.{
  ProviderError,
  ScheduleAcquisition,
  ScheduleChunk,
  ScheduleRecord,
  ScheduleRequest
}

final case class ScheduleImportLimits(
    maxRecordsPerBatch: Int = 200,
    maxChildrenPerRecord: Int = 10000,
    maxSqlRowsPerBatch: Int = 5000,
    maxParametersPerBatch: Int = 50000,
    maxBytesPerBatch: Long = 4L * 1024L * 1024L,
    maxTotalRecords: Long = 10000000L,
    maxTotalSqlRows: Long = 50000000L,
    maxTotalBytes: Long = 5L * 1024L * 1024L * 1024L,
    maxElapsed: FiniteDuration = 30.minutes,
    maxConcurrentAttempts: Int = 2,
    materializationPageRows: Int = 1000,
    allowEmptySource: Boolean = false,
    maxCompletedReuseReceiptsPerDataset: Int =
      ScheduleImportLimits.MaximumCompletedReuseReceiptsPerDataset
):
  def validate: Either[String, Unit] =
    if maxRecordsPerBatch <= 0 || maxChildrenPerRecord < 0 ||
      maxSqlRowsPerBatch <= 0 || maxParametersPerBatch <= 0 ||
      maxBytesPerBatch <= 0L || maxTotalRecords <= 0L ||
      maxTotalSqlRows <= 0L || maxTotalBytes <= 0L ||
      maxTotalRecords > 10000000L ||
      maxTotalSqlRows > 50000000L ||
      maxTotalBytes > 5L * 1024L * 1024L * 1024L ||
      maxRecordsPerBatch.toLong > maxTotalRecords ||
      maxSqlRowsPerBatch.toLong > maxTotalSqlRows ||
      maxBytesPerBatch > maxTotalBytes ||
      maxCompletedReuseReceiptsPerDataset <= 0 ||
      maxCompletedReuseReceiptsPerDataset >
        ScheduleImportLimits.MaximumCompletedReuseReceiptsPerDataset ||
        maxTotalSqlRows > Long.MaxValue / 2L ||
        maxTotalBytes > Long.MaxValue / 2L ||
        maxElapsed <= Duration.Zero || maxConcurrentAttempts <= 0 ||
        materializationPageRows <= 0
    then Left("schedule import limits must be finite and positive")
    else Right(())

object ScheduleImportLimits:
  val MaximumCompletedReuseReceiptsPerDataset =
    ScheduleImportRepository.MaximumCompletedReuseReceiptsPerDataset

trait ScheduleStorageAdmission:
  /** reserve must reject pressure before the caller writes the attempt row. */
  def reserve(
      attemptId: UUID,
      datasetId: DatasetId,
      maxRows: Long,
      maxBytes: Long
  ): IO[ScheduleStorageReservation]

  /** Reserves additional storage while retaining ownership by the attempt. */
  def reserveForAttempt(
      attemptId: UUID,
      datasetId: DatasetId,
      maxRows: Long,
      maxBytes: Long
  ): IO[ScheduleStorageReservation] =
    reserve(attemptId, datasetId, maxRows, maxBytes)

trait ScheduleStorageReservation:
  def reservationId: UUID
  def fenceEpoch: Long
  def beforeBatch(rows: Long, approximateBytes: Long): IO[Unit]
  def commit(actualRows: Long, approximateBytes: Long): IO[Unit]
  def release: IO[Unit]

/** Provider-independent schedule import orchestration with storage admission.
  */
final class ScheduleImportService private (
    repository: ScheduleImportRepository,
    admission: ScheduleStorageAdmission,
    limits: ScheduleImportLimits,
    telemetry: ScheduleImportTelemetry
):
  def importSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      version: ScheduleVersion,
      acquisition: Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]]
  ): IO[ScheduleVersionId] =
    IO.monotonic.flatMap { started =>
      runImportSchedule(attemptId, request, version, acquisition)
        .guaranteeCase { outcome =>
          IO.monotonic.flatMap { finished =>
            val result = outcome match
              case Outcome.Succeeded(_) => TelemetryOutcome.Success
              case Outcome.Errored(_)   => TelemetryOutcome.Failure
              case Outcome.Canceled()   => TelemetryOutcome.Canceled
            IO.delay {
              if result != TelemetryOutcome.Success then
                telemetry.importPhase(ScheduleImportMetricPhase.Failed)
              telemetry.importCompleted(
                result,
                math.max(0L, (finished - started).toNanos)
              )
            }
          }
        }
    }

  private def trackImport(
      operation: IO[ScheduleVersionId]
  ): IO[ScheduleVersionId] =
    IO.monotonic.flatMap { started =>
      operation.guaranteeCase { outcome =>
        IO.monotonic.flatMap { finished =>
          val result = outcome match
            case Outcome.Succeeded(_) => TelemetryOutcome.Success
            case Outcome.Errored(_)   => TelemetryOutcome.Failure
            case Outcome.Canceled()   => TelemetryOutcome.Canceled
          IO.delay {
            if result != TelemetryOutcome.Success then
              telemetry.importPhase(ScheduleImportMetricPhase.Failed)
            telemetry.importCompleted(
              result,
              math.max(0L, (finished - started).toNanos)
            )
          }
        }
      }
    }

  private[toolycity] def contentIdentityFor(
      request: ScheduleRequest,
      version: ScheduleVersion,
      chunks: Stream[IO, Either[ProviderError, ScheduleChunk]],
      maxIdentityStateBytes: Long
  ): IO[Array[Byte]] =
    if request == null || version == null || chunks == null ||
      maxIdentityStateBytes <= 0L ||
      version.datasetId != request.datasetId ||
      !request.sourceScope.isEntireDeclaredCoverageSelection
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule content identity input is incomplete"
        )
      )
    else
      limits.validate match
        case Left(message) =>
          IO.raiseError(ScheduleImportFailure("limit_exceeded", message))
        case Right(_) =>
          val unique = scala.collection.mutable.HashMap
            .empty[(String, String), Array[Byte]]
          var retainedBytes = 0L
          var totalRecords = 0L
          var totalRows = 0L
          var totalBytes = 0L
          val records = chunks
            .evalMap {
              case Left(ProviderError.Timeout(_, _)) =>
                IO.raiseError[Vector[ScheduleRecord]](
                  ScheduleImportFailure(
                    "limit_exceeded",
                    "GTFS schedule parsing exceeded its configured time limit"
                  )
                )
              case Left(_) =>
                IO.raiseError[Vector[ScheduleRecord]](
                  ScheduleImportFailure(
                    "provider_error",
                    "GTFS schedule parsing failed during content verification"
                  )
                )
              case Right(chunk) => IO.pure(chunk.records)
            }
            .flatMap(Stream.emits)
          val consume = records
            .evalMap { record =>
              IO.blocking(toPersistedRecord(record))
                .flatMap(IO.fromEither)
                .flatMap { persisted =>
                  IO.delay {
                    totalRecords = Math.addExact(totalRecords, 1L)
                    if totalRecords > limits.maxTotalRecords then
                      throw ScheduleImportFailure(
                        "limit_exceeded",
                        "schedule import exceeds its configured total record limit"
                      )
                    val key = persisted.kind -> persisted.sourceId
                    val isNew = unique.get(key) match
                      case Some(previous)
                          if !MessageDigest.isEqual(
                            previous,
                            persisted.identity
                          ) =>
                        throw ScheduleImportFailure(
                          "content_conflict",
                          "schedule contains conflicting duplicate records"
                        )
                      case Some(_) => false
                      case None    =>
                        val keyBytes =
                          persisted.kind
                            .getBytes(StandardCharsets.UTF_8)
                            .length
                            .toLong +
                            persisted.sourceId
                              .getBytes(StandardCharsets.UTF_8)
                              .length
                              .toLong
                        val nextRetained = Math.addExact(
                          retainedBytes,
                          Math.addExact(192L + 32L, keyBytes)
                        )
                        if nextRetained > maxIdentityStateBytes then
                          throw ScheduleImportFailure(
                            "limit_exceeded",
                            "schedule identity state exceeds its configured limit"
                          )
                        unique.put(key, persisted.identity)
                        retainedBytes = nextRetained
                        true
                    if isNew then
                      totalRows =
                        Math.addExact(totalRows, persisted.sqlRows.toLong)
                      totalBytes =
                        Math.addExact(totalBytes, persisted.approximateBytes)
                      if totalRows > limits.maxTotalSqlRows ||
                        totalBytes > limits.maxTotalBytes
                      then
                        throw ScheduleImportFailure(
                          "limit_exceeded",
                          "schedule import exceeds its configured total content limit"
                        )
                  }
                }
            }
            .compile
            .drain
          consume *> IO.blocking {
            val digest = MessageDigest.getInstance("SHA-256")
            val metadata = Vector(
              Some(request.providerId.value),
              Some(request.datasetId.value),
              version.sourceVersionLabel,
              version.effectivePeriod.map(_.start.toString),
              version.effectivePeriod.map(_.end.toString),
              version.timeZone.map(_.getId)
            )
            metadata.foreach(value =>
              updateContentIdentity(digest, value.getOrElse(""))
            )
            val provenance = version.sourceProvenance
            Vector(
              provenance.flatMap(_.sourceUri).map(_.toString),
              provenance.flatMap(_.attributionsCsv),
              provenance.flatMap(_.licensesCsv)
            ).foreach(value =>
              updateContentIdentity(digest, value.getOrElse(""))
            )
            val terms = provenance.fold(
              Vector.empty[ScheduleSourceTermsReference]
            )(_.terms)
            updateContentIdentity(digest, terms.size.toString)
            terms.foreach { term =>
              updateContentIdentity(digest, term.uri.toString)
              updateContentIdentity(digest, term.appliesTo)
              updateContentIdentity(digest, term.version.getOrElse(""))
              updateContentIdentity(digest, term.publisherDeclared.toString)
            }
            val ordered = unique.iterator.toVector.sortWith {
              case (
                    ((leftKind, leftId), _),
                    ((rightKind, rightId), _)
                  ) =>
                val kindOrder = compareUtf8(leftKind, rightKind)
                if kindOrder != 0 then kindOrder < 0
                else compareUtf8(leftId, rightId) < 0
            }
            ordered.foreach { case ((kind, sourceId), identity) =>
              updateContentIdentity(digest, kind)
              updateContentIdentity(digest, sourceId)
              digest.update(identity)
            }
            digest.digest()
          }

  def importContentAddressedSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      version: ScheduleVersion,
      acquisition: Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]],
      archiveFingerprint: String,
      normalizedContentIdentity: Array[Byte]
  ): IO[ScheduleVersionId] =
    if request == null || version == null || acquisition == null ||
      archiveFingerprint == null || normalizedContentIdentity == null ||
      normalizedContentIdentity.length != 32 ||
      !GtfsArchiveIdentity.matches(
        request,
        version.id,
        archiveFingerprint,
        version.sourceProvenance
      ) ||
      !request.sourceScope.isEntireDeclaredCoverageSelection
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "content-addressed schedule identity is inconsistent"
        )
      )
    else
      val owner = ScheduleImportOwner(
        request.providerId,
        request.datasetId,
        request.feedId,
        request.purpose,
        request.sourceScope.region,
        request.sourceScope.network
      )
      trackImport(
        repository
          .importContentAddressedLocks(
            attemptId,
            owner,
            normalizedContentIdentity
          )
          .use {
            case false => IO.raiseError(new ScheduleImportInProgress)
            case true  =>
              repository
                .completedSourceVersion(
                  attemptId,
                  owner,
                  version,
                  normalizedContentIdentity,
                  limits.maxCompletedReuseReceiptsPerDataset
                )
                .flatMap {
                  case Some(reuse) if !reuse.receiptRequired =>
                    IO.pure(reuse.versionId)
                  case Some(reuse) =>
                    Resource
                      .make(
                        admission.reserveForAttempt(
                          attemptId,
                          request.datasetId,
                          1L,
                          8192L
                        )
                      )(_.release)
                      .use { reservation =>
                        repository
                          .recordCompletedSourceVersionReceipt(
                            attemptId,
                            owner,
                            version,
                            normalizedContentIdentity,
                            reuse.versionId,
                            reservation.reservationId,
                            reservation.fenceEpoch,
                            limits.maxCompletedReuseReceiptsPerDataset
                          )
                          .flatMap {
                            case Some(result) if result.created =>
                              reservation.commit(0L, 0L).as(result.versionId)
                            case Some(result) =>
                              reservation.release.as(result.versionId)
                            case None =>
                              reservation.release *> runImportSchedule(
                                attemptId,
                                request,
                                version,
                                acquisition,
                                Some(normalizedContentIdentity),
                                contentAddressedLocksHeld = true
                              )
                          }
                      }
                  case None =>
                    runImportSchedule(
                      attemptId,
                      request,
                      version,
                      acquisition,
                      Some(normalizedContentIdentity),
                      contentAddressedLocksHeld = true
                    )
                }
          }
      )

  private def runImportSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      version: ScheduleVersion,
      acquisition: Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]],
      expectedContentIdentity: Option[Array[Byte]] = None,
      contentAddressedLocksHeld: Boolean = false
  ): IO[ScheduleVersionId] =
    if attemptId == null || request == null || version == null || acquisition == null ||
      !request.sourceScope.isEntireDeclaredCoverageSelection
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule import request is incomplete"
        )
      )
    else
      limits.validate match
        case Left(message) =>
          IO.raiseError(ScheduleImportFailure("limit_exceeded", message))
        case Right(_) if request.datasetId != version.datasetId =>
          IO.raiseError(
            ScheduleImportFailure(
              "invalid_schedule",
              "schedule version is outside the admitted dataset"
            )
          )
        case Right(_) =>
          val owner = ScheduleImportOwner(
            request.providerId,
            request.datasetId,
            request.feedId,
            request.purpose,
            request.sourceScope.region,
            request.sourceScope.network
          )
          val provenanceRows = version.sourceProvenance.fold(0L)(
            _.terms.size.toLong
          )
          val provenanceBytes = version.sourceProvenance.fold(0L)(
            _.estimatedStorageBytes
          )
          val reserveRows = Math.addExact(
            Math.addExact(Math.multiplyExact(limits.maxTotalSqlRows, 2L), 1L),
            provenanceRows
          )
          val reserveBytes = Math.addExact(
            Math.addExact(
              Math.multiplyExact(limits.maxTotalBytes, 2L),
              Math.multiplyExact(
                limits.maxTotalSqlRows,
                Math.multiplyExact(
                  StorageReservationGate.ScheduleRowOverheadBytes,
                  2L
                )
              )
            ),
            Math.addExact(8192L, provenanceBytes)
          )
          val ownerLock =
            if contentAddressedLocksHeld then Resource.pure[IO, Boolean](true)
            else repository.importOwnerLock(attemptId)
          ownerLock
            .flatMap {
              case true =>
                Resource.make(
                  admission.reserve(
                    attemptId,
                    request.datasetId,
                    reserveRows,
                    reserveBytes
                  )
                )(_.release)
              case false =>
                Resource.eval(
                  IO.raiseError[ScheduleStorageReservation](
                    ScheduleImportFailure(
                      "content_conflict",
                      "schedule import attempt is already active"
                    )
                  )
                )
            }
            .use { reservation =>
              for
                started <- IO.monotonic
                begun <- Ref.of[IO, Boolean](false)
                operation = IO.delay(
                  telemetry.importPhase(ScheduleImportMetricPhase.Begun)
                ) *> repository
                  .begin(
                    attemptId,
                    owner,
                    version,
                    limits.maxConcurrentAttempts,
                    reservation.reservationId,
                    reservation.fenceEpoch
                  )
                  .flatTap(_ => begun.set(true))
                  .flatTap(recordPhase)
                  .flatMap {
                    case ScheduleImportPhase.Ready =>
                      recordPhase(ScheduleImportPhase.Ready) *> repository
                        .resultVersion(attemptId)
                        .flatMap(
                          _.liftTo[IO](
                            ScheduleImportFailure(
                              "invalid_schedule",
                              "completed import has no schedule version"
                            )
                          )
                        )
                    case ScheduleImportPhase.Failed =>
                      recordPhase(ScheduleImportPhase.Failed) *> IO.raiseError(
                        ScheduleImportFailure(
                          "interrupted",
                          "schedule import attempt has failed"
                        )
                      )
                    case ScheduleImportPhase.Materializing =>
                      recordPhase(ScheduleImportPhase.Materializing) *>
                        checkDeadline(started) *> reservation.beforeBatch(
                          0L,
                          0L
                        ) *>
                        repository
                          .complete(
                            attemptId,
                            limits.allowEmptySource,
                            limits.materializationPageRows,
                            reservation.reservationId,
                            reservation.fenceEpoch,
                            checkDeadline(started) *> reservation.beforeBatch(
                              0L,
                              0L
                            ),
                            expectedContentIdentity,
                            limits.maxCompletedReuseReceiptsPerDataset
                          )
                          .flatMap(
                            _.liftTo[IO](
                              ScheduleImportFailure(
                                "invalid_schedule",
                                "materialization returned no version"
                              )
                            )
                          )
                          .flatTap(_ => recordPhase(ScheduleImportPhase.Ready))
                    case ScheduleImportPhase.Staging =>
                      consume(
                        acquisition,
                        request,
                        version,
                        attemptId,
                        reservation,
                        started
                      ) *>
                        checkDeadline(started) *>
                        reservation.beforeBatch(0L, 0L) *>
                        recordPhase(ScheduleImportPhase.Materializing) *>
                        repository
                          .complete(
                            attemptId,
                            limits.allowEmptySource,
                            limits.materializationPageRows,
                            reservation.reservationId,
                            reservation.fenceEpoch,
                            checkDeadline(started) *> reservation.beforeBatch(
                              0L,
                              0L
                            ),
                            expectedContentIdentity,
                            limits.maxCompletedReuseReceiptsPerDataset
                          )
                          .flatMap(
                            _.liftTo[IO](
                              ScheduleImportFailure(
                                "invalid_schedule",
                                "materialization returned no version"
                              )
                            )
                          )
                          .flatTap(_ => recordPhase(ScheduleImportPhase.Ready))
                  }
                result <- operation
                  .timeoutTo(
                    limits.maxElapsed,
                    IO.raiseError(
                      ScheduleImportFailure(
                        "limit_exceeded",
                        "schedule import exceeded its time limit"
                      )
                    )
                  )
                  .guaranteeCase {
                    case Outcome.Succeeded(_)   => IO.unit
                    case Outcome.Errored(error) =>
                      begun.get.flatMap {
                        case true =>
                          repository
                            .fail(attemptId, failureCode(error))
                            .attempt
                            .void
                        case false => IO.unit
                      }
                    case Outcome.Canceled() =>
                      begun.get.flatMap {
                        case true =>
                          repository.fail(attemptId, "interrupted").attempt.void
                        case false => IO.unit
                      }
                  }
                _ <- reservation.commit(0L, 0L)
              yield result
            }

  private[toolycity] def acceptedSourceVersionUsable(
      attemptId: UUID,
      owner: ScheduleImportOwner,
      version: ScheduleVersion,
      normalizedContentIdentity: Array[Byte],
      acceptedVersionId: ScheduleVersionId
  ): IO[Boolean] =
    if attemptId == null || owner == null || version == null ||
      normalizedContentIdentity == null || acceptedVersionId == null
    then IO.pure(false)
    else
      repository
        .completedSourceVersion(
          attemptId,
          owner,
          version,
          normalizedContentIdentity,
          limits.maxCompletedReuseReceiptsPerDataset
        )
        .map(_.exists(_.versionId == acceptedVersionId))

  def activate(versionId: ScheduleVersionId, serviceDate: LocalDate): IO[Unit] =
    if versionId == null || serviceDate == null then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "activation requires a version and service date"
        )
      )
    else repository.activate(versionId, serviceDate)

  def activeVersion(
      datasetId: DatasetId,
      serviceDate: LocalDate
  ): IO[Option[ScheduleVersionId]] =
    if datasetId == null || serviceDate == null then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "active schedule lookup requires a dataset and service date"
        )
      )
    else repository.activeVersion(datasetId, serviceDate)

  def versionSelections(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionLabel: Option[String]
  ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
    if datasetId == null || tripReferences == null || sourceVersionLabel == null ||
      tripReferences.exists(reference =>
        reference == null || reference._1 == null
      ) || sourceVersionLabel.exists(_.isEmpty)
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule version selection input is invalid"
        )
      )
    else
      repository.versionSelections(
        datasetId,
        tripReferences,
        sourceVersionLabel
      )

  def versionSelections(
      datasetId: DatasetId,
      tripReferences: Vector[(LocalDate, TripId)],
      sourceVersionLabel: Option[String],
      timeout: FiniteDuration
  ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
    if datasetId == null || tripReferences == null || sourceVersionLabel == null ||
      timeout == null || timeout <= Duration.Zero ||
      tripReferences.exists(reference =>
        reference == null || reference._1 == null
      ) || sourceVersionLabel.exists(_.isEmpty)
    then
      IO.raiseError(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule version selection input is invalid"
        )
      )
    else
      repository.versionSelections(
        datasetId,
        tripReferences,
        sourceVersionLabel,
        timeout
      )

  private def consume(
      resource: Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]],
      request: ScheduleRequest,
      version: ScheduleVersion,
      attemptId: UUID,
      reservation: ScheduleStorageReservation,
      started: FiniteDuration
  ): IO[Unit] =
    val consumeResource = resource.use {
      case Left(_) =>
        IO.raiseError(
          ScheduleImportFailure(
            "provider_error",
            "schedule provider did not return an acquisition"
          )
        )
      case Right(acquisition) if !sameScope(acquisition.request, request) =>
        IO.raiseError(
          ScheduleImportFailure(
            "invalid_schedule",
            "provider returned an acquisition for a different source scope"
          )
        )
      case Right(acquisition) if !sameVersion(acquisition.version, version) =>
        IO.raiseError(
          ScheduleImportFailure(
            "invalid_schedule",
            "provider returned a different schedule version"
          )
        )
      case Right(acquisition) =>
        acquisition.chunks
          .evalMap {
            case Left(_) =>
              IO.raiseError(
                ScheduleImportFailure(
                  "provider_error",
                  "schedule provider returned an acquisition error"
                )
              )
            case Right(chunk) =>
              for _ <- persistRecords(
                  chunk.records,
                  attemptId,
                  reservation,
                  started
                )
              yield ()
          }
          .compile
          .drain
    }
    consumeResource

  private def persistRecords(
      records: Vector[ScheduleRecord],
      attemptId: UUID,
      reservation: ScheduleStorageReservation,
      started: FiniteDuration
  ): IO[Unit] =
    val iterator = records.iterator

    def appendBatch(
        batch: Vector[ScheduleImportRecord],
        rows: Long,
        bytes: Long
    ): IO[Unit] =
      if batch.isEmpty then IO.unit
      else
        reservation.beforeBatch(rows, bytes) *>
          repository.append(
            attemptId,
            batch,
            limits.maxTotalRecords,
            limits.maxTotalSqlRows,
            limits.maxTotalBytes,
            reservation.reservationId,
            reservation.fenceEpoch
          ) *> IO.delay(telemetry.importBatchCompleted())

    def loop(
        batch: Vector[ScheduleImportRecord],
        rows: Long,
        parameters: Long,
        bytes: Long
    ): IO[Unit] = IO.defer {
      if !iterator.hasNext then appendBatch(batch, rows, bytes)
      else
        for
          _ <- checkDeadline(started)
          record <- IO
            .blocking(toPersistedRecord(iterator.next()))
            .flatMap(IO.fromEither)
          tooLarge =
            record.sqlRows > limits.maxSqlRowsPerBatch ||
              record.sqlParameters > limits.maxParametersPerBatch ||
              record.approximateBytes > limits.maxBytesPerBatch
          _ <- IO.raiseWhen(tooLarge)(
            ScheduleImportFailure(
              "limit_exceeded",
              "a schedule record exceeds its persistence batch limit"
            )
          )
          nextRows = Math.addExact(rows, record.sqlRows.toLong)
          nextParameters = Math.addExact(
            parameters,
            record.sqlParameters.toLong
          )
          nextBytes = Math.addExact(bytes, record.approximateBytes)
          split = batch.nonEmpty &&
            (batch.size >= limits.maxRecordsPerBatch ||
              nextRows > limits.maxSqlRowsPerBatch.toLong ||
              nextParameters > limits.maxParametersPerBatch.toLong ||
              nextBytes > limits.maxBytesPerBatch)
          _ <- if split then appendBatch(batch, rows, bytes) else IO.unit
          nextBatch = if split then Vector(record) else batch :+ record
          nextBatchRows = if split then record.sqlRows.toLong else nextRows
          nextBatchParameters =
            if split then record.sqlParameters.toLong else nextParameters
          nextBatchBytes =
            if split then record.approximateBytes else nextBytes
          full = nextBatch.size >= limits.maxRecordsPerBatch ||
            nextBatchRows >= limits.maxSqlRowsPerBatch.toLong ||
            nextBatchParameters >= limits.maxParametersPerBatch.toLong ||
            nextBatchBytes >= limits.maxBytesPerBatch
          _ <-
            if full then
              appendBatch(
                nextBatch,
                nextBatchRows,
                nextBatchBytes
              )
            else IO.unit
          _ <-
            if full then loop(Vector.empty, 0L, 0L, 0L)
            else
              loop(
                nextBatch,
                nextBatchRows,
                nextBatchParameters,
                nextBatchBytes
              )
        yield ()
    }

    loop(Vector.empty, 0L, 0L, 0L)

  private def sameScope(
      left: ScheduleRequest,
      right: ScheduleRequest
  ): Boolean =
    left != null && right != null &&
      left.providerId == right.providerId && left.feedId == right.feedId &&
      left.datasetId == right.datasetId &&
      left.identityNamespace == right.identityNamespace &&
      left.purpose == right.purpose &&
      left.sourceScope.capability == right.sourceScope.capability &&
      left.sourceScope.region == right.sourceScope.region &&
      left.sourceScope.network == right.sourceScope.network &&
      left.sourceScope.mode == right.sourceScope.mode

  private def recordPhase(phase: ScheduleImportPhase): IO[Unit] =
    val metric = phase match
      case ScheduleImportPhase.Staging => ScheduleImportMetricPhase.Staging
      case ScheduleImportPhase.Materializing =>
        ScheduleImportMetricPhase.Materializing
      case ScheduleImportPhase.Ready  => ScheduleImportMetricPhase.Ready
      case ScheduleImportPhase.Failed => ScheduleImportMetricPhase.Failed
    IO.delay(telemetry.importPhase(metric))

  private def updateContentIdentity(
      digest: MessageDigest,
      value: String
  ): Unit =
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
    digest.update(bytes)

  private def compareUtf8(left: String, right: String): Int =
    Arrays.compareUnsigned(
      left.getBytes(StandardCharsets.UTF_8),
      right.getBytes(StandardCharsets.UTF_8)
    )

  private def sameVersion(
      left: ScheduleVersion,
      right: ScheduleVersion
  ): Boolean =
    left != null && right != null && left.id == right.id &&
      left.sourceVersionLabel == right.sourceVersionLabel &&
      left.publishedAt == right.publishedAt &&
      left.retrievedAt == right.retrievedAt &&
      left.effectivePeriod == right.effectivePeriod &&
      left.timeZone == right.timeZone

  private def toPersistedRecord(
      record: ScheduleRecord
  ): Either[ScheduleImportFailure, ScheduleImportRecord] =
    try toPersistedRecordChecked(record)
    catch
      case _: ArithmeticException =>
        Left(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its persistence batch limit"
          )
        )

  private def toPersistedRecordChecked(
      record: ScheduleRecord
  ): Either[ScheduleImportFailure, ScheduleImportRecord] =
    if record == null then
      Left(
        ScheduleImportFailure(
          "invalid_schedule",
          "schedule chunk contains a missing record"
        )
      )
    else
      val stats: (String, String, ScheduleImportEntity, Int, Int, Int) =
        record match
          case ScheduleRecord.AgencyValue(value) =>
            (
              "agency",
              value.id.value,
              ScheduleImportEntity.AgencyValue(value),
              0,
              2,
              8
            )
          case ScheduleRecord.OperatorValue(value) =>
            (
              "operator",
              value.id.value,
              ScheduleImportEntity.OperatorValue(value),
              0,
              2,
              7
            )
          case ScheduleRecord.RouteValue(value) =>
            (
              "route",
              value.id.value,
              ScheduleImportEntity.RouteValue(value),
              0,
              2,
              12
            )
          case ScheduleRecord.StopAreaValue(value) =>
            (
              "stop_area",
              value.id.value,
              ScheduleImportEntity.StopAreaValue(value),
              0,
              2,
              11
            )
          case ScheduleRecord.StopValue(value) =>
            (
              "stop",
              value.id.value,
              ScheduleImportEntity.StopValue(value),
              0,
              2,
              12
            )
          case ScheduleRecord.CalendarValue(value) =>
            val weeklyChildren = if value.weekly.nonEmpty then 1 else 0
            val children = Math.addExact(value.exceptions.size, weeklyChildren)
            (
              "calendar",
              value.serviceId.value,
              ScheduleImportEntity.CalendarValue(value),
              children,
              Math.addExact(2, children),
              Math.addExact(
                6,
                Math.addExact(
                  Math.multiplyExact(weeklyChildren, 11),
                  Math.multiplyExact(value.exceptions.size, 4)
                )
              )
            )
          case ScheduleRecord.ShapeValue(value) =>
            (
              "shape",
              value.id.value,
              ScheduleImportEntity.ShapeValue(value),
              value.points.size,
              Math.addExact(2, value.points.size),
              Math.addExact(6, Math.multiplyExact(value.points.size, 8))
            )
          case ScheduleRecord.TripValue(value) =>
            val children = Math.addExact(
              value.stopTimes.size,
              value.frequencyWindows.size
            )
            (
              "trip",
              value.id.value,
              ScheduleImportEntity.TripValue(value),
              children,
              Math.addExact(2, children),
              Math.addExact(
                12,
                Math.addExact(
                  Math.multiplyExact(value.stopTimes.size, 11),
                  Math.multiplyExact(value.frequencyWindows.size, 7)
                )
              )
            )
      val (kind, sourceId, entity, children, rows, parameters) = stats
      if children > limits.maxChildrenPerRecord then
        Left(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its nested child limit"
          )
        )
      else if rows > limits.maxSqlRowsPerBatch ||
        parameters > limits.maxParametersPerBatch
      then
        Left(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its persistence batch limit"
          )
        )
      else
        val rowOverhead = Math.multiplyExact(rows.toLong, 40L)
        val canonicalLimit = limits.maxBytesPerBatch - rowOverhead
        if canonicalLimit < 0L then
          Left(
            ScheduleImportFailure(
              "limit_exceeded",
              "a schedule record exceeds its persistence batch limit"
            )
          )
        else
          CanonicalScheduleRecord.digest(entity, canonicalLimit) match
            case None =>
              Left(
                ScheduleImportFailure(
                  "limit_exceeded",
                  "a schedule record exceeds its persistence batch limit"
                )
              )
            case Some((identity, canonicalBytes)) =>
              val approximateBytes = Math.addExact(canonicalBytes, rowOverhead)
              Right(
                ScheduleImportRecord(
                  kind,
                  sourceId,
                  identity,
                  approximateBytes,
                  rows,
                  entity,
                  children,
                  parameters
                )
              )

  private def failureCode(error: Throwable): String = error match
    case failure: ScheduleImportFailure => failure.code
    case _                              => "stream_error"

  private def checkDeadline(started: FiniteDuration): IO[Unit] =
    IO.monotonic.flatMap { now =>
      IO.raiseWhen(now - started > limits.maxElapsed)(
        ScheduleImportFailure(
          "limit_exceeded",
          "schedule import exceeded its time limit"
        )
      )
    }

private object CanonicalScheduleRecord:
  private final class EncodedRecordTooLarge extends RuntimeException

  private final class DigestOutput(
      digest: MessageDigest,
      maximumBytes: Long
  ) extends OutputStream:
    private var count = 0L

    def bytesWritten: Long = count
    def maximumStringBytes: Long = maximumBytes

    override def write(value: Int): Unit =
      ensureCapacity(1)
      digest.update(value.toByte)
      count += 1L

    override def write(bytes: Array[Byte], offset: Int, length: Int): Unit =
      ensureCapacity(length)
      digest.update(bytes, offset, length)
      count += length.toLong

    private def ensureCapacity(length: Int): Unit =
      if length < 0 || count > maximumBytes - length.toLong then
        throw new EncodedRecordTooLarge

  def digest(
      entity: ScheduleImportEntity,
      maximumBytes: Long
  ): Option[(Array[Byte], Long)] =
    val digest = MessageDigest.getInstance("SHA-256")
    val output = new DigestOutput(digest, maximumBytes)
    val data = new BoundedDataOutput(output)
    try
      writeEntity(data, entity)
      data.flush()
      Some((digest.digest(), output.bytesWritten))
    catch case _: EncodedRecordTooLarge => None

  private final class BoundedDataOutput(output: DigestOutput)
      extends DataOutputStream(output):
    def maximumStringBytes: Long = output.maximumStringBytes

  private def writeEntity(
      data: DataOutputStream,
      entity: ScheduleImportEntity
  ): Unit =
    entity match
      case ScheduleImportEntity.AgencyValue(value) =>
        data.writeUTF("agency")
        string(data, value.id.value)
        optionalString(data, value.name)
        optionalString(data, value.timeZone.map(_.getId))
      case ScheduleImportEntity.OperatorValue(value) =>
        data.writeUTF("operator")
        string(data, value.id.value)
        optionalString(data, value.name)
      case ScheduleImportEntity.RouteValue(value) =>
        data.writeUTF("route")
        string(data, value.id.value)
        optionalString(data, value.name)
        optionalString(data, value.shortName)
        string(
          data,
          value.mode match
            case TransportMode.Tram        => "tram"
            case TransportMode.Metro       => "metro"
            case TransportMode.Rail        => "rail"
            case TransportMode.Bus         => "bus"
            case TransportMode.Ferry       => "ferry"
            case TransportMode.CableCar    => "cable_car"
            case TransportMode.Gondola     => "gondola"
            case TransportMode.Funicular   => "funicular"
            case TransportMode.Trolleybus  => "trolleybus"
            case TransportMode.Other(code) => s"other:$code"
            case TransportMode.Unknown     => "unknown"
        )
        optionalString(data, value.directionId.map(_.value))
        optionalString(data, value.agencyId.map(_.value))
      case ScheduleImportEntity.StopAreaValue(value) =>
        data.writeUTF("stop_area")
        string(data, value.id.value)
        optionalString(data, value.name)
        optionalPosition(data, value.position)
        value.wheelchairBoarding.foreach {
          case AccessibilityStatus.Unknown => ()
          case status                      =>
            data.writeUTF("stop_area_wheelchair_boarding_v1")
            string(
              data,
              status match
                case AccessibilityStatus.Accessible          => "accessible"
                case AccessibilityStatus.NotAccessible       => "not_accessible"
                case AccessibilityStatus.InheritedFromParent => "inherited"
                case AccessibilityStatus.Unknown             => "unknown"
                case AccessibilityStatus.Other(code)         => s"other:$code"
            )
        }
      case ScheduleImportEntity.StopValue(value) =>
        data.writeUTF("stop")
        string(data, value.id.value)
        optionalString(data, value.name)
        optionalPosition(data, value.position)
        optionalString(data, value.parentAreaId.map(_.value))
        optionalString(
          data,
          value.wheelchairBoarding.map {
            case AccessibilityStatus.Accessible          => "accessible"
            case AccessibilityStatus.NotAccessible       => "not_accessible"
            case AccessibilityStatus.InheritedFromParent => "inherited"
            case AccessibilityStatus.Unknown             => "unknown"
            case AccessibilityStatus.Other(code)         => s"other:$code"
          }
        )
      case ScheduleImportEntity.CalendarValue(value) =>
        data.writeUTF("calendar")
        string(data, value.serviceId.value)
        data.writeBoolean(value.weekly.nonEmpty)
        value.weekly.foreach { weekly =>
          string(data, weekly.startDate.value.toString)
          string(data, weekly.endDate.value.toString)
          DayOfWeek
            .values()
            .foreach(day => data.writeBoolean(weekly.daysOfWeek.contains(day)))
        }
        val exceptions = value.exceptions.sortBy(_.date.value)
        data.writeInt(exceptions.size)
        exceptions.foreach { exception =>
          string(data, exception.date.value.toString)
          string(
            data,
            exception.exception.toString.toLowerCase(java.util.Locale.ROOT)
          )
        }
      case ScheduleImportEntity.ShapeValue(value) =>
        data.writeUTF("shape")
        string(data, value.id.value)
        data.writeInt(value.points.size)
        value.points.foreach { point =>
          data.writeLong(point.sequence.value)
          position(data, point.position)
          data.writeBoolean(point.distance.nonEmpty)
          point.distance.foreach { distance =>
            data.writeLong(java.lang.Double.doubleToLongBits(distance.value))
            distance.unit match
              case DistanceUnit.Metres        => string(data, "metres")
              case DistanceUnit.Kilometres    => string(data, "kilometres")
              case DistanceUnit.Unknown(code) => string(data, s"unknown:$code")
          }
        }
      case ScheduleImportEntity.TripValue(value) =>
        data.writeUTF("trip")
        string(data, value.id.value)
        string(data, value.routeId.value)
        string(data, value.serviceId.value)
        optionalString(data, value.directionId.map(_.value))
        optionalString(data, value.headsign)
        optionalString(data, value.shapeId.map(_.value))
        optionalString(data, value.scheduleTimezone.map(_.getId))
        data.writeInt(value.stopTimes.size)
        value.stopTimes.foreach { stopTime =>
          data.writeLong(stopTime.sequence.value)
          string(data, stopTime.stopId.value)
          optionalLong(data, stopTime.arrival.map(_.seconds))
          optionalLong(data, stopTime.departure.map(_.seconds))
          optionalString(
            data,
            stopTime.precision.map(
              _.toString.toLowerCase(java.util.Locale.ROOT)
            )
          )
          optionalString(data, stopTime.pickupRule.map(ruleValue))
          optionalString(data, stopTime.dropOffRule.map(ruleValue))
        }
        val frequencies = value.frequencyWindows.sortBy(_.start.seconds)
        data.writeInt(frequencies.size)
        frequencies.foreach { window =>
          data.writeLong(window.start.seconds)
          data.writeLong(window.end.seconds)
          data.writeLong(window.headwaySeconds)
          string(
            data,
            window.semantics.toString.toLowerCase(java.util.Locale.ROOT)
          )
        }
  private def position(data: DataOutputStream, value: GeoPosition): Unit =
    data.writeLong(java.lang.Double.doubleToLongBits(value.latitude.value))
    data.writeLong(java.lang.Double.doubleToLongBits(value.longitude.value))

  private def optionalPosition(
      data: DataOutputStream,
      value: Option[GeoPosition]
  ): Unit =
    data.writeBoolean(value.nonEmpty)
    value.foreach(position(data, _))

  private def optionalLong(data: DataOutputStream, value: Option[Long]): Unit =
    data.writeBoolean(value.nonEmpty)
    value.foreach(data.writeLong)

  private def optionalString(
      data: DataOutputStream,
      value: Option[String]
  ): Unit =
    data.writeBoolean(value.nonEmpty)
    value.foreach(string(data, _))

  private def string(data: DataOutputStream, value: String): Unit =
    val maximumStringBytes = data match
      case bounded: BoundedDataOutput => bounded.maximumStringBytes
      case _                          => Int.MaxValue.toLong
    val byteLength = utf8Length(value, maximumStringBytes)
    data.writeInt(byteLength)
    val buffer = new Array[Byte](Math.max(1, Math.min(8192, byteLength)))
    var used = 0

    def flush(): Unit =
      if used > 0 then
        data.write(buffer, 0, used)
        used = 0

    def emit(value: Int): Unit =
      if used == buffer.length then flush()
      buffer(used) = value.toByte
      used += 1

    var index = 0
    while index < value.length do
      val current = value.charAt(index).toInt
      if current <= 0x7f then emit(current)
      else if current <= 0x7ff then
        emit(0xc0 | (current >> 6))
        emit(0x80 | (current & 0x3f))
      else if Character.isHighSurrogate(value.charAt(index)) &&
        index + 1 < value.length &&
        Character.isLowSurrogate(value.charAt(index + 1))
      then
        val codePoint = Character.toCodePoint(
          value.charAt(index),
          value.charAt(index + 1)
        )
        emit(0xf0 | (codePoint >> 18))
        emit(0x80 | ((codePoint >> 12) & 0x3f))
        emit(0x80 | ((codePoint >> 6) & 0x3f))
        emit(0x80 | (codePoint & 0x3f))
        index += 1
      else if Character.isSurrogate(value.charAt(index)) then emit('?')
      else
        emit(0xe0 | (current >> 12))
        emit(0x80 | ((current >> 6) & 0x3f))
        emit(0x80 | (current & 0x3f))
      index += 1
    flush()

  private def utf8Length(value: String, maximumBytes: Long): Int =
    var bytes = 0L
    var index = 0
    while index < value.length do
      val current = value.charAt(index)
      if current <= 0x7f then bytes += 1L
      else if current <= 0x7ff then bytes += 2L
      else if Character.isHighSurrogate(current) &&
        index + 1 < value.length &&
        Character.isLowSurrogate(value.charAt(index + 1))
      then
        bytes += 4L
        index += 1
      else if Character.isSurrogate(current) then bytes += 1L
      else bytes += 3L
      if bytes > Int.MaxValue || bytes > maximumBytes then
        throw new EncodedRecordTooLarge
      index += 1
    bytes.toInt

  private def ruleValue(value: StopTimeAccessRule): String = value match
    case StopTimeAccessRule.Regular              => "regular"
    case StopTimeAccessRule.NotAvailable         => "not_available"
    case StopTimeAccessRule.ArrangeByPhone       => "arrange_by_phone"
    case StopTimeAccessRule.CoordinateWithDriver => "coordinate_with_driver"
    case StopTimeAccessRule.Unknown              => "unknown"
    case StopTimeAccessRule.Other(code)          => s"other:$code"

object ScheduleImportService:
  def apply(
      repository: ScheduleImportRepository,
      admission: ScheduleStorageAdmission,
      limits: ScheduleImportLimits = ScheduleImportLimits(),
      telemetry: ScheduleImportTelemetry = ScheduleImportTelemetry.noop
  ): ScheduleImportService =
    require(repository != null && admission != null && limits != null)
    new ScheduleImportService(repository, admission, limits, telemetry)
