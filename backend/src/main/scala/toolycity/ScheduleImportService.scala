package toolycity

import cats.effect.{IO, Outcome, Ref, Resource}
import cats.syntax.all.*
import fs2.Stream
import java.io.{ByteArrayOutputStream, DataOutputStream}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.{DayOfWeek, LocalDate}
import java.util.UUID
import scala.concurrent.duration.*
import toolycity.domain.*
import toolycity.persistence.*
import toolycity.provider.{
  ProviderError,
  ScheduleAcquisition,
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
    allowEmptySource: Boolean = false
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
      maxTotalSqlRows > Long.MaxValue / 2L ||
      maxTotalBytes > Long.MaxValue / 2L ||
      maxElapsed <= Duration.Zero || maxConcurrentAttempts <= 0 ||
      materializationPageRows <= 0
    then Left("schedule import limits must be finite and positive")
    else Right(())

trait ScheduleStorageAdmission:
  /** reserve must reject pressure before the caller writes the attempt row. */
  def reserve(
      attemptId: UUID,
      datasetId: DatasetId,
      maxRows: Long,
      maxBytes: Long
  ): IO[ScheduleStorageReservation]

trait ScheduleStorageReservation:
  def reservationId: UUID
  def fenceEpoch: Long
  def beforeBatch(rows: Long, approximateBytes: Long): IO[Unit]
  def commit(actualRows: Long, approximateBytes: Long): IO[Unit]
  def release: IO[Unit]

/** Provider-independent orchestration. Production callers must supply the
  * storage admission implementation; this service is intentionally not wired
  * into Main until the durable reservation from prompt 09 is available.
  */
final class ScheduleImportService private (
    repository: ScheduleImportRepository,
    admission: ScheduleStorageAdmission,
    limits: ScheduleImportLimits
):
  def importSchedule(
      attemptId: UUID,
      request: ScheduleRequest,
      version: ScheduleVersion,
      acquisition: Resource[IO, Either[ProviderError, ScheduleAcquisition[IO]]]
  ): IO[ScheduleVersionId] =
    if attemptId == null || request == null || version == null || acquisition == null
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
            request.purpose
          )
          val reserveRows =
            Math.addExact(Math.multiplyExact(limits.maxTotalSqlRows, 2L), 1L)
          val reserveBytes = Math.multiplyExact(limits.maxTotalBytes, 2L)
          repository
            .importOwnerLock(attemptId)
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
                operation = repository
                  .begin(
                    attemptId,
                    owner,
                    version,
                    limits.maxConcurrentAttempts,
                    reservation.reservationId,
                    reservation.fenceEpoch
                  )
                  .flatTap(_ => begun.set(true))
                  .flatMap {
                    case ScheduleImportPhase.Ready =>
                      repository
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
                      IO.raiseError(
                        ScheduleImportFailure(
                          "interrupted",
                          "schedule import attempt has failed"
                        )
                      )
                    case ScheduleImportPhase.Materializing =>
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
                            )
                          )
                          .flatMap(
                            _.liftTo[IO](
                              ScheduleImportFailure(
                                "invalid_schedule",
                                "materialization returned no version"
                              )
                            )
                          )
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
                            )
                          )
                          .flatMap(
                            _.liftTo[IO](
                              ScheduleImportFailure(
                                "invalid_schedule",
                                "materialization returned no version"
                              )
                            )
                          )
                  }
                result <- operation.guaranteeCase {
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
                usage <- repository.usage(attemptId)
                actualRows <- IO.delay(Math.multiplyExact(usage._1, 2L))
                actualBytes <- IO.delay(Math.multiplyExact(usage._2, 2L))
                _ <- reservation.commit(actualRows, actualBytes)
              yield result
            }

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
              for
                now <- IO.monotonic
                _ <- IO.raiseWhen(now - started > limits.maxElapsed)(
                  ScheduleImportFailure(
                    "limit_exceeded",
                    "schedule import exceeded its time limit"
                  )
                )
                records <- IO.fromEither(
                  chunk.records.traverse(toPersistedRecord)
                )
                batches <- IO.fromEither(boundedBatches(records))
                _ <- batches.traverse_ { batch =>
                  val batchRows = batch.map(_.sqlRows.toLong).sum
                  val batchBytes = batch.map(_.approximateBytes).sum
                  for
                    _ <- reservation.beforeBatch(batchRows, batchBytes)
                    _ <- repository.append(
                      attemptId,
                      batch,
                      limits.maxTotalRecords,
                      limits.maxTotalSqlRows,
                      limits.maxTotalBytes,
                      reservation.reservationId,
                      reservation.fenceEpoch
                    )
                  yield ()
                }
              yield ()
          }
          .compile
          .drain
    }
    consumeResource.timeoutTo(
      limits.maxElapsed,
      IO.raiseError(
        ScheduleImportFailure(
          "limit_exceeded",
          "schedule import exceeded its time limit"
        )
      )
    )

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

  private def boundedBatches(
      records: Vector[ScheduleImportRecord]
  ): Either[ScheduleImportFailure, Vector[Vector[ScheduleImportRecord]]] =
    val batches = Vector.newBuilder[Vector[ScheduleImportRecord]]
    var current = Vector.empty[ScheduleImportRecord]
    var rows = 0
    var parameters = 0
    var bytes = 0L
    var failure: Option[ScheduleImportFailure] = None
    records.foreach { record =>
      if record.children > limits.maxChildrenPerRecord then
        failure = Some(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its nested child limit"
          )
        )
      else if record.sqlRows > limits.maxSqlRowsPerBatch ||
        record.sqlParameters > limits.maxParametersPerBatch ||
        record.approximateBytes > limits.maxBytesPerBatch
      then
        failure = Some(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its persistence batch limit"
          )
        )
      else
        val exceeds = current.nonEmpty &&
          (current.size >= limits.maxRecordsPerBatch ||
            rows + record.sqlRows > limits.maxSqlRowsPerBatch ||
            parameters + record.sqlParameters > limits.maxParametersPerBatch ||
            bytes + record.approximateBytes > limits.maxBytesPerBatch)
        if exceeds then
          batches += current
          current = Vector.empty
          rows = 0
          parameters = 0
          bytes = 0L
        current :+= record
        rows += record.sqlRows
        parameters += record.sqlParameters
        bytes += record.approximateBytes
    }
    failure match
      case Some(error) => Left(error)
      case None        =>
        if current.nonEmpty then batches += current
        Right(batches.result())

  private def toPersistedRecord(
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
              9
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
              2 + children,
              6 + weeklyChildren * 11 + value.exceptions.size * 4
            )
          case ScheduleRecord.ShapeValue(value) =>
            (
              "shape",
              value.id.value,
              ScheduleImportEntity.ShapeValue(value),
              value.points.size,
              2 + value.points.size,
              6 + value.points.size * 8
            )
          case ScheduleRecord.TripValue(value) =>
            val children = value.stopTimes.size + value.frequencyWindows.size
            (
              "trip",
              value.id.value,
              ScheduleImportEntity.TripValue(value),
              children,
              2 + children,
              12 + value.stopTimes.size * 11 + value.frequencyWindows.size * 7
            )
      val (kind, sourceId, entity, children, rows, parameters) = stats
      if children > limits.maxChildrenPerRecord then
        Left(
          ScheduleImportFailure(
            "limit_exceeded",
            "a schedule record exceeds its nested child limit"
          )
        )
      else
        val canonical = CanonicalScheduleRecord.bytes(entity)
        val identity = MessageDigest.getInstance("SHA-256").digest(canonical)
        val approximateBytes = canonical.length.toLong + rows.toLong * 40L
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
  def bytes(entity: ScheduleImportEntity): Array[Byte] =
    val output = new ByteArrayOutputStream()
    val data = new DataOutputStream(output)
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
    data.flush()
    output.toByteArray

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
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    data.writeInt(bytes.length)
    data.write(bytes)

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
      limits: ScheduleImportLimits = ScheduleImportLimits()
  ): ScheduleImportService =
    require(repository != null && admission != null && limits != null)
    new ScheduleImportService(repository, admission, limits)
