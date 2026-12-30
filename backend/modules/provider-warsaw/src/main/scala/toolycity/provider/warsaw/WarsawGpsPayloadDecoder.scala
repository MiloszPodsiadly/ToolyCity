package toolycity.provider.warsaw

import cats.syntax.all.*
import io.circe.{Json, JsonObject}
import io.circe.parser.parse
import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.security.MessageDigest
import java.time.format.{
  DateTimeFormatter,
  DateTimeFormatterBuilder,
  ResolverStyle
}
import java.time.{Instant, LocalDateTime}
import java.util.Locale
import scala.collection.mutable
import toolycity.domain.*
import toolycity.provider.VehicleObservationsRequest

final class WarsawGpsApiKey private (private val value: String):
  private[warsaw] def authorizationValue: String = value
  override def toString: String = "WarsawGpsApiKey([REDACTED])"

object WarsawGpsApiKey:
  def from(
      value: String
  ): Either[WarsawGpsConfigurationError, WarsawGpsApiKey] =
    if value == null || value.isEmpty || value.length > 4096 ||
      value.exists(character => character < '!' || character > '~')
    then Left(WarsawGpsConfigurationError.InvalidApiKey)
    else Right(new WarsawGpsApiKey(value))

enum WarsawGpsConfigurationError:
  case InvalidApiKey
  case InvalidSettings

final class WarsawGpsSettings private (
    val requestTimeout: scala.concurrent.duration.FiniteDuration,
    val bodyIdleTimeout: scala.concurrent.duration.FiniteDuration,
    val maxResponseBytes: Long,
    val maxRows: Int
)

object WarsawGpsSettings:
  val defaults: WarsawGpsSettings =
    new WarsawGpsSettings(
      scala.concurrent.duration.DurationInt(5).seconds,
      scala.concurrent.duration.DurationInt(5).seconds,
      2L * 1024L * 1024L,
      2500
    )

  def from(
      requestTimeout: scala.concurrent.duration.FiniteDuration,
      bodyIdleTimeout: scala.concurrent.duration.FiniteDuration,
      maxResponseBytes: Long,
      maxRows: Int
  ): Either[WarsawGpsConfigurationError, WarsawGpsSettings] =
    import scala.concurrent.duration.*
    if requestTimeout < 100.millis || requestTimeout > 30.seconds ||
      bodyIdleTimeout < 100.millis || bodyIdleTimeout > 30.seconds ||
      maxResponseBytes < 1024L || maxResponseBytes > 16L * 1024L * 1024L ||
      maxRows < 1 || maxRows > 10000
    then Left(WarsawGpsConfigurationError.InvalidSettings)
    else
      Right(
        new WarsawGpsSettings(
          requestTimeout,
          bodyIdleTimeout,
          maxResponseBytes,
          maxRows
        )
      )

private[toolycity] enum WarsawGpsDecodeError:
  case InvalidScope
  case InvalidEnvelope
  case TooManyRows
  case ConflictingVehicleIdentity
  case NoUsableRows

private[toolycity] object WarsawGpsPayloadDecoder:
  private val timeFormatter: DateTimeFormatter =
    new DateTimeFormatterBuilder()
      .parseCaseSensitive()
      .appendPattern("uuuu-MM-dd HH:mm:ss")
      .toFormatter(Locale.ROOT)
      .withResolverStyle(ResolverStyle.STRICT)

  private final case class Row(
      vehicleNumber: String,
      line: Option[String],
      brigade: Option[String],
      latitude: Double,
      longitude: Double,
      timeText: String,
      observedAt: Option[Instant],
      unresolvedObservedAt: Option[UnresolvedLocalTimestamp]
  )

  def decode(
      request: VehicleObservationsRequest,
      payload: Array[Byte],
      maxRows: Int
  ): Either[WarsawGpsDecodeError, FeedSnapshot[VehicleObservation]] =
    if !validScope(request) || payload == null || maxRows < 1 then
      Left(WarsawGpsDecodeError.InvalidScope)
    else
      for
        text <- decodeUtf8(payload)
        json <- parse(text)
          .leftMap(_ => WarsawGpsDecodeError.InvalidEnvelope)
        rawRows <- rows(json)
        _ <- Either.cond(
          rawRows.size <= maxRows,
          (),
          WarsawGpsDecodeError.TooManyRows
        )
        snapshot <- decodeRows(request, rawRows)
      yield snapshot

  private def decodeUtf8(
      payload: Array[Byte]
  ): Either[WarsawGpsDecodeError, String] =
    Either
      .catchNonFatal(
        StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
          .decode(ByteBuffer.wrap(payload))
          .toString
      )
      .leftMap(_ => WarsawGpsDecodeError.InvalidEnvelope)

  private def rows(
      json: Json
  ): Either[WarsawGpsDecodeError, Vector[Json]] =
    json.asArray match
      case Some(values) => Right(values.toVector)
      case None         =>
        json.asObject match
          case Some(value) =>
            value("result").orElse(value("values")) match
              case Some(result) if result.isArray =>
                Right(result.asArray.toVector.flatten)
              case _ => Left(WarsawGpsDecodeError.InvalidEnvelope)
          case None => Left(WarsawGpsDecodeError.InvalidEnvelope)

  private def decodeRows(
      request: VehicleObservationsRequest,
      rawRows: Vector[Json]
  ): Either[WarsawGpsDecodeError, FeedSnapshot[VehicleObservation]] =
    FeedSnapshotScope
      .from(request.scope.sourceScope)
      .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
      .flatMap { snapshotScope =>
        if rawRows.isEmpty then
          FeedSnapshot
            .vehiclePositions(
              snapshotScope,
              FeedSnapshotResult.Unchanged,
              publishedAt = None,
              receivedAt = request.receivedAt
            )
            .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        else
          val parsedRows = rawRows.map(decodeRow)
          val rejectedCount = parsedRows.count(_.isLeft).toLong
          val validRows = parsedRows.collect { case Right(row) => row }
          val (uniqueRows, duplicateCount, duplicateConflict) =
            collapseDuplicateVehicles(validRows)
          if duplicateConflict then
            Left(WarsawGpsDecodeError.ConflictingVehicleIdentity)
          else if uniqueRows.isEmpty then
            Left(WarsawGpsDecodeError.NoUsableRows)
          else
            uniqueRows
              .traverse(row =>
                toObservation(request, snapshotScope, row).flatMap {
                  case (key, value) =>
                    FeedRecord
                      .from(Some(key), value)
                      .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
                }
              )
              .flatMap { records =>
                val categories =
                  Set(SnapshotDiagnosticCategory.IncompleteCoverage) ++
                    Option.when(rejectedCount > 0)(
                      SnapshotDiagnosticCategory.MalformedRecords
                    )
                for
                  diagnostics <- SnapshotDiagnostics
                    .from(
                      Option.when(rejectedCount > 0)(rejectedCount),
                      Option.when(duplicateCount > 0)(duplicateCount),
                      categories
                    )
                    .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
                  result <- FeedSnapshotResult
                    .records(
                      SnapshotUpdateMode.Full,
                      SnapshotCompleteness.Partial,
                      records,
                      diagnostics = Some(diagnostics)
                    )
                    .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
                  snapshot <- FeedSnapshot
                    .vehiclePositions(
                      snapshotScope,
                      result,
                      publishedAt = None,
                      receivedAt = request.receivedAt
                    )
                    .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
                yield snapshot
              }
      }

  private def decodeRow(json: Json): Either[Unit, Row] =
    json.asObject.toRight(()).flatMap { value =>
      for
        vehicleNumber <- requiredString(value, "VehicleNumber")
        _ <- validIdentifier(vehicleNumber)
        line <- optionalString(value, "Lines")
        _ <- line.traverse(validIdentifier)
        brigade <- optionalString(value, "Brigade")
        _ <- brigade.traverse(validIdentifier)
        latitude <- requiredNumber(value, "Lat")
        longitude <- requiredNumber(value, "Lon")
        _ <- GeoPosition
          .from(latitude, longitude)
          .toEither
          .leftMap(_ => ())
          .map(_ => ())
        timeText <- requiredString(value, "Time")
        _ <- validIdentifier(timeText)
        localTime <-
          Either
            .catchNonFatal(LocalDateTime.parse(timeText, timeFormatter))
            .leftMap(_ => ())
        row <- timestampEvidence(
          vehicleNumber,
          line,
          brigade,
          latitude,
          longitude,
          localTime,
          timeText
        )
      yield row
    }

  private def timestampEvidence(
      vehicleNumber: String,
      line: Option[String],
      brigade: Option[String],
      latitude: Double,
      longitude: Double,
      localTime: LocalDateTime,
      timeText: String
  ): Either[Unit, Row] =
    val offsets =
      WarsawGpsProviderCatalog.timeZone.getRules.getValidOffsets(localTime)
    offsets.size match
      case 0 => Left(())
      case 1 =>
        Right(
          Row(
            vehicleNumber,
            line,
            brigade,
            latitude,
            longitude,
            timeText,
            Some(localTime.toInstant(offsets.get(0))),
            None
          )
        )
      case _ =>
        UnresolvedLocalTimestamp
          .from(localTime, WarsawGpsProviderCatalog.timeZone)
          .leftMap(_ => ())
          .map { unresolved =>
            Row(
              vehicleNumber,
              line,
              brigade,
              latitude,
              longitude,
              timeText,
              None,
              Some(unresolved)
            )
          }

  private def toObservation(
      request: VehicleObservationsRequest,
      snapshotScope: FeedSnapshotScope,
      row: Row
  ): Either[WarsawGpsDecodeError, (FeedEntityKey, VehicleObservation)] =
    val feed = WarsawGpsFeed.values.find(_.feedId == request.scope.feedId)
    feed.toRight(WarsawGpsDecodeError.InvalidScope).flatMap { selectedFeed =>
      val namespace = selectedFeed.namespace
      for
        source <- RealtimeSourceContext
          .from(selectedFeed.datasetId, namespace, selectedFeed.feedId)
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        vehicleId <- VehicleId
          .from(namespace, row.vehicleNumber)
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        entityId <- FeedEntityId
          .from(selectedFeed.feedId, row.vehicleNumber)
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        entityKey <- FeedEntityKey
          .from(snapshotScope, entityId)
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        sourceObservationId <- SourceObservationId
          .from(
            selectedFeed.feedId,
            s"sha256:${sha256(s"${row.vehicleNumber}\u0000${row.timeText}")}"
          )
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        metadata <- ObservationMetadata
          .from(
            source,
            ObservationIdentityEvidence.AuthoritativeSourceId(
              sourceObservationId
            ),
            row.observedAt,
            row.unresolvedObservedAt,
            publishedAt = None,
            receivedAt = request.receivedAt
          )
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        position <- GeoPosition
          .from(row.latitude, row.longitude)
          .toEither
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        vehicleReference <- SourceReferenceValue
          .from(row.vehicleNumber)
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        lineReference <- row.line.traverse(value =>
          SourceReferenceValue
            .from(value)
            .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        )
        brigadeReference <- row.brigade.traverse(value =>
          SourceReferenceValue
            .from(value)
            .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        )
        tripReference <- buildUnresolvedTripReference(
          namespace,
          lineReference,
          brigadeReference
        )
        observation <- PositionedVehicleObservation
          .from(
            metadata,
            position,
            PositionEvidence.Observed,
            vehicleId = Some(vehicleId),
            tripReference = tripReference,
            label = lineReference,
            fleetNumber = Some(vehicleReference),
            speed = None,
            bearing = None,
            stopId = None,
            stopSequence = None,
            occupancy = None
          )
          .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
      yield entityKey -> observation
    }

  private def buildUnresolvedTripReference(
      namespace: SourceNamespace,
      line: Option[SourceReferenceValue],
      brigade: Option[SourceReferenceValue]
  ): Either[WarsawGpsDecodeError, Option[TripReference]] =
    if line.isEmpty && brigade.isEmpty then Right(None)
    else
      SourceTripReference
        .from(
          namespace,
          tripId = None,
          routeId = None,
          routeLabel = line,
          serviceDate = None,
          startTime = None,
          directionId = None,
          blockOrBrigade = brigade,
          relationship = SourceTripRelationship.Unknown(
            Some("warsaw-gps-position-hint")
          )
        )
        .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        .flatMap(reference =>
          TripReference
            .unresolved(reference, TripResolutionReason.InsufficientIdentity)
            .leftMap(_ => WarsawGpsDecodeError.InvalidScope)
        )
        .map(Some(_))

  private def collapseDuplicateVehicles(
      rows: Vector[Row]
  ): (Vector[Row], Long, Boolean) =
    val seen = mutable.LinkedHashMap.empty[String, Row]
    var omitted = 0L
    var conflict = false
    rows.foreach { row =>
      seen.get(row.vehicleNumber) match
        case None => seen.put(row.vehicleNumber, row)
        case Some(existing) if existing == row => omitted += 1L
        case Some(_)                           => conflict = true
    }
    (seen.values.toVector, omitted, conflict)

  private def validScope(request: VehicleObservationsRequest): Boolean =
    if request == null || request.scope == null then false
    else
      WarsawGpsFeed.values.exists { feed =>
        request.scope.providerId == WarsawGpsProviderCatalog.providerId &&
        request.scope.feedId == feed.feedId &&
        request.scope.datasetId == feed.datasetId &&
        request.scope.identityNamespace == feed.namespace &&
        request.scope.capability == TransitCapability.VehiclePositions &&
        request.scope.sourceScope.region
          .contains(WarsawGpsProviderCatalog.regionId) &&
        request.scope.sourceScope.network
          .contains(WarsawGpsProviderCatalog.networkId) &&
        request.scope.sourceScope.mode.contains(feed.mode)
      }

  private def requiredString(
      value: JsonObject,
      field: String
  ): Either[Unit, String] =
    value(field).flatMap(_.asString).toRight(())

  private def optionalString(
      value: JsonObject,
      field: String
  ): Either[Unit, Option[String]] =
    value(field) match
      case None       => Right(None)
      case Some(json) => json.asString.toRight(()).map(Some(_))

  private def requiredNumber(
      value: JsonObject,
      field: String
  ): Either[Unit, Double] =
    value(field).flatMap(_.asNumber).map(_.toDouble).toRight(())

  private def validIdentifier(value: String): Either[Unit, Unit] =
    if value.isEmpty || value.trim != value ||
      value.exists(character => Character.isISOControl(character))
    then Left(())
    else Right(())

  private def sha256(value: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .iterator
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
