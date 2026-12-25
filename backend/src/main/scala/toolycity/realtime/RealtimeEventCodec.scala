package toolycity.realtime

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.time.Instant
import cats.syntax.all.*
import io.circe.Json
import io.circe.jawn.parse
import toolycity.domain.*

object RealtimeEventCodec:
  private val printer = io.circe.Printer.noSpaces
  private val RequiredHeaderCount = 4

  def fromSnapshot(
      snapshot: FeedSnapshot[?]
  ): Either[RealtimeEventRejection, Vector[RealtimeEventV1]] =
    if snapshot == null then Left(RealtimeEventRejection.InvalidPayload)
    else
      for
        scope <- RealtimeEventScope.fromAdmitted(snapshot.scope)
        family <- familyFor(scope.capability)
        material <- snapshotMaterial(snapshot, scope, family)
        generation = hash(material)
        events <- eventsFor(snapshot, scope, family, generation)
        _ <- events.traverse_(event => encode(event).void)
      yield events

  def encode(
      event: RealtimeEventV1
  ): Either[RealtimeEventRejection, RealtimeWireRecord] =
    if event == null then Left(RealtimeEventRejection.InvalidPayload)
    else
      val valueJson = envelopeJson(event)
      val headers = headersFor(event)
      RealtimeDomainJson.validateWireBounds(valueJson).flatMap { _ =>
        val headerBytes = headers.foldLeft(0L) { (total, header) =>
          total + header.name.getBytes(StandardCharsets.UTF_8).length +
            header.value.length + 8L
        }
        val preflightBytes =
          RealtimeDomainJson.encodedByteUpperBound(valueJson) +
            RealtimeDomainJson.encodedByteUpperBound(
              Json.fromString(event.partitionKey)
            ) - 2L +
            headerBytes + 64L
        if preflightBytes > RealtimeEventV1.MaxSerializedMessageBytes then
          Left(RealtimeEventRejection.Oversized)
        else
          val bytes = printer.print(valueJson).getBytes(StandardCharsets.UTF_8)
          val key = event.partitionKey.getBytes(StandardCharsets.UTF_8)
          val serializedBytes =
            bytes.length.toLong + key.length + headerBytes + 64L
          if serializedBytes > RealtimeEventV1.MaxSerializedMessageBytes then
            Left(RealtimeEventRejection.Oversized)
          else
            Right(new RealtimeWireRecord(key, headers, bytes, serializedBytes))
      }

  def decode(
      record: RealtimeWireRecord
  ): Either[RealtimeEventRejection, RealtimeEventV1] =
    if record == null || record.key == null || record.headers == null ||
      record.value == null || record.serializedBytes < 0 ||
      record.headers.size != RequiredHeaderCount ||
      record.headers.exists(header =>
        header == null || header.name == null || header.value == null
      )
    then Left(RealtimeEventRejection.Malformed)
    else
      val actualBytes = record.value.length.toLong + record.key.length +
        record.headers.foldLeft(0L) { (total, header) =>
          total + RealtimeDomainJson.encodedByteUpperBound(
            Json.fromString(header.name)
          ) - 2L +
            header.value.length + 8L
        } + 64L
      if actualBytes > RealtimeEventV1.MaxSerializedMessageBytes then
        Left(RealtimeEventRejection.Oversized)
      else if record.serializedBytes != actualBytes then
        Left(RealtimeEventRejection.Malformed)
      else
        for
          _ <- Either.cond(
            hasBoundedJsonDepth(record.value),
            (),
            RealtimeEventRejection.Malformed
          )
          json <- parse(new String(record.value, StandardCharsets.UTF_8))
            .leftMap(_ => RealtimeEventRejection.Malformed)
          _ <- RealtimeDomainJson.validateWireBounds(json)
          event <- decodeEnvelope(json)
          key = event.partitionKey.getBytes(StandardCharsets.UTF_8)
          expectedHeaders = headersFor(event)
          _ <- Either.cond(
            MessageDigest.isEqual(key, record.key) &&
              sameHeaders(expectedHeaders, record.headers),
            (),
            RealtimeEventRejection.InvalidIdentity
          )
        yield event

  private def eventsFor(
      snapshot: FeedSnapshot[?],
      scope: RealtimeEventScope,
      family: RealtimeEventFamily,
      generation: String
  ): Either[RealtimeEventRejection, Vector[RealtimeEventV1]] =
    snapshot.result match
      case AdmittedFeedSnapshotResult.Unchanged =>
        family match
          case RealtimeEventFamily.VehicleObserved => Right(Vector.empty)
          case RealtimeEventFamily.TripUpdated     =>
            makeEvent(
              scope,
              family,
              generation,
              snapshot.publishedAt,
              snapshot.receivedAt,
              snapshot.sourceScheduleVersionHint,
              new RealtimeEventPayload.TripUpdated(
                RealtimeSnapshotPayload.Unchanged
              )
            ).map(Vector(_))
          case RealtimeEventFamily.ServiceAlertUpdated =>
            makeEvent(
              scope,
              family,
              generation,
              snapshot.publishedAt,
              snapshot.receivedAt,
              snapshot.sourceScheduleVersionHint,
              new RealtimeEventPayload.ServiceAlertUpdated(
                RealtimeSnapshotPayload.Unchanged
              )
            ).map(Vector(_))
      case records: AdmittedFeedSnapshotResult.Records[?] =>
        if records.upserts.size > RealtimeEventV1.MaxSnapshotRecords ||
          records.removals.size > RealtimeEventV1.MaxSnapshotRecords
        then Left(RealtimeEventRejection.SnapshotRecordLimitExceeded)
        else
          val snapshotMetadata = new RealtimeEventSnapshotMetadata(
            Some(records.mode),
            Some(records.completeness),
            records.diagnostics,
            generation
          )
          family match
            case RealtimeEventFamily.VehicleObserved =>
              if records.removals.nonEmpty then
                Left(RealtimeEventRejection.UnsupportedVehicleRemoval)
              else
                records.upserts.traverse { record =>
                  record.value match
                    case observation: VehicleObservation =>
                      makeEvent(
                        scope,
                        family,
                        generation,
                        snapshot.publishedAt,
                        snapshot.receivedAt,
                        snapshot.sourceScheduleVersionHint,
                        new RealtimeEventPayload.VehicleObserved(
                          record.entityKey.map(_.entityId),
                          observation
                        ),
                        Some(snapshotMetadata)
                      )
                    case _ => Left(RealtimeEventRejection.InvalidPayload)
                }
            case RealtimeEventFamily.TripUpdated =>
              val values = records.upserts.traverse { record =>
                record.value match
                  case update: TripUpdate =>
                    Right(
                      new RealtimeEntityRecord(
                        record.entityKey.map(_.entityId),
                        update
                      )
                    )
                  case _ => Left(RealtimeEventRejection.InvalidPayload)
              }
              values.flatMap { upserts =>
                val removals = records.removals.map(_.entityId)
                makeEvent(
                  scope,
                  family,
                  generation,
                  snapshot.publishedAt,
                  snapshot.receivedAt,
                  snapshot.sourceScheduleVersionHint,
                  new RealtimeEventPayload.TripUpdated(
                    new RealtimeSnapshotPayload.Records(
                      records.mode,
                      records.completeness,
                      upserts,
                      removals,
                      records.diagnostics
                    )
                  ),
                  Some(snapshotMetadata)
                ).map(Vector(_))
              }
            case RealtimeEventFamily.ServiceAlertUpdated =>
              val values = records.upserts.traverse { record =>
                record.value match
                  case alert: ServiceAlert =>
                    Right(
                      new RealtimeEntityRecord(
                        record.entityKey.map(_.entityId),
                        alert
                      )
                    )
                  case _ => Left(RealtimeEventRejection.InvalidPayload)
              }
              values.flatMap { upserts =>
                val removals = records.removals.map(_.entityId)
                makeEvent(
                  scope,
                  family,
                  generation,
                  snapshot.publishedAt,
                  snapshot.receivedAt,
                  snapshot.sourceScheduleVersionHint,
                  new RealtimeEventPayload.ServiceAlertUpdated(
                    new RealtimeSnapshotPayload.Records(
                      records.mode,
                      records.completeness,
                      upserts,
                      removals,
                      records.diagnostics
                    )
                  ),
                  Some(snapshotMetadata)
                ).map(Vector(_))
              }

  private def makeEvent(
      scope: RealtimeEventScope,
      family: RealtimeEventFamily,
      generation: String,
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue],
      payload: RealtimeEventPayload,
      snapshotMetadata: Option[RealtimeEventSnapshotMetadata] = None
  ): Either[RealtimeEventRejection, RealtimeEventV1] =
    if scope == null || family == null || generation == null ||
      publishedAt == null || receivedAt == null ||
      sourceScheduleVersionHint == null || payload == null ||
      payload.family != family || snapshotMetadata == null
    then Left(RealtimeEventRejection.InvalidPayload)
    else
      val metadata = snapshotMetadata.getOrElse(
        new RealtimeEventSnapshotMetadata(None, None, None, generation)
      )
      if metadata.generationId != generation ||
        !generation.matches("[0-9a-f]{64}")
      then Left(RealtimeEventRejection.InvalidIdentity)
      else
        validatePayloadScope(scope, family, payload).flatMap { _ =>
          validatePayloadTimes(
            publishedAt,
            receivedAt,
            sourceScheduleVersionHint,
            payload
          ).flatMap { _ =>
            validateTimestampPrecision(publishedAt, receivedAt, payload)
              .flatMap { _ =>
                val invalidVehicleDelta =
                  family == RealtimeEventFamily.VehicleObserved &&
                    metadata.mode.contains(SnapshotUpdateMode.Delta) &&
                    (payload match
                      case value: RealtimeEventPayload.VehicleObserved =>
                        value.entityId.isEmpty
                      case _ => true)
                if invalidVehicleDelta then
                  Left(RealtimeEventRejection.InvalidPayload)
                else
                  val partitionKey = partitionKeyFor(scope, payload)
                  val evidence =
                    logicalEvidence(scope, family, generation, payload)
                  val transport = transportIdentity(
                    scope,
                    family,
                    generation,
                    partitionKey,
                    publishedAt,
                    sourceScheduleVersionHint,
                    payload
                  )
                  val logicalId = evidence._1
                  val logicalFingerprint = evidence._2
                  Right(
                    new RealtimeEventV1(
                      transport,
                      logicalId,
                      logicalFingerprint,
                      scope,
                      partitionKey,
                      generation,
                      metadata,
                      publishedAt,
                      receivedAt,
                      sourceScheduleVersionHint,
                      payload
                    )
                  )
              }
          }
        }

  private def familyFor(
      capability: TransitCapability
  ): Either[RealtimeEventRejection, RealtimeEventFamily] =
    capability match
      case TransitCapability.VehiclePositions =>
        Right(RealtimeEventFamily.VehicleObserved)
      case TransitCapability.TripUpdates =>
        Right(RealtimeEventFamily.TripUpdated)
      case TransitCapability.ServiceAlerts =>
        Right(RealtimeEventFamily.ServiceAlertUpdated)
      case _ => Left(RealtimeEventRejection.ScopePayloadMismatch)

  private def snapshotMaterial(
      snapshot: FeedSnapshot[?],
      scope: RealtimeEventScope,
      family: RealtimeEventFamily
  ): Either[RealtimeEventRejection, Json] =
    val resultJson: Either[RealtimeEventRejection, Json] = snapshot.result match
      case AdmittedFeedSnapshotResult.Unchanged =>
        Right(Json.obj("state" -> Json.fromString("unchanged")))
      case records: AdmittedFeedSnapshotResult.Records[?] =>
        if records.upserts.size > RealtimeEventV1.MaxSnapshotRecords ||
          records.removals.size > RealtimeEventV1.MaxSnapshotRecords
        then Left(RealtimeEventRejection.SnapshotRecordLimitExceeded)
        else
          val upserts = records.upserts.foldLeft[
            Either[RealtimeEventRejection, (Vector[Json], Long)]
          ](Right((Vector.empty, 0L))) { (accumulated, record) =>
            accumulated.flatMap { case (values, byteCount) =>
              if !RealtimeDomainJson.candidateCollectionsWithinBounds(
                  record.value
                )
              then Left(RealtimeEventRejection.PayloadLimitExceeded)
              else
                RealtimeDomainJson.candidateJson(record.value).flatMap {
                  candidate =>
                    val value = Json.obj(
                      "entityId" -> record.entityKey.fold(Json.Null)(key =>
                        RealtimeDomainJson.feedEntityIdJson(key.entityId)
                      ),
                      "value" -> candidate
                    )
                    val nextByteCount = byteCount +
                      RealtimeDomainJson.encodedByteUpperBound(value) + 1L
                    if nextByteCount > RealtimeEventV1.MaxSerializedMessageBytes
                    then Left(RealtimeEventRejection.Oversized)
                    else Right((values :+ value, nextByteCount))
                }
            }
          }
          upserts.map { case (values, _) =>
            Json.obj(
              "state" -> Json.fromString("records"),
              "mode" -> Json.fromString(records.mode.toString),
              "completeness" -> Json.fromString(records.completeness.toString),
              "diagnostics" -> records.diagnostics.fold(Json.Null)(
                RealtimeDomainJson.diagnosticsJson
              ),
              "upserts" -> Json.fromValues(values),
              "removals" -> Json.fromValues(
                records.removals.map(key =>
                  RealtimeDomainJson.feedEntityIdJson(key.entityId)
                )
              )
            )
          }
    resultJson.flatMap { result =>
      val material = Json.obj(
        "scope" -> RealtimeDomainJson.scopeJson(scope),
        "family" -> Json.fromString(family.toString),
        "publishedAt" -> RealtimeDomainJson.optionInstantJson(
          snapshot.publishedAt
        ),
        "sourceScheduleVersionHint" -> RealtimeDomainJson
          .optionSourceReferenceJson(snapshot.sourceScheduleVersionHint),
        "result" -> RealtimeDomainJson.withoutReceivedAt(result)
      )
      if RealtimeDomainJson.encodedByteUpperBound(material) >
          RealtimeEventV1.MaxSerializedMessageBytes
      then Left(RealtimeEventRejection.Oversized)
      else RealtimeDomainJson.validateWireBounds(material).as(material)
    }

  private def validatePayloadScope(
      scope: RealtimeEventScope,
      family: RealtimeEventFamily,
      payload: RealtimeEventPayload
  ): Either[RealtimeEventRejection, Unit] =
    val expectedCapability = family match
      case RealtimeEventFamily.VehicleObserved =>
        TransitCapability.VehiclePositions
      case RealtimeEventFamily.TripUpdated => TransitCapability.TripUpdates
      case RealtimeEventFamily.ServiceAlertUpdated =>
        TransitCapability.ServiceAlerts
    if scope.capability != expectedCapability || payload.family != family then
      Left(RealtimeEventRejection.ScopePayloadMismatch)
    else
      val values: Vector[RealtimeCandidate] = payload match
        case value: RealtimeEventPayload.VehicleObserved =>
          Vector(value.observation)
        case value: RealtimeEventPayload.TripUpdated =>
          value.snapshot match
            case records: RealtimeSnapshotPayload.Records[TripUpdate] =>
              records.upserts.map(_.value)
            case RealtimeSnapshotPayload.Unchanged => Vector.empty
        case value: RealtimeEventPayload.ServiceAlertUpdated =>
          value.snapshot match
            case records: RealtimeSnapshotPayload.Records[ServiceAlert] =>
              records.upserts.map(_.value)
            case RealtimeSnapshotPayload.Unchanged => Vector.empty
      if values.exists(value =>
          value.metadata.source.providerId != scope.providerId ||
            value.metadata.source.datasetId != scope.datasetId ||
            value.metadata.source.feedId != scope.feedId ||
            value.metadata.source.namespace != scope.identityNamespace
        )
      then Left(RealtimeEventRejection.ScopePayloadMismatch)
      else
        val entityIds = payload match
          case value: RealtimeEventPayload.VehicleObserved =>
            value.entityId.toVector
          case value: RealtimeEventPayload.TripUpdated =>
            value.snapshot match
              case records: RealtimeSnapshotPayload.Records[TripUpdate] =>
                records.upserts.flatMap(_.entityId) ++ records.removals
              case RealtimeSnapshotPayload.Unchanged => Vector.empty
          case value: RealtimeEventPayload.ServiceAlertUpdated =>
            value.snapshot match
              case records: RealtimeSnapshotPayload.Records[ServiceAlert] =>
                records.upserts.flatMap(_.entityId) ++ records.removals
              case RealtimeSnapshotPayload.Unchanged => Vector.empty
        Either.cond(
          entityIds.forall(_.feedId == scope.feedId),
          (),
          RealtimeEventRejection.ScopePayloadMismatch
        )

  private def validatePayloadTimes(
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue],
      payload: RealtimeEventPayload
  ): Either[RealtimeEventRejection, Unit] =
    val candidates = payload match
      case value: RealtimeEventPayload.VehicleObserved =>
        Vector(value.observation)
      case value: RealtimeEventPayload.TripUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[TripUpdate] =>
            records.upserts.map(_.value)
          case RealtimeSnapshotPayload.Unchanged => Vector.empty
      case value: RealtimeEventPayload.ServiceAlertUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[ServiceAlert] =>
            records.upserts.map(_.value)
          case RealtimeSnapshotPayload.Unchanged => Vector.empty
    val invalidCandidateTime = candidates.exists(candidate =>
      candidate.metadata.publishedAt != publishedAt ||
        candidate.metadata.receivedAt.isAfter(receivedAt)
    )
    val invalidSnapshot = payload match
      case _: RealtimeEventPayload.VehicleObserved => false
      case value: RealtimeEventPayload.TripUpdated =>
        snapshotPayloadInvalid(
          value.snapshot,
          publishedAt,
          sourceScheduleVersionHint
        )
      case value: RealtimeEventPayload.ServiceAlertUpdated =>
        snapshotPayloadInvalid(
          value.snapshot,
          publishedAt,
          sourceScheduleVersionHint
        )
    Either.cond(
      !invalidCandidateTime && !invalidSnapshot,
      (),
      RealtimeEventRejection.InvalidPayload
    )

  private def validateTimestampPrecision(
      publishedAt: Option[Instant],
      receivedAt: Instant,
      payload: RealtimeEventPayload
  ): Either[RealtimeEventRejection, Unit] =
    val candidates: Vector[RealtimeCandidate] = payload match
      case value: RealtimeEventPayload.VehicleObserved =>
        Vector(value.observation)
      case value: RealtimeEventPayload.TripUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[TripUpdate] =>
            records.upserts.map(_.value)
          case RealtimeSnapshotPayload.Unchanged => Vector.empty
      case value: RealtimeEventPayload.ServiceAlertUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[ServiceAlert] =>
            records.upserts.map(_.value)
          case RealtimeSnapshotPayload.Unchanged => Vector.empty

    val metadataInstants = candidates.flatMap { candidate =>
      candidate.metadata.observedAt.toVector ++
        candidate.metadata.publishedAt.toVector :+
        candidate.metadata.receivedAt
    }
    val unresolvedTimesHavePrecision = candidates.forall(
      _.metadata.unresolvedObservedAt
        .forall(_.localDateTime.getNano % 1000 == 0)
    )
    val payloadInstants = candidates.flatMap {
      case update: TripUpdate =>
        update.calculatedAt.toVector ++ update.stopUpdates.flatMap { stop =>
          Vector(stop.arrival, stop.departure).flatten.flatMap { event =>
            event.scheduledTime.toVector ++ event.prediction.toVector.flatMap {
              case TimePrediction.Actual(value)    => Vector(value)
              case TimePrediction.Estimated(value) => Vector(value)
              case TimePrediction.DelayFromSchedule(_, occurrence) =>
                Vector(occurrence.scheduledAt)
              case TimePrediction.UnresolvedDelay(_) => Vector.empty
            }
          }
        }
      case alert: ServiceAlert =>
        alert.activePeriods.flatMap(period =>
          period.start.toVector ++ period.end.toVector
        )
      case _: VehicleObservation => Vector.empty
    }
    val allInstants = publishedAt.toVector ++ Vector(receivedAt) ++
      metadataInstants ++ payloadInstants
    Either.cond(
      unresolvedTimesHavePrecision && allInstants.forall(
        _.getNano % 1000 == 0
      ),
      (),
      RealtimeEventRejection.TimestampPrecision
    )

  private def snapshotPayloadInvalid(
      snapshot: RealtimeSnapshotPayload[?],
      publishedAt: Option[Instant],
      sourceScheduleVersionHint: Option[SourceReferenceValue]
  ): Boolean =
    snapshot match
      case RealtimeSnapshotPayload.Unchanged =>
        publishedAt.nonEmpty || sourceScheduleVersionHint.nonEmpty
      case records: RealtimeSnapshotPayload.Records[?] =>
        records.upserts.size > RealtimeEventV1.MaxSnapshotRecords ||
        records.removals.size > RealtimeEventV1.MaxSnapshotRecords ||
        (records.mode == SnapshotUpdateMode.Delta && records.upserts.exists(
          _.entityId.isEmpty
        ))

  private def partitionKeyFor(
      scope: RealtimeEventScope,
      payload: RealtimeEventPayload
  ): String =
    val identity = payload match
      case value: RealtimeEventPayload.VehicleObserved =>
        value.observation.vehicleId match
          case Some(vehicleId) =>
            Json.obj(
              "kind" -> Json.fromString("vehicle"),
              "namespace" -> RealtimeDomainJson.namespaceJson(
                vehicleId.namespace
              ),
              "value" -> Json.fromString(vehicleId.value)
            )
          case None =>
            value.entityId.fold(
              Json.obj("kind" -> Json.fromString("feed-scope"))
            )(id =>
              Json.obj(
                "kind" -> Json.fromString("feed-entity"),
                "id" -> RealtimeDomainJson.feedEntityIdJson(id)
              )
            )
      case _: RealtimeEventPayload.TripUpdated =>
        Json.obj("kind" -> Json.fromString("trip-feed"))
      case _: RealtimeEventPayload.ServiceAlertUpdated =>
        Json.obj("kind" -> Json.fromString("alert-feed"))
    val scopeIdentity = RealtimeDomainJson.scopeJson(scope)
    val digest = hash(
      Json.obj("scope" -> scopeIdentity, "identity" -> identity)
    )
    val prefix = payload.family match
      case RealtimeEventFamily.VehicleObserved     => "vehicle-v1"
      case RealtimeEventFamily.TripUpdated         => "trip-feed-v1"
      case RealtimeEventFamily.ServiceAlertUpdated => "alert-feed-v1"
    s"$prefix:$digest"

  private def logicalEvidence(
      scope: RealtimeEventScope,
      family: RealtimeEventFamily,
      generation: String,
      payload: RealtimeEventPayload
  ): (String, String) =
    val scopeJson = RealtimeDomainJson.scopeJson(scope)
    val familyJson = Json.fromString(family.toString)
    payload match
      case value: RealtimeEventPayload.VehicleObserved =>
        val observation = value.observation
        val sourceOccurrence = observation.metadata.identity match
          case ObservationIdentityEvidence.AuthoritativeSourceId(id) =>
            Some(
              Json.obj(
                "kind" -> Json.fromString("authoritative-source-id"),
                "feed" -> RealtimeDomainJson.feedIdJson(id.feedId),
                "value" -> Json.fromString(id.value)
              )
            )
          case ObservationIdentityEvidence.NoStableId |
              ObservationIdentityEvidence.Unknown =>
            None
        val entity = observation.vehicleId
          .map(id =>
            Json.obj(
              "kind" -> Json.fromString("vehicle"),
              "namespace" -> RealtimeDomainJson.namespaceJson(id.namespace),
              "value" -> Json.fromString(id.value)
            )
          )
          .orElse(
            value.entityId.map(id =>
              Json.obj(
                "kind" -> Json.fromString("feed-entity"),
                "id" -> RealtimeDomainJson.feedEntityIdJson(id)
              )
            )
          )
        val body =
          RealtimeDomainJson.candidateJson(observation).getOrElse(Json.Null)
        val normalizedBody = RealtimeDomainJson.withoutReceivedAt(body)
        val logicalMaterial = sourceOccurrence match
          case Some(id) =>
            Json.obj(
              "scope" -> scopeJson,
              "family" -> familyJson,
              "occurrence" -> id
            )
          case None =>
            observation.metadata.observedAt match
              case Some(observedAt) =>
                Json.obj(
                  "scope" -> scopeJson,
                  "family" -> familyJson,
                  "entity" -> entity.fold(Json.Null)(identity),
                  "observedAt" -> Json.fromString(observedAt.toString),
                  "anonymousPayload" -> Json.fromString(if entity.isEmpty then
                    hash(normalizedBody)
                  else "")
                )
              case None =>
                Json.obj(
                  "scope" -> scopeJson,
                  "family" -> familyJson,
                  "entity" -> entity.fold(Json.Null)(identity),
                  "payload" -> normalizedBody
                )
        val logicalFingerprint = hash(
          Json.obj(
            "observedAt" -> RealtimeDomainJson.optionInstantJson(
              observation.metadata.observedAt
            ),
            "unresolvedObservedAt" -> RealtimeDomainJson
              .optionUnresolvedTimestampJson(
                observation.metadata.unresolvedObservedAt
              ),
            "payload" -> normalizedBody
          )
        )
        hash(logicalMaterial) -> logicalFingerprint
      case _ =>
        val material = Json.obj(
          "scope" -> scopeJson,
          "family" -> familyJson,
          "generation" -> Json.fromString(generation)
        )
        val payloadJson =
          RealtimeDomainJson.payloadJson(payload).getOrElse(Json.Null)
        hash(material) -> hash(
          RealtimeDomainJson.withoutReceivedAt(payloadJson)
        )

  private def transportIdentity(
      scope: RealtimeEventScope,
      family: RealtimeEventFamily,
      generation: String,
      partitionKey: String,
      publishedAt: Option[Instant],
      sourceScheduleVersionHint: Option[SourceReferenceValue],
      payload: RealtimeEventPayload
  ): String =
    val payloadJson =
      RealtimeDomainJson.payloadJson(payload).getOrElse(Json.Null)
    hash(
      Json.obj(
        "schemaVersion" -> Json.fromInt(1),
        "scope" -> RealtimeDomainJson.scopeJson(scope),
        "family" -> Json.fromString(family.toString),
        "generation" -> Json.fromString(generation),
        "partitionKey" -> Json.fromString(partitionKey),
        "publishedAt" -> RealtimeDomainJson.optionInstantJson(publishedAt),
        "sourceScheduleVersionHint" -> RealtimeDomainJson
          .optionSourceReferenceJson(sourceScheduleVersionHint),
        "payload" -> payloadJson
      )
    )

  private def envelopeJson(event: RealtimeEventV1): Json =
    Json.obj(
      "schemaVersion" -> Json.fromInt(1),
      "eventId" -> Json.fromString(event.eventId),
      "logicalMeasurementId" -> Json.fromString(event.logicalMeasurementId),
      "logicalEvidenceFingerprint" -> Json.fromString(
        event.logicalEvidenceFingerprint
      ),
      "family" -> Json.fromString(event.family.toString),
      "scope" -> RealtimeDomainJson.scopeJson(event.scope),
      "partitionKey" -> Json.fromString(event.partitionKey),
      "correlationId" -> Json.fromString(event.correlationId),
      "snapshot" -> Json.obj(
        "mode" -> event.snapshot.mode.fold(Json.Null)(value =>
          Json.fromString(value.toString)
        ),
        "completeness" -> event.snapshot.completeness.fold(Json.Null)(value =>
          Json.fromString(value.toString)
        ),
        "diagnostics" -> event.snapshot.diagnostics
          .fold(Json.Null)(RealtimeDomainJson.diagnosticsJson),
        "generationId" -> Json.fromString(event.snapshot.generationId)
      ),
      "publishedAt" -> RealtimeDomainJson.optionInstantJson(event.publishedAt),
      "receivedAt" -> Json.fromString(event.receivedAt.toString),
      "sourceScheduleVersionHint" -> RealtimeDomainJson
        .optionSourceReferenceJson(event.sourceScheduleVersionHint),
      "payload" -> RealtimeDomainJson
        .payloadJson(event.payload)
        .getOrElse(Json.Null)
    )

  private def decodeEnvelope(
      json: Json
  ): Either[RealtimeEventRejection, RealtimeEventV1] =
    for
      obj <- RealtimeDomainJson.exactObject(
        json,
        Set(
          "schemaVersion",
          "eventId",
          "logicalMeasurementId",
          "logicalEvidenceFingerprint",
          "family",
          "scope",
          "partitionKey",
          "correlationId",
          "snapshot",
          "publishedAt",
          "receivedAt",
          "sourceScheduleVersionHint",
          "payload"
        )
      )
      version <- RealtimeDomainJson.intField(obj, "schemaVersion")
      _ <- Either.cond(
        version == 1,
        (),
        RealtimeEventRejection.UnsupportedVersion
      )
      claimedEventId <- RealtimeDomainJson.stringField(obj, "eventId")
      claimedLogicalId <- RealtimeDomainJson.stringField(
        obj,
        "logicalMeasurementId"
      )
      claimedEvidence <- RealtimeDomainJson.stringField(
        obj,
        "logicalEvidenceFingerprint"
      )
      familyName <- RealtimeDomainJson.stringField(obj, "family")
      family <- familyFromName(familyName)
      scope <- RealtimeDomainJson.readScope(
        RealtimeDomainJson.field(obj, "scope")
      )
      partitionKey <- RealtimeDomainJson.stringField(obj, "partitionKey")
      correlationId <- RealtimeDomainJson.stringField(obj, "correlationId")
      snapshotMetadata <- decodeSnapshotMetadata(
        RealtimeDomainJson.field(obj, "snapshot")
      )
      publishedAt <- RealtimeDomainJson.optionInstant(
        RealtimeDomainJson.field(obj, "publishedAt")
      )
      receivedAt <- RealtimeDomainJson.instant(
        RealtimeDomainJson.field(obj, "receivedAt")
      )
      scheduleHint <- RealtimeDomainJson.optionSourceReference(
        RealtimeDomainJson.field(obj, "sourceScheduleVersionHint")
      )
      payload <- RealtimeDomainJson.readPayload(
        family,
        RealtimeDomainJson.field(obj, "payload")
      )
      _ <- validateDecodedSnapshot(
        family,
        snapshotMetadata,
        payload,
        publishedAt,
        receivedAt,
        scheduleHint
      )
      event <- makeEvent(
        scope,
        family,
        snapshotMetadata.generationId,
        publishedAt,
        receivedAt,
        scheduleHint,
        payload,
        Some(snapshotMetadata)
      )
      _ <- Either.cond(
        event.eventId == claimedEventId &&
          event.logicalMeasurementId == claimedLogicalId &&
          event.logicalEvidenceFingerprint == claimedEvidence &&
          event.partitionKey == partitionKey &&
          event.correlationId == correlationId,
        (),
        RealtimeEventRejection.InvalidIdentity
      )
    yield event

  private def decodeSnapshotMetadata(
      json: Json
  ): Either[RealtimeEventRejection, RealtimeEventSnapshotMetadata] =
    for
      obj <- RealtimeDomainJson.exactObject(
        json,
        Set("mode", "completeness", "diagnostics", "generationId")
      )
      mode <- RealtimeDomainJson.optionMode(
        RealtimeDomainJson.field(obj, "mode")
      )
      completeness <- RealtimeDomainJson.optionCompleteness(
        RealtimeDomainJson.field(obj, "completeness")
      )
      diagnostics <- RealtimeDomainJson.optionDiagnostics(
        RealtimeDomainJson.field(obj, "diagnostics")
      )
      generation <- RealtimeDomainJson.stringField(obj, "generationId")
      _ <- Either.cond(
        generation.matches("[0-9a-f]{64}"),
        (),
        RealtimeEventRejection.InvalidIdentity
      )
    yield new RealtimeEventSnapshotMetadata(
      mode,
      completeness,
      diagnostics,
      generation
    )

  private def validateDecodedSnapshot(
      family: RealtimeEventFamily,
      metadata: RealtimeEventSnapshotMetadata,
      payload: RealtimeEventPayload,
      publishedAt: Option[Instant],
      receivedAt: Instant,
      sourceScheduleVersionHint: Option[SourceReferenceValue]
  ): Either[RealtimeEventRejection, Unit] =
    val (mode, completeness, diagnostics) = payload match
      case _: RealtimeEventPayload.VehicleObserved =>
        (metadata.mode, metadata.completeness, metadata.diagnostics)
      case value: RealtimeEventPayload.TripUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[TripUpdate] =>
            (
              Some(records.mode),
              Some(records.completeness),
              records.diagnostics
            )
          case RealtimeSnapshotPayload.Unchanged => (None, None, None)
      case value: RealtimeEventPayload.ServiceAlertUpdated =>
        value.snapshot match
          case records: RealtimeSnapshotPayload.Records[ServiceAlert] =>
            (
              Some(records.mode),
              Some(records.completeness),
              records.diagnostics
            )
          case RealtimeSnapshotPayload.Unchanged => (None, None, None)
    val hasIssues = diagnostics.exists(diagnostic =>
      diagnostic.rejectedRecordCount.exists(_ > 0) ||
        diagnostic.omittedRecordCount.exists(
          _ > 0
        ) || diagnostic.categories.nonEmpty
    )
    val hasValidRecords = mode.nonEmpty == completeness.nonEmpty &&
      (mode.isEmpty || completeness.nonEmpty) &&
      (family != RealtimeEventFamily.VehicleObserved || mode.nonEmpty) &&
      ((completeness.contains(SnapshotCompleteness.Partial) && hasIssues) ||
        (completeness.contains(SnapshotCompleteness.Complete) && !hasIssues) ||
        completeness.isEmpty)
    if payload.family != family || !hasValidRecords ||
      metadata.mode != mode || metadata.completeness != completeness ||
      !diagnosticsEquivalent(metadata.diagnostics, diagnostics) ||
      !validatePayloadTimes(
        publishedAt,
        receivedAt,
        sourceScheduleVersionHint,
        payload
      ).isRight
    then Left(RealtimeEventRejection.InvalidPayload)
    else Right(())

  private def diagnosticsEquivalent(
      left: Option[SnapshotDiagnostics],
      right: Option[SnapshotDiagnostics]
  ): Boolean =
    (left, right) match
      case (None, None)                => true
      case (Some(first), Some(second)) =>
        first.rejectedRecordCount == second.rejectedRecordCount &&
        first.omittedRecordCount == second.omittedRecordCount &&
        first.categories == second.categories
      case _ => false

  private def familyFromName(
      name: String
  ): Either[RealtimeEventRejection, RealtimeEventFamily] =
    name match
      case "VehicleObserved"     => Right(RealtimeEventFamily.VehicleObserved)
      case "TripUpdated"         => Right(RealtimeEventFamily.TripUpdated)
      case "ServiceAlertUpdated" =>
        Right(RealtimeEventFamily.ServiceAlertUpdated)
      case _ => Left(RealtimeEventRejection.UnsupportedFamily)

  private def headersFor(event: RealtimeEventV1): Vector[RealtimeWireHeader] =
    Vector(
      new RealtimeWireHeader(
        "schema-version",
        "1".getBytes(StandardCharsets.UTF_8)
      ),
      new RealtimeWireHeader(
        "event-family",
        event.family.toString.getBytes(StandardCharsets.UTF_8)
      ),
      new RealtimeWireHeader(
        "event-id",
        event.eventId.getBytes(StandardCharsets.UTF_8)
      ),
      new RealtimeWireHeader(
        "correlation-id",
        event.correlationId.getBytes(StandardCharsets.UTF_8)
      )
    )

  private def sameHeaders(
      expected: Vector[RealtimeWireHeader],
      actual: Vector[RealtimeWireHeader]
  ): Boolean =
    expected.size == actual.size && expected.zip(actual).forall {
      case (left, right) =>
        left.name == right.name && right.value != null &&
        MessageDigest.isEqual(left.value, right.value)
    }

  private def hasBoundedJsonDepth(bytes: Array[Byte]): Boolean =
    var depth = 0
    var inString = false
    var escaped = false
    var index = 0
    var valid = true
    while index < bytes.length && valid do
      val current = bytes(index) & 0xff
      if inString then
        if escaped then escaped = false
        else if current == '\\' then escaped = true
        else if current == '"' then inString = false
      else if current == '"' then inString = true
      else if current == '{' || current == '[' then
        depth += 1
        valid = depth <= RealtimeDomainJson.MaxJsonDepth
      else if current == '}' || current == ']' then
        depth -= 1
        valid = depth >= 0
      index += 1
    valid && depth == 0 && !inString

  private def hash(json: Json): String =
    RealtimeDomainJson.sha256(json)
