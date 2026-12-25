package toolycity.realtime

import java.time.{Instant, LocalDate, LocalDateTime, ZoneId}
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import cats.syntax.all.*
import io.circe.{Json, JsonObject}
import toolycity.domain.*

private[realtime] object RealtimeDomainJson:
  private val MaxStringLength = 16 * 1024
  private val MaxArrayLength = RealtimeEventV1.MaxSnapshotRecords
  val MaxJsonDepth = 32
  private val UnorderedArrayFields =
    Set("upserts", "removals", "targets", "categories")

  def validateWireBounds(
      json: Json
  ): Either[RealtimeEventRejection, Unit] =
    def bounded(value: Json, depth: Int): Boolean =
      if depth > MaxJsonDepth then false
      else
        value.fold(
          true,
          _ => true,
          _ => true,
          text => text.length <= MaxStringLength,
          values =>
            values.size <= MaxArrayLength &&
              values.forall(item => bounded(item, depth + 1)),
          obj =>
            obj.keys.forall(_.length <= MaxStringLength) &&
              obj.values.forall(item => bounded(item, depth + 1))
        )
    Either.cond(
      bounded(json, 0),
      (),
      RealtimeEventRejection.PayloadLimitExceeded
    )

  def candidateCollectionsWithinBounds(value: RealtimeCandidate): Boolean =
    value match
      case update: TripUpdate =>
        update.stopUpdates.size <= MaxArrayLength
      case alert: ServiceAlert =>
        alert.activePeriods.size <= MaxArrayLength &&
        alert.text.size <= MaxArrayLength &&
        alert.headerText.size <= MaxArrayLength &&
        alert.descriptionText.size <= MaxArrayLength &&
        alert.selectors.forall(selectors =>
          selectors.size <= MaxArrayLength && selectors.forall(
            _.targets.size <= MaxArrayLength
          )
        )
      case _: VehicleObservation => true

  def canonical(json: Json): Json =
    json.fold(
      Json.Null,
      value => Json.fromBoolean(value),
      value => Json.fromJsonNumber(value),
      value => Json.fromString(value),
      values => Json.fromValues(values.map(canonical)),
      obj =>
        Json.fromJsonObject(
          JsonObject.fromIterable(
            obj.toIterable.toVector.sortBy(_._1).map { case (key, value) =>
              val normalized = canonical(value)
              val ordered =
                if UnorderedArrayFields.contains(key) then
                  normalized.asArray.fold(normalized)(values =>
                    Json.fromValues(values.sortBy(sha256))
                  )
                else normalized
              key -> ordered
            }
          )
        )
    )

  def sha256(json: Json): String =
    val digest = MessageDigest.getInstance("SHA-256")
    writeCanonical(canonical(json), digest)
    digest.digest().map(byte => f"${byte & 0xff}%02x").mkString

  def encodedByteUpperBound(json: Json): Long =
    json.fold(
      4L,
      value => if value then 4L else 5L,
      number => number.toString.length.toLong,
      value => stringByteUpperBound(value),
      values =>
        2L + values.map(encodedByteUpperBound).sum + math
          .max(0, values.size - 1),
      obj =>
        2L + obj.toIterable.map { case (key, value) =>
          stringByteUpperBound(key) + 1L + encodedByteUpperBound(value)
        }.sum + math.max(0, obj.size - 1)
    )

  private def stringByteUpperBound(value: String): Long =
    var total = 2L
    var index = 0
    while index < value.length do
      val char = value.charAt(index)
      if char == '"' || char == '\\' then total += 2L
      else if char == '\b' || char == '\f' || char == '\n' || char == '\r' || char == '\t'
      then total += 2L
      else if char < ' ' then total += 6L
      else if Character.isHighSurrogate(char) && index + 1 < value.length &&
        Character.isLowSurrogate(value.charAt(index + 1))
      then
        total += 4L
        index += 1
      else if Character.isSurrogate(char) then total += 6L
      else if char <= 0x7f then total += 1L
      else if char <= 0x7ff then total += 2L
      else total += 3L
      index += 1
    total

  private def writeCanonical(json: Json, digest: MessageDigest): Unit =
    json.fold(
      updateAscii(digest, "null"),
      value => updateAscii(digest, if value then "true" else "false"),
      number => updateAscii(digest, number.toString),
      value => updateJsonString(digest, value),
      values =>
        updateAscii(digest, "[")
        values.zipWithIndex.foreach { case (value, index) =>
          if index > 0 then updateAscii(digest, ",")
          writeCanonical(value, digest)
        }
        updateAscii(digest, "]")
      ,
      obj =>
        updateAscii(digest, "{")
        obj.toIterable.toVector.sortBy(_._1).zipWithIndex.foreach {
          case ((key, value), index) =>
            if index > 0 then updateAscii(digest, ",")
            updateJsonString(digest, key)
            updateAscii(digest, ":")
            writeCanonical(value, digest)
        }
        updateAscii(digest, "}")
    )

  private def updateAscii(digest: MessageDigest, value: String): Unit =
    digest.update(value.getBytes(StandardCharsets.US_ASCII))

  private def updateJsonString(digest: MessageDigest, value: String): Unit =
    digest.update('"'.toByte)
    var index = 0
    while index < value.length do
      val current = value.charAt(index)
      if current == '"' then updateAscii(digest, "\\\"")
      else if current == '\\' then updateAscii(digest, "\\\\")
      else if current < ' ' then
        val hex = f"${current.toInt}%04x"
        updateAscii(digest, s"\\u$hex")
      else if Character.isHighSurrogate(current) && index + 1 < value.length &&
        Character.isLowSurrogate(value.charAt(index + 1))
      then
        updateCodePoint(
          digest,
          Character.toCodePoint(current, value.charAt(index + 1))
        )
        index += 1
      else if Character.isSurrogate(current) then
        updateAscii(digest, f"\\u${current.toInt}%04x")
      else updateCodePoint(digest, current.toInt)
      index += 1
    digest.update('"'.toByte)

  private def updateCodePoint(digest: MessageDigest, codePoint: Int): Unit =
    if codePoint <= 0x7f then digest.update(codePoint.toByte)
    else if codePoint <= 0x7ff then
      digest.update((0xc0 | (codePoint >> 6)).toByte)
      digest.update((0x80 | (codePoint & 0x3f)).toByte)
    else if codePoint <= 0xffff then
      digest.update((0xe0 | (codePoint >> 12)).toByte)
      digest.update((0x80 | ((codePoint >> 6) & 0x3f)).toByte)
      digest.update((0x80 | (codePoint & 0x3f)).toByte)
    else
      digest.update((0xf0 | (codePoint >> 18)).toByte)
      digest.update((0x80 | ((codePoint >> 12) & 0x3f)).toByte)
      digest.update((0x80 | ((codePoint >> 6) & 0x3f)).toByte)
      digest.update((0x80 | (codePoint & 0x3f)).toByte)

  def withoutReceivedAt(json: Json): Json =
    json
      .mapObject { obj =>
        JsonObject.fromIterable(
          obj.toIterable.collect {
            case (key, value) if key != "receivedAt" =>
              key -> withoutReceivedAt(value)
          }
        )
      }
      .mapArray(values => values.map(withoutReceivedAt))

  def scopeJson(scope: RealtimeEventScope): Json =
    Json.obj(
      "providerId" -> Json.fromString(scope.providerId.value),
      "datasetId" -> datasetIdJson(scope.datasetId),
      "feedId" -> feedIdJson(scope.feedId),
      "identityNamespace" -> namespaceJson(scope.identityNamespace),
      "region" -> optionStringJson(scope.region.map(_.value)),
      "network" -> optionStringJson(scope.network.map(_.value)),
      "mode" -> scope.mode.fold(Json.Null)(modeJson),
      "capability" -> Json.fromString(scope.capability.toString),
      "purpose" -> Json.fromString(scope.purpose.toString)
    )

  def readScope(
      json: Json
  ): Either[RealtimeEventRejection, RealtimeEventScope] =
    for
      obj <- exactObject(
        json,
        Set(
          "providerId",
          "datasetId",
          "feedId",
          "identityNamespace",
          "region",
          "network",
          "mode",
          "capability",
          "purpose"
        )
      )
      provider <- providerId(field(obj, "providerId"))
      dataset <- datasetId(field(obj, "datasetId"))
      feed <- feedId(field(obj, "feedId"))
      namespace <- sourceNamespace(field(obj, "identityNamespace"))
      regionText <- optionString(field(obj, "region"))
      region <- regionText.traverse(value => domain(RegionId.from(value)))
      networkText <- optionString(field(obj, "network"))
      network <- networkText.traverse(value => domain(NetworkId.from(value)))
      mode <- optionModeValue(field(obj, "mode"))
      capabilityName <- stringField(obj, "capability")
      capability <- transitCapability(capabilityName)
      purposeName <- stringField(obj, "purpose")
      purpose <- admissionPurpose(purposeName)
      scope <- RealtimeEventScope.from(
        provider,
        dataset,
        feed,
        namespace,
        region,
        network,
        mode,
        capability,
        purpose
      )
    yield scope

  def feedIdJson(id: FeedId): Json =
    Json.obj(
      "providerId" -> Json.fromString(id.providerId.value),
      "value" -> Json.fromString(id.value)
    )

  def feedEntityIdJson(id: FeedEntityId): Json =
    Json.obj(
      "feedId" -> feedIdJson(id.feedId),
      "value" -> Json.fromString(id.value)
    )

  def namespaceJson(namespace: SourceNamespace): Json =
    val kind = namespace match
      case _: DatasetId           => "dataset"
      case _: IdentityAuthorityId => "identity-authority"
    Json.obj(
      "kind" -> Json.fromString(kind),
      "providerId" -> Json.fromString(namespace.providerId.value),
      "value" -> Json.fromString(namespace.value)
    )

  def optionInstantJson(value: Option[Instant]): Json =
    value.fold(Json.Null)(instant => Json.fromString(instant.toString))

  def optionSourceReferenceJson(value: Option[SourceReferenceValue]): Json =
    value.fold(Json.Null)(reference => Json.fromString(reference.value))

  def diagnosticsJson(value: SnapshotDiagnostics): Json =
    Json.obj(
      "rejectedRecordCount" -> optionLongJson(value.rejectedRecordCount),
      "omittedRecordCount" -> optionLongJson(value.omittedRecordCount),
      "categories" -> Json.fromValues(
        value.categories.toVector
          .map(category => Json.fromString(category.toString))
          .sortBy(_.noSpaces)
      )
    )

  def optionUnresolvedTimestampJson(
      value: Option[UnresolvedLocalTimestamp]
  ): Json =
    value.fold(Json.Null) { timestamp =>
      Json.obj(
        "localDateTime" -> Json.fromString(timestamp.localDateTime.toString),
        "zone" -> Json.fromString(timestamp.zone.getId)
      )
    }

  def candidateJson(
      candidate: RealtimeCandidate
  ): Either[RealtimeEventRejection, Json] =
    candidate match
      case observation: VehicleObservation =>
        vehicleObservationJson(observation)
      case update: TripUpdate  => tripUpdateJson(update)
      case alert: ServiceAlert => serviceAlertJson(alert)
      case _                   => Left(RealtimeEventRejection.InvalidPayload)

  def payloadJson(
      payload: RealtimeEventPayload
  ): Either[RealtimeEventRejection, Json] =
    payload match
      case value: RealtimeEventPayload.VehicleObserved =>
        vehicleObservationJson(value.observation).map { observation =>
          Json.obj(
            "entityId" -> value.entityId.fold(Json.Null)(feedEntityIdJson),
            "observation" -> observation
          )
        }
      case value: RealtimeEventPayload.TripUpdated =>
        snapshotPayloadJson(
          value.snapshot,
          {
            case update: TripUpdate => tripUpdateJson(update)
            case _ => Left(RealtimeEventRejection.InvalidPayload)
          }
        )
      case value: RealtimeEventPayload.ServiceAlertUpdated =>
        snapshotPayloadJson(
          value.snapshot,
          {
            case alert: ServiceAlert => serviceAlertJson(alert)
            case _ => Left(RealtimeEventRejection.InvalidPayload)
          }
        )

  def readPayload(
      family: RealtimeEventFamily,
      json: Json
  ): Either[RealtimeEventRejection, RealtimeEventPayload] =
    family match
      case RealtimeEventFamily.VehicleObserved =>
        for
          obj <- exactObject(json, Set("entityId", "observation"))
          entityId <- optionValue(field(obj, "entityId"))(feedEntityId)
          observation <- readVehicleObservation(field(obj, "observation"))
        yield new RealtimeEventPayload.VehicleObserved(entityId, observation)
      case RealtimeEventFamily.TripUpdated =>
        readSnapshotPayload(json, readTripUpdate).map(
          new RealtimeEventPayload.TripUpdated(_)
        )
      case RealtimeEventFamily.ServiceAlertUpdated =>
        readSnapshotPayload(json, readServiceAlert).map(
          new RealtimeEventPayload.ServiceAlertUpdated(_)
        )

  private def snapshotPayloadJson(
      snapshot: RealtimeSnapshotPayload[?],
      encode: Any => Either[RealtimeEventRejection, Json]
  ): Either[RealtimeEventRejection, Json] =
    snapshot match
      case RealtimeSnapshotPayload.Unchanged =>
        Right(Json.obj("state" -> Json.fromString("unchanged")))
      case records: RealtimeSnapshotPayload.Records[?] =>
        if records.upserts.size > MaxArrayLength || records.removals.size > MaxArrayLength
        then Left(RealtimeEventRejection.SnapshotRecordLimitExceeded)
        else
          records.upserts
            .traverse { record =>
              encode(record.value).map { value =>
                Json.obj(
                  "entityId" -> record.entityId
                    .fold(Json.Null)(feedEntityIdJson),
                  "value" -> value
                )
              }
            }
            .map { upserts =>
              Json.obj(
                "state" -> Json.fromString("records"),
                "mode" -> Json.fromString(records.mode.toString),
                "completeness" -> Json
                  .fromString(records.completeness.toString),
                "diagnostics" -> records.diagnostics
                  .fold(Json.Null)(diagnosticsJson),
                "upserts" -> Json.fromValues(upserts),
                "removals" -> Json
                  .fromValues(records.removals.map(feedEntityIdJson))
              )
            }

  private def readSnapshotPayload[A](
      json: Json,
      decode: Json => Either[RealtimeEventRejection, A]
  ): Either[RealtimeEventRejection, RealtimeSnapshotPayload[A]] =
    json.hcursor.get[String]("state").toOption match
      case Some("unchanged") =>
        exactObject(json, Set("state")).map(_ =>
          RealtimeSnapshotPayload.Unchanged
        )
      case Some("records") =>
        for
          obj <- exactObject(
            json,
            Set(
              "state",
              "mode",
              "completeness",
              "diagnostics",
              "upserts",
              "removals"
            )
          )
          mode <- stringField(obj, "mode").flatMap(snapshotMode)
          completeness <- stringField(obj, "completeness").flatMap(
            snapshotCompleteness
          )
          diagnostics <- optionDiagnostics(field(obj, "diagnostics"))
          rawUpserts <- array(field(obj, "upserts"))
          upserts <- rawUpserts.traverse { raw =>
            for
              record <- exactObject(raw, Set("entityId", "value"))
              entityId <- optionValue(field(record, "entityId"))(feedEntityId)
              value <- decode(field(record, "value"))
            yield new RealtimeEntityRecord(entityId, value)
          }
          rawRemovals <- array(field(obj, "removals"))
          removals <- rawRemovals.traverse(feedEntityId)
          _ <- Either.cond(
            removals.distinct.size == removals.size &&
              upserts.flatMap(_.entityId).distinct.size == upserts
                .flatMap(_.entityId)
                .size &&
              !upserts.flatMap(_.entityId).exists(removals.contains) &&
              !(mode == SnapshotUpdateMode.Full && removals.nonEmpty) &&
              snapshotDiagnosticsValid(completeness, diagnostics),
            (),
            RealtimeEventRejection.InvalidPayload
          )
        yield new RealtimeSnapshotPayload.Records(
          mode,
          completeness,
          upserts,
          removals,
          diagnostics
        )
      case _ => Left(RealtimeEventRejection.InvalidPayload)

  private def snapshotDiagnosticsValid(
      completeness: SnapshotCompleteness,
      diagnostics: Option[SnapshotDiagnostics]
  ): Boolean =
    val hasIssues = diagnostics.exists(diagnostic =>
      diagnostic.rejectedRecordCount.exists(_ > 0) ||
        diagnostic.omittedRecordCount.exists(
          _ > 0
        ) || diagnostic.categories.nonEmpty
    )
    completeness match
      case SnapshotCompleteness.Complete => !hasIssues
      case SnapshotCompleteness.Partial  => hasIssues

  private def vehicleObservationJson(
      value: VehicleObservation
  ): Either[RealtimeEventRejection, Json] =
    val occupancy = value match
      case positioned: PositionedVehicleObservation =>
        positioned.occupancy.fold(Json.Null)(occupancyJson)
      case positionless: PositionlessVehicleUpdate =>
        positionless.occupancy.fold(Json.Null)(occupancyJson)
    val common = Json.obj(
      "metadata" -> metadataJson(value.metadata),
      "vehicleId" -> value.vehicleId.fold(Json.Null)(vehicleIdJson),
      "tripReference" -> value.tripReference.fold(Json.Null)(tripReferenceJson),
      "stopId" -> value.stopId.fold(Json.Null)(stopIdJson),
      "stopSequence" -> value.stopSequence.fold(Json.Null)(sequence =>
        Json.fromLong(sequence.value)
      ),
      "occupancy" -> occupancy,
      "stopStatus" -> value.stopStatus.fold(Json.Null)(stopStatusJson)
    )
    value match
      case positioned: PositionedVehicleObservation =>
        Right(
          common.mapObject(
            _.add("kind", Json.fromString("positioned"))
              .add("position", geoPositionJson(positioned.position))
              .add(
                "positionEvidence",
                Json.fromString(positioned.positionEvidence.toString)
              )
              .add("label", optionSourceReferenceJson(positioned.label))
              .add(
                "fleetNumber",
                optionSourceReferenceJson(positioned.fleetNumber)
              )
              .add(
                "speed",
                positioned.speed.fold(Json.Null)(speed =>
                  Json.fromDoubleOrNull(speed.metresPerSecond)
                )
              )
              .add(
                "bearing",
                positioned.bearing.fold(Json.Null)(bearing =>
                  Json.fromDoubleOrNull(bearing.degrees)
                )
              )
          )
        )
      case _: PositionlessVehicleUpdate =>
        Right(common.mapObject(_.add("kind", Json.fromString("positionless"))))

  private def readVehicleObservation(
      json: Json
  ): Either[RealtimeEventRejection, VehicleObservation] =
    val kind = json.hcursor.get[String]("kind").toOption
    kind match
      case Some("positioned") =>
        for
          obj <- exactObject(
            json,
            Set(
              "kind",
              "metadata",
              "position",
              "positionEvidence",
              "vehicleId",
              "tripReference",
              "label",
              "fleetNumber",
              "speed",
              "bearing",
              "stopId",
              "stopSequence",
              "occupancy",
              "stopStatus"
            )
          )
          metadata <- readMetadata(field(obj, "metadata"))
          position <- readGeoPosition(field(obj, "position"))
          evidence <- stringField(obj, "positionEvidence").flatMap(
            positionEvidence
          )
          vehicle <- optionValue(field(obj, "vehicleId"))(vehicleId)
          trip <- optionValue(field(obj, "tripReference"))(readTripReference)
          label <- optionSourceReference(field(obj, "label"))
          fleet <- optionSourceReference(field(obj, "fleetNumber"))
          speed <- optionDouble(field(obj, "speed")).flatMap(
            _.traverse(value => domain(Speed.fromMetresPerSecond(value)))
          )
          bearing <- optionDouble(field(obj, "bearing")).flatMap(
            _.traverse(value => domain(Bearing.from(value)))
          )
          stop <- optionValue(field(obj, "stopId"))(stopId)
          sequence <- optionLong(field(obj, "stopSequence")).flatMap(
            _.traverse(value => domain(StopSequence.from(value)))
          )
          occupancyValue <- optionValue(field(obj, "occupancy"))(readOccupancy)
          status <- optionValue(field(obj, "stopStatus"))(readStopStatus)
          result <- domain(
            PositionedVehicleObservation.from(
              metadata,
              position,
              evidence,
              vehicle,
              trip,
              label,
              fleet,
              speed,
              bearing,
              stop,
              sequence,
              occupancyValue,
              status
            )
          )
        yield result
      case Some("positionless") =>
        for
          obj <- exactObject(
            json,
            Set(
              "kind",
              "metadata",
              "vehicleId",
              "tripReference",
              "stopId",
              "stopSequence",
              "occupancy",
              "stopStatus"
            )
          )
          metadata <- readMetadata(field(obj, "metadata"))
          vehicle <- optionValue(field(obj, "vehicleId"))(vehicleId)
          trip <- optionValue(field(obj, "tripReference"))(readTripReference)
          stop <- optionValue(field(obj, "stopId"))(stopId)
          sequence <- optionLong(field(obj, "stopSequence")).flatMap(
            _.traverse(value => domain(StopSequence.from(value)))
          )
          occupancyValue <- optionValue(field(obj, "occupancy"))(readOccupancy)
          status <- optionValue(field(obj, "stopStatus"))(readStopStatus)
          result <- domain(
            PositionlessVehicleUpdate.from(
              metadata,
              vehicle,
              trip,
              stop,
              sequence,
              occupancyValue,
              status
            )
          )
        yield result
      case _ => Left(RealtimeEventRejection.InvalidPayload)

  private def tripUpdateJson(
      value: TripUpdate
  ): Either[RealtimeEventRejection, Json] =
    value.stopUpdates.traverse(stopTimeUpdateJson).map { stops =>
      Json.obj(
        "metadata" -> metadataJson(value.metadata),
        "tripReference" -> value.tripReference
          .fold(Json.Null)(tripReferenceJson),
        "vehicleId" -> value.vehicleId.fold(Json.Null)(vehicleIdJson),
        "stopUpdates" -> Json.fromValues(stops),
        "relationship" -> relationshipJson(value.relationship),
        "calculatedAt" -> optionInstantJson(value.calculatedAt),
        "tripDelay" -> value.tripDelay
          .fold(Json.Null)(delay => Json.fromLong(delay.seconds))
      )
    }

  private def readTripUpdate(
      json: Json
  ): Either[RealtimeEventRejection, TripUpdate] =
    for
      obj <- exactObject(
        json,
        Set(
          "metadata",
          "tripReference",
          "vehicleId",
          "stopUpdates",
          "relationship",
          "calculatedAt",
          "tripDelay"
        )
      )
      metadata <- readMetadata(field(obj, "metadata"))
      trip <- optionValue(field(obj, "tripReference"))(readTripReference)
      vehicle <- optionValue(field(obj, "vehicleId"))(vehicleId)
      rawStops <- array(field(obj, "stopUpdates"))
      stops <- rawStops.traverse(readStopTimeUpdate(_, trip))
      relationship <- readRelationship(field(obj, "relationship"))
      calculatedAt <- optionInstant(field(obj, "calculatedAt"))
      delay <- optionLong(field(obj, "tripDelay")).map(
        _.map(SignedDelay.fromSeconds)
      )
      result <- domain(
        TripUpdate.from(
          metadata,
          trip,
          vehicle,
          stops,
          relationship,
          calculatedAt,
          delay
        )
      )
    yield result

  private def serviceAlertJson(
      value: ServiceAlert
  ): Either[RealtimeEventRejection, Json] =
    for
      periods <- value.activePeriods.traverse(periodJson)
      text <- value.text.traverse(localizedTextJson)
      headers <- value.headerText.traverse(localizedTextJson)
      descriptions <- value.descriptionText.traverse(localizedTextJson)
      selectors <- value.selectors.fold[Either[RealtimeEventRejection, Json]](
        Right(Json.Null)
      ) { values =>
        values.traverse(selectorJson).map(Json.fromValues)
      }
    yield Json.obj(
      "metadata" -> metadataJson(value.metadata),
      "id" -> value.id.fold(Json.Null)(alertIdJson),
      "activePeriods" -> Json.fromValues(periods),
      "text" -> Json.fromValues(text),
      "headerText" -> Json.fromValues(headers),
      "descriptionText" -> Json.fromValues(descriptions),
      "cause" -> value.cause.fold(Json.Null)(causeJson),
      "effect" -> value.effect.fold(Json.Null)(effectJson),
      "selectors" -> selectors
    )

  private def readServiceAlert(
      json: Json
  ): Either[RealtimeEventRejection, ServiceAlert] =
    for
      obj <- exactObject(
        json,
        Set(
          "metadata",
          "id",
          "activePeriods",
          "text",
          "headerText",
          "descriptionText",
          "cause",
          "effect",
          "selectors"
        )
      )
      metadata <- readMetadata(field(obj, "metadata"))
      id <- optionValue(field(obj, "id"))(alertId)
      rawPeriods <- array(field(obj, "activePeriods"))
      periods <- rawPeriods.traverse(readPeriod)
      rawText <- array(field(obj, "text"))
      text <- rawText.traverse(readLocalizedText)
      rawHeaders <- array(field(obj, "headerText"))
      headers <- rawHeaders.traverse(readLocalizedText)
      rawDescriptions <- array(field(obj, "descriptionText"))
      descriptions <- rawDescriptions.traverse(readLocalizedText)
      cause <- optionValue(field(obj, "cause"))(readCause)
      effect <- optionValue(field(obj, "effect"))(readEffect)
      selectors <- readSelectors(field(obj, "selectors"))
      result <- domain(
        ServiceAlert.from(
          metadata,
          id,
          periods,
          text,
          cause,
          effect,
          selectors,
          headers,
          descriptions
        )
      )
    yield result

  private def metadataJson(value: ObservationMetadata): Json =
    val identity = value.identity match
      case ObservationIdentityEvidence.AuthoritativeSourceId(id) =>
        Json.obj(
          "kind" -> Json.fromString("authoritative-source-id"),
          "value" -> Json.fromString(id.value)
        )
      case ObservationIdentityEvidence.NoStableId =>
        Json.fromString("no-stable-id")
      case ObservationIdentityEvidence.Unknown => Json.fromString("unknown")
    Json.obj(
      "source" -> sourceContextJson(value.source),
      "identity" -> identity,
      "observedAt" -> optionInstantJson(value.observedAt),
      "unresolvedObservedAt" -> optionUnresolvedTimestampJson(
        value.unresolvedObservedAt
      ),
      "publishedAt" -> optionInstantJson(value.publishedAt),
      "receivedAt" -> Json.fromString(value.receivedAt.toString)
    )

  private def readMetadata(
      json: Json
  ): Either[RealtimeEventRejection, ObservationMetadata] =
    for
      obj <- exactObject(
        json,
        Set(
          "source",
          "identity",
          "observedAt",
          "unresolvedObservedAt",
          "publishedAt",
          "receivedAt"
        )
      )
      source <- readSourceContext(field(obj, "source"))
      identity <- readObservationIdentity(field(obj, "identity"), source.feedId)
      observed <- optionInstant(field(obj, "observedAt"))
      unresolved <- optionValue(field(obj, "unresolvedObservedAt"))(
        readUnresolvedTimestamp
      )
      published <- optionInstant(field(obj, "publishedAt"))
      received <- instant(field(obj, "receivedAt"))
      result <- domain(
        ObservationMetadata
          .from(source, identity, observed, unresolved, published, received)
      )
    yield result

  private def sourceContextJson(value: RealtimeSourceContext): Json =
    Json.obj(
      "datasetId" -> datasetIdJson(value.datasetId),
      "namespace" -> namespaceJson(value.namespace),
      "feedId" -> feedIdJson(value.feedId)
    )

  private def readSourceContext(
      json: Json
  ): Either[RealtimeEventRejection, RealtimeSourceContext] =
    for
      obj <- exactObject(json, Set("datasetId", "namespace", "feedId"))
      dataset <- datasetId(field(obj, "datasetId"))
      namespace <- sourceNamespace(field(obj, "namespace"))
      feed <- feedId(field(obj, "feedId"))
      result <- domain(RealtimeSourceContext.from(dataset, namespace, feed))
    yield result

  private def readObservationIdentity(
      json: Json,
      feed: FeedId
  ): Either[RealtimeEventRejection, ObservationIdentityEvidence] =
    if json.isString then
      string(json).flatMap {
        case "no-stable-id" => Right(ObservationIdentityEvidence.NoStableId)
        case "unknown"      => Right(ObservationIdentityEvidence.Unknown)
        case _              => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "value"))
        kind <- stringField(obj, "kind")
        value <- stringField(obj, "value")
        result <-
          if kind == "authoritative-source-id" then
            domain(SourceObservationId.from(feed, value))
              .map(ObservationIdentityEvidence.AuthoritativeSourceId(_))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def readUnresolvedTimestamp(
      json: Json
  ): Either[RealtimeEventRejection, UnresolvedLocalTimestamp] =
    for
      obj <- exactObject(json, Set("localDateTime", "zone"))
      local <- stringField(obj, "localDateTime").flatMap(value =>
        try Right(LocalDateTime.parse(value))
        catch
          case _: java.time.DateTimeException =>
            Left(RealtimeEventRejection.InvalidPayload)
      )
      zone <- stringField(obj, "zone").flatMap(readZone)
      result <- domain(UnresolvedLocalTimestamp.from(local, zone))
    yield result

  private def readZone(value: String): Either[RealtimeEventRejection, ZoneId] =
    try Right(ZoneId.of(value))
    catch
      case _: java.time.DateTimeException =>
        Left(RealtimeEventRejection.InvalidPayload)

  private def sourceReferenceJson(value: SourceReferenceValue): Json =
    Json.fromString(value.value)

  private[realtime] def optionSourceReference(
      json: Json
  ): Either[RealtimeEventRejection, Option[SourceReferenceValue]] =
    optionString(json).flatMap(
      _.traverse(value => domain(SourceReferenceValue.from(value)))
    )

  private def sourceNamespaceIdJson(
      namespace: SourceNamespace,
      value: String
  ): Json =
    Json.obj(
      "namespace" -> namespaceJson(namespace),
      "value" -> Json.fromString(value)
    )

  private def readNamespaceAndValue(
      json: Json
  ): Either[RealtimeEventRejection, (SourceNamespace, String)] =
    for
      obj <- exactObject(json, Set("namespace", "value"))
      namespace <- sourceNamespace(field(obj, "namespace"))
      value <- stringField(obj, "value")
    yield namespace -> value

  private def agencyIdJson(value: AgencyId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def operatorIdJson(value: OperatorId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def routeIdJson(value: RouteId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def stopIdJson(value: StopId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def tripIdJson(value: TripId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def vehicleIdJson(value: VehicleId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def serviceIdJson(value: ServiceId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def alertIdJson(value: AlertId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)
  private def directionIdJson(value: DirectionId): Json =
    sourceNamespaceIdJson(value.namespace, value.value)

  private def agencyId(json: Json): Either[RealtimeEventRejection, AgencyId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(AgencyId.from(namespace, value))
    }
  private def operatorId(
      json: Json
  ): Either[RealtimeEventRejection, OperatorId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(OperatorId.from(namespace, value))
    }
  private def routeId(json: Json): Either[RealtimeEventRejection, RouteId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(RouteId.from(namespace, value))
    }
  private def stopId(json: Json): Either[RealtimeEventRejection, StopId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(StopId.from(namespace, value))
    }
  private def tripId(json: Json): Either[RealtimeEventRejection, TripId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(TripId.from(namespace, value))
    }
  private def vehicleId(json: Json): Either[RealtimeEventRejection, VehicleId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(VehicleId.from(namespace, value))
    }
  private def alertId(json: Json): Either[RealtimeEventRejection, AlertId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(AlertId.from(namespace, value))
    }
  private def directionId(
      json: Json
  ): Either[RealtimeEventRejection, DirectionId] =
    readNamespaceAndValue(json).flatMap { case (namespace, value) =>
      domain(DirectionId.from(namespace, value))
    }

  private def tripReferenceJson(value: TripReference): Json =
    val source = value.source
    val sourceJson = Json.obj(
      "namespace" -> namespaceJson(source.namespace),
      "tripId" -> source.tripId.fold(Json.Null)(tripIdJson),
      "routeId" -> source.routeId.fold(Json.Null)(routeIdJson),
      "routeLabel" -> optionSourceReferenceJson(source.routeLabel),
      "serviceDate" -> source.serviceDate.fold(Json.Null)(date =>
        Json.fromString(date.value.toString)
      ),
      "startTime" -> source.startTime.fold(Json.Null)(time =>
        Json.fromLong(time.seconds)
      ),
      "directionId" -> source.directionId.fold(Json.Null)(directionIdJson),
      "blockOrBrigade" -> optionSourceReferenceJson(source.blockOrBrigade),
      "relationship" -> relationshipJson(source.relationship),
      "newOccurrenceTripId" -> source.newOccurrenceTripId.fold(Json.Null)(
        tripIdJson
      ),
      "newOccurrenceServiceDate" -> source.newOccurrenceServiceDate.fold(
        Json.Null
      )(date => Json.fromString(date.value.toString)),
      "newOccurrenceStartTime" -> source.newOccurrenceStartTime.fold(Json.Null)(
        time => Json.fromLong(time.seconds)
      )
    )
    val status = value.status match
      case TripReferenceStatus.Unresolved(reason) =>
        Json.obj(
          "kind" -> Json.fromString("unresolved"),
          "reason" -> Json.fromString(reason.toString)
        )
      case TripReferenceStatus.Ambiguous(reason, count) =>
        Json.obj(
          "kind" -> Json.fromString("ambiguous"),
          "reason" -> Json.fromString(reason.toString),
          "candidatesAtLeast" -> Json.fromInt(count)
        )
      case TripReferenceStatus.Resolved(key) =>
        Json.obj(
          "kind" -> Json.fromString("resolved"),
          "key" -> tripInstanceKeyJson(key)
        )
    Json.obj("source" -> sourceJson, "status" -> status)

  private def readTripReference(
      json: Json
  ): Either[RealtimeEventRejection, TripReference] =
    for
      obj <- exactObject(json, Set("source", "status"))
      source <- readSourceTripReference(field(obj, "source"))
      statusJson = field(obj, "status")
      statusObj <- statusJson.asObject.toRight(
        RealtimeEventRejection.InvalidPayload
      )
      kind <- stringField(statusObj, "kind")
      result <- kind match
        case "unresolved" =>
          for
            exact <- exactObject(statusJson, Set("kind", "reason"))
            reason <- stringField(exact, "reason").flatMap(tripResolutionReason)
            reference <- domain(TripReference.unresolved(source, reason))
          yield reference
        case "ambiguous" =>
          for
            exact <- exactObject(
              statusJson,
              Set("kind", "reason", "candidatesAtLeast")
            )
            reason <- stringField(exact, "reason").flatMap(tripResolutionReason)
            count <- intField(exact, "candidatesAtLeast")
            reference <- domain(TripReference.ambiguous(source, reason, count))
          yield reference
        case "resolved" =>
          for
            exact <- exactObject(statusJson, Set("kind", "key"))
            key <- readTripInstanceKey(field(exact, "key"))
            reference <- domain(TripReference.resolvedFromEvidence(source, key))
          yield reference
        case _ => Left(RealtimeEventRejection.InvalidPayload)
    yield result

  private def readSourceTripReference(
      json: Json
  ): Either[RealtimeEventRejection, SourceTripReference] =
    for
      obj <- exactObject(
        json,
        Set(
          "namespace",
          "tripId",
          "routeId",
          "routeLabel",
          "serviceDate",
          "startTime",
          "directionId",
          "blockOrBrigade",
          "relationship",
          "newOccurrenceTripId",
          "newOccurrenceServiceDate",
          "newOccurrenceStartTime"
        )
      )
      namespace <- sourceNamespace(field(obj, "namespace"))
      trip <- optionValue(field(obj, "tripId"))(tripId)
      route <- optionValue(field(obj, "routeId"))(routeId)
      routeLabel <- optionSourceReference(field(obj, "routeLabel"))
      date <- optionDate(field(obj, "serviceDate"))
      time <- optionServiceTime(field(obj, "startTime"))
      direction <- optionValue(field(obj, "directionId"))(directionId)
      block <- optionSourceReference(field(obj, "blockOrBrigade"))
      relationship <- readRelationship(field(obj, "relationship"))
      newTrip <- optionValue(field(obj, "newOccurrenceTripId"))(tripId)
      newDate <- optionDate(field(obj, "newOccurrenceServiceDate"))
      newTime <- optionServiceTime(field(obj, "newOccurrenceStartTime"))
      result <- domain(
        SourceTripReference.from(
          namespace,
          trip,
          route,
          routeLabel,
          date,
          time,
          direction,
          block,
          relationship,
          newTrip,
          newDate,
          newTime
        )
      )
    yield result

  private def tripInstanceKeyJson(value: TripInstanceKey): Json =
    Json.obj(
      "scheduleVersionId" -> Json.obj(
        "datasetId" -> datasetIdJson(value.trip.scheduleVersionId.datasetId),
        "value" -> Json.fromString(value.trip.scheduleVersionId.value)
      ),
      "tripId" -> tripIdJson(value.trip.tripId),
      "serviceDate" -> Json.fromString(value.serviceDate.value.toString),
      "occurrence" -> (value.occurrence match
        case TripOccurrence.Scheduled        => Json.fromString("scheduled")
        case TripOccurrence.Frequency(start) =>
          Json.obj(
            "kind" -> Json.fromString("frequency"),
            "startTime" -> Json.fromLong(start.seconds)
          ))
    )

  private def readTripInstanceKey(
      json: Json
  ): Either[RealtimeEventRejection, TripInstanceKey] =
    for
      obj <- exactObject(
        json,
        Set("scheduleVersionId", "tripId", "serviceDate", "occurrence")
      )
      versionObj <- exactObject(
        field(obj, "scheduleVersionId"),
        Set("datasetId", "value")
      )
      dataset <- datasetId(field(versionObj, "datasetId"))
      versionValue <- stringField(versionObj, "value")
      version <- domain(ScheduleVersionId.from(dataset, versionValue))
      trip <- tripId(field(obj, "tripId"))
      reference <- domain(VersionedTripReference.from(version, trip))
      date <- readDate(field(obj, "serviceDate"))
      occurrence <- readTripOccurrence(field(obj, "occurrence"))
      result <- domain(
        TripInstanceKey.fromEvidence(reference, date, occurrence)
      )
    yield result

  private def readTripOccurrence(
      json: Json
  ): Either[RealtimeEventRejection, TripOccurrence] =
    if json.asString.contains("scheduled") then Right(TripOccurrence.Scheduled)
    else
      for
        obj <- exactObject(json, Set("kind", "startTime"))
        kind <- stringField(obj, "kind")
        start <- serviceTime(field(obj, "startTime"))
        result <-
          if kind == "frequency" then Right(TripOccurrence.Frequency(start))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def readDate(
      json: Json
  ): Either[RealtimeEventRejection, ServiceDate] =
    string(json).flatMap(value =>
      try domain(ServiceDate.from(LocalDate.parse(value)))
      catch
        case _: java.time.DateTimeException =>
          Left(RealtimeEventRejection.InvalidPayload)
    )

  private def optionDate(
      json: Json
  ): Either[RealtimeEventRejection, Option[ServiceDate]] =
    optionValue(json)(readDate)

  private def serviceTime(
      json: Json
  ): Either[RealtimeEventRejection, ServiceTime] =
    longValue(json).flatMap(value => domain(ServiceTime.fromSeconds(value)))

  private def optionServiceTime(
      json: Json
  ): Either[RealtimeEventRejection, Option[ServiceTime]] =
    optionValue(json)(serviceTime)

  private def longValue(json: Json): Either[RealtimeEventRejection, Long] =
    json.asNumber.flatMap(_.toLong).toRight(RealtimeEventRejection.Malformed)

  private def tripResolutionReason(
      value: String
  ): Either[RealtimeEventRejection, TripResolutionReason] =
    value match
      case "MissingServiceDate" =>
        Right(TripResolutionReason.MissingServiceDate)
      case "MissingScheduleEvidence" =>
        Right(TripResolutionReason.MissingScheduleEvidence)
      case "InsufficientIdentity" =>
        Right(TripResolutionReason.InsufficientIdentity)
      case "MultipleMatchingTrips" =>
        Right(TripResolutionReason.MultipleMatchingTrips)
      case "MultipleMatchingVersions" =>
        Right(TripResolutionReason.MultipleMatchingVersions)
      case "ConflictingHints" => Right(TripResolutionReason.ConflictingHints)
      case "RelationshipRequiresResolution" =>
        Right(TripResolutionReason.RelationshipRequiresResolution)
      case _ => Left(RealtimeEventRejection.InvalidPayload)

  private def relationshipJson(value: SourceTripRelationship): Json =
    value match
      case SourceTripRelationship.Unknown(code) =>
        Json.obj(
          "kind" -> Json.fromString("Unknown"),
          "sourceCode" -> optionStringJson(code)
        )
      case other => Json.fromString(other.toString)

  private def readRelationship(
      json: Json
  ): Either[RealtimeEventRejection, SourceTripRelationship] =
    if json.isString then
      string(json).flatMap {
        case "Scheduled"   => Right(SourceTripRelationship.Scheduled)
        case "Unscheduled" => Right(SourceTripRelationship.Unscheduled)
        case "New"         => Right(SourceTripRelationship.New)
        case "Added"       => Right(SourceTripRelationship.Added)
        case "Replacement" => Right(SourceTripRelationship.Replacement)
        case "Duplicated"  => Right(SourceTripRelationship.Duplicated)
        case "Canceled"    => Right(SourceTripRelationship.Canceled)
        case "Deleted"     => Right(SourceTripRelationship.Deleted)
        case _             => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- optionString(field(obj, "sourceCode"))
        result <-
          if kind == "Unknown" then Right(SourceTripRelationship.Unknown(code))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def geoPositionJson(value: GeoPosition): Json =
    Json.obj(
      "latitude" -> Json.fromDoubleOrNull(value.latitude.value),
      "longitude" -> Json.fromDoubleOrNull(value.longitude.value)
    )

  private def readGeoPosition(
      json: Json
  ): Either[RealtimeEventRejection, GeoPosition] =
    for
      obj <- exactObject(json, Set("latitude", "longitude"))
      latitude <- double(field(obj, "latitude"))
      longitude <- double(field(obj, "longitude"))
      result <- GeoPosition
        .from(latitude, longitude)
        .toEither
        .left
        .map(_ => RealtimeEventRejection.InvalidPayload)
    yield result

  private def double(json: Json): Either[RealtimeEventRejection, Double] =
    json.asNumber
      .map(_.toDouble)
      .filter(java.lang.Double.isFinite)
      .toRight(RealtimeEventRejection.InvalidPayload)

  private def optionDouble(
      json: Json
  ): Either[RealtimeEventRejection, Option[Double]] =
    optionValue(json)(double)

  private def positionEvidence(
      value: String
  ): Either[RealtimeEventRejection, PositionEvidence] =
    value match
      case "Observed"  => Right(PositionEvidence.Observed)
      case "Scheduled" => Right(PositionEvidence.Scheduled)
      case "Estimated" => Right(PositionEvidence.Estimated)
      case _           => Left(RealtimeEventRejection.InvalidPayload)

  private def occupancyJson(value: OccupancyStatus): Json =
    value match
      case OccupancyStatus.Unknown(code) =>
        Json.obj(
          "kind" -> Json.fromString("Unknown"),
          "sourceCode" -> optionStringJson(code)
        )
      case other => Json.fromString(other.toString)

  private def readOccupancy(
      json: Json
  ): Either[RealtimeEventRejection, OccupancyStatus] =
    if json.isString then
      string(json).flatMap {
        case "Empty"              => Right(OccupancyStatus.Empty)
        case "ManySeatsAvailable" => Right(OccupancyStatus.ManySeatsAvailable)
        case "FewSeatsAvailable"  => Right(OccupancyStatus.FewSeatsAvailable)
        case "StandingRoomOnly"   => Right(OccupancyStatus.StandingRoomOnly)
        case "CrushedStandingRoomOnly" =>
          Right(OccupancyStatus.CrushedStandingRoomOnly)
        case "Full"                   => Right(OccupancyStatus.Full)
        case "NotAcceptingPassengers" =>
          Right(OccupancyStatus.NotAcceptingPassengers)
        case _ => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- optionString(field(obj, "sourceCode"))
        result <-
          if kind == "Unknown" then Right(OccupancyStatus.Unknown(code))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def stopStatusJson(value: VehicleStopStatus): Json =
    value match
      case VehicleStopStatus.Unknown(code) =>
        Json.obj(
          "kind" -> Json.fromString("Unknown"),
          "sourceCode" -> Json.fromString(code)
        )
      case other => Json.fromString(other.toString)

  private def readStopStatus(
      json: Json
  ): Either[RealtimeEventRejection, VehicleStopStatus] =
    if json.isString then
      string(json).flatMap {
        case "Incoming"    => Right(VehicleStopStatus.Incoming)
        case "At"          => Right(VehicleStopStatus.At)
        case "InTransitTo" => Right(VehicleStopStatus.InTransitTo)
        case _             => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- stringField(obj, "sourceCode")
        result <-
          if kind == "Unknown" then Right(VehicleStopStatus.Unknown(code))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def stopTimeUpdateJson(
      value: StopTimeUpdate
  ): Either[RealtimeEventRejection, Json] =
    for
      arrival <- value.arrival.fold[Either[RealtimeEventRejection, Json]](
        Right(Json.Null)
      )(stopTimeEventJson)
      departure <- value.departure.fold[Either[RealtimeEventRejection, Json]](
        Right(Json.Null)
      )(stopTimeEventJson)
    yield Json.obj(
      "stop" -> sourceStopReferenceJson(value.stop),
      "kind" -> Json.fromString(value.kind.toString),
      "arrival" -> arrival,
      "departure" -> departure
    )

  private def readStopTimeUpdate(
      json: Json,
      tripReference: Option[TripReference]
  ): Either[RealtimeEventRejection, StopTimeUpdate] =
    for
      obj <- exactObject(json, Set("stop", "kind", "arrival", "departure"))
      stop <- readSourceStopReference(field(obj, "stop"))
      kind <- stringField(obj, "kind")
      result <- kind match
        case "NoData" =>
          if field(obj, "arrival").isNull && field(obj, "departure").isNull then
            domain(StopTimeUpdate.noData(stop))
          else Left(RealtimeEventRejection.InvalidPayload)
        case "Skipped" =>
          if field(obj, "arrival").isNull && field(obj, "departure").isNull then
            domain(StopTimeUpdate.skipped(stop))
          else Left(RealtimeEventRejection.InvalidPayload)
        case "Timed" =>
          for
            arrival <- optionValue(field(obj, "arrival"))(
              readStopTimeEvent(_, tripReference)
            )
            departure <- optionValue(field(obj, "departure"))(
              readStopTimeEvent(_, tripReference)
            )
            update <- domain(StopTimeUpdate.timed(stop, arrival, departure))
          yield update
        case _ => Left(RealtimeEventRejection.InvalidPayload)
    yield result

  private def sourceStopReferenceJson(value: SourceStopReference): Json =
    Json.obj(
      "stopId" -> value.stopId.fold(Json.Null)(stopIdJson),
      "sequence" -> value.sequence.fold(Json.Null)(sequence =>
        Json.fromLong(sequence.value)
      )
    )

  private def readSourceStopReference(
      json: Json
  ): Either[RealtimeEventRejection, SourceStopReference] =
    for
      obj <- exactObject(json, Set("stopId", "sequence"))
      stop <- optionValue(field(obj, "stopId"))(stopId)
      sequence <- optionLong(field(obj, "sequence")).flatMap(
        _.traverse(value => domain(StopSequence.from(value)))
      )
      result <- domain(SourceStopReference.from(stop, sequence))
    yield result

  private def stopTimeEventJson(
      value: StopTimeEvent
  ): Either[RealtimeEventRejection, Json] =
    value.prediction match
      case Some(TimePrediction.DelayFromSchedule(delay, scheduledOccurrence)) =>
        scheduledStopOccurrenceJson(scheduledOccurrence).map { occurrence =>
          Json.obj(
            "scheduledTime" -> optionInstantJson(value.scheduledTime),
            "prediction" -> Json.obj(
              "kind" -> Json.fromString("delay-from-schedule"),
              "seconds" -> Json.fromLong(delay.seconds),
              "occurrence" -> occurrence
            ),
            "uncertainty" -> value.uncertainty.fold(Json.Null)(uncertainty =>
              Json.fromLong(uncertainty.seconds)
            )
          )
        }
      case _ =>
        Right(
          Json.obj(
            "scheduledTime" -> optionInstantJson(value.scheduledTime),
            "prediction" -> value.prediction.fold(Json.Null)(
              timePredictionJson
            ),
            "uncertainty" -> value.uncertainty.fold(Json.Null)(uncertainty =>
              Json.fromLong(uncertainty.seconds)
            )
          )
        )

  private def readStopTimeEvent(
      json: Json,
      tripReference: Option[TripReference]
  ): Either[RealtimeEventRejection, StopTimeEvent] =
    for
      obj <- exactObject(
        json,
        Set("scheduledTime", "prediction", "uncertainty")
      )
      scheduled <- optionInstant(field(obj, "scheduledTime"))
      prediction <- optionValue(field(obj, "prediction"))(
        readTimePrediction(_, tripReference)
      )
      uncertainty <- optionLong(field(obj, "uncertainty")).flatMap(
        _.traverse(value => domain(PredictionUncertainty.fromSeconds(value)))
      )
      result <- domain(StopTimeEvent.from(scheduled, prediction, uncertainty))
    yield result

  private def timePredictionJson(value: TimePrediction): Json =
    value match
      case TimePrediction.Actual(instant) =>
        Json.obj(
          "kind" -> Json.fromString("actual"),
          "value" -> Json.fromString(instant.toString)
        )
      case TimePrediction.Estimated(instant) =>
        Json.obj(
          "kind" -> Json.fromString("estimated"),
          "value" -> Json.fromString(instant.toString)
        )
      case TimePrediction.UnresolvedDelay(delay) =>
        Json.obj(
          "kind" -> Json.fromString("unresolved-delay"),
          "seconds" -> Json.fromLong(delay.seconds)
        )
      case TimePrediction.DelayFromSchedule(delay, occurrence) =>
        Json.obj(
          "kind" -> Json.fromString("delay-from-schedule"),
          "seconds" -> Json.fromLong(delay.seconds),
          "occurrence" -> scheduledStopOccurrenceJson(occurrence).getOrElse(
            Json.Null
          )
        )

  private def readTimePrediction(
      json: Json,
      tripReference: Option[TripReference]
  ): Either[RealtimeEventRejection, TimePrediction] =
    for
      obj <- json.asObject.toRight(RealtimeEventRejection.InvalidPayload)
      kind <- stringField(obj, "kind")
      result <- kind match
        case "actual" | "estimated" =>
          for
            exact <- exactObject(json, Set("kind", "value"))
            value <- instant(field(exact, "value"))
          yield
            if kind == "actual" then TimePrediction.Actual(value)
            else TimePrediction.Estimated(value)
        case "unresolved-delay" =>
          for
            exact <- exactObject(json, Set("kind", "seconds"))
            seconds <- longValue(field(exact, "seconds"))
          yield TimePrediction.UnresolvedDelay(SignedDelay.fromSeconds(seconds))
        case "delay-from-schedule" =>
          for
            exact <- exactObject(json, Set("kind", "seconds", "occurrence"))
            seconds <- longValue(field(exact, "seconds"))
            reference <- tripReference.toRight(
              RealtimeEventRejection.InvalidPayload
            )
            occurrence <- readScheduledStopOccurrence(
              field(exact, "occurrence"),
              reference
            )
          yield TimePrediction.DelayFromSchedule(
            SignedDelay.fromSeconds(seconds),
            occurrence
          )
        case _ => Left(RealtimeEventRejection.InvalidPayload)
    yield result

  private def scheduledStopOccurrenceJson(
      value: ScheduledStopOccurrence
  ): Either[RealtimeEventRejection, Json] =
    Right(
      Json.obj(
        "tripInstance" -> tripInstanceKeyJson(value.tripInstance),
        "stopSequence" -> Json.fromLong(value.stopSequence.value),
        "stopId" -> stopIdJson(value.stopId),
        "eventKind" -> Json.fromString(value.eventKind.toString),
        "scheduleTimezone" -> Json.fromString(value.scheduleTimezone.getId),
        "scheduledAt" -> Json.fromString(value.scheduledAt.toString),
        "stopIdIsUnique" -> Json.fromBoolean(value.stopIdIsUniqueEvidence)
      )
    )

  private def readScheduledStopOccurrence(
      json: Json,
      reference: TripReference
  ): Either[RealtimeEventRejection, ScheduledStopOccurrence] =
    for
      obj <- exactObject(
        json,
        Set(
          "tripInstance",
          "stopSequence",
          "stopId",
          "eventKind",
          "scheduleTimezone",
          "scheduledAt",
          "stopIdIsUnique"
        )
      )
      key <- readTripInstanceKey(field(obj, "tripInstance"))
      sequence <- longValue(field(obj, "stopSequence")).flatMap(value =>
        domain(StopSequence.from(value))
      )
      stop <- stopId(field(obj, "stopId"))
      eventKind <- stringField(obj, "eventKind").flatMap {
        case "Arrival"   => Right(ScheduledEventKind.Arrival)
        case "Departure" => Right(ScheduledEventKind.Departure)
        case _           => Left(RealtimeEventRejection.InvalidPayload)
      }
      timezone <- stringField(obj, "scheduleTimezone").flatMap(readZone)
      scheduledAt <- instant(field(obj, "scheduledAt"))
      unique <- field(obj, "stopIdIsUnique").asBoolean.toRight(
        RealtimeEventRejection.Malformed
      )
      result <- domain(
        ScheduledStopOccurrence.fromEvidence(
          reference,
          key,
          sequence,
          stop,
          eventKind,
          timezone,
          scheduledAt,
          unique
        )
      )
    yield result

  private def periodJson(
      value: AlertActivePeriod
  ): Either[RealtimeEventRejection, Json] =
    Right(
      Json.obj(
        "start" -> optionInstantJson(value.start),
        "end" -> optionInstantJson(value.end)
      )
    )

  private def readPeriod(
      json: Json
  ): Either[RealtimeEventRejection, AlertActivePeriod] =
    for
      obj <- exactObject(json, Set("start", "end"))
      start <- optionInstant(field(obj, "start"))
      end <- optionInstant(field(obj, "end"))
      result <- domain(AlertActivePeriod.from(start, end))
    yield result

  private def localizedTextJson(
      value: LocalizedText
  ): Either[RealtimeEventRejection, Json] =
    Right(
      Json.obj(
        "language" -> optionStringJson(value.language),
        "value" -> Json.fromString(value.value)
      )
    )

  private def readLocalizedText(
      json: Json
  ): Either[RealtimeEventRejection, LocalizedText] =
    for
      obj <- exactObject(json, Set("language", "value"))
      language <- optionString(field(obj, "language"))
      value <- stringField(obj, "value")
      result <- domain(LocalizedText.from(language, value))
    yield result

  private def causeJson(value: AlertCause): Json =
    value match
      case AlertCause.Other(code) =>
        Json.obj(
          "kind" -> Json.fromString("Other"),
          "sourceCode" -> Json.fromString(code)
        )
      case other => Json.fromString(other.toString)

  private def readCause(
      json: Json
  ): Either[RealtimeEventRejection, AlertCause] =
    if json.isString then
      string(json).flatMap {
        case "NoService"         => Right(AlertCause.NoService)
        case "ReducedService"    => Right(AlertCause.ReducedService)
        case "SignificantDelays" => Right(AlertCause.SignificantDelays)
        case "Detour"            => Right(AlertCause.Detour)
        case "AdditionalService" => Right(AlertCause.AdditionalService)
        case "ModifiedService"   => Right(AlertCause.ModifiedService)
        case "Unknown"           => Right(AlertCause.Unknown)
        case _                   => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- stringField(obj, "sourceCode")
        result <-
          if kind == "Other" then Right(AlertCause.Other(code))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def effectJson(value: AlertEffect): Json =
    value match
      case AlertEffect.Other(code) =>
        Json.obj(
          "kind" -> Json.fromString("Other"),
          "sourceCode" -> Json.fromString(code)
        )
      case other => Json.fromString(other.toString)

  private def readEffect(
      json: Json
  ): Either[RealtimeEventRejection, AlertEffect] =
    if json.isString then
      string(json).flatMap {
        case "NoService"         => Right(AlertEffect.NoService)
        case "ReducedService"    => Right(AlertEffect.ReducedService)
        case "SignificantDelays" => Right(AlertEffect.SignificantDelays)
        case "Detour"            => Right(AlertEffect.Detour)
        case "AdditionalService" => Right(AlertEffect.AdditionalService)
        case "ModifiedService"   => Right(AlertEffect.ModifiedService)
        case "StopMoved"         => Right(AlertEffect.StopMoved)
        case "Unknown"           => Right(AlertEffect.Unknown)
        case _                   => Left(RealtimeEventRejection.InvalidPayload)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- stringField(obj, "sourceCode")
        result <-
          if kind == "Other" then Right(AlertEffect.Other(code))
          else Left(RealtimeEventRejection.InvalidPayload)
      yield result

  private def selectorJson(
      value: AlertSelector
  ): Either[RealtimeEventRejection, Json] =
    val targets = value.targets.map { target =>
      target match
        case AlertTarget.Network(network) =>
          Json.obj(
            "kind" -> Json.fromString("network"),
            "value" -> Json.fromString(network.value)
          )
        case AlertTarget.Agency(agency) =>
          Json.obj(
            "kind" -> Json.fromString("agency"),
            "value" -> agencyIdJson(agency)
          )
        case AlertTarget.Route(route) =>
          Json.obj(
            "kind" -> Json.fromString("route"),
            "value" -> routeIdJson(route)
          )
        case AlertTarget.Trip(trip) =>
          Json.obj(
            "kind" -> Json.fromString("trip"),
            "value" -> tripReferenceJson(trip)
          )
        case AlertTarget.Stop(stop) =>
          Json.obj(
            "kind" -> Json.fromString("stop"),
            "value" -> stopIdJson(stop)
          )
    }
    Right(Json.obj("targets" -> Json.fromValues(targets)))

  private def readSelectorVector(
      json: Json
  ): Either[RealtimeEventRejection, Vector[AlertSelector]] =
    array(json).flatMap(_.traverse { rawSelector =>
      for
        obj <- exactObject(rawSelector, Set("targets"))
        targetJson <- array(field(obj, "targets"), 128)
        targets <- targetJson.traverse(readAlertTarget)
        result <- domain(AlertSelector.from(targets))
      yield result
    })

  private def readAlertTarget(
      json: Json
  ): Either[RealtimeEventRejection, AlertTarget] =
    for
      obj <- exactObject(json, Set("kind", "value"))
      kind <- stringField(obj, "kind")
      target <- kind match
        case "network" =>
          string(field(obj, "value"))
            .flatMap(value => domain(NetworkId.from(value)))
            .map(AlertTarget.Network(_))
        case "agency" =>
          agencyId(field(obj, "value")).map(AlertTarget.Agency(_))
        case "route" => routeId(field(obj, "value")).map(AlertTarget.Route(_))
        case "trip"  =>
          readTripReference(field(obj, "value")).map(AlertTarget.Trip(_))
        case "stop" => stopId(field(obj, "value")).map(AlertTarget.Stop(_))
        case _      => Left(RealtimeEventRejection.InvalidPayload)
    yield target

  private def readSelectors(
      json: Json
  ): Either[RealtimeEventRejection, Option[Vector[AlertSelector]]] =
    if json.isNull then Right(None) else readSelectorVector(json).map(Some(_))

  def exactObject(
      json: Json,
      keys: Set[String]
  ): Either[RealtimeEventRejection, JsonObject] =
    json.asObject match
      case Some(obj) if obj.size <= 64 && obj.keys.toSet == keys => Right(obj)
      case _ => Left(RealtimeEventRejection.Malformed)

  def field(obj: JsonObject, key: String): Json =
    obj(key).getOrElse(Json.Null)

  def stringField(
      obj: JsonObject,
      key: String
  ): Either[RealtimeEventRejection, String] = string(field(obj, key))

  def intField(
      obj: JsonObject,
      key: String
  ): Either[RealtimeEventRejection, Int] =
    field(obj, key).asNumber
      .flatMap(_.toInt)
      .toRight(RealtimeEventRejection.Malformed)

  def string(json: Json): Either[RealtimeEventRejection, String] =
    json.asString
      .filter(_.length <= MaxStringLength)
      .toRight(RealtimeEventRejection.Malformed)

  def optionString(
      json: Json
  ): Either[RealtimeEventRejection, Option[String]] =
    if json.isNull then Right(None) else string(json).map(Some(_))

  def instant(
      json: Json
  ): Either[RealtimeEventRejection, Instant] =
    string(json).flatMap(value =>
      try Right(Instant.parse(value))
      catch
        case _: java.time.DateTimeException =>
          Left(RealtimeEventRejection.InvalidPayload)
    )

  def optionInstant(
      json: Json
  ): Either[RealtimeEventRejection, Option[Instant]] =
    if json.isNull then Right(None) else instant(json).map(Some(_))

  def optionMode(
      json: Json
  ): Either[RealtimeEventRejection, Option[SnapshotUpdateMode]] =
    if json.isNull then Right(None)
    else string(json).flatMap(snapshotMode).map(Some(_))

  def optionCompleteness(
      json: Json
  ): Either[RealtimeEventRejection, Option[SnapshotCompleteness]] =
    if json.isNull then Right(None)
    else string(json).flatMap(snapshotCompleteness).map(Some(_))

  def optionDiagnostics(
      json: Json
  ): Either[RealtimeEventRejection, Option[SnapshotDiagnostics]] =
    if json.isNull then Right(None)
    else readDiagnostics(json).map(Some(_))

  private def optionModeValue(
      json: Json
  ): Either[RealtimeEventRejection, Option[TransportMode]] =
    if json.isNull then Right(None)
    else readTransportMode(json).map(Some(_))

  private def datasetIdJson(id: DatasetId): Json =
    Json.obj(
      "providerId" -> Json.fromString(id.providerId.value),
      "value" -> Json.fromString(id.value)
    )

  private def optionStringJson(value: Option[String]): Json =
    value.fold(Json.Null)(Json.fromString)

  private def optionLongJson(value: Option[Long]): Json =
    value.fold(Json.Null)(Json.fromLong)

  private def providerId(
      json: Json
  ): Either[RealtimeEventRejection, ProviderId] =
    string(json).flatMap(value => domain(ProviderId.from(value)))

  private def datasetId(json: Json): Either[RealtimeEventRejection, DatasetId] =
    for
      obj <- exactObject(json, Set("providerId", "value"))
      provider <- providerId(field(obj, "providerId"))
      value <- stringField(obj, "value")
      result <- domain(DatasetId.from(provider, value))
    yield result

  private def feedId(json: Json): Either[RealtimeEventRejection, FeedId] =
    for
      obj <- exactObject(json, Set("providerId", "value"))
      provider <- providerId(field(obj, "providerId"))
      value <- stringField(obj, "value")
      result <- domain(FeedId.from(provider, value))
    yield result

  private def feedEntityId(
      json: Json
  ): Either[RealtimeEventRejection, FeedEntityId] =
    for
      obj <- exactObject(json, Set("feedId", "value"))
      feed <- feedId(field(obj, "feedId"))
      value <- stringField(obj, "value")
      result <- domain(FeedEntityId.from(feed, value))
    yield result

  private def sourceNamespace(
      json: Json
  ): Either[RealtimeEventRejection, SourceNamespace] =
    for
      obj <- exactObject(json, Set("kind", "providerId", "value"))
      kind <- stringField(obj, "kind")
      provider <- providerId(field(obj, "providerId"))
      value <- stringField(obj, "value")
      result <- kind match
        case "dataset"            => domain(DatasetId.from(provider, value))
        case "identity-authority" =>
          domain(IdentityAuthorityId.from(provider, value))
        case _ => Left(RealtimeEventRejection.InvalidScope)
    yield result

  private def transitCapability(
      value: String
  ): Either[RealtimeEventRejection, TransitCapability] =
    value match
      case "VehiclePositions" => Right(TransitCapability.VehiclePositions)
      case "TripUpdates"      => Right(TransitCapability.TripUpdates)
      case "ServiceAlerts"    => Right(TransitCapability.ServiceAlerts)
      case _                  => Left(RealtimeEventRejection.InvalidScope)

  private def admissionPurpose(
      value: String
  ): Either[RealtimeEventRejection, AdmissionPurpose] =
    value match
      case "Production"           => Right(AdmissionPurpose.Production)
      case "ControlledValidation" =>
        Right(AdmissionPurpose.ControlledValidation)
      case _ => Left(RealtimeEventRejection.InvalidScope)

  private def modeJson(value: TransportMode): Json =
    value match
      case TransportMode.Other(code) =>
        tagged("Other", "sourceCode" -> Json.fromString(code))
      case TransportMode.Unknown => Json.fromString("Unknown")
      case other                 => Json.fromString(other.toString)

  private def readTransportMode(
      json: Json
  ): Either[RealtimeEventRejection, TransportMode] =
    if json.isString then
      string(json).flatMap {
        case "Tram"       => Right(TransportMode.Tram)
        case "Metro"      => Right(TransportMode.Metro)
        case "Rail"       => Right(TransportMode.Rail)
        case "Bus"        => Right(TransportMode.Bus)
        case "Ferry"      => Right(TransportMode.Ferry)
        case "CableCar"   => Right(TransportMode.CableCar)
        case "Gondola"    => Right(TransportMode.Gondola)
        case "Funicular"  => Right(TransportMode.Funicular)
        case "Trolleybus" => Right(TransportMode.Trolleybus)
        case "Unknown"    => Right(TransportMode.Unknown)
        case _            => Left(RealtimeEventRejection.InvalidScope)
      }
    else
      for
        obj <- exactObject(json, Set("kind", "sourceCode"))
        kind <- stringField(obj, "kind")
        code <- stringField(obj, "sourceCode")
        result <-
          if kind == "Other" then Right(TransportMode.Other(code))
          else Left(RealtimeEventRejection.InvalidScope)
      yield result

  private def tagged(kind: String, fields: (String, Json)*): Json =
    Json.obj(("kind" -> Json.fromString(kind)) +: fields*)

  private def snapshotMode(
      value: String
  ): Either[RealtimeEventRejection, SnapshotUpdateMode] =
    value match
      case "Full"  => Right(SnapshotUpdateMode.Full)
      case "Delta" => Right(SnapshotUpdateMode.Delta)
      case _       => Left(RealtimeEventRejection.InvalidPayload)

  private def snapshotCompleteness(
      value: String
  ): Either[RealtimeEventRejection, SnapshotCompleteness] =
    value match
      case "Complete" => Right(SnapshotCompleteness.Complete)
      case "Partial"  => Right(SnapshotCompleteness.Partial)
      case _          => Left(RealtimeEventRejection.InvalidPayload)

  private def readDiagnostics(
      json: Json
  ): Either[RealtimeEventRejection, SnapshotDiagnostics] =
    for
      obj <- exactObject(
        json,
        Set("rejectedRecordCount", "omittedRecordCount", "categories")
      )
      rejected <- optionLong(field(obj, "rejectedRecordCount"))
      omitted <- optionLong(field(obj, "omittedRecordCount"))
      categoriesJson <- array(field(obj, "categories"), 4)
      categories <- categoriesJson.traverse(value =>
        string(value).flatMap(snapshotDiagnosticCategory)
      )
      _ <- Either.cond(
        categories.distinct.size == categories.size,
        (),
        RealtimeEventRejection.InvalidPayload
      )
      result <- domain(
        SnapshotDiagnostics.from(rejected, omitted, categories.toSet)
      )
    yield result

  private def snapshotDiagnosticCategory(
      value: String
  ): Either[RealtimeEventRejection, SnapshotDiagnosticCategory] =
    value match
      case "IncompleteCoverage" =>
        Right(SnapshotDiagnosticCategory.IncompleteCoverage)
      case "MalformedRecords" =>
        Right(SnapshotDiagnosticCategory.MalformedRecords)
      case "UnauthorizedReferences" =>
        Right(SnapshotDiagnosticCategory.UnauthorizedReferences)
      case "UnsupportedSourceValues" =>
        Right(SnapshotDiagnosticCategory.UnsupportedSourceValues)
      case _ => Left(RealtimeEventRejection.InvalidPayload)

  private def optionLong(
      json: Json
  ): Either[RealtimeEventRejection, Option[Long]] =
    if json.isNull then Right(None)
    else
      json.asNumber
        .flatMap(_.toLong)
        .toRight(RealtimeEventRejection.Malformed)
        .map(Some(_))

  private def array(
      json: Json,
      maxSize: Int = MaxArrayLength
  ): Either[RealtimeEventRejection, Vector[Json]] =
    json.asArray match
      case Some(values) if values.size <= maxSize => Right(values.toVector)
      case _ => Left(RealtimeEventRejection.Malformed)

  private def domain[A](
      value: Either[DomainError, A]
  ): Either[RealtimeEventRejection, A] =
    value.left.map(_ => RealtimeEventRejection.InvalidPayload)

  private def optionValue[A](json: Json)(
      read: Json => Either[RealtimeEventRejection, A]
  ): Either[RealtimeEventRejection, Option[A]] =
    if json.isNull then Right(None) else read(json).map(Some(_))
