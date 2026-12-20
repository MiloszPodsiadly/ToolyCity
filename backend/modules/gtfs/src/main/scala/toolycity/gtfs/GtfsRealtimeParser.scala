package toolycity.gtfs

import cats.effect.Async
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.google.protobuf.{CodedInputStream, Message}
import com.google.transit.realtime.GtfsRealtime
import fs2.Stream
import java.time.{Instant, LocalDate}
import java.time.format.{DateTimeFormatter, ResolverStyle}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import toolycity.domain.*
import toolycity.provider.*

sealed trait GtfsRealtimeSnapshot

object GtfsRealtimeSnapshot:
  final case class VehiclePositions(
      value: FeedSnapshot[VehicleObservation]
  ) extends GtfsRealtimeSnapshot
  final case class TripUpdates(value: FeedSnapshot[TripUpdate])
      extends GtfsRealtimeSnapshot
  final case class ServiceAlerts(value: FeedSnapshot[ServiceAlert])
      extends GtfsRealtimeSnapshot

/** Decodes one bounded, finite GTFS-Realtime acquisition into an authorized
  * snapshot.
  */
object GtfsRealtimeParser:
  private val SupportedVersions = Set("1.0", "2.0")
  private val ServiceDateFormat = DateTimeFormatter
    .ofPattern("uuuuMMdd")
    .withResolverStyle(ResolverStyle.STRICT)

  private final case class Envelope(
      message: GtfsRealtime.FeedMessage,
      publishedAt: Option[Instant],
      scheduleVersionHint: Option[SourceReferenceValue],
      legacyIncompleteEvidence: Boolean
  )

  private final case class Mapped[+A](
      value: A,
      hasUnknownValues: Boolean = false
  )

  private final case class MappingError(category: GtfsFailureCategory)

  def parse[F[_]: Async](
      input: GtfsRealtimeInput[F],
      limits: GtfsLimits = GtfsLimits.defaults
  ): F[Either[GtfsParseFailure, GtfsRealtimeSnapshot]] =
    val F = summon[Async[F]]
    if input == null || limits == null then
      F.pure(Left(failure(GtfsFailureCategory.Malformed)))
    else
      val work = GtfsParserConcurrency
        .permit[F](limits.maxConcurrentAcquisitions, limits.maxElapsed)
        .use { _ =>
          input.bytes
            .use(stream => readBounded(stream, limits.maxRealtimeBytes))
            .attempt
            .flatMap {
              case Left(_) =>
                F.pure(Left(failure(GtfsFailureCategory.Malformed)))
              case Right(bytes)
                  if bytes.length.toLong > limits.maxRealtimeBytes =>
                F.pure(Left(failure(GtfsFailureCategory.LimitExceeded)))
              case Right(bytes) =>
                F.interruptibleMany(decode(bytes, limits)).flatMap {
                  case Left(error)     => F.pure(Left(error))
                  case Right(envelope) =>
                    F.interruptibleMany(mapAuthorizedInput(input, envelope))
                }
            }
        }
      work
        .handleError {
          case _: GtfsParserConcurrency.CapacityDeadlineExceeded =>
            Left(failure(GtfsFailureCategory.DeadlineExceeded))
          case _ => Left(failure(GtfsFailureCategory.Malformed))
        }
        .timeoutTo(
          limits.maxElapsed,
          F.pure(Left(failure(GtfsFailureCategory.DeadlineExceeded)))
        )

  private def readBounded[F[_]: Async](
      stream: Stream[F, Byte],
      maximum: Long
  ): F[Array[Byte]] =
    stream.take(maximum + 1L).compile.to(Array)

  private def decode(
      bytes: Array[Byte],
      limits: GtfsLimits
  ): Either[GtfsParseFailure, Envelope] =
    GtfsRealtimeWirePreflight
      .decode(bytes, limits) {
        val coded = CodedInputStream.newInstance(bytes)
        coded.setSizeLimit(bytes.length)
        coded.setRecursionLimit(limits.maxRealtimeNestingDepth)
        val decoded = GtfsRealtime.FeedMessage.parseFrom(coded)
        if !coded.isAtEnd then
          throw new IllegalArgumentException("trailing protobuf data")
        decoded
      }
      .left
      .map(failure)
      .flatMap { message =>
        val header = message.getHeader
        val version = header.getGtfsRealtimeVersion
        if !SupportedVersions.contains(version) then
          Left(failure(GtfsFailureCategory.UnsupportedSemantics))
        else if unknownEnumNumber(header, 2).nonEmpty then
          Left(failure(GtfsFailureCategory.UnsupportedSemantics))
        else if header.hasIncrementality &&
          header.getIncrementality.getNumber != 0
        then Left(failure(GtfsFailureCategory.UnsupportedSemantics))
        else if version == "2.0" &&
          (!header.hasIncrementality || !header.hasTimestamp)
        then Left(failure(GtfsFailureCategory.Malformed))
        else
          val legacyIncompleteEvidence = version == "1.0" &&
            (!header.hasIncrementality || !header.hasTimestamp)
          validateEnvelope(message).flatMap { _ =>
            val published =
              if header.hasTimestamp then
                unsignedInstant(header.getTimestamp)
                  .toRight(failure(GtfsFailureCategory.Malformed))
                  .map(Some(_))
              else Right(None)
            val versionHint =
              if header.hasFeedVersion then
                SourceReferenceValue
                  .from(header.getFeedVersion)
                  .left
                  .map(_ => failure(GtfsFailureCategory.Malformed))
                  .map(Some(_))
              else Right(None)
            for
              publishedAt <- published
              scheduleVersionHint <- versionHint
            yield Envelope(
              message,
              publishedAt,
              scheduleVersionHint,
              legacyIncompleteEvidence
            )
          }
      }

  private def validateEnvelope(
      message: GtfsRealtime.FeedMessage
  ): Either[GtfsParseFailure, Unit] =
    val ids = mutable.HashSet.empty[String]
    val structurallyValid = message.getEntityList.asScala.forall { entity =>
      val id = entity.getId
      val payloadCount = Vector(
        entity.hasTripUpdate,
        entity.hasVehicle,
        entity.hasAlert,
        entity.hasShape,
        entity.hasStop,
        entity.hasTripModifications
      ).count(identity)
      val unique = ids.add(id)
      unique && id.nonEmpty && payloadCount == 1 &&
      !entity.hasIsDeleted
    }
    if structurallyValid then Right(())
    else Left(failure(GtfsFailureCategory.Malformed))

  private def mapAuthorizedInput[F[_]](
      input: GtfsRealtimeInput[F],
      envelope: Envelope
  ): Either[GtfsParseFailure, GtfsRealtimeSnapshot] =
    val authorized = input.scope.sourceScope
    if !authorized.isEntireDeclaredCoverageSelection then
      Left(failure(GtfsFailureCategory.UnsupportedSemantics))
    else mapRequest(input, envelope)

  private def mapRequest[F[_]](
      input: GtfsRealtimeInput[F],
      envelope: Envelope
  ): Either[GtfsParseFailure, GtfsRealtimeSnapshot] =
    input.request match
      case request: VehicleObservationsRequest =>
        mapSnapshot(
          input.scope,
          envelope,
          request.receivedAt,
          TransitCapability.VehiclePositions,
          _.hasVehicle,
          entity =>
            mapVehicle(entity, input.scope, envelope, request.receivedAt)
        )((scope, result, published, received, hint) =>
          FeedSnapshot.vehiclePositions(
            scope,
            result,
            published,
            received,
            hint
          )
        ).map(GtfsRealtimeSnapshot.VehiclePositions.apply)
      case request: TripUpdatesRequest =>
        mapSnapshot(
          input.scope,
          envelope,
          request.receivedAt,
          TransitCapability.TripUpdates,
          _.hasTripUpdate,
          entity =>
            mapTripUpdate(entity, input.scope, envelope, request.receivedAt)
        )((scope, result, published, received, hint) =>
          FeedSnapshot.tripUpdates(scope, result, published, received, hint)
        ).map(GtfsRealtimeSnapshot.TripUpdates.apply)
      case request: ServiceAlertsRequest =>
        mapSnapshot(
          input.scope,
          envelope,
          request.receivedAt,
          TransitCapability.ServiceAlerts,
          _.hasAlert,
          entity => mapAlert(entity, input.scope, envelope, request.receivedAt)
        )((scope, result, published, received, hint) =>
          FeedSnapshot.serviceAlerts(scope, result, published, received, hint)
        ).map(GtfsRealtimeSnapshot.ServiceAlerts.apply)
      case _: StopDeparturesRequest =>
        Left(failure(GtfsFailureCategory.UnsupportedSemantics))

  private def mapSnapshot[A <: RealtimeCandidate, B](
      feedScope: RealtimeFeedScope,
      envelope: Envelope,
      receivedAt: Instant,
      capability: TransitCapability,
      isRelevant: GtfsRealtime.FeedEntity => Boolean,
      mapEntity: GtfsRealtime.FeedEntity => Either[MappingError, Mapped[A]]
  )(
      create: (
          FeedSnapshotScope,
          FeedSnapshotResult[A],
          Option[Instant],
          Instant,
          Option[SourceReferenceValue]
      ) => Either[DomainError, B]
  ): Either[GtfsParseFailure, B] =
    for
      scope <- FeedSnapshotScope
        .from(feedScope.sourceScope)
        .left
        .map(_ => failure(GtfsFailureCategory.InvalidReference))
      candidates = envelope.message.getEntityList.asScala.filter(isRelevant)
      mapped = candidates.map(entity => entity -> mapEntity(entity))
      accepted <- mapped.toVector.foldLeft(
        Right(Vector.empty[FeedRecord[A]]): Either[
          GtfsParseFailure,
          Vector[FeedRecord[A]]
        ]
      ) { case (acc, (entity, value)) =>
        acc.flatMap { records =>
          value match
            case Right(mappedValue) =>
              for
                entityId <- FeedEntityId
                  .from(feedScope.feedId, entity.getId)
                  .left
                  .map(_ => failure(GtfsFailureCategory.InvalidReference))
                key <- FeedEntityKey
                  .from(scope, entityId)
                  .left
                  .map(_ => failure(GtfsFailureCategory.InvalidReference))
                record <- FeedRecord
                  .from(Some(key), mappedValue.value)
                  .left
                  .map(_ => failure(GtfsFailureCategory.Malformed))
              yield records :+ record
            case Left(_) => Right(records)
        }
      }
      rejected = mapped.count(_._2.isLeft)
      rejectedCategories = mapped.collect {
        case (
              _,
              Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
            ) =>
          SnapshotDiagnosticCategory.UnsupportedSourceValues
        case (_, Left(MappingError(GtfsFailureCategory.InvalidReference))) =>
          SnapshotDiagnosticCategory.UnauthorizedReferences
        case (_, Left(_)) => SnapshotDiagnosticCategory.MalformedRecords
      }.toSet
      unknownValues = mapped.exists { case (_, result) =>
        result.toOption.exists(_.hasUnknownValues)
      }
      categories = rejectedCategories ++
        (if unknownValues then
           Set(SnapshotDiagnosticCategory.UnsupportedSourceValues)
         else Set.empty[SnapshotDiagnosticCategory])
      partial =
        rejected > 0 || unknownValues || envelope.legacyIncompleteEvidence
      diagnostics <-
        if partial then
          val partialCategories = categories ++
            (if envelope.legacyIncompleteEvidence then
               Set(SnapshotDiagnosticCategory.UnsupportedSourceValues)
             else Set.empty[SnapshotDiagnosticCategory])
          SnapshotDiagnostics
            .from(
              Option.when(rejected > 0)(rejected.toLong),
              None,
              partialCategories
            )
            .left
            .map(_ => failure(GtfsFailureCategory.Malformed))
            .map(Some(_))
        else Right(None)
      result <- FeedSnapshotResult
        .records(
          SnapshotUpdateMode.Full,
          if partial then SnapshotCompleteness.Partial
          else SnapshotCompleteness.Complete,
          accepted,
          diagnostics = diagnostics
        )
        .left
        .map(_ => failure(GtfsFailureCategory.Malformed))
      snapshot <- create(
        scope,
        result,
        envelope.publishedAt,
        receivedAt,
        envelope.scheduleVersionHint
      ).swap.map(_ => failure(GtfsFailureCategory.InvalidReference)).swap
    yield snapshot

  private def mapVehicle(
      entity: GtfsRealtime.FeedEntity,
      scope: RealtimeFeedScope,
      envelope: Envelope,
      receivedAt: Instant
  ): Either[MappingError, Mapped[VehicleObservation]] =
    val vehicle = entity.getVehicle
    val (tripNamespace, tripReferenceUnverified) = candidateNamespace(
      scope,
      Set(
        SourceReferenceRole.Trip,
        SourceReferenceRole.Route,
        SourceReferenceRole.Direction
      )
    )
    val (stopNamespace, stopReferenceUnverified) = candidateNamespace(
      scope,
      Set(SourceReferenceRole.Stop)
    )
    val identityNamespace = scope.identityNamespace
    val descriptor =
      if vehicle.hasVehicle then Some(vehicle.getVehicle) else None
    val supplementaryOmitted =
      vehicle.hasCongestionLevel || vehicle.hasOccupancyPercentage ||
        (vehicle.hasPosition && vehicle.getPosition.hasOdometer) ||
        vehicle.getMultiCarriageDetailsCount > 0 ||
        descriptor.exists(_.hasLicensePlate) ||
        descriptor.exists(_.hasWheelchairAccessible)
    for
      observedAt <- optionalInstant(
        vehicle.hasTimestamp,
        vehicle.getTimestamp
      )
      vehicleId <- traverseOption(
        descriptor.flatMap(value =>
          if value.hasId then Some(value.getId) else None
        )
      )(VehicleId.from(identityNamespace, _))
      label <- traverseOption(
        descriptor.flatMap(value =>
          if value.hasLabel then Some(value.getLabel) else None
        )
      )(SourceReferenceValue.from)
      tripResult <- optionalTripReference(
        if vehicle.hasTrip then Some(vehicle.getTrip) else None,
        tripNamespace,
        None
      )
      _ <- Either.cond(
        tripResult.reference.nonEmpty ||
          tripResult.relationship == SourceTripRelationship.Scheduled,
        (),
        MappingError(GtfsFailureCategory.UnsupportedSemantics)
      )
      stopId <- traverseOption(
        if vehicle.hasStopId then Some(vehicle.getStopId) else None
      )(
        StopId.from(stopNamespace, _)
      )
      stopSequence <- optionalUnsignedSequence(
        vehicle.hasCurrentStopSequence,
        vehicle.getCurrentStopSequence
      )
      stopStatus =
        if vehicle.hasCurrentStopSequence &&
          (vehicle.hasCurrentStatus || unknownEnumNumber(vehicle, 4).nonEmpty)
        then
          Some(
            stopStatusValue(
              unknownEnumNumber(vehicle, 4).getOrElse(
                vehicle.getCurrentStatus.getNumber
              )
            )
          )
        else None
      occupancy =
        if vehicle.hasOccupancyStatus || unknownEnumNumber(
            vehicle,
            9
          ).nonEmpty
        then
          Some(
            occupancyValue(
              unknownEnumNumber(vehicle, 9).getOrElse(
                vehicle.getOccupancyStatus.getNumber
              )
            )
          )
        else None
      metadata <- observationMetadata(
        scope,
        envelope.publishedAt,
        observedAt,
        receivedAt
      )
      observation <-
        if vehicle.hasPosition then
          val position = vehicle.getPosition
          for
            geo <- GeoPosition
              .from(
                position.getLatitude.toDouble,
                position.getLongitude.toDouble
              )
              .toEither
              .left
              .map(_ => MappingError(GtfsFailureCategory.Malformed))
            speed <- traverseMappedOption(
              if position.hasSpeed then Some(position.getSpeed.toDouble)
              else None
            )(value =>
              Speed
                .fromMetresPerSecond(value)
                .left
                .map(_ => MappingError(GtfsFailureCategory.Malformed))
            )
            bearing <- traverseMappedOption(
              if position.hasBearing then Some(position.getBearing.toDouble)
              else None
            )(value =>
              Bearing
                .from(value)
                .left
                .map(_ => MappingError(GtfsFailureCategory.Malformed))
            )
            value <- PositionedVehicleObservation
              .from(
                metadata,
                geo,
                PositionEvidence.Observed,
                vehicleId,
                tripResult.reference,
                label,
                None,
                speed,
                bearing,
                stopId,
                stopSequence,
                occupancy,
                stopStatus.map(_._1)
              )
              .left
              .map(_ => MappingError(GtfsFailureCategory.Malformed))
          yield value
        else if vehicleId.nonEmpty || tripResult.reference.nonEmpty || stopId.nonEmpty ||
          stopSequence.nonEmpty || occupancy.nonEmpty || stopStatus.nonEmpty
        then
          PositionlessVehicleUpdate
            .from(
              metadata,
              vehicleId,
              tripResult.reference,
              stopId,
              stopSequence,
              occupancy,
              stopStatus.map(_._1)
            )
            .left
            .map(_ => MappingError(GtfsFailureCategory.Malformed))
        else Left(MappingError(GtfsFailureCategory.Malformed))
    yield Mapped(
      observation,
      tripResult.unknown || supplementaryOmitted || stopStatus.exists(_._2) ||
        occupancy.exists(isUnknownOccupancy) ||
        (tripReferenceUnverified && vehicle.hasTrip) ||
        (stopReferenceUnverified && vehicle.hasStopId)
    )

  private def mapTripUpdate(
      entity: GtfsRealtime.FeedEntity,
      scope: RealtimeFeedScope,
      envelope: Envelope,
      receivedAt: Instant
  ): Either[MappingError, Mapped[TripUpdate]] =
    val update = entity.getTripUpdate
    val (tripNamespace, tripReferenceUnverified) = candidateNamespace(
      scope,
      Set(
        SourceReferenceRole.Trip,
        SourceReferenceRole.Route,
        SourceReferenceRole.Direction
      )
    )
    val (stopNamespace, stopReferenceUnverified) = candidateNamespace(
      scope,
      Set(SourceReferenceRole.Stop)
    )
    val vehicleDescriptor =
      if update.hasVehicle then Some(update.getVehicle) else None
    val vehicleSupplementaryOmitted = vehicleDescriptor.exists(value =>
      value.hasLabel || value.hasLicensePlate || value.hasWheelchairAccessible
    )
    for
      calculatedAt <- optionalInstant(
        update.hasTimestamp,
        update.getTimestamp
      )
      tripProperties =
        if update.hasTripProperties then Some(update.getTripProperties)
        else None
      tripReference <- optionalTripReference(
        Some(update.getTrip),
        tripNamespace,
        tripProperties
      )
      vehicleId <- optionalVehicleId(
        vehicleDescriptor,
        scope.identityNamespace
      )
      stopResults <- traverseVector(
        update.getStopTimeUpdateList.asScala.toVector
      ) { stop =>
        mapStopTimeUpdate(stop, stopNamespace, tripReference.relationship)
      }
      metadata <- observationMetadata(
        scope,
        envelope.publishedAt,
        None,
        receivedAt
      )
      result <- TripUpdate
        .from(
          metadata,
          tripReference.reference,
          vehicleId,
          stopResults.map(_._1),
          tripReference.relationship,
          calculatedAt,
          Option.when(update.hasDelay)(
            SignedDelay.fromSeconds(update.getDelay.toLong)
          )
        )
        .left
        .map(_ => MappingError(GtfsFailureCategory.Malformed))
    yield Mapped(
      result,
      tripReference.unknown || vehicleSupplementaryOmitted ||
        stopResults.exists(_._2) ||
        (tripReferenceUnverified && update.hasTrip) ||
        (stopReferenceUnverified && update.getStopTimeUpdateCount > 0)
    )

  private def mapStopTimeUpdate(
      value: GtfsRealtime.TripUpdate.StopTimeUpdate,
      namespace: SourceNamespace,
      tripRelationship: SourceTripRelationship
  ): Either[MappingError, (StopTimeUpdate, Boolean)] =
    val sequence =
      if value.hasStopSequence then
        StopSequence
          .from(Integer.toUnsignedLong(value.getStopSequence))
          .toOption
      else None
    val stopIdRaw = if value.hasStopId then Some(value.getStopId) else None
    for
      checkedSequence <-
        if value.hasStopSequence && sequence.isEmpty then
          Left(MappingError(GtfsFailureCategory.Malformed))
        else Right(sequence)
      stopId <- traverseOption(stopIdRaw)(StopId.from(namespace, _))
      sourceStop <- SourceStopReference
        .from(stopId, checkedSequence)
        .left
        .map(_ => MappingError(GtfsFailureCategory.Malformed))
      _ <- Either.cond(
        !value.hasStopTimeProperties && !value.hasDepartureOccupancyStatus,
        (),
        MappingError(GtfsFailureCategory.UnsupportedSemantics)
      )
      scheduleRelationship = unknownEnumNumber(value, 5).getOrElse(
        value.getScheduleRelationship.getNumber
      )
      _ <- Either.cond(
        scheduleRelationship != 3 || tripRelationship == SourceTripRelationship.Unscheduled,
        (),
        MappingError(GtfsFailureCategory.Malformed)
      )
      _ <- Either.cond(
        tripRelationship != SourceTripRelationship.Unscheduled || scheduleRelationship == 3,
        (),
        MappingError(GtfsFailureCategory.Malformed)
      )
      output <- scheduleRelationship match
        case 0 =>
          for
            arrival <-
              if value.hasArrival then
                mapStopTimeEvent(value.getArrival, tripRelationship).map(
                  Some(_)
                )
              else Right(None)
            departure <-
              if value.hasDeparture then
                mapStopTimeEvent(value.getDeparture, tripRelationship).map(
                  Some(_)
                )
              else Right(None)
            update <- StopTimeUpdate
              .timed(sourceStop, arrival.map(_._1), departure.map(_._1))
              .left
              .map(_ => MappingError(GtfsFailureCategory.Malformed))
          yield (update, arrival.exists(_._2) || departure.exists(_._2))
        case 1 if !value.hasArrival && !value.hasDeparture =>
          StopTimeUpdate
            .skipped(sourceStop)
            .left
            .map(_ => MappingError(GtfsFailureCategory.Malformed))
            .map(_ -> false)
        case 2 if !value.hasArrival && !value.hasDeparture =>
          StopTimeUpdate
            .noData(sourceStop)
            .left
            .map(_ => MappingError(GtfsFailureCategory.Malformed))
            .map(_ -> false)
        case 3 =>
          for
            arrival <-
              if value.hasArrival then
                mapStopTimeEvent(value.getArrival, tripRelationship).map(
                  Some(_)
                )
              else Right(None)
            departure <-
              if value.hasDeparture then
                mapStopTimeEvent(value.getDeparture, tripRelationship).map(
                  Some(_)
                )
              else Right(None)
            update <- StopTimeUpdate
              .timed(sourceStop, arrival.map(_._1), departure.map(_._1))
              .left
              .map(_ => MappingError(GtfsFailureCategory.Malformed))
          yield (update, arrival.exists(_._2) || departure.exists(_._2))
        case 1 | 2 => Left(MappingError(GtfsFailureCategory.Malformed))
        case _ => Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
    yield output

  private def mapStopTimeEvent(
      event: GtfsRealtime.TripUpdate.StopTimeEvent,
      relationship: SourceTripRelationship
  ): Either[MappingError, (StopTimeEvent, Boolean)] =
    val specialRelationship = relationship match
      case SourceTripRelationship.New | SourceTripRelationship.Replacement |
          SourceTripRelationship.Duplicated =>
        true
      case _ => false
    if event.hasScheduledTime && !specialRelationship then
      Left(MappingError(GtfsFailureCategory.Malformed))
    else
      for
        scheduled <- optionalSignedInstant(
          event.hasScheduledTime,
          event.getScheduledTime
        )
        absolute <- optionalSignedInstant(event.hasTime, event.getTime)
        uncertainty <-
          if event.hasUncertainty && (event.hasTime || event.hasDelay) then
            PredictionUncertainty
              .fromSeconds(event.getUncertainty.toLong)
              .left
              .map(_ => MappingError(GtfsFailureCategory.Malformed))
              .map(Some(_))
          else Right(None)
        prediction = absolute.map(TimePrediction.Estimated.apply).orElse {
          if !event.hasTime && event.hasDelay then
            Some(
              TimePrediction
                .UnresolvedDelay(SignedDelay.fromSeconds(event.getDelay.toLong))
            )
          else None
        }
        value <- StopTimeEvent
          .from(scheduled, prediction, uncertainty)
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
      yield (value, false)

  private def mapAlert(
      entity: GtfsRealtime.FeedEntity,
      scope: RealtimeFeedScope,
      envelope: Envelope,
      receivedAt: Instant
  ): Either[MappingError, Mapped[ServiceAlert]] =
    val alert = entity.getAlert
    if alert.getCommunicationPeriodCount > 0 || alert.getImpactPeriodCount > 0
    then Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
    else
      val supplementaryOmitted =
        alert.hasUrl || alert.hasTtsHeaderText || alert.hasTtsDescriptionText ||
          alert.hasImage || alert.hasImageAlternativeText ||
          alert.hasCauseDetail || alert.hasEffectDetail || alert.hasSeverityLevel
      val (namespace, referencesUnverified) = candidateNamespace(
        scope,
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Direction
        )
      )
      for
        activePeriods <- traverseVector(
          (0 until alert.getActivePeriodCount)
            .map(alert.getActivePeriod)
            .toVector
        )(mapActivePeriod)
        headerText <-
          if alert.hasHeaderText then mapTranslatedText(alert.getHeaderText)
          else Left(MappingError(GtfsFailureCategory.Malformed))
        descriptionText <-
          if alert.hasDescriptionText then
            mapTranslatedText(alert.getDescriptionText)
          else Left(MappingError(GtfsFailureCategory.Malformed))
        selectors <-
          if alert.getInformedEntityCount == 0 then
            Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
          else
            traverseVector(alert.getInformedEntityList.asScala.toVector)(
              mapSelector(_, namespace)
            )
        metadata <- observationMetadata(
          scope,
          envelope.publishedAt,
          None,
          receivedAt
        )
        result <- ServiceAlert
          .from(
            metadata,
            None,
            activePeriods,
            headerText ++ descriptionText,
            if alert.hasCause || unknownEnumNumber(alert, 6).nonEmpty then
              Some(
                alertCause(
                  unknownEnumNumber(alert, 6).getOrElse(
                    alert.getCause.getNumber
                  )
                )
              )
            else None,
            if alert.hasEffect || unknownEnumNumber(alert, 7).nonEmpty then
              Some(
                alertEffect(
                  unknownEnumNumber(alert, 7).getOrElse(
                    alert.getEffect.getNumber
                  )
                )
              )
            else None,
            Some(selectors.map(_._1)),
            headerText,
            descriptionText
          )
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
      yield Mapped(
        result,
        referencesUnverified || selectors.exists(_._2) ||
          supplementaryOmitted ||
          unknownEnumNumber(alert, 6).nonEmpty ||
          unknownEnumNumber(alert, 7).nonEmpty
      )

  private def mapSelector(
      selector: GtfsRealtime.EntitySelector,
      namespace: SourceNamespace
  ): Either[MappingError, (AlertSelector, Boolean)] =
    if selector.hasRouteType || selector.hasDirectionId then
      Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
    else
      for
        agency <- traverseOption(
          if selector.hasAgencyId then Some(selector.getAgencyId) else None
        )(
          AgencyId.from(namespace, _)
        )
        route <- traverseOption(
          if selector.hasRouteId then Some(selector.getRouteId) else None
        )(
          RouteId.from(namespace, _)
        )
        stop <- traverseOption(
          if selector.hasStopId then Some(selector.getStopId) else None
        )(
          StopId.from(namespace, _)
        )
        trip <- optionalTripReference(
          if selector.hasTrip then Some(selector.getTrip) else None,
          namespace,
          None
        )
        targets = agency.map(AlertTarget.Agency.apply).toVector ++
          route.map(AlertTarget.Route.apply).toVector ++
          stop.map(AlertTarget.Stop.apply).toVector ++
          trip.reference.map(AlertTarget.Trip.apply).toVector
        result <- AlertSelector
          .from(targets)
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
      yield (result, trip.unknown)

  private def candidateNamespace(
      scope: RealtimeFeedScope,
      roles: Set[SourceReferenceRole]
  ): (SourceNamespace, Boolean) =
    val datasetNamespace = SourceNamespace.forDataset(scope.datasetId)
    if roles.forall(scope.hasReferenceAuthority(datasetNamespace, _)) then
      datasetNamespace -> false
    else scope.identityNamespace -> true

  private def mapActivePeriod(
      range: GtfsRealtime.TimeRange
  ): Either[MappingError, AlertActivePeriod] =
    for
      start <- optionalInstant(range.hasStart, range.getStart)
      end <- optionalInstant(range.hasEnd, range.getEnd)
      period <- AlertActivePeriod
        .from(start, end)
        .left
        .map(_ => MappingError(GtfsFailureCategory.Malformed))
    yield period

  private def mapTranslatedText(
      value: GtfsRealtime.TranslatedString
  ): Either[MappingError, Vector[LocalizedText]] =
    if value.getTranslationCount == 0 then
      Left(MappingError(GtfsFailureCategory.Malformed))
    else
      traverseVector(value.getTranslationList.asScala.toVector) { translation =>
        LocalizedText
          .from(
            if translation.hasLanguage then Some(translation.getLanguage)
            else None,
            translation.getText
          )
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
      }

  private final case class TripReferenceMapping(
      reference: Option[TripReference],
      relationship: SourceTripRelationship,
      unknown: Boolean
  )

  private def optionalTripReference(
      descriptor: Option[GtfsRealtime.TripDescriptor],
      namespace: SourceNamespace,
      properties: Option[GtfsRealtime.TripUpdate.TripProperties]
  ): Either[MappingError, TripReferenceMapping] =
    descriptor match
      case None =>
        Right(
          TripReferenceMapping(None, SourceTripRelationship.Scheduled, false)
        )
      case Some(value) if value.hasModifiedTrip =>
        Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
      case Some(value) =>
        val relationshipCode = unknownEnumNumber(value, 4).getOrElse(
          value.getScheduleRelationship.getNumber
        )
        val (relationship, unknown) = tripRelationship(relationshipCode)
        val tripPropertiesForDuplicate = properties.filter(_ =>
          relationship == SourceTripRelationship.Duplicated
        )
        val omittedSupplementary = properties.exists(property =>
          property.hasShapeId || property.hasTripHeadsign ||
            property.hasTripShortName
        )
        if properties.exists(property =>
            relationship != SourceTripRelationship.Duplicated &&
              (property.hasTripId || property.hasStartDate || property.hasStartTime)
          )
        then Left(MappingError(GtfsFailureCategory.UnsupportedSemantics))
        else
          for
            tripId <- traverseOption(
              if value.hasTripId then Some(value.getTripId) else None
            )(
              TripId.from(namespace, _)
            )
            routeId <- traverseOption(
              if value.hasRouteId then Some(value.getRouteId) else None
            )(
              RouteId.from(namespace, _)
            )
            directionId <- traverseOption(if value.hasDirectionId then
              Some(java.lang.Integer.toUnsignedString(value.getDirectionId))
            else None)(DirectionId.from(namespace, _))
            serviceDate <- parseDate(value.hasStartDate, value.getStartDate)
            startTime <- parseTime(value.hasStartTime, value.getStartTime)
            newTripId <- traverseOption(
              tripPropertiesForDuplicate.flatMap(p =>
                if p.hasTripId then Some(p.getTripId) else None
              )
            )(TripId.from(namespace, _))
            newServiceDate <- parseDate(
              tripPropertiesForDuplicate.exists(_.hasStartDate),
              tripPropertiesForDuplicate.map(_.getStartDate).getOrElse("")
            )
            newStartTime <- parseTime(
              tripPropertiesForDuplicate.exists(_.hasStartTime),
              tripPropertiesForDuplicate.map(_.getStartTime).getOrElse("")
            )
            reference <-
              val hasHints =
                tripId.nonEmpty || routeId.nonEmpty || directionId.nonEmpty ||
                  serviceDate.nonEmpty || startTime.nonEmpty || newTripId.nonEmpty ||
                  newServiceDate.nonEmpty || newStartTime.nonEmpty
              if !hasHints then Right(None)
              else
                SourceTripReference
                  .from(
                    namespace,
                    tripId,
                    routeId,
                    None,
                    serviceDate,
                    startTime,
                    directionId,
                    None,
                    relationship,
                    newTripId,
                    newServiceDate,
                    newStartTime
                  )
                  .left
                  .map(_ => MappingError(GtfsFailureCategory.Malformed))
                  .flatMap { source =>
                    val reason = relationship match
                      case SourceTripRelationship.New |
                          SourceTripRelationship.Added |
                          SourceTripRelationship.Replacement |
                          SourceTripRelationship.Duplicated |
                          SourceTripRelationship.Canceled |
                          SourceTripRelationship.Deleted =>
                        TripResolutionReason.RelationshipRequiresResolution
                      case _ => TripResolutionReason.MissingScheduleEvidence
                    TripReference
                      .unresolved(source, reason)
                      .left
                      .map(_ => MappingError(GtfsFailureCategory.Malformed))
                      .map(Some(_))
                  }
          yield TripReferenceMapping(
            reference,
            relationship,
            unknown || omittedSupplementary
          )

  private def optionalVehicleId(
      descriptor: Option[GtfsRealtime.VehicleDescriptor],
      namespace: SourceNamespace
  ): Either[MappingError, Option[VehicleId]] =
    traverseOption(
      descriptor.flatMap(value =>
        if value.hasId then Some(value.getId) else None
      )
    )(VehicleId.from(namespace, _))

  private def observationMetadata(
      scope: RealtimeFeedScope,
      publishedAt: Option[Instant],
      observedAt: Option[Instant],
      receivedAt: Instant
  ): Either[MappingError, ObservationMetadata] =
    RealtimeSourceContext
      .from(scope.datasetId, scope.identityNamespace, scope.feedId)
      .left
      .map(_ => MappingError(GtfsFailureCategory.InvalidReference))
      .flatMap { source =>
        ObservationMetadata
          .from(
            source,
            ObservationIdentityEvidence.NoStableId,
            observedAt,
            None,
            publishedAt,
            receivedAt
          )
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
      }

  private def tripRelationship(value: Int): (SourceTripRelationship, Boolean) =
    value match
      case 0     => (SourceTripRelationship.Scheduled, false)
      case 1     => (SourceTripRelationship.Added, false)
      case 2     => (SourceTripRelationship.Unscheduled, false)
      case 3     => (SourceTripRelationship.Canceled, false)
      case 5     => (SourceTripRelationship.Replacement, false)
      case 6     => (SourceTripRelationship.Duplicated, false)
      case 7     => (SourceTripRelationship.Deleted, false)
      case 8     => (SourceTripRelationship.New, false)
      case other =>
        (SourceTripRelationship.Unknown(Some(s"GTFS_REALTIME_$other")), true)

  private def stopStatusValue(value: Int): (VehicleStopStatus, Boolean) =
    value match
      case 0     => (VehicleStopStatus.Incoming, false)
      case 1     => (VehicleStopStatus.At, false)
      case 2     => (VehicleStopStatus.InTransitTo, false)
      case other => (VehicleStopStatus.Unknown(s"GTFS_REALTIME_$other"), true)

  private def occupancyValue(value: Int): OccupancyStatus =
    value match
      case 0     => OccupancyStatus.Empty
      case 1     => OccupancyStatus.ManySeatsAvailable
      case 2     => OccupancyStatus.FewSeatsAvailable
      case 3     => OccupancyStatus.StandingRoomOnly
      case 4     => OccupancyStatus.CrushedStandingRoomOnly
      case 5     => OccupancyStatus.Full
      case 6     => OccupancyStatus.NotAcceptingPassengers
      case 7     => OccupancyStatus.Unknown(None)
      case other => OccupancyStatus.Unknown(Some(s"GTFS_REALTIME_$other"))

  private def isUnknownOccupancy(value: OccupancyStatus): Boolean =
    value match
      case OccupancyStatus.Unknown(None)    => false
      case OccupancyStatus.Unknown(Some(_)) => true
      case _                                => false

  private def alertCause(value: Int): AlertCause =
    value match
      case 1     => AlertCause.Unknown
      case 2     => AlertCause.Other("OTHER_CAUSE")
      case 3     => AlertCause.Other("TECHNICAL_PROBLEM")
      case 4     => AlertCause.Other("STRIKE")
      case 5     => AlertCause.Other("DEMONSTRATION")
      case 6     => AlertCause.Other("ACCIDENT")
      case 7     => AlertCause.Other("HOLIDAY")
      case 8     => AlertCause.Other("WEATHER")
      case 9     => AlertCause.Other("MAINTENANCE")
      case 10    => AlertCause.Other("CONSTRUCTION")
      case 11    => AlertCause.Other("POLICE_ACTIVITY")
      case 12    => AlertCause.Other("MEDICAL_EMERGENCY")
      case 13    => AlertCause.Other("SPECIAL_EVENT")
      case other => AlertCause.Other(s"GTFS_REALTIME_$other")

  private def alertEffect(value: Int): AlertEffect =
    value match
      case 1     => AlertEffect.NoService
      case 2     => AlertEffect.ReducedService
      case 3     => AlertEffect.SignificantDelays
      case 4     => AlertEffect.Detour
      case 5     => AlertEffect.AdditionalService
      case 6     => AlertEffect.ModifiedService
      case 7     => AlertEffect.Other("OTHER_EFFECT")
      case 8     => AlertEffect.Unknown
      case 9     => AlertEffect.StopMoved
      case 10    => AlertEffect.Other("NO_EFFECT")
      case 11    => AlertEffect.Other("ACCESSIBILITY_ISSUE")
      case other => AlertEffect.Other(s"GTFS_REALTIME_$other")

  private def optionalUnsignedSequence(
      present: Boolean,
      value: Int
  ): Either[MappingError, Option[StopSequence]] =
    if !present then Right(None)
    else
      StopSequence
        .from(Integer.toUnsignedLong(value))
        .left
        .map(_ => MappingError(GtfsFailureCategory.Malformed))
        .map(Some(_))

  private def optionalInstant(
      present: Boolean,
      value: Long
  ): Either[MappingError, Option[Instant]] =
    if !present then Right(None)
    else
      unsignedInstant(value) match
        case Some(instant) => Right(Some(instant))
        case None          => Left(MappingError(GtfsFailureCategory.Malformed))

  private def optionalSignedInstant(
      present: Boolean,
      value: Long
  ): Either[MappingError, Option[Instant]] =
    if !present then Right(None)
    else
      try Right(Some(Instant.ofEpochSecond(value)))
      catch
        case NonFatal(_) => Left(MappingError(GtfsFailureCategory.Malformed))

  private def unsignedInstant(value: Long): Option[Instant] =
    if value < 0 then None
    else
      try Some(Instant.ofEpochSecond(value))
      catch case NonFatal(_) => None

  private def parseDate(
      present: Boolean,
      value: String
  ): Either[MappingError, Option[ServiceDate]] =
    if !present then Right(None)
    else
      try
        val date = LocalDate.parse(value, ServiceDateFormat)
        ServiceDate
          .from(date)
          .left
          .map(_ => MappingError(GtfsFailureCategory.Malformed))
          .map(Some(_))
      catch
        case NonFatal(_) => Left(MappingError(GtfsFailureCategory.Malformed))

  private def parseTime(
      present: Boolean,
      value: String
  ): Either[MappingError, Option[ServiceTime]] =
    if !present then Right(None)
    else
      ServiceTime
        .parse(value)
        .left
        .map(_ => MappingError(GtfsFailureCategory.Malformed))
        .map(Some(_))

  private def traverseOption[A, B](
      value: Option[A]
  )(f: A => Either[DomainError, B]): Either[MappingError, Option[B]] =
    value
      .traverse(f)
      .left
      .map(_ => MappingError(GtfsFailureCategory.Malformed))

  private def traverseMappedOption[A, B](
      value: Option[A]
  )(f: A => Either[MappingError, B]): Either[MappingError, Option[B]] =
    value.traverse(f)

  private def traverseVector[A, B](
      values: Vector[A]
  )(f: A => Either[MappingError, B]): Either[MappingError, Vector[B]] =
    if values == null then Left(MappingError(GtfsFailureCategory.Malformed))
    else values.traverse(f)

  private def unknownEnumNumber(
      message: Message,
      fieldNumber: Int
  ): Option[Int] =
    val values = message.getUnknownFields.getField(fieldNumber).getVarintList
    if values.isEmpty then None else Some(values.get(values.size() - 1).toInt)

  private def failure(category: GtfsFailureCategory): GtfsParseFailure =
    GtfsParseFailure(GtfsDiagnostic(None, None, None, category))
