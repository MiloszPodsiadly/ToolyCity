package toolycity.gtfs

import cats.effect.{Deferred, IO, Resource}
import cats.effect.Ref
import com.google.protobuf.CodedOutputStream
import com.google.transit.realtime.GtfsRealtime
import fs2.Stream
import java.io.ByteArrayOutputStream
import java.time.Instant
import munit.CatsEffectSuite
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import toolycity.domain.*
import toolycity.provider.*

final class GtfsRealtimeParserSuite extends CatsEffectSuite:
  private val providerId = right(ProviderId.from("gtfs-realtime-fixture"))
  private val datasetId = right(DatasetId.from(providerId, "schedule-main"))
  private val identityAuthority = right(
    IdentityAuthorityId.from(providerId, "vehicle-authority")
  )
  private val identityNamespace =
    SourceNamespace.forIdentityAuthority(identityAuthority)
  private val feedId = right(FeedId.from(providerId, "combined-realtime"))
  private val receivedAt = Instant.parse("2026-12-16T08:30:00Z")
  private val roleSet = Set(
    SourceReferenceRole.Agency,
    SourceReferenceRole.Alert,
    SourceReferenceRole.Direction,
    SourceReferenceRole.Route,
    SourceReferenceRole.Stop,
    SourceReferenceRole.Trip,
    SourceReferenceRole.Vehicle
  )

  private val staticFeedId = right(FeedId.from(providerId, "static-schedule"))
  private val staticNamespace = SourceNamespace.forDataset(datasetId)
  private val staticCapability = right(
    CapabilityDeclaration.from(
      TransitCapability.StaticSchedule,
      CapabilitySupport.Supported,
      DeclaredCoverage.ProviderWide,
      DeclaredCoverage.ProviderWide
    )
  )
  private val staticFeed = right(
    FeedDescriptor.from(
      staticFeedId,
      FeedKind.StaticSchedule,
      SourceFormat.GtfsSchedule,
      Vector(right(FeedIdentityScope.from(staticNamespace, Set(datasetId)))),
      Vector(staticCapability),
      FeedUpdateSemantics.NotApplicable
    )
  )
  private val staticMetadata = right(
    ProviderMetadata.from(
      providerId,
      Some("Synthetic static provider"),
      right(
        ProviderCoverage.from(
          DeclaredCoverage.ProviderWide,
          DeclaredCoverage.ProviderWide
        )
      ),
      Vector(
        right(
          DatasetDescriptor.from(
            datasetId,
            Some("Synthetic schedule"),
            SourceFormat.GtfsSchedule,
            None,
            Set.empty
          )
        )
      ),
      Vector(staticFeed),
      ProviderCertification.Proposed,
      ProviderOperationalState.NotMeasured
    )
  )
  private val staticRequest = right(
    ScheduleRequest.from(
      staticMetadata,
      staticFeedId,
      datasetId,
      staticNamespace,
      AdmissionPurpose.ControlledValidation
    )
  )
  private val staticVersion = right(
    ScheduleVersion.from(
      right(ScheduleVersionId.from(datasetId, "parser-capacity")),
      None,
      None,
      Some(receivedAt),
      None
    )
  )

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def unwrap(
      value: Either[GtfsParseFailure, GtfsRealtimeSnapshot]
  ): GtfsRealtimeSnapshot =
    value.fold(error => fail(error.diagnostic.toString), identity)

  private def feedScope(
      capability: TransitCapability,
      declaredRoles: Set[SourceReferenceRole] = roleSet,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None
  ): RealtimeFeedScope =
    val identityScope = right(
      FeedIdentityScope.from(identityNamespace, Set(datasetId), declaredRoles)
    )
    val datasetReferenceScope = right(
      FeedIdentityScope.from(
        SourceNamespace.forDataset(datasetId),
        Set(datasetId),
        declaredRoles
      )
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.CombinedRealtime,
        SourceFormat.GtfsRealtime,
        Vector(identityScope, datasetReferenceScope),
        Vector(
          right(
            CapabilityDeclaration.from(
              capability,
              CapabilitySupport.Supported,
              DeclaredCoverage.ProviderWide,
              DeclaredCoverage.ProviderWide
            )
          )
        ),
        FeedUpdateSemantics.FullOnly
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("Synthetic GTFS-RT provider"),
        right(
          ProviderCoverage.from(
            DeclaredCoverage.ProviderWide,
            DeclaredCoverage.ProviderWide
          )
        ),
        Vector(
          right(
            DatasetDescriptor.from(
              datasetId,
              Some("Synthetic schedule"),
              SourceFormat.GtfsSchedule,
              None,
              Set.empty
            )
          )
        ),
        Vector(feed),
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )
    right(
      RealtimeFeedScope.from(
        metadata,
        feedId,
        datasetId,
        identityNamespace,
        capability,
        region,
        network,
        mode,
        purpose = AdmissionPurpose.ControlledValidation
      )
    )

  private def request(
      capability: TransitCapability,
      declaredRoles: Set[SourceReferenceRole] = roleSet,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None
  ): RealtimeRequest =
    val scope = feedScope(capability, declaredRoles, region, network, mode)
    capability match
      case TransitCapability.VehiclePositions =>
        right(VehicleObservationsRequest.from(scope, receivedAt))
      case TransitCapability.TripUpdates =>
        right(TripUpdatesRequest.from(scope, receivedAt))
      case TransitCapability.ServiceAlerts =>
        right(ServiceAlertsRequest.from(scope, receivedAt))
      case TransitCapability.StopDepartures =>
        right(StopDeparturesRequest.from(scope, receivedAt))
      case other => fail(s"unsupported fixture capability: $other")

  private def input(
      capability: TransitCapability,
      bytes: Array[Byte],
      declaredRoles: Set[SourceReferenceRole] = roleSet,
      region: Option[RegionId] = None,
      network: Option[NetworkId] = None,
      mode: Option[TransportMode] = None
  ): GtfsRealtimeInput[IO] =
    GtfsRealtimeInput
      .from(
        request(capability, declaredRoles, region, network, mode),
        Resource.pure(Stream.emits[IO, Byte](bytes.toVector))
      )
      .fold(error => fail(error.toString), identity)

  private def trackedBlockedStream(
      opened: Deferred[IO, Unit],
      closed: Ref[IO, Int],
      active: Ref[IO, Int],
      peak: Ref[IO, Int]
  ): Resource[IO, Stream[IO, Byte]] =
    Resource.make(
      active
        .updateAndGet(_ + 1)
        .flatMap(current =>
          peak.update(previous => previous.max(current)) *>
            opened.complete(()).void.as(Stream.eval(IO.never[Byte]))
        )
    )(_ => active.update(_ - 1) *> closed.update(_ + 1))

  private def blockedStaticInput(
      opened: Deferred[IO, Unit],
      closed: Ref[IO, Int],
      active: Ref[IO, Int],
      peak: Ref[IO, Int]
  ): GtfsScheduleInput[IO] =
    val source = ReplayableZipInput
      .from[IO](() => trackedBlockedStream(opened, closed, active, peak))
      .fold(error => fail(error.toString), identity)
    GtfsScheduleInput
      .from(staticRequest, source)
      .fold(error => fail(error.toString), identity)

  private def blockedRealtimeInput(
      opened: Deferred[IO, Unit],
      closed: Ref[IO, Int],
      active: Ref[IO, Int],
      peak: Ref[IO, Int]
  ): GtfsRealtimeInput[IO] =
    GtfsRealtimeInput
      .from(
        request(TransitCapability.VehiclePositions),
        trackedBlockedStream(opened, closed, active, peak)
      )
      .fold(error => fail(error.toString), identity)

  private def feed(entities: GtfsRealtime.FeedEntity*): Array[Byte] =
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("2.0")
          .setIncrementality(
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
          )
          .setTimestamp(Instant.parse("2026-12-16T08:29:00Z").getEpochSecond)
          .setFeedVersion("schedule-v1")
      )
      .addAllEntity(entities.asJava)
      .build()
      .toByteArray

  private def wire(write: CodedOutputStream => Unit): Array[Byte] =
    val bytes = new ByteArrayOutputStream()
    val output = CodedOutputStream.newInstance(bytes)
    write(output)
    output.flush()
    bytes.toByteArray

  private def vehicleEntity(
      id: String,
      position: Option[GtfsRealtime.Position],
      stopId: Option[String] = None
  ): GtfsRealtime.FeedEntity =
    val builder = GtfsRealtime.VehiclePosition
      .newBuilder()
      .setVehicle(
        GtfsRealtime.VehicleDescriptor
          .newBuilder()
          .setId("vehicle-7")
          .setLabel("Line 7")
      )
      .setTimestamp(Instant.parse("2026-12-16T08:28:00Z").getEpochSecond)
    position.foreach(builder.setPosition)
    stopId.foreach(builder.setStopId)
    GtfsRealtime.FeedEntity
      .newBuilder()
      .setId(id)
      .setVehicle(builder)
      .build()

  test(
    "vehicle mapping preserves present zero values and a valid zero coordinate"
  ) {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(0.0f)
      .setLongitude(0.0f)
      .setSpeed(0.0f)
      .setBearing(0.0f)
      .build()
    val bytes = feed(vehicleEntity("entity-v1", Some(position), Some("stop-0")))

    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, bytes))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        val observation =
          admitted.upserts.head.value.asInstanceOf[PositionedVehicleObservation]
        assertEquals(admitted.completeness, SnapshotCompleteness.Complete)
        assertEquals(observation.position.latitude.value, 0.0)
        assertEquals(observation.position.longitude.value, 0.0)
        assertEquals(observation.speed.map(_.metresPerSecond), Some(0.0))
        assertEquals(observation.bearing.map(_.degrees), Some(0.0))
        assertEquals(
          observation.metadata.identity,
          ObservationIdentityEvidence.NoStableId
        )
        assertEquals(
          observation.metadata.observedAt,
          Some(Instant.parse("2026-12-16T08:28:00Z"))
        )
        assertEquals(
          snapshot.publishedAt,
          Some(Instant.parse("2026-12-16T08:29:00Z"))
        )
        assertEquals(
          snapshot.sourceScheduleVersionHint.map(_.value),
          Some("schedule-v1")
        )
      }
  }

  test(
    "positionless vehicle status remains positionless and missing fields stay absent"
  ) {
    val entity = vehicleEntity("entity-v2", None, Some("stop-2"))
    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, feed(entity)))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        val observation =
          admitted.upserts.head.value.asInstanceOf[PositionlessVehicleUpdate]
        assertEquals(observation.stopId.map(_.value), Some("stop-2"))
        assertEquals(observation.stopSequence, None)
        assertEquals(observation.stopStatus, None)
      }
  }

  test("supplementary vehicle fields preserve the GPS observation") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(52.0f)
      .setLongitude(21.0f)
      .setOdometer(1200.0)
      .build()
    val descriptor = GtfsRealtime.VehicleDescriptor
      .newBuilder()
      .setId("vehicle-extra")
      .setLabel("Line 7")
      .setLicensePlate("WX12345")
      .setWheelchairAccessible(
        GtfsRealtime.VehicleDescriptor.WheelchairAccessible.WHEELCHAIR_ACCESSIBLE
      )
      .build()
    val vehicle = GtfsRealtime.VehiclePosition
      .newBuilder()
      .setPosition(position)
      .setVehicle(descriptor)
      .setCongestionLevel(
        GtfsRealtime.VehiclePosition.CongestionLevel.CONGESTION
      )
      .setOccupancyPercentage(75)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-extra")
      .setVehicle(vehicle)
      .build()

    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, feed(entity)))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        val observation =
          admitted.upserts.head.value.asInstanceOf[PositionedVehicleObservation]
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(admitted.upserts.size, 1)
        assertEquals(observation.position.latitude.value, 52.0)
        assertEquals(observation.position.longitude.value, 21.0)
        assertEquals(observation.label.map(_.value), Some("Line 7"))
      }
  }

  test(
    "trip updates preserve negative unresolved delays and prefer absolute event time"
  ) {
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip-1")
      .setRouteId("route-1")
      .setStartDate("20261216")
      .build()
    val event = GtfsRealtime.TripUpdate.StopTimeEvent
      .newBuilder()
      .setDelay(-30)
      .setTime(Instant.parse("2026-12-16T08:33:00Z").getEpochSecond)
      .setUncertainty(0)
      .build()
    val stop = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopSequence(2)
      .setStopId("stop-2")
      .setArrival(event)
      .build()
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(trip)
      .setTimestamp(Instant.parse("2026-12-16T08:28:30Z").getEpochSecond)
      .addStopTimeUpdate(stop)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-t1")
      .setTripUpdate(update)
      .build()

    GtfsRealtimeParser
      .parse(input(TransitCapability.TripUpdates, feed(entity)))
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.TripUpdates].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
        val mapped = admitted.upserts.head.value
        assertEquals(
          mapped.calculatedAt,
          Some(Instant.parse("2026-12-16T08:28:30Z"))
        )
        assertEquals(mapped.relationship, SourceTripRelationship.Scheduled)
        assertEquals(
          mapped.tripReference.map(_.source.tripId.map(_.value)),
          Some(Some("trip-1"))
        )
        val arrival = mapped.stopUpdates.head.arrival.get
        assertEquals(arrival.uncertainty.map(_.seconds), Some(0L))
        assertEquals(
          arrival.prediction,
          Some(TimePrediction.Estimated(Instant.parse("2026-12-16T08:33:00Z")))
        )
      }
  }

  test(
    "trip updates keep signed delay unresolved when no absolute time is present"
  ) {
    val event =
      GtfsRealtime.TripUpdate.StopTimeEvent.newBuilder().setDelay(-45).build()
    val stop = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopSequence(1)
      .setDeparture(event)
      .build()
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-2"))
      .addStopTimeUpdate(stop)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-t2")
      .setTripUpdate(update)
      .build()

    GtfsRealtimeParser
      .parse(input(TransitCapability.TripUpdates, feed(entity)))
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.TripUpdates].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
        assertEquals(
          admitted.upserts.head.value.stopUpdates.head.departure.get.prediction,
          Some(TimePrediction.UnresolvedDelay(SignedDelay.fromSeconds(-45)))
        )
      }
  }

  test("trip-level delay is preserved separately without stop predictions") {
    val negative = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-delay"))
      .setDelay(-90)
      .build()
    val zero = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-zero"))
      .setDelay(0)
      .build()
    val stopDelay = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopSequence(1)
      .setDeparture(
        GtfsRealtime.TripUpdate.StopTimeEvent.newBuilder().setDelay(-30)
      )
      .build()
    val combined = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(
        GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-combined")
      )
      .setDelay(45)
      .setVehicle(
        GtfsRealtime.VehicleDescriptor
          .newBuilder()
          .setId("vehicle-trip-update")
          .setLicensePlate("WX54321")
      )
      .addStopTimeUpdate(stopDelay)
      .build()
    val bytes = feed(
      GtfsRealtime.FeedEntity
        .newBuilder()
        .setId("trip-delay-negative")
        .setTripUpdate(negative)
        .build(),
      GtfsRealtime.FeedEntity
        .newBuilder()
        .setId("trip-delay-zero")
        .setTripUpdate(zero)
        .build(),
      GtfsRealtime.FeedEntity
        .newBuilder()
        .setId("trip-delay-with-stop")
        .setTripUpdate(combined)
        .build()
    )

    GtfsRealtimeParser
      .parse(input(TransitCapability.TripUpdates, bytes))
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.TripUpdates].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
        assertEquals(
          admitted.upserts.map(_.value.tripDelay.map(_.seconds)),
          Vector(Some(-90L), Some(0L), Some(45L))
        )
        assertEquals(
          admitted.upserts.map(_.value.stopUpdates.size),
          Vector(0, 0, 1)
        )
        assertEquals(
          admitted.upserts(2).value.stopUpdates.head.departure.get.prediction,
          Some(TimePrediction.UnresolvedDelay(SignedDelay.fromSeconds(-30)))
        )
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
      }
  }

  test("alerts preserve role-specific translations and selector conjunctions") {
    val selector = GtfsRealtime.EntitySelector
      .newBuilder()
      .setAgencyId("agency-1")
      .setRouteId("route-1")
      .setStopId("stop-1")
      .build()
    val text = GtfsRealtime.TranslatedString
      .newBuilder()
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Objazd")
          .setLanguage("pl")
      )
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Detour")
          .setLanguage("en")
      )
      .build()
    val description = GtfsRealtime.TranslatedString
      .newBuilder()
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Objazd obowiązuje do odwołania")
          .setLanguage("pl")
      )
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("Detour remains in effect")
          .setLanguage("en")
      )
      .build()
    val ancillaryUrl = GtfsRealtime.TranslatedString
      .newBuilder()
      .addTranslation(
        GtfsRealtime.TranslatedString.Translation
          .newBuilder()
          .setText("https://example.test/alert")
      )
      .build()
    val alert = GtfsRealtime.Alert
      .newBuilder()
      .addActivePeriod(
        GtfsRealtime.TimeRange
          .newBuilder()
          .setStart(Instant.parse("2026-12-16T08:00:00Z").getEpochSecond)
      )
      .addActivePeriod(
        GtfsRealtime.TimeRange
          .newBuilder()
          .setStart(Instant.parse("2026-12-16T09:00:00Z").getEpochSecond)
          .setEnd(Instant.parse("2026-12-16T10:00:00Z").getEpochSecond)
      )
      .addInformedEntity(selector)
      .addInformedEntity(
        GtfsRealtime.EntitySelector
          .newBuilder()
          .setRouteId("route-2")
          .setStopId("stop-2")
      )
      .setEffect(GtfsRealtime.Alert.Effect.DETOUR)
      .setHeaderText(text)
      .setDescriptionText(description)
      .setUrl(ancillaryUrl)
      .setTtsHeaderText(text)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("entity-a1")
      .setAlert(alert)
      .build()

    GtfsRealtimeParser
      .parse(input(TransitCapability.ServiceAlerts, feed(entity)))
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.ServiceAlerts].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[ServiceAlert]]
        val mapped = admitted.upserts.head.value
        assertEquals(
          mapped.headerText.map(text => text.language -> text.value),
          Vector(Some("pl") -> "Objazd", Some("en") -> "Detour")
        )
        assertEquals(
          mapped.descriptionText.map(text => text.language -> text.value),
          Vector(
            Some("pl") -> "Objazd obowiązuje do odwołania",
            Some("en") -> "Detour remains in effect"
          )
        )
        assertEquals(mapped.text.size, 4)
        assertEquals(mapped.activePeriods.size, 2)
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(mapped.selectors.get.size, 2)
        val targets = mapped.selectors.get.head.targets
        assertEquals(targets.size, 3)
        assertEquals(mapped.selectors.get(1).targets.size, 2)
        assert(
          targets.contains(
            AlertTarget.Route(
              right(
                RouteId.from(SourceNamespace.forDataset(datasetId), "route-1")
              )
            )
          )
        )
        assert(
          targets.contains(
            AlertTarget.Stop(
              right(
                StopId.from(SourceNamespace.forDataset(datasetId), "stop-1")
              )
            )
          )
        )
        assertEquals(mapped.id, None)
      }
  }

  test(
    "successful empty full feed is complete while differential mode is rejected"
  ) {
    val empty = feed()
    val differentialHeader = GtfsRealtime.FeedHeader
      .newBuilder()
      .setGtfsRealtimeVersion("2.0")
      .setIncrementality(GtfsRealtime.FeedHeader.Incrementality.DIFFERENTIAL)
      .build()
    val differential = GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(differentialHeader)
      .build()
      .toByteArray

    for
      emptyResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, empty)
      )
      differentialResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, differential)
      )
    yield
      val snapshot = unwrap(emptyResult)
        .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
        .value
      val admitted = snapshot.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
      assertEquals(admitted.completeness, SnapshotCompleteness.Complete)
      assertEquals(admitted.upserts.size, 0)
      assertEquals(
        differentialResult.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.UnsupportedSemantics)
      )
  }

  test("wire preflight rejects excessive entities before generated decoding") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(1.0f)
      .setLongitude(2.0f)
      .build()
    val bytes = feed(
      vehicleEntity("first", Some(position)),
      vehicleEntity("second", Some(position))
    )
    val limits = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxRealtimeEntities = 1))
      .toOption
      .get
    var materialized = false
    val result = GtfsRealtimeWirePreflight.decode(bytes, limits) {
      materialized = true
      GtfsRealtime.FeedMessage.parseFrom(bytes)
    }
    assertEquals(result.left.toOption, Some(GtfsFailureCategory.LimitExceeded))
    assertEquals(materialized, false)
  }

  test("wire work budget bounds repeated unknown fields before decoding") {
    val bytes = wire { output =>
      output.writeInt32(19000, 1)
      output.writeInt32(19000, 2)
      output.writeInt32(19000, 3)
    }
    val limits = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxRealtimeWireItems = 2))
      .toOption
      .get
    var materialized = false
    val result = GtfsRealtimeWirePreflight.decode(bytes, limits) {
      materialized = true
      GtfsRealtime.FeedMessage.parseFrom(bytes)
    }
    assertEquals(result.left.toOption, Some(GtfsFailureCategory.LimitExceeded))
    assertEquals(materialized, false)
  }

  test("preflight rejects unknown lengths beyond remaining bytes") {
    val truncated = wire { output =>
      output.writeTag(19000, 2)
      output.writeUInt32NoTag(12)
      output.writeRawBytes(Array[Byte](1, 2, 3))
    }
    var materialized = false
    val result = GtfsRealtimeWirePreflight.decode(
      truncated,
      GtfsLimits.defaults
    ) {
      materialized = true
      GtfsRealtime.FeedMessage.parseFrom(truncated)
    }
    assertEquals(result.left.toOption, Some(GtfsFailureCategory.Malformed))
    assertEquals(materialized, false)
  }

  test("preflight bounds nested repetitions and message depth") {
    val alert = GtfsRealtime.Alert
      .newBuilder()
      .addInformedEntity(
        GtfsRealtime.EntitySelector.newBuilder().setRouteId("route-1")
      )
      .addInformedEntity(
        GtfsRealtime.EntitySelector.newBuilder().setRouteId("route-2")
      )
      .build()
    val alertEntity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("nested-alert")
      .setAlert(alert)
      .build()
    val repeatedLimits = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxRepeatedValues = 2))
      .toOption
      .get
    val repeatedResult = GtfsRealtimeParser.parse(
      input(TransitCapability.ServiceAlerts, feed(alertEntity)),
      repeatedLimits
    )

    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(1.0f)
      .setLongitude(2.0f)
      .build()
    val depthLimits = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxRealtimeNestingDepth = 2))
      .toOption
      .get
    val depthResult = GtfsRealtimeParser.parse(
      input(
        TransitCapability.VehiclePositions,
        feed(vehicleEntity("deep", Some(position)))
      ),
      depthLimits
    )

    for
      repeated <- repeatedResult
      depth <- depthResult
    yield
      assertEquals(
        repeated.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
      assertEquals(
        depth.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
  }

  test("GTFS-Realtime 2.0 requires explicit incrementality and timestamp") {
    def message(header: GtfsRealtime.FeedHeader): Array[Byte] =
      GtfsRealtime.FeedMessage
        .newBuilder()
        .setHeader(header)
        .build()
        .toByteArray

    val missingIncrementality = message(
      GtfsRealtime.FeedHeader
        .newBuilder()
        .setGtfsRealtimeVersion("2.0")
        .setTimestamp(Instant.parse("2026-12-16T08:29:00Z").getEpochSecond)
        .build()
    )
    val missingTimestamp = message(
      GtfsRealtime.FeedHeader
        .newBuilder()
        .setGtfsRealtimeVersion("2.0")
        .setIncrementality(GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET)
        .build()
    )
    val unknownIncrementality = wire { outer =>
      val header = wire { output =>
        output.writeString(1, "2.0")
        output.writeEnum(2, 99)
        output.writeInt64(
          3,
          Instant.parse("2026-12-16T08:29:00Z").getEpochSecond
        )
      }
      outer.writeByteArray(1, header)
    }

    for
      missingMode <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, missingIncrementality)
      )
      missingTime <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, missingTimestamp)
      )
      unknownMode <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, unknownIncrementality)
      )
    yield
      assertEquals(
        missingMode.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        missingTime.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        unknownMode.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.UnsupportedSemantics)
      )
  }

  test(
    "legacy missing timestamp remains Partial without receipt-time fallback"
  ) {
    val legacy = GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("1.0")
      )
      .build()
      .toByteArray
    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, legacy))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(snapshot.publishedAt, None)
        assertEquals(snapshot.receivedAt, receivedAt)
      }
  }

  test("FULL_DATASET rejects is_deleted presence even when false") {
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("explicit-false-delete")
      .setIsDeleted(false)
      .setVehicle(GtfsRealtime.VehiclePosition.newBuilder())
      .build()
    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, feed(entity)))
      .map(result =>
        assertEquals(
          result.left.toOption.map(_.diagnostic.category),
          Some(GtfsFailureCategory.Malformed)
        )
      )
  }

  test("mixed feeds are isolated to the authorized request capability") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(52.0f)
      .setLongitude(21.0f)
      .build()
    val tripUpdate = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-1"))
      .build()
    val tripEntity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("mixed-trip")
      .setTripUpdate(tripUpdate)
      .build()
    val mixed = feed(vehicleEntity("mixed-vehicle", Some(position)), tripEntity)

    for
      positions <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, mixed)
      )
      trips <- GtfsRealtimeParser.parse(
        input(TransitCapability.TripUpdates, mixed)
      )
    yield
      val vehicleSnapshot = unwrap(positions)
        .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
        .value
      val vehicleRecords = vehicleSnapshot.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
      val tripSnapshot =
        unwrap(trips).asInstanceOf[GtfsRealtimeSnapshot.TripUpdates].value
      val tripRecords = tripSnapshot.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
      assertEquals(vehicleRecords.upserts.size, 1)
      assertEquals(tripRecords.upserts.size, 1)
      assertEquals(vehicleRecords.completeness, SnapshotCompleteness.Complete)
      assertEquals(tripRecords.completeness, SnapshotCompleteness.Complete)
  }

  test("unfiltered realtime bytes cannot claim a narrowed authorized scope") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(52.0f)
      .setLongitude(21.0f)
      .build()
    val mixed = feed(
      vehicleEntity("bus-route", Some(position)),
      vehicleEntity("tram-route", Some(position))
    )
    val region = right(RegionId.from("warsaw"))
    val network = right(NetworkId.from("city-network"))

    for
      regionResult <- GtfsRealtimeParser.parse(
        input(
          TransitCapability.VehiclePositions,
          mixed,
          region = Some(region)
        )
      )
      networkResult <- GtfsRealtimeParser.parse(
        input(
          TransitCapability.VehiclePositions,
          mixed,
          network = Some(network)
        )
      )
      modeResult <- GtfsRealtimeParser.parse(
        input(
          TransitCapability.VehiclePositions,
          mixed,
          mode = Some(TransportMode.Bus)
        )
      )
    yield Vector(regionResult, networkResult, modeResult).foreach { result =>
      assertEquals(
        result.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.UnsupportedSemantics)
      )
    }
  }

  test("unproven schedule identifiers remain unresolved feed candidates") {
    val tripUpdate = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(
        GtfsRealtime.TripDescriptor.newBuilder().setTripId("trip-unauthorized")
      )
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("unauthorized-trip")
      .setTripUpdate(tripUpdate)
      .build()
    val roles = roleSet - SourceReferenceRole.Trip

    GtfsRealtimeParser
      .parse(input(TransitCapability.TripUpdates, feed(entity), roles))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.TripUpdates]
          .value
        val records = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
        val update = records.upserts.head.value
        val reference = update.tripReference.get
        assertEquals(records.completeness, SnapshotCompleteness.Partial)
        assertEquals(
          reference.status,
          TripReferenceStatus.Unresolved(
            TripResolutionReason.MissingScheduleEvidence
          )
        )
        assertEquals(
          reference.source.namespace,
          identityNamespace
        )
        assertEquals(
          reference.source.tripId.map(_.value),
          Some("trip-unauthorized")
        )
      }
  }

  test("duplicate feed entity IDs fail the envelope across entity kinds") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(1.0f)
      .setLongitude(2.0f)
      .build()
    val vehicle = vehicleEntity("same-id", Some(position))
    val alert = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("same-id")
      .setAlert(
        GtfsRealtime.Alert
          .newBuilder()
          .addInformedEntity(
            GtfsRealtime.EntitySelector.newBuilder().setRouteId("route-1")
          )
      )
      .build()

    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, feed(vehicle, alert)))
      .map(result =>
        assertEquals(
          result.left.toOption.map(_.diagnostic.category),
          Some(GtfsFailureCategory.Malformed)
        )
      )
  }

  test("out-of-range position is rejected with a partial snapshot") {
    val invalidPosition = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(91.0f)
      .setLongitude(10.0f)
      .build()
    val validPosition = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(52.0f)
      .setLongitude(21.0f)
      .build()
    GtfsRealtimeParser
      .parse(
        input(
          TransitCapability.VehiclePositions,
          feed(
            vehicleEntity("bad-position", Some(invalidPosition)),
            vehicleEntity("good-position", Some(validPosition))
          )
        )
      )
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(admitted.upserts.size, 1)
        assertEquals(admitted.diagnostics.get.rejectedRecordCount, Some(1L))
      }
  }

  test(
    "unknown occupancy enum value is preserved as unknown and makes the snapshot partial"
  ) {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(1.0f)
      .setLongitude(2.0f)
      .build()
    val raw = encodeUnknownOccupancyFeed(position, 99)
    GtfsRealtimeParser
      .parse(input(TransitCapability.VehiclePositions, raw))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.VehiclePositions]
          .value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[VehicleObservation]]
        val observation =
          admitted.upserts.head.value.asInstanceOf[PositionedVehicleObservation]
        assertEquals(
          observation.occupancy,
          Some(OccupancyStatus.Unknown(Some("GTFS_REALTIME_99")))
        )
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
      }
  }

  test("an alert without selectors is not broadened into a global alert") {
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("alert-without-selector")
      .setAlert(
        GtfsRealtime.Alert
          .newBuilder()
          .setHeaderText(
            GtfsRealtime.TranslatedString
              .newBuilder()
              .addTranslation(
                GtfsRealtime.TranslatedString.Translation
                  .newBuilder()
                  .setText("Service update")
              )
          )
          .setDescriptionText(
            GtfsRealtime.TranslatedString
              .newBuilder()
              .addTranslation(
                GtfsRealtime.TranslatedString.Translation
                  .newBuilder()
                  .setText("A clear description")
              )
          )
      )
      .build()
    GtfsRealtimeParser
      .parse(input(TransitCapability.ServiceAlerts, feed(entity)))
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.ServiceAlerts].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[ServiceAlert]]
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(admitted.upserts, Vector.empty)
      }
  }

  test(
    "alerts with missing text or unsupported selectors remain empty Partial"
  ) {
    def translated(value: String): GtfsRealtime.TranslatedString =
      GtfsRealtime.TranslatedString
        .newBuilder()
        .addTranslation(
          GtfsRealtime.TranslatedString.Translation.newBuilder().setText(value)
        )
        .build()
    val missingDescription = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("alert-missing-description")
      .setAlert(
        GtfsRealtime.Alert
          .newBuilder()
          .setHeaderText(translated("Header"))
          .addInformedEntity(
            GtfsRealtime.EntitySelector.newBuilder().setRouteId("route-1")
          )
      )
      .build()
    val unsupportedSelector = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("alert-unsupported-selector")
      .setAlert(
        GtfsRealtime.Alert
          .newBuilder()
          .setHeaderText(translated("Header"))
          .setDescriptionText(translated("Description"))
          .addInformedEntity(
            GtfsRealtime.EntitySelector.newBuilder().setRouteType(3)
          )
      )
      .build()

    GtfsRealtimeParser
      .parse(
        input(
          TransitCapability.ServiceAlerts,
          feed(missingDescription, unsupportedSelector)
        )
      )
      .map { result =>
        val snapshot =
          unwrap(result).asInstanceOf[GtfsRealtimeSnapshot.ServiceAlerts].value
        val admitted = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[ServiceAlert]]
        assertEquals(admitted.completeness, SnapshotCompleteness.Partial)
        assertEquals(admitted.upserts, Vector.empty)
        assertEquals(admitted.diagnostics.get.rejectedRecordCount, Some(2L))
      }
  }

  test("unproven alert selectors remain feed scoped and partial") {
    val alert = GtfsRealtime.Alert
      .newBuilder()
      .setHeaderText(
        GtfsRealtime.TranslatedString
          .newBuilder()
          .addTranslation(
            GtfsRealtime.TranslatedString.Translation
              .newBuilder()
              .setText("Header")
          )
      )
      .setDescriptionText(
        GtfsRealtime.TranslatedString
          .newBuilder()
          .addTranslation(
            GtfsRealtime.TranslatedString.Translation
              .newBuilder()
              .setText("Description")
          )
      )
      .addInformedEntity(
        GtfsRealtime.EntitySelector.newBuilder().setRouteId("route-1")
      )
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("alert-route-role")
      .setAlert(alert)
      .build()
    val roles = roleSet - SourceReferenceRole.Route

    GtfsRealtimeParser
      .parse(input(TransitCapability.ServiceAlerts, feed(entity), roles))
      .map { result =>
        val snapshot = unwrap(result)
          .asInstanceOf[GtfsRealtimeSnapshot.ServiceAlerts]
          .value
        val records = snapshot.result
          .asInstanceOf[AdmittedFeedSnapshotResult.Records[ServiceAlert]]
        val routeTarget =
          records.upserts.head.value.selectors.get.head.targets.head
        val route = routeTarget match
          case AlertTarget.Route(value) => value
          case other => fail(s"unexpected alert selector: $other")
        assertEquals(records.completeness, SnapshotCompleteness.Partial)
        assertEquals(route.namespace, identityNamespace)
        assertEquals(route.value, "route-1")
      }
  }

  test("malformed and oversized wire input return typed failures") {
    val smallLimits = GtfsLimits
      .create(
        GtfsLimits.DefaultValues.copy(maxRealtimeBytes = 32L)
      )
      .toOption
      .get
    val malformed = Array[Byte](0x0a, 0x05, 0x01)
    val large = Array.fill[Byte](33)(0)
    for
      malformedResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, malformed)
      )
      oversizedResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, large),
        smallLimits
      )
    yield
      assertEquals(
        malformedResult.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        oversizedResult.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
  }

  test("entity and string limits are checked before snapshot creation") {
    val position = GtfsRealtime.Position
      .newBuilder()
      .setLatitude(1.0f)
      .setLongitude(2.0f)
      .build()
    val bytes = feed(
      vehicleEntity("first", Some(position)),
      vehicleEntity("second", Some(position))
    )
    val entityLimits = GtfsLimits
      .create(
        GtfsLimits.DefaultValues.copy(maxRealtimeEntities = 1)
      )
      .toOption
      .get
    val stringLimits = GtfsLimits
      .create(
        GtfsLimits.DefaultValues.copy(maxStringBytes = 2)
      )
      .toOption
      .get
    for
      entityResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, bytes),
        entityLimits
      )
      stringResult <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, bytes),
        stringLimits
      )
    yield
      assertEquals(
        entityResult.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
      assertEquals(
        stringResult.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
  }

  test("deadline cancels input work and closes its Resource") {
    Ref.of[IO, Boolean](false).flatMap { closed =>
      val source = Resource.make(
        IO.pure(Stream.eval(IO.never[Byte]))
      )(_ => closed.set(true))
      val delayedInput = GtfsRealtimeInput
        .from(request(TransitCapability.VehiclePositions), source)
        .fold(error => fail(error.toString), identity)
      val limits = GtfsLimits
        .create(GtfsLimits.DefaultValues.copy(maxElapsed = 20.millis))
        .toOption
        .get
      GtfsRealtimeParser.parse(delayedInput, limits).flatMap { result =>
        closed.get.map { wasClosed =>
          assertEquals(
            result.left.toOption.map(_.diagnostic.category),
            Some(GtfsFailureCategory.DeadlineExceeded)
          )
          assertEquals(wasClosed, true)
        }
      }
    }
  }

  test(
    "Static and Realtime share process capacity across configured limits"
  ) {
    val defaultWaitLimit = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxElapsed = 150.millis))
      .toOption
      .get
    val queuedCancellationLimit = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxElapsed = 30.minutes))
      .toOption
      .get
    val exclusiveLimit = GtfsLimits
      .create(
        GtfsLimits.DefaultValues.copy(
          maxElapsed = 5.seconds,
          maxConcurrentAcquisitions = 1
        )
      )
      .toOption
      .get

    for
      active <- Ref.of[IO, Int](0)
      peak <- Ref.of[IO, Int](0)
      closed <- Ref.of[IO, Int](0)
      staticOpened <- Deferred[IO, Unit]
      realtimeOpened <- Deferred[IO, Unit]
      thirdDefaultOpened <- Deferred[IO, Unit]
      thirdSingleOpened <- Deferred[IO, Unit]
      static <- IO.delay(
        blockedStaticInput(staticOpened, closed, active, peak)
      )
      staticAcquisition <- GtfsScheduleParser.acquisition(static, staticVersion)
      staticFiber <- staticAcquisition match
        case Left(error) =>
          IO.raiseError[Unit](new AssertionError(error.toString)).start
        case Right(value) => value.chunks.compile.drain.start
      _ <- staticOpened.get.timeout(5.seconds)
      realtimeFiber <- GtfsRealtimeParser
        .parse(
          blockedRealtimeInput(realtimeOpened, closed, active, peak)
        )
        .start
      _ <- realtimeOpened.get.timeout(5.seconds)
      activeAtCapacity <- active.get
      peakAtCapacity <- peak.get
      thirdQueuedOpened <- Deferred[IO, Unit]
      queuedWaitersBefore <- IO.delay(GtfsParserConcurrency.waitingCount)
      queuedFiber <- GtfsRealtimeParser
        .parse(
          blockedRealtimeInput(thirdQueuedOpened, closed, active, peak),
          queuedCancellationLimit
        )
        .start
      _ <- awaitCapacityWaiterAbove(queuedWaitersBefore)
      queuedWaiters <- IO.delay(GtfsParserConcurrency.waitingCount)
      _ <- queuedFiber.cancel.timeout(2.seconds)
      _ <- awaitCapacityWaitersAtMost(queuedWaitersBefore)
      thirdQueuedWasOpened <- thirdQueuedOpened.tryGet
      queuedAfterCancellation <- IO.delay(
        GtfsParserConcurrency.waitingCount
      )
      thirdDefault <- GtfsRealtimeParser.parse(
        blockedRealtimeInput(thirdDefaultOpened, closed, active, peak),
        defaultWaitLimit
      )
      thirdDefaultWasOpened <- thirdDefaultOpened.tryGet
      thirdSingle <- GtfsRealtimeParser.parse(
        blockedRealtimeInput(thirdSingleOpened, closed, active, peak),
        exclusiveLimit
      )
      thirdSingleWasOpened <- thirdSingleOpened.tryGet
      _ <- staticFiber.cancel
      _ <- realtimeFiber.cancel
      activeAfterCancellation <- active.get
      closesAfterCancellation <- closed.get
      exclusiveOpened <- Deferred[IO, Unit]
      exclusiveFiber <- GtfsRealtimeParser
        .parse(
          blockedRealtimeInput(exclusiveOpened, closed, active, peak),
          exclusiveLimit
        )
        .start
      _ <- exclusiveOpened.get.timeout(5.seconds)
      defaultDuringExclusiveOpened <- Deferred[IO, Unit]
      defaultDuringExclusive <- GtfsRealtimeParser.parse(
        blockedRealtimeInput(
          defaultDuringExclusiveOpened,
          closed,
          active,
          peak
        ),
        defaultWaitLimit
      )
      defaultDuringExclusiveWasOpened <- defaultDuringExclusiveOpened.tryGet
      _ <- exclusiveFiber.cancel
      activeAfterExclusiveCancellation <- active.get
      finalCloseCount <- closed.get
      recovered <- GtfsRealtimeParser.parse(
        input(TransitCapability.VehiclePositions, feed()),
        defaultWaitLimit
      )
    yield
      assertEquals(activeAtCapacity, 2)
      assertEquals(peakAtCapacity, 2)
      assert(queuedWaiters > queuedWaitersBefore)
      assertEquals(thirdQueuedWasOpened, None)
      assert(queuedAfterCancellation <= queuedWaitersBefore)
      assertEquals(
        thirdDefault.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.DeadlineExceeded)
      )
      assertEquals(thirdDefaultWasOpened, None)
      assertEquals(
        thirdSingle.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.DeadlineExceeded)
      )
      assertEquals(thirdSingleWasOpened, None)
      assertEquals(activeAfterCancellation, 0)
      assertEquals(closesAfterCancellation, 2)
      assertEquals(activeAfterExclusiveCancellation, 0)
      assertEquals(defaultDuringExclusiveWasOpened, None)
      assertEquals(
        defaultDuringExclusive.left.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.DeadlineExceeded)
      )
      assertEquals(finalCloseCount, 3)
      assert(recovered.isRight)
  }

  private def awaitCapacityWaiter: IO[Unit] =
    awaitCapacityWaiterAbove(0)

  private def awaitCapacityWaiterAbove(baseline: Int): IO[Unit] =
    def waitForWaiter: IO[Unit] = IO.defer {
      if GtfsParserConcurrency.waitingCount > baseline then IO.unit
      else IO.cede *> waitForWaiter
    }
    waitForWaiter.timeout(5.seconds)

  private def awaitCapacityWaitersAtMost(maximum: Int): IO[Unit] =
    def waitForQueue: IO[Unit] = IO.defer {
      if GtfsParserConcurrency.waitingCount <= maximum then IO.unit
      else IO.cede *> waitForQueue
    }
    waitForQueue.timeout(2.seconds)

  test("queued cancellation racing with permit release preserves capacity") {
    def handoff: IO[Unit] =
      for
        holderEntered <- Deferred[IO, Unit]
        releaseHolder <- Deferred[IO, Unit]
        holder <- GtfsParserConcurrency
          .permit[IO](1, 5.seconds)
          .use(_ => holderEntered.complete(()).void *> releaseHolder.get)
          .start
        _ <- holderEntered.get
        waiter <- GtfsParserConcurrency
          .permit[IO](1, 5.seconds)
          .use(_ => IO.never[Unit])
          .start
        _ <- awaitCapacityWaiter
        _ <- IO
          .both(waiter.cancel, releaseHolder.complete(()).void)
          .timeout(
            2.seconds
          )
        waiterOutcome <- waiter.join
        _ = assert(
          waiterOutcome match
            case cats.effect.Outcome.Canceled() => true
            case _                              => false
        )
        _ <- holder.join.timeout(2.seconds)
        _ <- GtfsParserConcurrency
          .permit[IO](1, 1.second)
          .use(_ => IO.unit)
      yield ()

    List.fill(10)(()).foldLeft(IO.unit)((result, _) => result *> handoff)
  }

  test(
    "stop departure requests cannot be inferred from GTFS-Realtime stop updates"
  ) {
    GtfsRealtimeParser
      .parse(input(TransitCapability.StopDepartures, feed()))
      .map(result =>
        assertEquals(
          result.left.toOption.map(_.diagnostic.category),
          Some(GtfsFailureCategory.UnsupportedSemantics)
        )
      )
  }

  private def encodeUnknownOccupancyFeed(
      position: GtfsRealtime.Position,
      occupancyCode: Int
  ): Array[Byte] =
    def message(write: CodedOutputStream => Unit): Array[Byte] =
      val bytes = new ByteArrayOutputStream()
      val output = CodedOutputStream.newInstance(bytes)
      write(output)
      output.flush()
      bytes.toByteArray

    val header = message { output =>
      output.writeString(1, "2.0")
      output.writeEnum(
        2,
        GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET.getNumber
      )
      output.writeInt64(3, Instant.parse("2026-12-16T08:29:00Z").getEpochSecond)
    }
    val positionBytes = message { output =>
      output.writeFloat(1, position.getLatitude)
      output.writeFloat(2, position.getLongitude)
    }
    val vehicle = message { output =>
      output.writeByteArray(2, positionBytes)
      output.writeEnum(9, occupancyCode)
    }
    val entity = message { output =>
      output.writeString(1, "unknown-occupancy")
      output.writeByteArray(4, vehicle)
    }
    message { output =>
      output.writeByteArray(1, header)
      output.writeByteArray(2, entity)
    }
