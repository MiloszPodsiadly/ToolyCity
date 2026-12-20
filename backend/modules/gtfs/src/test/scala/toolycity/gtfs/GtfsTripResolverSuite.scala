package toolycity.gtfs

import cats.effect.{Deferred, IO, Ref}
import cats.syntax.all.*
import java.time.{DayOfWeek, Instant, LocalDate, ZoneId}
import scala.concurrent.duration.*
import munit.CatsEffectSuite
import toolycity.domain.*
import toolycity.provider.*

final class GtfsTripResolverSuite extends CatsEffectSuite:
  private val zone = ZoneId.of("Europe/Warsaw")
  private val readTime = Instant.parse("2026-06-15T08:00:00Z")
  private val roles = Set(
    SourceReferenceRole.Agency,
    SourceReferenceRole.Alert,
    SourceReferenceRole.Direction,
    SourceReferenceRole.Route,
    SourceReferenceRole.Stop,
    SourceReferenceRole.Trip,
    SourceReferenceRole.Vehicle
  )

  private final case class ScheduleFixture(
      datasetId: DatasetId,
      version: ScheduleVersion,
      serviceDate: ServiceDate,
      trip: Trip,
      calendar: ServiceCalendar,
      routeId: RouteId,
      serviceId: ServiceId,
      stopIds: Vector[StopId]
  )

  private final case class RequestFixture(
      scope: FeedSnapshotScope,
      feedId: FeedId,
      identityNamespace: SourceNamespace
  )

  private final class FakeReader(
      calls: Ref[IO, Vector[String]],
      active: Map[(DatasetId, LocalDate), ScheduleVersionId],
      activatedOn: Map[ScheduleVersionId, LocalDate],
      versions: Map[ScheduleVersionId, ScheduleVersion],
      trips: Map[(ScheduleVersionId, TripId), Trip],
      calendars: Map[(ScheduleVersionId, ServiceId), ServiceCalendar],
      failReads: Boolean = false,
      selectionWait: IO[Unit] = IO.unit
  ) extends GtfsScheduleEvidenceReader[IO]:
    private def read[A](name: String, value: Option[A]): IO[Option[A]] =
      calls.update(_ :+ name) *>
        (if failReads then
           IO.raiseError(new IllegalStateException("read failed"))
         else IO.pure(value))

    override def versionSelections(
        datasetId: DatasetId,
        tripReferences: Vector[(LocalDate, TripId)],
        sourceVersionHint: Option[SourceReferenceValue],
        remaining: FiniteDuration
    ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
      calls.update(_ :+ "selection") *> selectionWait *> {
        if failReads then
          IO.raiseError(new IllegalStateException("read failed"))
        else
          IO.pure(
            tripReferences.map { case (serviceDate, tripId) =>
              val matches = sourceVersionHint.toVector.flatMap { hint =>
                versions.valuesIterator
                  .filter(version =>
                    version.datasetId == datasetId &&
                      version.sourceVersionLabel.contains(hint.value) &&
                      trips.contains((version.id, tripId)) &&
                      activatedOn
                        .get(version.id)
                        .exists(date => !date.isAfter(serviceDate)) &&
                      version.effectivePeriod.forall(period =>
                        !serviceDate.isBefore(period.start) &&
                          !serviceDate.isAfter(period.end)
                      )
                  )
                  .map(_.id)
                  .toVector
                  .distinct
                  .sortBy(_.value)
                  .take(2)
              }
              (serviceDate, tripId) -> ScheduleVersionSelection(
                active.get((datasetId, serviceDate)),
                matches
              )
            }.toMap
          )
      }

    override def findVersion(
        versionId: ScheduleVersionId,
        remaining: FiniteDuration
    ): IO[Option[ScheduleVersion]] = read("version", versions.get(versionId))

    override def findTrip(
        versionId: ScheduleVersionId,
        tripId: TripId,
        remaining: FiniteDuration
    ): IO[Option[Trip]] = read("trip", trips.get((versionId, tripId)))

    override def findCalendar(
        versionId: ScheduleVersionId,
        serviceId: ServiceId,
        remaining: FiniteDuration
    ): IO[Option[ServiceCalendar]] =
      read("calendar", calendars.get((versionId, serviceId)))

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)

  private def date(value: String): ServiceDate =
    right(ServiceDate.from(LocalDate.parse(value)))

  private def schedule(
      datasetId: DatasetId,
      versionLabel: String,
      serviceDate: ServiceDate,
      stopValues: Vector[String] = Vector("stop-a", "stop-b"),
      stopSeconds: Vector[Long] = Vector(21600L, 22500L),
      frequencies: Vector[FrequencyWindow] = Vector.empty,
      calendar: Option[ServiceCalendar] = None,
      versionKey: Option[String] = None
  ): ScheduleFixture =
    val namespace = SourceNamespace.forDataset(datasetId)
    val versionId = right(
      ScheduleVersionId.from(
        datasetId,
        s"version-${versionKey.getOrElse(versionLabel)}"
      )
    )
    val period = right(
      EffectivePeriod.from(
        LocalDate.parse("2026-01-01"),
        LocalDate.parse("2026-12-31")
      )
    )
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some(versionLabel),
        None,
        None,
        Some(period),
        Some(zone)
      )
    )
    val routeId = right(RouteId.from(namespace, "route"))
    val serviceId = right(ServiceId.from(namespace, "service"))
    val stopIds = stopValues.map(value => right(StopId.from(namespace, value)))
    val stopTimes = stopIds.zip(stopSeconds).zipWithIndex.map {
      case ((stopId, seconds), index) =>
        val serviceTime = right(ServiceTime.fromSeconds(seconds))
        right(
          StopTime.from(
            right(StopSequence.from(index.toLong + 1L)),
            stopId,
            Some(serviceTime),
            Some(serviceTime),
            Some(TimepointPrecision.Exact)
          )
        )
    }
    val trip = right(
      Trip.from(
        right(TripId.from(namespace, "shared-trip")),
        versionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        stopTimes,
        frequencies,
        Some(zone)
      )
    )
    val weekly = right(
      WeeklyService.from(
        serviceDate,
        serviceDate,
        Set(serviceDate.value.getDayOfWeek)
      )
    )
    val serviceCalendar = calendar.getOrElse(
      right(
        ServiceCalendar.from(versionId, serviceId, Some(weekly), Vector.empty)
      )
    )
    ScheduleFixture(
      datasetId,
      version,
      serviceDate,
      trip,
      serviceCalendar,
      routeId,
      serviceId,
      stopIds
    )

  private def sourceReference(
      fixture: ScheduleFixture,
      relationship: SourceTripRelationship = SourceTripRelationship.Scheduled,
      tripId: Option[TripId] = None,
      routeId: Option[RouteId] = None,
      serviceDate: Option[ServiceDate] = None,
      startTime: Option[ServiceTime] = None,
      missingTripId: Boolean = false,
      missingServiceDate: Boolean = false
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        SourceNamespace.forDataset(fixture.datasetId),
        if missingTripId then None else tripId.orElse(Some(fixture.trip.id)),
        routeId.orElse(Some(fixture.routeId)),
        None,
        if missingServiceDate then None
        else serviceDate.orElse(Some(fixture.serviceDate)),
        startTime,
        None,
        None,
        relationship
      )
    )
    right(
      TripReference.unresolved(
        source,
        TripResolutionReason.MissingScheduleEvidence
      )
    )

  private def sourceVersionHint(
      fixture: ScheduleFixture
  ): SourceReferenceValue =
    right(SourceReferenceValue.from(fixture.version.sourceVersionLabel.get))

  private def requestFixture(
      datasetId: DatasetId,
      referenceRoles: Set[SourceReferenceRole] = roles,
      identityNamespaceOverride: Option[SourceNamespace] = None,
      datasetReferenceRoles: Option[Set[SourceReferenceRole]] = None
  ): RequestFixture =
    val providerId = datasetId.providerId
    val identityAuthority = right(
      IdentityAuthorityId.from(providerId, s"identity-${datasetId.value}")
    )
    val identityNamespace = identityNamespaceOverride.getOrElse(
      SourceNamespace.forIdentityAuthority(identityAuthority)
    )
    val datasetNamespace = SourceNamespace.forDataset(datasetId)
    val feedId = right(FeedId.from(providerId, s"realtime-${datasetId.value}"))
    val identityScope = right(
      FeedIdentityScope.from(
        identityNamespace,
        Set(datasetId),
        referenceRoles
      )
    )
    val scopes =
      if identityNamespace == datasetNamespace then Vector(identityScope)
      else
        Vector(
          identityScope,
          right(
            FeedIdentityScope.from(
              datasetNamespace,
              Set(datasetId),
              datasetReferenceRoles.getOrElse(referenceRoles)
            )
          )
        )
    val declaration = right(
      CapabilityDeclaration.from(
        TransitCapability.TripUpdates,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val feed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.TripUpdates,
        SourceFormat.GtfsRealtime,
        scopes,
        Vector(declaration),
        FeedUpdateSemantics.FullOnly
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("Synthetic resolver provider"),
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
              Some(zone),
              Set.empty
            )
          )
        ),
        Vector(feed),
        ProviderCertification.Proposed,
        ProviderOperationalState.NotMeasured
      )
    )
    val scope = right(
      RealtimeFeedScope.from(
        metadata,
        feedId,
        datasetId,
        identityNamespace,
        TransitCapability.TripUpdates,
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    RequestFixture(
      right(FeedSnapshotScope.from(scope.sourceScope)),
      feedId,
      identityNamespace
    )

  private def unresolvedReference(
      namespace: SourceNamespace,
      serviceDate: ServiceDate,
      tripId: Option[TripId],
      routeId: Option[RouteId] = None,
      directionId: Option[DirectionId] = None
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        tripId,
        routeId,
        None,
        Some(serviceDate),
        None,
        directionId,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(
      TripReference.unresolved(
        source,
        TripResolutionReason.MissingScheduleEvidence
      )
    )

  private def unresolvedFeedCandidate(
      fixture: ScheduleFixture,
      namespace: SourceNamespace
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(right(TripId.from(namespace, fixture.trip.id.value))),
        Some(right(RouteId.from(namespace, "route"))),
        None,
        Some(fixture.serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(
      TripReference.unresolved(
        source,
        TripResolutionReason.MissingScheduleEvidence
      )
    )

  private def reader(
      calls: Ref[IO, Vector[String]],
      fixtures: Vector[ScheduleFixture],
      failReads: Boolean = false,
      selectionWait: IO[Unit] = IO.unit
  ): FakeReader =
    new FakeReader(
      calls,
      fixtures
        .map(fixture =>
          (fixture.datasetId, fixture.serviceDate.value) -> fixture.version.id
        )
        .toMap,
      fixtures
        .groupBy(_.version.id)
        .map { case (versionId, entries) =>
          versionId -> entries.map(_.serviceDate.value).min
        },
      fixtures.map(fixture => fixture.version.id -> fixture.version).toMap,
      fixtures
        .map(fixture => (fixture.version.id, fixture.trip.id) -> fixture.trip)
        .toMap,
      fixtures
        .map(fixture =>
          (fixture.version.id, fixture.serviceId) -> fixture.calendar
        )
        .toMap,
      failReads,
      selectionWait
    )

  test("same raw trip ID resolves only inside each dataset's active version") {
    val serviceDate = date("2026-06-15")
    val provider = right(ProviderId.from("resolver-scope-provider"))
    val datasetA = right(DatasetId.from(provider, "city-a"))
    val datasetB = right(DatasetId.from(provider, "city-b"))
    val fixtureA = schedule(datasetA, "a", serviceDate)
    val fixtureB = schedule(datasetB, "b", serviceDate)

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixtureA, fixtureB))
      ).toOption.get
      resolvedA <- resolver.resolveReferences(
        requestFixture(datasetA).scope,
        Vector(sourceReference(fixtureA)),
        Some(sourceVersionHint(fixtureA))
      )
      resolvedB <- resolver.resolveReferences(
        requestFixture(datasetB).scope,
        Vector(sourceReference(fixtureB)),
        Some(sourceVersionHint(fixtureB))
      )
    yield
      val keyA = resolvedA.toOption.get.head.status
        .asInstanceOf[TripReferenceStatus.Resolved]
        .key
      val keyB = resolvedB.toOption.get.head.status
        .asInstanceOf[TripReferenceStatus.Resolved]
        .key
      assertEquals(keyA.trip.datasetId, datasetA)
      assertEquals(keyB.trip.datasetId, datasetB)
      assertNotEquals(keyA.trip.scheduleVersionId, keyB.trip.scheduleVersionId)
  }

  test(
    "unproven realtime identifiers remain unresolved and trigger no schedule reads"
  ) {
    val provider = right(ProviderId.from("resolver-candidate-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val fixture = schedule(datasetId, "trusted", date("2026-06-15"))
    val request = requestFixture(datasetId, Set.empty)
    val candidate = unresolvedFeedCandidate(fixture, request.identityNamespace)

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      result <- resolver.resolveReferences(
        request.scope,
        Vector(candidate),
        Some(sourceVersionHint(fixture))
      )
      readCalls <- calls.get
    yield
      val resolved = result.toOption.get.head
      assertEquals(resolved.status, candidate.status)
      assertEquals(resolved.source.namespace, request.identityNamespace)
      assertEquals(readCalls, Vector.empty)
  }

  test(
    "dataset namespace equality does not grant missing route or direction authority"
  ) {
    val provider = right(ProviderId.from("resolver-same-namespace-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val fixture = schedule(datasetId, "trusted", date("2026-06-15"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val routeLimited = requestFixture(
      datasetId,
      Set(SourceReferenceRole.Trip),
      Some(namespace)
    )
    val routeCandidate = unresolvedReference(
      namespace,
      fixture.serviceDate,
      Some(fixture.trip.id),
      Some(fixture.routeId)
    )
    val directionLimited = requestFixture(
      datasetId,
      Set(SourceReferenceRole.Trip, SourceReferenceRole.Route),
      Some(namespace)
    )
    val directionId = right(DirectionId.from(namespace, "direction"))
    val directionCandidate = unresolvedReference(
      namespace,
      fixture.serviceDate,
      Some(fixture.trip.id),
      Some(fixture.routeId),
      Some(directionId)
    )

    for
      routeCalls <- Ref.of[IO, Vector[String]](Vector.empty)
      routeResolver = GtfsTripResolver[IO](
        reader(routeCalls, Vector(fixture))
      ).toOption.get
      routeResult <- routeResolver.resolveReferences(
        routeLimited.scope,
        Vector(routeCandidate),
        Some(sourceVersionHint(fixture))
      )
      routeReads <- routeCalls.get
      directionCalls <- Ref.of[IO, Vector[String]](Vector.empty)
      directionResolver = GtfsTripResolver[IO](
        reader(directionCalls, Vector(fixture))
      ).toOption.get
      directionResult <- directionResolver.resolveReferences(
        directionLimited.scope,
        Vector(directionCandidate),
        Some(sourceVersionHint(fixture))
      )
      directionReads <- directionCalls.get
    yield
      assertEquals(routeResult.toOption.get.head.status, routeCandidate.status)
      assertEquals(routeReads, Vector.empty)
      assertEquals(
        directionResult.toOption.get.head.status,
        directionCandidate.status
      )
      assertEquals(directionReads, Vector.empty)
  }

  test(
    "a valid reference cannot authorize schedule reads for an unresolved candidate"
  ) {
    val provider = right(ProviderId.from("resolver-mixed-authority-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val fixture = schedule(datasetId, "trusted", date("2026-06-15"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val request = requestFixture(
      datasetId,
      Set(SourceReferenceRole.Trip),
      Some(namespace)
    )
    val authorized = unresolvedReference(
      namespace,
      fixture.serviceDate,
      Some(fixture.trip.id)
    )
    val unauthorized = unresolvedReference(
      namespace,
      fixture.serviceDate,
      Some(right(TripId.from(namespace, "unauthorized-trip"))),
      Some(fixture.routeId)
    )

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      result <- resolver.resolveReferences(
        request.scope,
        Vector(authorized, unauthorized),
        Some(sourceVersionHint(fixture))
      )
      readCalls <- calls.get
    yield
      val references = result.toOption.get
      assert(references.head.status.isInstanceOf[TripReferenceStatus.Resolved])
      assertEquals(references(1).status, unauthorized.status)
      assertEquals(readCalls.count(_ == "version"), 1)
  }

  test("one acquisition selects date-eligible versions in a single batch") {
    val provider = right(ProviderId.from("resolver-batch-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val first = schedule(datasetId, "first-date", date("2026-06-15"))
    val second = schedule(datasetId, "second-date", date("2026-06-16"))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(first, second))
      ).toOption.get
      resolved <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(first), sourceReference(second)),
        None
      )
      readCalls <- calls.get
    yield
      val references = resolved.toOption.get
      assertEquals(references.size, 2)
      assert(
        references.forall(_.status.isInstanceOf[TripReferenceStatus.Resolved])
      )
      assertEquals(
        references.map(
          _.status
            .asInstanceOf[TripReferenceStatus.Resolved]
            .key
            .trip
            .scheduleVersionId
        ),
        Vector(first.version.id, second.version.id)
      )
      assertEquals(readCalls.count(_ == "selection"), 1)
      assertEquals(readCalls.count(_ == "version"), 2)
  }

  test("route conflict and an unknown publisher version remain unresolved") {
    val provider = right(ProviderId.from("resolver-hints-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val fixture = schedule(datasetId, "trusted", date("2026-06-15"))
    val wrongRoute = right(
      RouteId.from(SourceNamespace.forDataset(datasetId), "different-route")
    )
    val conflictingRoute = sourceReference(fixture, routeId = Some(wrongRoute))
    val unknownHint =
      right(SourceReferenceValue.from("unknown-publisher-label"))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      routeResult <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(conflictingRoute),
        Some(sourceVersionHint(fixture))
      )
      versionResult <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(fixture)),
        Some(unknownHint)
      )
    yield
      assertEquals(
        routeResult.toOption.get.head.status,
        TripReferenceStatus.Unresolved(TripResolutionReason.ConflictingHints)
      )
      assertEquals(
        versionResult.toOption.get.head.status,
        TripReferenceStatus.Unresolved(TripResolutionReason.ConflictingHints)
      )
  }

  test("reused publisher labels are ambiguous across distinct schedules") {
    val provider = right(ProviderId.from("resolver-duplicate-label-provider"))
    val datasetId = right(DatasetId.from(provider, "schedule"))
    val serviceDate = date("2026-06-15")
    val earlier = schedule(
      datasetId,
      "reused-label",
      serviceDate,
      versionKey = Some("reused-earlier")
    )
    val later = schedule(
      datasetId,
      "reused-label",
      serviceDate,
      stopSeconds = Vector(21660L, 22620L),
      versionKey = Some("reused-later")
    )
    val current = schedule(
      datasetId,
      "current-label",
      serviceDate,
      versionKey = Some("current")
    )

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(earlier, later, current, current.copy()))
      ).toOption.get
      ambiguous <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(earlier)),
        Some(sourceVersionHint(earlier))
      )
      unambiguous <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(current)),
        Some(sourceVersionHint(current))
      )
      readCalls <- calls.get
    yield
      assertEquals(
        ambiguous.toOption.get.head.status,
        TripReferenceStatus.Ambiguous(
          TripResolutionReason.MultipleMatchingVersions,
          2
        )
      )
      assert(
        unambiguous.toOption.get.head.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(readCalls.count(_ == "trip"), 1)
      assertEquals(readCalls.count(_ == "calendar"), 1)
  }

  test("calendar additions and removals govern matching service dates") {
    val provider = right(ProviderId.from("resolver-calendar-provider"))
    val datasetId = right(DatasetId.from(provider, "calendar"))
    val sunday = date("2026-06-14")
    val monday = date("2026-06-15")
    val namespace = SourceNamespace.forDataset(datasetId)
    val versionId = right(ScheduleVersionId.from(datasetId, "version-calendar"))
    val serviceId = right(ServiceId.from(namespace, "service"))
    val weekly = right(
      WeeklyService.from(sunday, monday, Set(DayOfWeek.MONDAY))
    )
    val exceptions = Vector(
      right(ServiceExceptionDate.from(sunday, ServiceException.Added)),
      right(ServiceExceptionDate.from(monday, ServiceException.Removed))
    )
    val calendar = right(
      ServiceCalendar.from(versionId, serviceId, Some(weekly), exceptions)
    )
    val sundayFixture = schedule(
      datasetId,
      "calendar",
      sunday,
      calendar = Some(calendar)
    )
    val mondayFixture = sundayFixture.copy(serviceDate = monday)

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(sundayFixture, mondayFixture))
      ).toOption.get
      sundayResult <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(sundayFixture)),
        Some(sourceVersionHint(sundayFixture))
      )
      mondayResult <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(mondayFixture)),
        Some(sourceVersionHint(mondayFixture))
      )
    yield
      assert(
        sundayResult.toOption.get.head.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(
        mondayResult.toOption.get.head.status,
        TripReferenceStatus.Unresolved(TripResolutionReason.ConflictingHints)
      )
  }

  test(
    "exact and headway frequency relationships preserve their distinct rules"
  ) {
    val provider = right(ProviderId.from("resolver-frequency-provider"))
    val datasetId = right(DatasetId.from(provider, "frequency"))
    val serviceDate = date("2026-06-15")
    val start = right(ServiceTime.fromSeconds(36000L))
    val end = right(ServiceTime.fromSeconds(39600L))
    val exactWindow = right(
      FrequencyWindow.from(
        start,
        end,
        600L,
        FrequencySemantics.ExactHeadwaySchedule
      )
    )
    val exact = schedule(
      datasetId,
      "exact",
      serviceDate,
      stopSeconds = Vector(36000L, 36900L),
      frequencies = Vector(exactWindow)
    )
    val headwayWindow = right(
      FrequencyWindow.from(start, end, 600L, FrequencySemantics.HeadwayBased)
    )
    val headwayDate = date("2026-06-16")
    val headway = schedule(
      datasetId,
      "headway",
      headwayDate,
      stopSeconds = Vector(36000L, 36900L),
      frequencies = Vector(headwayWindow)
    )
    val exactOccurrence = right(ServiceTime.fromSeconds(36600L))
    val offGridOccurrence = right(ServiceTime.fromSeconds(36660L))
    val headwayOccurrence = right(ServiceTime.fromSeconds(36300L))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(exact, headway))
      ).toOption.get
      exactOnGrid <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(exact, startTime = Some(exactOccurrence))),
        Some(sourceVersionHint(exact))
      )
      exactOffGrid <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(exact, startTime = Some(offGridOccurrence))),
        Some(sourceVersionHint(exact))
      )
      headwayUnscheduled <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(
          sourceReference(
            headway,
            relationship = SourceTripRelationship.Unscheduled,
            startTime = Some(headwayOccurrence)
          )
        ),
        Some(sourceVersionHint(headway))
      )
      headwayScheduled <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(headway, startTime = Some(headwayOccurrence))),
        Some(sourceVersionHint(headway))
      )
    yield
      assert(
        exactOnGrid.toOption.get.head.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(
        exactOffGrid.toOption.get.head.status,
        TripReferenceStatus.Unresolved(
          TripResolutionReason.RelationshipRequiresResolution
        )
      )
      assert(
        headwayUnscheduled.toOption.get.head.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(
        headwayScheduled.toOption.get.head.status,
        TripReferenceStatus.Unresolved(
          TripResolutionReason.RelationshipRequiresResolution
        )
      )
  }

  test(
    "missing service dates and schedules are unresolved without fallback dates"
  ) {
    val provider = right(ProviderId.from("resolver-missing-provider"))
    val datasetId = right(DatasetId.from(provider, "missing"))
    val serviceDate = date("2026-06-15")
    val fixture = schedule(datasetId, "missing", serviceDate)
    val missingDate = sourceReference(fixture, missingServiceDate = true)
    val missingTrip = sourceReference(fixture, missingTripId = true)

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      fake = reader(calls, Vector.empty)
      resolver = GtfsTripResolver[IO](fake).toOption.get
      unresolved <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(missingDate, missingTrip),
        None
      )
      readCalls <- calls.get
    yield
      assertEquals(
        unresolved.toOption.get.map(_.status),
        Vector(
          TripReferenceStatus.Unresolved(
            TripResolutionReason.MissingServiceDate
          ),
          TripReferenceStatus.Unresolved(
            TripResolutionReason.InsufficientIdentity
          )
        )
      )
      assertEquals(readCalls, Vector.empty)
  }

  test(
    "added trips remain unresolved while canceled trips retain typed semantics"
  ) {
    val provider = right(ProviderId.from("resolver-relations-provider"))
    val datasetId = right(DatasetId.from(provider, "relations"))
    val fixture = schedule(datasetId, "relations", date("2026-06-15"))
    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      added <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(
          sourceReference(fixture, relationship = SourceTripRelationship.Added)
        ),
        Some(sourceVersionHint(fixture))
      )
      canceled <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(
          sourceReference(
            fixture,
            relationship = SourceTripRelationship.Canceled
          )
        ),
        Some(sourceVersionHint(fixture))
      )
    yield
      assertEquals(
        added.toOption.get.head.status,
        TripReferenceStatus.Unresolved(
          TripResolutionReason.RelationshipRequiresResolution
        )
      )
      assert(
        canceled.toOption.get.head.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(
        canceled.toOption.get.head.source.relationship,
        SourceTripRelationship.Canceled
      )
  }

  test(
    "repository failures and read limits fail the acquisition without a snapshot"
  ) {
    val provider = right(ProviderId.from("resolver-failure-provider"))
    val datasetId = right(DatasetId.from(provider, "failure"))
    val fixture = schedule(datasetId, "failure", date("2026-06-15"))
    val reference = sourceReference(fixture)

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      failingResolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture), failReads = true)
      ).toOption.get
      readResult <- failingResolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(reference),
        Some(sourceVersionHint(fixture))
      )
      callsAfterFailure <- calls.get
      _ <- calls.set(Vector.empty)
      tinyLimits = GtfsLimits
        .create(
          GtfsLimits.DefaultValues.copy(maxScheduleEvidenceReads = 1)
        )
        .toOption
        .get
      boundedResolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture)),
        tinyLimits
      ).toOption.get
      boundedResult <- boundedResolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(reference),
        Some(sourceVersionHint(fixture))
      )
      callsAfterLimit <- calls.get
    yield
      assertEquals(readResult, Left(GtfsTripResolutionError.ScheduleReadFailed))
      assert(callsAfterFailure.nonEmpty)
      assertEquals(
        boundedResult,
        Left(GtfsTripResolutionError.ReadLimitExceeded)
      )
      assertEquals(callsAfterLimit, Vector.empty)
  }

  test("the resolution deadline cancels a blocked evidence read") {
    val provider = right(ProviderId.from("resolver-timeout-provider"))
    val datasetId = right(DatasetId.from(provider, "timeout"))
    val fixture = schedule(datasetId, "timeout", date("2026-06-15"))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      canceled <- Ref.of[IO, Boolean](false)
      entered <- Deferred[IO, Unit]
      waitForSelection = entered.complete(()) *> IO.never.onCancel(
        canceled.set(true)
      )
      limits = GtfsLimits
        .create(GtfsLimits.DefaultValues.copy(maxElapsed = 100.millis))
        .toOption
        .get
      resolver = GtfsTripResolver[IO](
        reader(
          calls,
          Vector(fixture),
          selectionWait = waitForSelection
        ),
        limits
      ).toOption.get
      result <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(fixture)),
        Some(sourceVersionHint(fixture))
      )
      wasCanceled <- canceled.get
    yield
      assertEquals(result, Left(GtfsTripResolutionError.ResolutionTimedOut))
      assert(wasCanceled)
  }

  test("caller cancellation propagates to the evidence reader") {
    val provider = right(ProviderId.from("resolver-cancel-provider"))
    val datasetId = right(DatasetId.from(provider, "cancel"))
    val fixture = schedule(datasetId, "cancel", date("2026-06-15"))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      canceled <- Ref.of[IO, Boolean](false)
      entered <- Deferred[IO, Unit]
      waitForSelection = entered.complete(()) *> IO.never.onCancel(
        canceled.set(true)
      )
      resolver = GtfsTripResolver[IO](
        reader(
          calls,
          Vector(fixture),
          selectionWait = waitForSelection
        )
      ).toOption.get
      fiber <- resolver
        .resolveReferences(
          requestFixture(datasetId).scope,
          Vector(sourceReference(fixture)),
          Some(sourceVersionHint(fixture))
        )
        .start
      _ <- entered.get
      _ <- fiber.cancel
      outcome <- fiber.join
      wasCanceled <- canceled.get
    yield
      val canceledByCaller = outcome match
        case cats.effect.Outcome.Canceled() => true
        case _                              => false
      assert(canceledByCaller)
      assert(wasCanceled)
  }

  test("the resolver shares one deadline across successive evidence reads") {
    val provider = right(ProviderId.from("resolver-cumulative-timeout"))
    val datasetId = right(DatasetId.from(provider, "cumulative"))
    val fixture = schedule(datasetId, "cumulative", date("2026-06-15"))

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      delegate = reader(calls, Vector(fixture))
      delay = IO.sleep(45.millis)
      delayedReader = new GtfsScheduleEvidenceReader[IO]:
        override def versionSelections(
            id: DatasetId,
            references: Vector[(LocalDate, TripId)],
            hint: Option[SourceReferenceValue],
            remaining: FiniteDuration
        ): IO[Map[(LocalDate, TripId), ScheduleVersionSelection]] =
          delay *> delegate.versionSelections(id, references, hint, remaining)

        override def findVersion(
            id: ScheduleVersionId,
            remaining: FiniteDuration
        ): IO[Option[ScheduleVersion]] =
          delay *> delegate.findVersion(id, remaining)

        override def findTrip(
            id: ScheduleVersionId,
            tripId: TripId,
            remaining: FiniteDuration
        ): IO[Option[Trip]] = delay *> delegate.findTrip(id, tripId, remaining)

        override def findCalendar(
            id: ScheduleVersionId,
            serviceId: ServiceId,
            remaining: FiniteDuration
        ): IO[Option[ServiceCalendar]] =
          delay *> delegate.findCalendar(id, serviceId, remaining)
      limits = GtfsLimits
        .create(GtfsLimits.DefaultValues.copy(maxElapsed = 120.millis))
        .toOption
        .get
      resolver = GtfsTripResolver[IO](delayedReader, limits).toOption.get
      result <- resolver.resolveReferences(
        requestFixture(datasetId).scope,
        Vector(sourceReference(fixture)),
        Some(sourceVersionHint(fixture))
      )
      completedReads <- calls.get
    yield
      assertEquals(result, Left(GtfsTripResolutionError.ResolutionTimedOut))
      assert(completedReads.contains("selection"))
      assert(completedReads.contains("version"))
      assert(!completedReads.contains("calendar"))
  }

  test(
    "delay enrichment keeps service-day and stop-sequence evidence and preserves partial diagnostics"
  ) {
    val provider = right(ProviderId.from("resolver-delay-provider"))
    val datasetId = right(DatasetId.from(provider, "delay"))
    val serviceDate = date("2026-03-29")
    val secondsAfterServiceStart = 26L * 3600L + 15L * 60L
    val fixture = schedule(
      datasetId,
      "dst",
      serviceDate,
      stopValues = Vector("stop-a", "stop-a"),
      stopSeconds =
        Vector(secondsAfterServiceStart, secondsAfterServiceStart + 900L)
    )
    val source = sourceReference(fixture)
    val request = requestFixture(datasetId)
    val sourceContext = right(
      RealtimeSourceContext.from(
        datasetId,
        request.identityNamespace,
        request.feedId
      )
    )
    val metadata = right(
      ObservationMetadata.from(
        sourceContext,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        readTime
      )
    )
    val unresolvedDelay = right(
      StopTimeEvent.from(
        None,
        Some(TimePrediction.UnresolvedDelay(SignedDelay.fromSeconds(-60L))),
        Some(right(PredictionUncertainty.fromSeconds(0L)))
      )
    )
    val sequenceStop = right(
      SourceStopReference.from(
        Some(fixture.stopIds.head),
        Some(right(StopSequence.from(1L)))
      )
    )
    val repeatedStop = right(
      SourceStopReference.from(Some(fixture.stopIds.head), None)
    )
    val sequenceUpdate = right(
      StopTimeUpdate.timed(sequenceStop, Some(unresolvedDelay), None)
    )
    val repeatedUpdate = right(
      StopTimeUpdate.timed(repeatedStop, Some(unresolvedDelay), None)
    )
    val first = right(
      TripUpdate.from(
        metadata,
        Some(source),
        None,
        Vector(sequenceUpdate),
        source.source.relationship
      )
    )
    val second = right(
      TripUpdate.from(
        metadata,
        Some(source),
        None,
        Vector(repeatedUpdate),
        source.source.relationship
      )
    )
    val entityKeys = Vector("delay-sequence", "delay-repeated").map { id =>
      val entityId = right(FeedEntityId.from(request.feedId, id))
      right(FeedEntityKey.from(request.scope, entityId))
    }
    val diagnostics = right(
      SnapshotDiagnostics.from(
        Some(1L),
        None,
        Set(SnapshotDiagnosticCategory.MalformedRecords)
      )
    )
    val candidates = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Partial,
        Vector(
          right(FeedRecord.from(Some(entityKeys(0)), first)),
          right(FeedRecord.from(Some(entityKeys(1)), second))
        ),
        diagnostics = Some(diagnostics)
      )
    )
    val snapshot = right(
      FeedSnapshot.tripUpdates(
        request.scope,
        candidates,
        None,
        readTime,
        Some(sourceVersionHint(fixture))
      )
    )

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      output <- resolver.resolveTripUpdates(snapshot)
    yield
      val resolved = output.toOption.get
      val records = resolved.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
      val resolvedTrip = records.upserts.head.value
      val prediction = resolvedTrip.stopUpdates.head.arrival.get.prediction.get
      val expectedScheduled = right(
        ServiceDay
          .from(serviceDate, zone)
          .flatMap(
            _.instantFor(
              right(ServiceTime.fromSeconds(secondsAfterServiceStart))
            )
          )
      )
      assert(
        records.upserts.head.value.tripReference.get.status
          .isInstanceOf[TripReferenceStatus.Resolved]
      )
      assertEquals(records.completeness, SnapshotCompleteness.Partial)
      assertEquals(records.diagnostics.get.rejectedRecordCount, Some(1L))
      assertEquals(
        prediction,
        TimePrediction.DelayFromSchedule(
          SignedDelay.fromSeconds(-60L),
          prediction.asInstanceOf[TimePrediction.DelayFromSchedule].occurrence
        )
      )
      assertEquals(
        prediction
          .asInstanceOf[TimePrediction.DelayFromSchedule]
          .occurrence
          .scheduledAt,
        expectedScheduled
      )
      assertEquals(
        records.upserts(1).value.stopUpdates.head.arrival.get.prediction,
        Some(TimePrediction.UnresolvedDelay(SignedDelay.fromSeconds(-60L)))
      )
  }

  test(
    "schedule-derived delays require stop authority while trip resolution remains valid"
  ) {
    val provider = right(ProviderId.from("resolver-stop-authority-provider"))
    val datasetId = right(DatasetId.from(provider, "stop-authority"))
    val serviceDate = date("2026-06-15")
    val fixture = schedule(datasetId, "stop-authority", serviceDate)
    val namespace = SourceNamespace.forDataset(datasetId)
    val request = requestFixture(
      datasetId,
      Set(
        SourceReferenceRole.Trip,
        SourceReferenceRole.Route,
        SourceReferenceRole.Direction
      ),
      Some(namespace)
    )
    val context = right(
      RealtimeSourceContext.from(
        datasetId,
        namespace,
        request.feedId
      )
    )
    val publisherTimestamp = java.time.Instant.parse("2026-06-15T12:34:56Z")
    val metadata = right(
      ObservationMetadata.from(
        context,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        Some(publisherTimestamp),
        readTime
      )
    )
    val uncertainty = right(PredictionUncertainty.fromSeconds(45L))
    val delay = SignedDelay.fromSeconds(-60L)
    val event = right(
      StopTimeEvent.from(
        None,
        Some(TimePrediction.UnresolvedDelay(delay)),
        Some(uncertainty)
      )
    )
    val sequence = right(StopSequence.from(1L))
    val explicitStop = right(
      SourceStopReference.from(Some(fixture.stopIds.head), Some(sequence))
    )
    val sequenceOnlyStop = right(SourceStopReference.from(None, Some(sequence)))
    def tripUpdate(stop: SourceStopReference) =
      right(
        TripUpdate.from(
          metadata,
          Some(sourceReference(fixture)),
          None,
          Vector(
            right(StopTimeUpdate.timed(stop, Some(event), Some(event)))
          ),
          SourceTripRelationship.Scheduled
        )
      )
    val records = Vector(
      "explicit-stop" -> tripUpdate(explicitStop),
      "sequence-only-stop" -> tripUpdate(sequenceOnlyStop)
    ).map { case (id, update) =>
      val entityId = right(FeedEntityId.from(request.feedId, id))
      val entityKey = right(FeedEntityKey.from(request.scope, entityId))
      right(FeedRecord.from(Some(entityKey), update))
    }
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        records
      )
    )
    val snapshot = right(
      FeedSnapshot.tripUpdates(
        request.scope,
        result,
        None,
        readTime,
        Some(sourceVersionHint(fixture))
      )
    )

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      output <- resolver.resolveTripUpdates(snapshot)
    yield
      val resolved = output.toOption.get
      val records = resolved.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
      assertEquals(records.upserts.size, 2)
      records.upserts.foreach { record =>
        val update = record.value
        assert(
          update.tripReference.exists(
            _.status.isInstanceOf[TripReferenceStatus.Resolved]
          )
        )
        assertEquals(update.metadata.publishedAt, Some(publisherTimestamp))
        assertEquals(update.stopUpdates.size, 1)
        Vector(
          update.stopUpdates.head.arrival.get,
          update.stopUpdates.head.departure.get
        ).foreach { unchanged =>
          assertEquals(unchanged.scheduledTime, None)
          assertEquals(
            unchanged.prediction,
            Some(TimePrediction.UnresolvedDelay(delay))
          )
          assertEquals(
            unchanged.uncertainty.map(_.seconds),
            Some(uncertainty.seconds)
          )
        }
      }
  }

  test(
    "mixed authorized and feed-local stop references do not share schedule authority"
  ) {
    val provider =
      right(ProviderId.from("resolver-mixed-stop-authority-provider"))
    val datasetId = right(DatasetId.from(provider, "mixed-stop-authority"))
    val serviceDate = date("2026-06-15")
    val fixture = schedule(datasetId, "mixed-stop-authority", serviceDate)
    val datasetNamespace = SourceNamespace.forDataset(datasetId)
    val feedNamespace = SourceNamespace.forIdentityAuthority(
      right(IdentityAuthorityId.from(provider, "feed-local-stop-ids"))
    )
    val request = requestFixture(
      datasetId,
      Set(
        SourceReferenceRole.Trip,
        SourceReferenceRole.Route,
        SourceReferenceRole.Direction
      ),
      Some(feedNamespace),
      Some(roles)
    )
    val context = right(
      RealtimeSourceContext.from(datasetId, feedNamespace, request.feedId)
    )
    val metadata = right(
      ObservationMetadata.from(
        context,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        readTime
      )
    )
    val delay = SignedDelay.fromSeconds(90L)
    val event = right(
      StopTimeEvent.from(
        None,
        Some(TimePrediction.UnresolvedDelay(delay)),
        Some(right(PredictionUncertainty.fromSeconds(30L)))
      )
    )
    val sequence = right(StopSequence.from(1L))
    val authorizedStop = right(
      SourceStopReference.from(Some(fixture.stopIds.head), Some(sequence))
    )
    val feedLocalStop = right(
      StopId.from(feedNamespace, fixture.stopIds.head.value)
    )
    val unverifiedStop = right(
      SourceStopReference.from(Some(feedLocalStop), Some(sequence))
    )
    val authorizedUpdate = right(
      TripUpdate.from(
        metadata,
        Some(sourceReference(fixture)),
        None,
        Vector(right(StopTimeUpdate.timed(authorizedStop, Some(event), None))),
        SourceTripRelationship.Scheduled
      )
    )
    val unverifiedUpdate = right(
      TripUpdate.from(
        metadata,
        Some(sourceReference(fixture)),
        None,
        Vector(right(StopTimeUpdate.timed(unverifiedStop, Some(event), None))),
        SourceTripRelationship.Scheduled
      )
    )
    val records = Vector("authorized-stop", "unverified-stop")
      .zip(
        Vector(authorizedUpdate, unverifiedUpdate)
      )
      .map { case (id, update) =>
        val entityId = right(FeedEntityId.from(request.feedId, id))
        right(
          FeedRecord.from(
            Some(right(FeedEntityKey.from(request.scope, entityId))),
            update
          )
        )
      }
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        records
      )
    )
    val snapshot = right(
      FeedSnapshot.tripUpdates(
        request.scope,
        result,
        None,
        readTime,
        Some(sourceVersionHint(fixture))
      )
    )

    for
      calls <- Ref.of[IO, Vector[String]](Vector.empty)
      resolver = GtfsTripResolver[IO](
        reader(calls, Vector(fixture))
      ).toOption.get
      output <- resolver.resolveTripUpdates(snapshot)
    yield
      val updates = output.toOption.get.result
        .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
        .upserts
        .map(_.value)
      assertEquals(updates.size, 2)
      assertEquals(
        updates.head.stopUpdates.head.arrival.flatMap(_.prediction).map {
          case TimePrediction.DelayFromSchedule(_, _) => "scheduled"
          case _                                      => "unresolved"
        },
        Some("scheduled")
      )
      assertEquals(
        updates(1).stopUpdates.head.arrival.flatMap(_.prediction),
        Some(TimePrediction.UnresolvedDelay(delay))
      )
  }
