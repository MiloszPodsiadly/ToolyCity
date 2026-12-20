package toolycity

import cats.effect.{IO, Resource}
import cats.syntax.all.*
import com.google.transit.realtime.GtfsRealtime
import fs2.Stream
import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets
import java.sql.Connection
import java.time.{Instant, LocalDate, ZoneId}
import java.util.UUID
import java.util.zip.{ZipEntry, ZipOutputStream}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Using
import munit.CatsEffectSuite
import toolycity.domain.*
import toolycity.gtfs.*
import toolycity.persistence.*
import toolycity.provider.*

final class GtfsResolverDeadlinePersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  private val zone = ZoneId.of("Europe/Warsaw")
  private val serviceDate = LocalDate.parse("2026-06-15")

  test("resolver evidence reads honor PostgreSQL deadlines and cancellation") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, request, providerId, datasetId) = scopeFixture(
        "resolver-database-deadline-provider"
      )
      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            GtfsScheduleImportService
              .resource(
                ScheduleImportService(
                  db.scheduleImports,
                  db.storageAdmission,
                  ScheduleImportLimits(
                    maxTotalBytes = 3L * 1024L * 1024L * 1024L
                  )
                )
              )
              .use { service =>
                for
                  versionId <- service.importSchedule(
                    UUID.randomUUID(),
                    gtfsInput(request, scheduleArchive),
                    Instant.parse("2026-06-15T08:00:00Z")
                  )
                  _ <- service.activate(versionId, serviceDate)
                  snapshot <- realtimeSnapshot(metadata, providerId, datasetId)
                  _ <- verifyDatabaseDeadlines(fixture, snapshot)
                yield ()
              }
        }
      yield ()
    }
  }

  private def verifyDatabaseDeadlines(
      fixture: IntegrationServices.Postgres,
      snapshot: FeedSnapshot[TripUpdate]
  ): IO[Unit] =
    val (writeMetadata, _, _, _) = scopeFixture(
      "resolver-deadline-follow-up-write"
    )
    Database.resource(fixture.database.copy(maxPoolSize = 1)).use { db =>
      val imports =
        ScheduleImportService(db.scheduleImports, db.storageAdmission)
      for
        timeoutResolver <- resolver(imports, db.schedules, 400.millis)
        cancellationResolver <- resolver(imports, db.schedules, 15.seconds)
        initialSettings <- timeoutSettings(db)
        _ <- verifyLockDeadline(
          fixture,
          db,
          timeoutResolver,
          snapshot,
          initialSettings
        )
        _ <- verifyCallerCancellation(
          fixture,
          db,
          cancellationResolver,
          snapshot,
          initialSettings
        )
        _ <- verifyCheckoutDeadline(
          fixture,
          db,
          timeoutResolver,
          snapshot,
          initialSettings,
          writeMetadata
        )
      yield ()
    }

  private def resolver(
      imports: ScheduleImportService,
      schedules: ScheduleRepository,
      maxElapsed: FiniteDuration
  ): IO[GtfsRealtimeScheduleResolution] =
    val limits = GtfsLimits
      .create(GtfsLimits.DefaultValues.copy(maxElapsed = maxElapsed))
      .fold(error => fail(error.toString), identity)
    IO.fromEither(
      GtfsRealtimeScheduleResolution(imports, schedules, limits).left
        .map(error => new IllegalStateException(error.toString))
    )

  private def verifyLockDeadline(
      fixture: IntegrationServices.Postgres,
      db: Database,
      resolver: GtfsRealtimeScheduleResolution,
      snapshot: FeedSnapshot[TripUpdate],
      initialSettings: String
  ): IO[Unit] = lockTripTable(fixture).use { _ =>
    for
      fiber <- resolver.tripUpdates(snapshot).start
      waiting <- awaitApplicationActivity(
        fixture,
        "%WITH requested%",
        Some("Lock"),
        expected = true,
        2.seconds
      )
      result <- fiber.joinWithNever.timeout(3.seconds)
      restoredSettings <- timeoutSettings(db)
    yield
      assert(waiting, "resolver query did not wait on the PostgreSQL lock")
      assertEquals(result, Left(GtfsTripResolutionError.ResolutionTimedOut))
      assertEquals(restoredSettings, initialSettings)
  }

  private def verifyCallerCancellation(
      fixture: IntegrationServices.Postgres,
      db: Database,
      resolver: GtfsRealtimeScheduleResolution,
      snapshot: FeedSnapshot[TripUpdate],
      initialSettings: String
  ): IO[Unit] = lockTripTable(fixture).use { _ =>
    for
      fiber <- resolver.tripUpdates(snapshot).start
      waiting <- awaitApplicationActivity(
        fixture,
        "%WITH requested%",
        Some("Lock"),
        expected = true,
        2.seconds
      )
      _ = assert(waiting, "resolver did not enter the PostgreSQL lock wait")
      _ <- fiber.cancel.timeout(5.seconds)
      outcome <- fiber.join
      stopped <- awaitApplicationActivity(
        fixture,
        "%WITH requested%",
        Some("Lock"),
        expected = false,
        2.seconds
      )
      restoredSettings <- timeoutSettings(db)
    yield
      assert(stopped, "canceled resolver left a PostgreSQL lock wait")
      assertEquals(restoredSettings, initialSettings)
      outcome match
        case cats.effect.Outcome.Canceled() => ()
        case _ => fail("resolver caller cancellation was not propagated")
  }

  private def verifyCheckoutDeadline(
      fixture: IntegrationServices.Postgres,
      db: Database,
      resolver: GtfsRealtimeScheduleResolution,
      snapshot: FeedSnapshot[TripUpdate],
      initialSettings: String,
      writeMetadata: ProviderMetadata
  ): IO[Unit] =
    val holder = db.transaction { connection =>
      Using.resource(connection.prepareStatement("SELECT pg_sleep(2)")) {
        statement =>
          Using.resource(statement.executeQuery()) { result =>
            if !result.next() then
              throw new IllegalStateException("pg_sleep returned no result")
          }
      }
    }
    for
      holderFiber <- holder.start
      holding <- awaitApplicationActivity(
        fixture,
        "%pg_sleep(2)%",
        None,
        expected = true,
        2.seconds
      )
      _ = assert(holding, "single-connection pool was not occupied")
      result <- resolver.tripUpdates(snapshot).timeout(2.seconds)
      _ = assertEquals(result, Left(GtfsTripResolutionError.ResolutionTimedOut))
      _ <- holderFiber.joinWithNever.timeout(4.seconds)
      healthy <- resolver.tripUpdates(snapshot)
      _ = assert(healthy.isRight, "resolver did not recover after the timeout")
      statuses = healthy.toOption.toVector.flatMap { value =>
        value.result match
          case records: AdmittedFeedSnapshotResult.Records[TripUpdate] =>
            records.upserts.flatMap(_.value.tripReference.map(_.status))
          case AdmittedFeedSnapshotResult.Unchanged => Vector.empty
      }
      _ = assert(
        statuses.exists(_.isInstanceOf[TripReferenceStatus.Resolved]),
        "authorized synthetic matching trip should resolve through the canonical importer"
      )
      _ = assert(
        statuses.exists(_.isInstanceOf[TripReferenceStatus.Unresolved]),
        "conflicting synthetic route hint should remain unresolved"
      )
      settingsAfterRead <- timeoutSettings(db)
      _ = assertEquals(settingsAfterRead, initialSettings)
      _ <- db.catalog.registerProviderMetadata(writeMetadata)
      settingsAfterWrite <- timeoutSettings(db)
      _ = assertEquals(settingsAfterWrite, initialSettings)
    yield ()

  private def lockTripTable(
      fixture: IntegrationServices.Postgres
  ): Resource[IO, Connection] =
    val admin = fixture.database.target.dataSource(fixture.admin)
    Resource.make(IO.blocking {
      val connection = admin.getConnection()
      try
        connection.setAutoCommit(false)
        Using.resource(connection.createStatement())(
          _.execute(
            "LOCK TABLE toolycity.schedule_trip IN ACCESS EXCLUSIVE MODE"
          )
        )
        connection
      catch
        case error =>
          try connection.close()
          catch case closeError => error.addSuppressed(closeError)
          throw error
    })(connection =>
      IO.blocking {
        try connection.rollback()
        finally connection.close()
      }
    )

  private def timeoutSettings(db: Database): IO[String] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          "SELECT current_setting('statement_timeout') || '/' || current_setting('lock_timeout')"
        )
      ) { statement =>
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException("settings query returned no result")
          result.getString(1)
        }
      }
    }

  private def awaitApplicationActivity(
      fixture: IntegrationServices.Postgres,
      queryPattern: String,
      waitEventType: Option[String],
      expected: Boolean,
      timeout: FiniteDuration
  ): IO[Boolean] =
    val deadline = System.nanoTime() + timeout.toNanos
    def poll: IO[Boolean] =
      IO.blocking {
        val admin = fixture.database.target.dataSource(fixture.admin)
        Using.resource(admin.getConnection()) { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT EXISTS (
                | SELECT 1 FROM pg_stat_activity
                | WHERE datname = current_database()
                |   AND usename = 'toolycity_app'
                |   AND application_name = 'toolycity'
                |   AND state = 'active'
                |   AND query LIKE ?
                |   AND (? IS NULL OR wait_event_type = ?)
                |)""".stripMargin
            )
          ) { statement =>
            statement.setString(1, queryPattern)
            waitEventType match
              case Some(value) =>
                statement.setString(2, value)
                statement.setString(3, value)
              case None =>
                statement.setNull(2, java.sql.Types.VARCHAR)
                statement.setNull(3, java.sql.Types.VARCHAR)
            Using.resource(statement.executeQuery()) { result =>
              result.next() && result.getBoolean(1)
            }
          }
        }
      }.flatMap { found =>
        if found == expected then IO.pure(true)
        else if System.nanoTime() >= deadline then IO.pure(false)
        else IO.sleep(20.millis) *> poll
      }
    poll

  private def scopeFixture(
      providerValue: String
  ): (ProviderMetadata, ScheduleRequest, ProviderId, DatasetId) =
    val providerId = right(ProviderId.from(providerValue))
    val datasetId = right(DatasetId.from(providerId, "city-schedule"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val dataset = right(
      DatasetDescriptor.from(
        datasetId,
        Some("City schedule"),
        SourceFormat.GtfsSchedule,
        Some(zone),
        Set.empty
      )
    )
    val staticFeedId = right(FeedId.from(providerId, "static-feed"))
    val staticScope = right(FeedIdentityScope.from(namespace, Set(datasetId)))
    val staticCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val staticFeed = right(
      FeedDescriptor.from(
        staticFeedId,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(staticScope),
        Vector(staticCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    val realtimeNamespace = SourceNamespace.forIdentityAuthority(
      right(IdentityAuthorityId.from(providerId, "realtime-identity"))
    )
    val realtimeRoles = Set(
      SourceReferenceRole.Direction,
      SourceReferenceRole.Route,
      SourceReferenceRole.Stop,
      SourceReferenceRole.Trip,
      SourceReferenceRole.Vehicle
    )
    val realtimeScopes = Vector(
      right(
        FeedIdentityScope.from(
          realtimeNamespace,
          Set(datasetId),
          realtimeRoles
        )
      ),
      right(FeedIdentityScope.from(namespace, Set(datasetId), realtimeRoles))
    )
    val realtimeCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.TripUpdates,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val realtimeFeed = right(
      FeedDescriptor.from(
        right(FeedId.from(providerId, "trip-updates")),
        FeedKind.TripUpdates,
        SourceFormat.GtfsRealtime,
        realtimeScopes,
        Vector(realtimeCapability),
        FeedUpdateSemantics.FullOnly
      )
    )
    val coverage = right(
      ProviderCoverage.from(
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        providerId,
        Some("Schedule provider"),
        coverage,
        Vector(dataset),
        Vector(staticFeed, realtimeFeed),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    val request = right(
      ScheduleRequest.from(
        metadata,
        staticFeedId,
        datasetId,
        namespace,
        AdmissionPurpose.Production
      )
    )
    (metadata, request, providerId, datasetId)

  private def scheduleArchive: Array[Byte] =
    val tables = Vector(
      "agency.txt" ->
        (
          "agency_id,agency_name,agency_url,agency_timezone\n" +
            "agency,Example Transit,https://example.test,Europe/Warsaw\n"
        ),
      "stops.txt" ->
        (
          "stop_id,stop_name,stop_lat,stop_lon,location_type,parent_station\n" +
            "stop-a,Origin,52.2300,21.0100,0,\n" +
            "stop-b,Destination,52.2400,21.0200,0,\n"
        ),
      "routes.txt" ->
        (
          "route_id,route_type,agency_id,route_short_name,route_long_name\n" +
            "route,3,agency,1,City bus\n"
        ),
      "trips.txt" ->
        (
          "route_id,service_id,trip_id,trip_headsign\n" +
            "route,service,trip,Central\n"
        ),
      "stop_times.txt" ->
        (
          "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n" +
            "trip,08:00:00,08:00:00,stop-a,1\n" +
            "trip,08:15:00,08:15:00,stop-b,2\n"
        ),
      "calendar.txt" ->
        (
          "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,start_date,end_date\n" +
            "service,1,1,1,1,1,1,1,20260101,20261231\n"
        ),
      "feed_info.txt" ->
        (
          "feed_publisher_name,feed_publisher_url,feed_lang,feed_start_date,feed_end_date,feed_version\n" +
            "Example Transit,https://example.test,en,20260101,20261231,same-source-label\n"
        )
    )
    zip(tables)

  private def realtimeSnapshot(
      metadata: ProviderMetadata,
      providerId: ProviderId,
      datasetId: DatasetId
  ): IO[FeedSnapshot[TripUpdate]] =
    val feedId = right(FeedId.from(providerId, "trip-updates"))
    val namespace = SourceNamespace.forIdentityAuthority(
      right(IdentityAuthorityId.from(providerId, "realtime-identity"))
    )
    for
      scope <- IO.fromEither(
        RealtimeFeedScope
          .from(
            metadata,
            feedId,
            datasetId,
            namespace,
            TransitCapability.TripUpdates,
            purpose = AdmissionPurpose.Production
          )
          .left
          .map(error => new IllegalStateException(error.toString))
      )
      request <- IO.fromEither(
        TripUpdatesRequest
          .from(scope, Instant.parse("2026-06-15T08:30:00Z"))
          .left
          .map(error => new IllegalStateException(error.toString))
      )
      input <- IO.fromEither(
        GtfsRealtimeInput
          .from(
            request,
            Resource.pure(Stream.emits[IO, Byte](realtimeBytes.toVector))
          )
          .left
          .map(error => new IllegalStateException(error.toString))
      )
      parsed <- GtfsRealtimeParser.parse(input)
      snapshot <- IO.fromEither(
        parsed.left
          .map(error => new IllegalStateException(error.diagnostic.toString))
          .flatMap {
            case GtfsRealtimeSnapshot.TripUpdates(value) => Right(value)
            case _ => Left(new IllegalStateException("unexpected capability"))
          }
      )
    yield snapshot

  private def realtimeBytes: Array[Byte] =
    val trip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip")
      .setRouteId("route")
      .setStartDate("20260615")
      .setStartTime("08:00:00")
      .build()
    val stop = GtfsRealtime.TripUpdate.StopTimeUpdate
      .newBuilder()
      .setStopSequence(2)
      .setStopId("stop-b")
      .setDeparture(
        GtfsRealtime.TripUpdate.StopTimeEvent.newBuilder().setDelay(-30)
      )
      .build()
    val update = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(trip)
      .addStopTimeUpdate(stop)
      .build()
    val entity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("trip-update-entity")
      .setTripUpdate(update)
      .build()
    val conflictingTrip = GtfsRealtime.TripDescriptor
      .newBuilder()
      .setTripId("trip")
      .setRouteId("conflicting-route")
      .setStartDate("20260615")
      .setStartTime("08:00:00")
    val conflictingUpdate = GtfsRealtime.TripUpdate
      .newBuilder()
      .setTrip(conflictingTrip)
      .build()
    val conflictingEntity = GtfsRealtime.FeedEntity
      .newBuilder()
      .setId("conflicting-trip-update-entity")
      .setTripUpdate(conflictingUpdate)
      .build()
    GtfsRealtime.FeedMessage
      .newBuilder()
      .setHeader(
        GtfsRealtime.FeedHeader
          .newBuilder()
          .setGtfsRealtimeVersion("2.0")
          .setIncrementality(
            GtfsRealtime.FeedHeader.Incrementality.FULL_DATASET
          )
          .setTimestamp(Instant.parse("2026-06-15T08:29:00Z").getEpochSecond)
          .setFeedVersion("same-source-label")
      )
      .addAllEntity(Vector(entity, conflictingEntity).asJava)
      .build()
      .toByteArray

  private def gtfsInput(
      request: ScheduleRequest,
      bytes: Array[Byte]
  ): GtfsScheduleInput[IO] =
    val source = ReplayableZipInput
      .from[IO](() =>
        Resource.pure(Stream.chunk(fs2.Chunk.array(bytes)).covary[IO])
      )
      .fold(
        error => throw new IllegalArgumentException(error.toString),
        identity
      )
    GtfsScheduleInput
      .from(request, source)
      .fold(
        error => throw new IllegalArgumentException(error.toString),
        identity
      )

  private def zip(tables: Vector[(String, String)]): Array[Byte] =
    val output = new ByteArrayOutputStream()
    val archive = new ZipOutputStream(output)
    tables.foreach { case (name, content) =>
      archive.putNextEntry(new ZipEntry(name))
      archive.write(content.getBytes(StandardCharsets.UTF_8))
      archive.closeEntry()
    }
    archive.close()
    output.toByteArray

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)
