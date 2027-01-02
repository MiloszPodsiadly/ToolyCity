package toolycity.realtime

import cats.effect.IO
import cats.syntax.all.*
import java.sql.Connection
import java.time.{DayOfWeek, Instant, LocalDate, ZoneOffset}
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.{Database, IntegrationServices, RealtimePersistenceTestSupport}
import toolycity.domain.*
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

private[realtime] object MixedLifecycleRetentionWorkload:
  final case class Fixture(
      runId: String,
      dueLifecycleCount: Int,
      retentionLifecycleCount: Int,
      dueDetailRows: Int,
      regionDueLifecycleCountsAtStart: Vector[Int],
      regionDueDetailRowsAtStart: Vector[Int],
      regionDueFinalizedCountsAtStart: Vector[Int],
      unmatchedObservationCount: Int,
      regionUnmatchedObservationCountsAtStart: Vector[Int],
      dueDetailsDeletedDuringTraffic: Int,
      dueLifecyclesFinalizedDuringTraffic: Int,
      unmatchedDeletedDuringTraffic: Int,
      regionDueDetailsDeletedDuringTraffic: Vector[Int],
      regionDueLifecyclesFinalizedDuringTraffic: Vector[Int],
      regionUnmatchedDeletedDuringTraffic: Vector[Int],
      progressObservedAt: FiniteDuration,
      progressOverlappedPublisher: Boolean,
      retentionCandidatePlan: Vector[String]
  )

  final case class Check(
      dueLifecycleRemaining: Long,
      dueSummaryCount: Long,
      dueDetailRowsRemaining: Long,
      regionDueLifecycleRemaining: Vector[Long],
      regionDueDetailsRemaining: Vector[Long],
      unmatchedObservationsRemaining: Long,
      regionUnmatchedObservationsRemaining: Vector[Long],
      retentionLifecycleRemaining: Long,
      retentionSummaryRemaining: Long,
      protectedCurrentTripDetails: Long,
      protectedCurrentLifecycleCount: Long,
      protectedGraceCount: Long,
      activeScheduleVersionCount: Long,
      protectedOvernightCount: Long,
      protectedReplayCount: Long,
      protectedReplaySummaryCount: Long,
      regionDueSummaryCounts: Vector[Long],
      dueDetailsDeletedDuringTraffic: Int,
      dueLifecyclesFinalizedDuringTraffic: Int,
      unmatchedDeletedDuringTraffic: Int,
      regionDueDetailsDeletedDuringTraffic: Vector[Int]
  ):
    def passed(fixture: Fixture): Boolean =
      dueLifecycleRemaining == 0L &&
        dueSummaryCount == fixture.dueLifecycleCount.toLong &&
        dueDetailRowsRemaining == 0L &&
        regionDueLifecycleRemaining.size == RegionCount &&
        regionDueLifecycleRemaining.forall(_ == 0L) &&
        regionDueDetailsRemaining.size == RegionCount &&
        regionDueDetailsRemaining.forall(_ == 0L) &&
        unmatchedObservationsRemaining == 0L &&
        retentionLifecycleRemaining == 0L &&
        retentionSummaryRemaining == 0L &&
        protectedCurrentTripDetails == RegionCount.toLong &&
        protectedCurrentLifecycleCount == RegionCount.toLong &&
        protectedGraceCount == RegionCount.toLong &&
        activeScheduleVersionCount == RegionCount.toLong &&
        protectedOvernightCount == RegionCount.toLong &&
        protectedReplayCount == fixture.dueLifecycleCount.toLong &&
        protectedReplaySummaryCount == fixture.dueLifecycleCount.toLong &&
        regionDueSummaryCounts == Vector.fill(RegionCount)(
          DueTripsPerRegion.toLong
        ) &&
        fixture.regionDueLifecycleCountsAtStart.size == RegionCount &&
        fixture.regionDueLifecycleCountsAtStart.forall(
          _ == DueTripsPerRegion
        ) &&
        fixture.regionDueDetailRowsAtStart.size == RegionCount &&
        fixture.regionDueDetailRowsAtStart.forall(_ > 0) &&
        fixture.regionDueFinalizedCountsAtStart.size == RegionCount &&
        fixture.regionDueFinalizedCountsAtStart.forall(_ == 0) &&
        regionUnmatchedObservationsRemaining.size == RegionCount &&
        regionUnmatchedObservationsRemaining.forall(_ == 0L) &&
        dueDetailsDeletedDuringTraffic > 0 &&
        regionDueDetailsDeletedDuringTraffic.size == RegionCount &&
        regionDueDetailsDeletedDuringTraffic.forall(_ > 0) &&
        dueLifecyclesFinalizedDuringTraffic > 0 &&
        fixture.regionDueLifecyclesFinalizedDuringTraffic.size == RegionCount &&
        fixture.regionDueLifecyclesFinalizedDuringTraffic.forall(_ > 0) &&
        fixture.regionUnmatchedDeletedDuringTraffic.size == RegionCount &&
        fixture.regionUnmatchedDeletedDuringTraffic.forall(_ > 0) &&
        fixture.progressOverlappedPublisher &&
        unmatchedDeletedDuringTraffic == fixture.unmatchedObservationCount

  private final case class Counts(
      dueLifecycleRemaining: Long,
      dueSummaryCount: Long,
      dueDetailRowsRemaining: Long,
      regionDueLifecycleRemaining: Vector[Long],
      regionDueDetailsRemaining: Vector[Long],
      regionDueActiveCounts: Vector[Long],
      regionDueFinalizedCounts: Vector[Long],
      unmatchedObservationsRemaining: Long,
      regionUnmatchedObservationsRemaining: Vector[Long],
      retentionLifecycleRemaining: Long,
      retentionSummaryRemaining: Long,
      protectedCurrentTripDetails: Long,
      protectedCurrentLifecycleCount: Long,
      protectedGraceCount: Long,
      activeScheduleVersionCount: Long,
      protectedOvernightCount: Long,
      protectedReplayCount: Long,
      protectedReplaySummaryCount: Long,
      regionDueSummaryCounts: Vector[Long]
  ):
    def completed(fixture: Fixture): Boolean =
      dueLifecycleRemaining == 0L &&
        dueSummaryCount == fixture.dueLifecycleCount.toLong &&
        dueDetailRowsRemaining == 0L &&
        regionDueLifecycleRemaining.size == RegionCount &&
        regionDueLifecycleRemaining.forall(_ == 0L) &&
        regionDueDetailsRemaining.size == RegionCount &&
        regionDueDetailsRemaining.forall(_ == 0L) &&
        unmatchedObservationsRemaining == 0L &&
        retentionLifecycleRemaining == 0L &&
        retentionSummaryRemaining == 0L &&
        protectedCurrentTripDetails == RegionCount.toLong &&
        protectedCurrentLifecycleCount == RegionCount.toLong &&
        protectedGraceCount == RegionCount.toLong &&
        activeScheduleVersionCount == RegionCount.toLong &&
        protectedOvernightCount == RegionCount.toLong &&
        protectedReplayCount == fixture.dueLifecycleCount.toLong &&
        protectedReplaySummaryCount == fixture.dueLifecycleCount.toLong &&
        regionDueFinalizedCounts == Vector.fill(RegionCount)(
          DueTripsPerRegion.toLong
        ) &&
        regionDueSummaryCounts == Vector.fill(RegionCount)(
          DueTripsPerRegion.toLong
        ) &&
        regionUnmatchedObservationsRemaining.size == RegionCount &&
        regionUnmatchedObservationsRemaining.forall(_ == 0L)

    def toCheck(fixture: Fixture): Check =
      Check(
        dueLifecycleRemaining = dueLifecycleRemaining,
        dueSummaryCount = dueSummaryCount,
        dueDetailRowsRemaining = dueDetailRowsRemaining,
        regionDueLifecycleRemaining = regionDueLifecycleRemaining,
        regionDueDetailsRemaining = regionDueDetailsRemaining,
        unmatchedObservationsRemaining = unmatchedObservationsRemaining,
        regionUnmatchedObservationsRemaining =
          regionUnmatchedObservationsRemaining,
        retentionLifecycleRemaining = retentionLifecycleRemaining,
        retentionSummaryRemaining = retentionSummaryRemaining,
        protectedCurrentTripDetails = protectedCurrentTripDetails,
        protectedCurrentLifecycleCount = protectedCurrentLifecycleCount,
        protectedGraceCount = protectedGraceCount,
        activeScheduleVersionCount = activeScheduleVersionCount,
        protectedOvernightCount = protectedOvernightCount,
        protectedReplayCount = protectedReplayCount,
        protectedReplaySummaryCount = protectedReplaySummaryCount,
        regionDueSummaryCounts = regionDueSummaryCounts,
        dueDetailsDeletedDuringTraffic = fixture.dueDetailsDeletedDuringTraffic,
        dueLifecyclesFinalizedDuringTraffic =
          fixture.dueLifecyclesFinalizedDuringTraffic,
        unmatchedDeletedDuringTraffic = fixture.unmatchedDeletedDuringTraffic,
        regionDueDetailsDeletedDuringTraffic =
          fixture.regionDueDetailsDeletedDuringTraffic
      )

  private final case class TripFixture(
      trip: Trip,
      reference: TripReference
  )

  private final case class RegionFixture(
      index: Int,
      regionId: RegionId,
      regionName: String,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      namespace: SourceNamespace,
      vehicleFeedId: FeedId,
      metadata: ProviderMetadata,
      scheduleRequest: ScheduleRequest,
      version: ScheduleVersion,
      serviceDate: ServiceDate,
      calendar: ServiceCalendar,
      scope: FeedSnapshotScope,
      position: GeoPosition,
      dueTrips: Vector[TripFixture],
      protectedCurrent: TripFixture,
      protectedOvernight: TripFixture,
      protectedGrace: TripFixture,
      retentionTripIds: Vector[String]
  )

  private final case class ConcurrentProgress(
      dueDetailsRemaining: Long,
      unmatchedRemaining: Long,
      dueFinalized: Long,
      dueTerminalRemaining: Long,
      regionDueDetailsRemaining: Vector[Long],
      regionDueFinalized: Vector[Long],
      regionDueActiveCounts: Vector[Long],
      regionUnmatchedRemaining: Vector[Long],
      observedAt: FiniteDuration
  )

  private val RegionDefinitions = RealtimePublisherFixtures.performanceRegions
  private[realtime] val RegionCount = RegionDefinitions.size
  private val DueTripsPerRegion = 6
  private val DueTripCount = RegionCount * DueTripsPerRegion
  private val RetentionLifecycleCount = 10
  private val UnmatchedObservationCount = 10
  private val SmallTripHistoryRows = 8
  private val HotTripHistoryRows = 48
  private val ProtectedCurrentTripId = "protected-current"
  private val ProtectedOvernightTripId = "protected-overnight"
  private val ProtectedGraceTripId = "protected-grace"
  private val RetentionTripPrefix = "retention-"
  private val MixedProgressTimeout = 20.seconds
  private val lastGeneratedReceivedAtMicros = new AtomicLong(0L)

  final case class Prepared(
      runId: String,
      dueLifecycleCount: Int,
      retentionLifecycleCount: Int,
      dueDetailRows: Int,
      regionDueLifecycleCountsAtStart: Vector[Int],
      regionDueDetailRowsAtStart: Vector[Int],
      regionDueFinalizedCountsAtStart: Vector[Int],
      unmatchedObservationCount: Int
  )

  def prepare(database: Database): IO[Prepared] =
    val runId = UUID.randomUUID().toString.replace("-", "")
    val regionFixtures =
      Vector.tabulate(RegionCount)(index => regionFixture(runId, index))
    for
      _ <- regionFixtures.traverse_(importRegion(database, _))
      _ <- regionFixtures.traverse_(seedRegionObservations(database, runId, _))
      _ <- regionFixtures.traverse_(insertRetentionMarkers(database, runId, _))
      _ <- regionFixtures.traverse_(markGraceLifecycleWithinGrace(database, _))
      expectedDetailRows = RegionCount * (
        HotTripHistoryRows + (DueTripsPerRegion - 1) * SmallTripHistoryRows
      )
      expectedDetailsPerRegion = HotTripHistoryRows +
        (DueTripsPerRegion - 1) * SmallTripHistoryRows
      initial <- readCounts(database, runId)
      _ <- IO.raiseWhen(
        initial.dueDetailRowsRemaining != expectedDetailRows.toLong ||
          initial.regionDueLifecycleRemaining != Vector.fill(RegionCount)(
            DueTripsPerRegion.toLong
          ) ||
          initial.regionDueActiveCounts != Vector.fill(RegionCount)(
            DueTripsPerRegion.toLong
          ) ||
          initial.regionDueDetailsRemaining != Vector.fill(RegionCount)(
            expectedDetailsPerRegion.toLong
          ) ||
          initial.regionDueFinalizedCounts != Vector.fill(RegionCount)(0L) ||
          initial.dueSummaryCount != 0L ||
          initial.unmatchedObservationsRemaining != 0L
      )(
        new IllegalStateException(
          "mixed workload seed counts differ: due=" +
            initial.dueDetailRowsRemaining + "/" + expectedDetailRows +
            " region_lifecycles=" +
            initial.regionDueLifecycleRemaining.mkString(",") +
            " region_active=" + initial.regionDueActiveCounts.mkString(",") +
            " region_details=" + initial.regionDueDetailsRemaining.mkString(
              ","
            ) +
            " region_finalized=" + initial.regionDueFinalizedCounts.mkString(
              ","
            ) +
            " summaries=" + initial.dueSummaryCount +
            " unmatched=" + initial.unmatchedObservationsRemaining +
            "/0 before the measured window"
        )
      )
    yield Prepared(
      runId = runId,
      dueLifecycleCount = DueTripCount,
      retentionLifecycleCount = RetentionLifecycleCount,
      dueDetailRows = expectedDetailRows,
      regionDueLifecycleCountsAtStart =
        initial.regionDueActiveCounts.map(_.toInt),
      regionDueDetailRowsAtStart =
        initial.regionDueDetailsRemaining.map(_.toInt),
      regionDueFinalizedCountsAtStart =
        initial.regionDueFinalizedCounts.map(_.toInt),
      unmatchedObservationCount = UnmatchedObservationCount
    )

  def activateAndAwaitConcurrentProgress(
      database: Database,
      prepared: Prepared,
      trafficEnded: cats.effect.Deferred[IO, Unit],
      adminDataSource: DataSource
  ): IO[Fixture] =
    if prepared == null || trafficEnded == null || adminDataSource == null then
      IO.raiseError(
        new IllegalArgumentException("mixed traffic gate is missing")
      )
    else
      val activate =
        activateUnmatchedObservations(database, prepared.runId).flatMap {
          unmatchedAtWindowStart =>
            readConcurrentProgress(database, prepared.runId).flatMap {
              baseline =>
                val expectedRegionUnmatched =
                  unmatchedAtWindowStart.map(_.toLong)
                val baselineValid =
                  baseline.regionDueActiveCounts == prepared.regionDueLifecycleCountsAtStart
                    .map(_.toLong) &&
                    baseline.regionDueFinalized == prepared.regionDueFinalizedCountsAtStart
                      .map(_.toLong) &&
                    baseline.regionDueDetailsRemaining == prepared.regionDueDetailRowsAtStart
                      .map(_.toLong) &&
                    baseline.regionUnmatchedRemaining == expectedRegionUnmatched &&
                    baseline.unmatchedRemaining == unmatchedAtWindowStart.sum.toLong
                IO.raiseWhen(!baselineValid)(
                  new IllegalStateException(
                    "mixed workload measured-window baseline changed before activation: " +
                      "active=" + baseline.regionDueActiveCounts.mkString(",") +
                      " finalized=" + baseline.regionDueFinalized.mkString(
                        ","
                      ) +
                      " details=" + baseline.regionDueDetailsRemaining.mkString(
                        ","
                      ) +
                      " unmatched=" + baseline.regionUnmatchedRemaining
                        .mkString(",")
                  )
                ) *>
                  makeUnmatchedObservationsEligible(
                    adminDataSource,
                    prepared.runId
                  ) *>
                  Vector
                    .tabulate(RegionCount)(index =>
                      markDueLifecyclesTerminal(
                        database,
                        regionFixture(prepared.runId, index)
                      )
                    )
                    .sequence_ *>
                  awaitDueFinalization(database, prepared.runId) *>
                  makeDueLifecycleDetailsEligible(database, prepared.runId)
                    .flatMap { retentionCandidatePlan =>
                      awaitConcurrentWorkerProgress(
                        database,
                        prepared.runId,
                        prepared.dueDetailRows,
                        trafficEnded
                      ).map { progress =>
                        val unmatchedAtStart = unmatchedAtWindowStart.sum
                        val regionDetailsDeleted =
                          baseline.regionDueDetailsRemaining
                            .zip(progress.regionDueDetailsRemaining)
                            .map { case (starting, remaining) =>
                              (starting - remaining).toInt
                            }
                        val regionLifecyclesFinalized =
                          baseline.regionDueFinalized
                            .zip(progress.regionDueFinalized)
                            .map { case (starting, finalized) =>
                              (finalized - starting).toInt
                            }
                        Fixture(
                          runId = prepared.runId,
                          dueLifecycleCount = prepared.dueLifecycleCount,
                          retentionLifecycleCount =
                            prepared.retentionLifecycleCount,
                          dueDetailRows = prepared.dueDetailRows,
                          regionDueLifecycleCountsAtStart =
                            baseline.regionDueActiveCounts.map(_.toInt),
                          regionDueDetailRowsAtStart =
                            baseline.regionDueDetailsRemaining.map(_.toInt),
                          regionDueFinalizedCountsAtStart =
                            baseline.regionDueFinalized.map(_.toInt),
                          unmatchedObservationCount = unmatchedAtStart,
                          regionUnmatchedObservationCountsAtStart =
                            unmatchedAtWindowStart,
                          dueDetailsDeletedDuringTraffic =
                            regionDetailsDeleted.sum,
                          dueLifecyclesFinalizedDuringTraffic =
                            regionLifecyclesFinalized.sum,
                          unmatchedDeletedDuringTraffic =
                            unmatchedAtStart - progress.unmatchedRemaining.toInt,
                          regionDueDetailsDeletedDuringTraffic =
                            regionDetailsDeleted,
                          regionDueLifecyclesFinalizedDuringTraffic =
                            regionLifecyclesFinalized,
                          regionUnmatchedDeletedDuringTraffic =
                            unmatchedAtWindowStart
                              .zip(progress.regionUnmatchedRemaining)
                              .map { case (starting, remaining) =>
                                starting - remaining.toInt
                              },
                          progressObservedAt = progress.observedAt,
                          progressOverlappedPublisher = false,
                          retentionCandidatePlan = retentionCandidatePlan
                        )
                      }
                    }
            }
        }

      RealtimePipelinePerformanceProfile.awaitBeforeTrafficEnds(
        activate,
        trafficEnded
      )

  private def activateUnmatchedObservations(
      database: Database,
      runId: String
  ): IO[Vector[Int]] =
    val regions =
      Vector.tabulate(RegionCount)(index => regionFixture(runId, index))
    val expectedPerRegion = UnmatchedObservationCount / RegionCount
    val insert = regions.traverse_ { region =>
      val observations = (0 until expectedPerRegion).toVector.map { index =>
        (
          "orphan-" + runId + "-" + region.index + "-" + index,
          unresolvedReference(
            region.namespace,
            "orphan-" + runId + "-" + index
          ),
          None,
          None
        )
      }
      persistObservations(database, region, observations)
    }
    insert *> database.transaction { connection =>
      val countsAtWindowStart = Vector.tabulate(RegionCount)(index =>
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_vehicle_observations
            |WHERE provider_id = ? AND trip_instance_id IS NULL
            |  AND source_trip_id LIKE ?""".stripMargin,
          runId + "-region-" + index,
          "%orphan-" + runId + "-%"
        ).toInt
      )
      if countsAtWindowStart != Vector.fill(RegionCount)(expectedPerRegion) then
        throw new IllegalStateException(
          "mixed unmatched fixture was not fully present at the measured-window boundary: " +
            countsAtWindowStart.mkString(",")
        )
      countsAtWindowStart
    }

  private def makeUnmatchedObservationsEligible(
      adminDataSource: DataSource,
      runId: String
  ): IO[Unit] =
    IO.blocking {
      Using.resource(adminDataSource.getConnection()) { connection =>
        Using.resource(
          connection.prepareStatement(
            """UPDATE toolycity.realtime_vehicle_observations
              |SET received_at = transaction_timestamp() - interval '20 minutes',
              |    snapshot_received_at = transaction_timestamp() - interval '20 minutes',
              |    observed_at = transaction_timestamp() - interval '20 minutes'
              |WHERE provider_id LIKE ? AND trip_instance_id IS NULL
              |  AND source_trip_id LIKE ?""".stripMargin
          )
        ) { statement =>
          statement.setString(1, runId + "-region-%")
          statement.setString(2, "%orphan-" + runId + "-%")
          val updated = statement.executeUpdate()
          if updated != UnmatchedObservationCount then
            throw new IllegalStateException(
              "mixed unmatched fixture could not be made retention eligible: " +
                updated + "/" + UnmatchedObservationCount
            )
        }
      }
    }

  def awaitAndVerify(
      database: Database,
      fixture: Fixture,
      timeout: FiniteDuration
  ): IO[Check] =
    def poll: IO[Counts] =
      readCounts(database, fixture.runId).flatMap { counts =>
        if counts.completed(fixture) then IO.pure(counts)
        else IO.sleep(100.millis) *> poll
      }

    poll.timeout(timeout).map(_.toCheck(fixture))

  private def importRegion(
      database: Database,
      region: RegionFixture
  ): IO[Unit] =
    database.catalog.putRegion(
      right(Region.from(region.regionId, Some(region.regionName)))
    ) *>
      database.catalog.registerProviderMetadata(region.metadata) *>
      IntegrationServices.importSchedule(
        database,
        region.scheduleRequest,
        region.version,
        scheduleRecords(region)
      ) *>
      database.scheduleImports
        .activate(region.versionId, region.serviceDate.value)

  private def seedRegionObservations(
      database: Database,
      runId: String,
      region: RegionFixture
  ): IO[Unit] =
    val historyVehicle = right(
      VehicleId.from(region.namespace, "vehicle-history")
    )
    val dueHistory = region.dueTrips.zipWithIndex.traverse_ {
      case (trip, index) =>
        val rows =
          if index == 0 then HotTripHistoryRows else SmallTripHistoryRows
        (0 until rows).toVector.traverse_(row =>
          persistObservation(
            database,
            region,
            "due-" + index + "-" + row,
            trip.reference,
            Some(historyVehicle),
            None
          )
        )
    }
    val current = persistObservation(
      database,
      region,
      "protected-current",
      region.protectedCurrent.reference,
      Some(historyVehicle),
      None
    )
    val overnightVehicle = right(
      VehicleId.from(region.namespace, "vehicle-overnight")
    )
    val overnight = persistObservation(
      database,
      region,
      "protected-overnight",
      region.protectedOvernight.reference,
      Some(overnightVehicle),
      None
    )
    val graceVehicle = right(VehicleId.from(region.namespace, "vehicle-grace"))
    val grace = persistObservation(
      database,
      region,
      "protected-grace",
      region.protectedGrace.reference,
      Some(graceVehicle),
      None
    )
    dueHistory *> current *> overnight *> grace

  private def persistObservation(
      database: Database,
      region: RegionFixture,
      suffix: String,
      reference: TripReference,
      vehicle: Option[VehicleId],
      receivedAtOverride: Option[Instant]
  ): IO[Unit] =
    persistObservations(
      database,
      region,
      Vector((suffix, reference, vehicle, receivedAtOverride))
    )

  private def persistObservations(
      database: Database,
      region: RegionFixture,
      observations: Vector[
        (String, TripReference, Option[VehicleId], Option[Instant])
      ]
  ): IO[Unit] =
    if observations.isEmpty then IO.unit
    else {
      val source = right(
        RealtimeSourceContext.from(
          region.datasetId,
          region.namespace,
          region.vehicleFeedId
        )
      )
      val recordsWithReceipt = observations.map {
        case (suffix, reference, vehicle, overrideAt) =>
          val receivedAt = overrideAt
            .getOrElse(nextReceivedAt())
            .truncatedTo(java.time.temporal.ChronoUnit.MICROS)
          val observationMetadata = right(
            ObservationMetadata.from(
              source,
              ObservationIdentityEvidence.NoStableId,
              Some(receivedAt),
              None,
              None,
              receivedAt
            )
          )
          val observation = right(
            PositionedVehicleObservation.from(
              observationMetadata,
              region.position,
              PositionEvidence.Estimated,
              vehicle,
              Some(reference),
              None,
              None,
              None,
              None,
              None,
              None,
              None,
              None
            )
          )
          val entity = right(
            FeedEntityId.from(region.vehicleFeedId, "mixed-" + suffix)
          )
          right(
            FeedRecord.from(
              Some(right(FeedEntityKey.from(region.scope, entity))),
              observation
            )
          ) -> receivedAt
      }
      val records = recordsWithReceipt.map(_._1)
      val batch = right(
        FeedSnapshotResult.records(
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          records
        )
      )
      val snapshotReceivedAt = recordsWithReceipt.map(_._2).max
      val snapshot = right(
        FeedSnapshot.vehiclePositions(
          region.scope,
          batch,
          None,
          snapshotReceivedAt
        )
      )
      val brokerAppendedAt = Instant
        .now()
        .truncatedTo(
          java.time.temporal.ChronoUnit.MICROS
        )
      RealtimePersistenceTestSupport
        .processVehicleSnapshot(database, snapshot, Some(brokerAppendedAt))
        .flatMap { result =>
          if result.storedObservations == observations.size then IO.unit
          else
            IO.raiseError(
              new IllegalStateException(
                "mixed workload observations were not durably stored: " +
                  result.storedObservations + "/" + observations.size
              )
            )
        }
        .handleErrorWith(error =>
          IO.raiseError(
            new IllegalStateException(
              "mixed workload observations failed for region " + region.index,
              error
            )
          )
        )
    }

  private def nextReceivedAt(): Instant =
    val now = Instant.now()
    val nowMicros = Math.addExact(
      Math.multiplyExact(now.getEpochSecond, 1000000L),
      now.getNano.toLong / 1000L
    )
    val receivedAtMicros = lastGeneratedReceivedAtMicros.updateAndGet(
      previous => math.max(nowMicros, previous + 1L)
    )
    Instant.ofEpochSecond(
      Math.floorDiv(receivedAtMicros, 1000000L),
      Math.floorMod(receivedAtMicros, 1000000L) * 1000L
    )

  private def markDueLifecyclesTerminal(
      database: Database,
      region: RegionFixture
  ): IO[Unit] =
    region.dueTrips.zipWithIndex.traverse_ { case (fixture, index) =>
      val (outcome, reason) = index % 3 match
        case 0 => "completed" -> "authoritative_source_completion"
        case 1 => "cancelled" -> "authoritative_cancellation"
        case _ => "expired" -> "inactive_expiry"
      database.transaction { connection =>
        Using.resource(
          connection.prepareStatement(
            """UPDATE toolycity.realtime_trip_lifecycle
              |SET lifecycle_state = 'terminal',
              |    terminal_outcome = ?,
              |    terminal_reason = ?,
              |    terminal_at = transaction_timestamp() - interval '31 minutes',
              |    terminal_event_id = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_event_id END,
              |    terminal_accepted_at = transaction_timestamp() - interval '31 minutes',
              |    terminal_cutoff_at = transaction_timestamp() - interval '1 minute',
              |    terminal_source_dataset_id = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_source_dataset_id END,
              |    terminal_source_feed_id = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_source_feed_id END,
              |    terminal_source_scope_id = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_source_scope_id END,
              |    terminal_source_namespace_kind = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_source_namespace_kind END,
              |    terminal_source_namespace_value = CASE WHEN ? = 'expired'
              |      THEN NULL ELSE last_source_namespace_value END,
              |    updated_at = transaction_timestamp()
              |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
              |  AND trip_id = ? AND lifecycle_state IN ('active', 'stale')""".stripMargin
          )
        ) { statement =>
          statement.setString(1, outcome)
          statement.setString(2, reason)
          statement.setString(3, outcome)
          statement.setString(4, outcome)
          statement.setString(5, outcome)
          statement.setString(6, outcome)
          statement.setString(7, outcome)
          statement.setString(8, outcome)
          statement.setString(9, region.providerId.value)
          statement.setString(10, region.datasetId.value)
          statement.setString(11, region.versionId.value)
          statement.setString(12, fixture.trip.id.value)
          if statement.executeUpdate() != 1 then
            throw new IllegalStateException(
              "mixed workload due lifecycle was not available"
            )
        }
      }
    }

  private def markGraceLifecycleWithinGrace(
      database: Database,
      region: RegionFixture
  ): IO[Unit] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """UPDATE toolycity.realtime_trip_lifecycle
            |SET lifecycle_state = 'terminal',
            |    terminal_outcome = 'completed',
            |    terminal_reason = 'authoritative_source_completion',
            |    terminal_at = transaction_timestamp() - interval '5 minutes',
            |    terminal_event_id = last_event_id,
            |    terminal_accepted_at = transaction_timestamp() - interval '5 minutes',
            |    terminal_cutoff_at = transaction_timestamp() + interval '25 minutes',
            |    terminal_source_dataset_id = last_source_dataset_id,
            |    terminal_source_feed_id = last_source_feed_id,
            |    terminal_source_scope_id = last_source_scope_id,
            |    terminal_source_namespace_kind = last_source_namespace_kind,
            |    terminal_source_namespace_value = last_source_namespace_value,
            |    updated_at = transaction_timestamp()
            |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
            |  AND trip_id = ? AND lifecycle_state IN ('active', 'stale')""".stripMargin
        )
      ) { statement =>
        statement.setString(1, region.providerId.value)
        statement.setString(2, region.datasetId.value)
        statement.setString(3, region.versionId.value)
        statement.setString(4, region.protectedGrace.trip.id.value)
        if statement.executeUpdate() != 1 then
          throw new IllegalStateException(
            "mixed workload grace lifecycle was not available"
          )
      }
    }

  private def insertRetentionMarkers(
      database: Database,
      runId: String,
      region: RegionFixture
  ): IO[Unit] =
    region.retentionTripIds.traverse_ { tripId =>
      database.transaction { connection =>
        Using.Manager { use =>
          val lifecycle = use(
            connection.prepareStatement(
              """INSERT INTO toolycity.realtime_trip_lifecycle
                |  (provider_id, dataset_id, version_id, trip_id, service_date,
                |   occurrence_kind, occurrence_start_seconds, lifecycle_state,
                |   tracking_started_at, first_actual_at, last_actual_at,
                |   accepted_observation_count, last_event_id,
                |   last_source_dataset_id, last_source_feed_id, last_source_scope_id,
                |   last_source_namespace_kind, last_source_namespace_value,
                |   terminal_outcome, terminal_reason, terminal_at, terminal_event_id,
                |   terminal_accepted_at, terminal_cutoff_at,
                |   terminal_source_dataset_id, terminal_source_feed_id,
                |   terminal_source_scope_id, terminal_source_namespace_kind,
                |   terminal_source_namespace_value, finalized_at,
                |   details_eligible_at, replay_protection_until)
                |SELECT base.provider_id, base.dataset_id, base.version_id, ?,
                |       base.service_date, 'scheduled', NULL, 'purged',
                |       transaction_timestamp() - interval '10 days', NULL, NULL, 0,
                |       base.last_event_id, base.last_source_dataset_id,
                |       base.last_source_feed_id, base.last_source_scope_id,
                |       base.last_source_namespace_kind, base.last_source_namespace_value,
                |       'completed', 'authoritative_source_completion',
                |       transaction_timestamp() - interval '10 days',
                |       base.last_event_id,
                |       transaction_timestamp() - interval '10 days',
                |       transaction_timestamp() - interval '10 days' + interval '30 minutes',
                |       base.last_source_dataset_id, base.last_source_feed_id,
                |       base.last_source_scope_id, base.last_source_namespace_kind,
                |       base.last_source_namespace_value,
                |       transaction_timestamp() - interval '9 days',
                |       transaction_timestamp() - interval '8 days',
                |       transaction_timestamp() - interval '7 days'
                |FROM toolycity.realtime_trip_lifecycle AS base
                |WHERE base.provider_id = ? AND base.dataset_id = ?
                |  AND base.version_id = ? AND base.trip_id = ?""".stripMargin
            )
          )
          lifecycle.setString(1, tripId)
          lifecycle.setString(2, region.providerId.value)
          lifecycle.setString(3, region.datasetId.value)
          lifecycle.setString(4, region.versionId.value)
          lifecycle.setString(5, region.dueTrips.head.trip.id.value)
          if lifecycle.executeUpdate() != 1 then
            throw new IllegalStateException(
              "mixed workload retention lifecycle was not seeded"
            )

          val summary = use(
            connection.prepareStatement(
              """INSERT INTO toolycity.realtime_trip_summary
                |  (provider_id, dataset_id, version_id, trip_id, service_date,
                |   occurrence_kind, occurrence_start_seconds, terminal_outcome,
                |   terminal_reason, planned_start_at, planned_end_at,
                |   first_actual_at, last_actual_at, accepted_observation_count,
                |   actual_span_microseconds, terminal_at, terminal_event_id,
                |   terminal_accepted_at, terminal_source_dataset_id,
                |   terminal_source_feed_id, terminal_source_scope_id,
                |   terminal_source_namespace_kind, terminal_source_namespace_value,
                |   finalized_at, expires_at)
                |SELECT base.provider_id, base.dataset_id, base.version_id, ?,
                |       base.service_date, 'scheduled', NULL, 'completed',
                |       'authoritative_source_completion', NULL, NULL, NULL, NULL,
                |       0, NULL, transaction_timestamp() - interval '10 days',
                |       base.last_event_id,
                |       transaction_timestamp() - interval '10 days',
                |       base.last_source_dataset_id, base.last_source_feed_id,
                |       base.last_source_scope_id, base.last_source_namespace_kind,
                |       base.last_source_namespace_value,
                |       transaction_timestamp() - interval '9 days',
                |       transaction_timestamp() - interval '1 day'
                |FROM toolycity.realtime_trip_lifecycle AS base
                |WHERE base.provider_id = ? AND base.dataset_id = ?
                |  AND base.version_id = ? AND base.trip_id = ?""".stripMargin
            )
          )
          summary.setString(1, tripId)
          summary.setString(2, region.providerId.value)
          summary.setString(3, region.datasetId.value)
          summary.setString(4, region.versionId.value)
          summary.setString(5, region.dueTrips.head.trip.id.value)
          if summary.executeUpdate() != 1 then
            throw new IllegalStateException(
              "mixed workload expired retention summary was not seeded"
            )
        }.get
      }
    }

  private def awaitConcurrentWorkerProgress(
      database: Database,
      runId: String,
      initialDueDetailRows: Int,
      trafficEnded: cats.effect.Deferred[IO, Unit]
  ): IO[ConcurrentProgress] =
    def poll: IO[ConcurrentProgress] =
      readConcurrentProgress(database, runId).flatMap { progress =>
        val deletedDuringTraffic =
          initialDueDetailRows.toLong - progress.dueDetailsRemaining
        val detailsPerRegion =
          HotTripHistoryRows + (DueTripsPerRegion - 1) * SmallTripHistoryRows
        val everyRegionProgressed = progress.regionDueDetailsRemaining.size ==
          RegionCount && progress.regionDueDetailsRemaining.forall(
            _ < detailsPerRegion.toLong
          )
        if progress.dueFinalized > 0L && deletedDuringTraffic > 0L &&
          progress.unmatchedRemaining == 0L && everyRegionProgressed
          && progress.regionDueFinalized.size == RegionCount &&
          progress.regionDueFinalized.forall(_ > 0L) &&
          progress.regionUnmatchedRemaining.size == RegionCount &&
          progress.regionUnmatchedRemaining.forall(_ == 0L)
        then IO.pure(progress)
        else IO.sleep(100.millis) *> poll
      }

    poll.timeoutTo(
      MixedProgressTimeout,
      readConcurrentProgress(database, runId).flatMap { progress =>
        IO.raiseError(
          new IllegalStateException(
            "lifecycle/retention progress timeout: due_details=" +
              progress.dueDetailsRemaining + "/" + initialDueDetailRows +
              " finalized=" + progress.dueFinalized +
              " terminal=" + progress.dueTerminalRemaining +
              " unmatched=" + progress.unmatchedRemaining +
              " region_details=" +
              progress.regionDueDetailsRemaining.mkString(",")
          )
        )
      }
    )

  private def awaitDueFinalization(
      database: Database,
      runId: String
  ): IO[Unit] =
    def poll: IO[Long] =
      readConcurrentProgress(database, runId).map(_.dueFinalized).flatMap {
        finalized =>
          if finalized == DueTripCount.toLong then IO.pure(finalized)
          else IO.sleep(100.millis) *> poll
      }

    poll
      .timeoutTo(
        MixedProgressTimeout,
        IO.raiseError(
          new IllegalStateException(
            "trip lifecycle worker did not finalize the due mixed fixture"
          )
        )
      )
      .void

  private def makeDueLifecycleDetailsEligible(
      database: Database,
      runId: String
  ): IO[Vector[String]] =
    database.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """UPDATE toolycity.realtime_trip_lifecycle
            |SET details_eligible_at = transaction_timestamp() - interval '1 second',
            |    updated_at = transaction_timestamp()
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state = 'finalized'
            |  AND details_eligible_at > transaction_timestamp()""".stripMargin
        )
      ) { statement =>
        statement.setString(1, runId + "-region-%")
        val updated = statement.executeUpdate()
        if updated != DueTripCount then
          throw new IllegalStateException(
            "mixed due detail retention grace could not be aged after finalization"
          )
      }
      explainRetentionCandidateSelection(connection)
    }

  private def explainRetentionCandidateSelection(
      connection: Connection
  ): Vector[String] =
    Using.resource(
      connection.prepareStatement(
        """EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
          |WITH eligible AS MATERIALIZED (
          |  SELECT lifecycle.lifecycle_id, instance.trip_instance_id
          |  FROM toolycity.realtime_trip_lifecycle AS lifecycle
          |  JOIN toolycity.realtime_trip_instances AS instance
          |    ON instance.provider_id = lifecycle.provider_id
          |   AND instance.dataset_id = lifecycle.dataset_id
          |   AND instance.version_id = lifecycle.version_id
          |   AND instance.trip_id = lifecycle.trip_id
          |   AND instance.service_date = lifecycle.service_date
          |   AND instance.occurrence_kind = lifecycle.occurrence_kind
          |   AND instance.occurrence_start_seconds IS NOT DISTINCT FROM
          |       lifecycle.occurrence_start_seconds
          |  WHERE lifecycle.lifecycle_state = 'finalized'
          |    AND lifecycle.details_eligible_at <= transaction_timestamp()
          |    AND EXISTS (
          |      SELECT 1 FROM toolycity.realtime_trip_summary AS summary
          |      WHERE summary.provider_id = lifecycle.provider_id
          |        AND summary.dataset_id = lifecycle.dataset_id
          |        AND summary.version_id = lifecycle.version_id
          |        AND summary.trip_id = lifecycle.trip_id
          |        AND summary.service_date = lifecycle.service_date
          |        AND summary.occurrence_kind = lifecycle.occurrence_kind
          |        AND summary.occurrence_start_seconds IS NOT DISTINCT FROM
          |            lifecycle.occurrence_start_seconds
          |        AND summary.terminal_outcome = lifecycle.terminal_outcome
          |        AND summary.terminal_reason = lifecycle.terminal_reason
          |    )
          |    AND EXISTS (
          |      SELECT 1
          |      FROM toolycity.realtime_vehicle_observations AS observation
          |      WHERE observation.trip_instance_id = instance.trip_instance_id
          |        AND NOT EXISTS (
          |          SELECT 1
          |          FROM toolycity.realtime_latest_vehicle_state AS latest
          |          WHERE (latest.position_received_at, latest.position_observation_id) =
          |                (observation.received_at, observation.observation_id)
          |             OR (latest.status_received_at, latest.status_observation_id) =
          |                (observation.received_at, observation.observation_id)
          |        )
          |    )
          |  ORDER BY lifecycle.details_eligible_at, lifecycle.lifecycle_id
          |  LIMIT 4
          |), candidates AS MATERIALIZED (
          |  SELECT eligible.lifecycle_id, candidate.received_at,
          |         candidate.observation_id
          |  FROM eligible
          |  CROSS JOIN LATERAL (
          |    SELECT observation.received_at, observation.observation_id
          |    FROM toolycity.realtime_vehicle_observations AS observation
          |    WHERE observation.trip_instance_id = eligible.trip_instance_id
          |      AND NOT EXISTS (
          |        SELECT 1 FROM toolycity.realtime_latest_vehicle_state AS latest
          |        WHERE (latest.position_received_at, latest.position_observation_id) =
          |              (observation.received_at, observation.observation_id)
          |           OR (latest.status_received_at, latest.status_observation_id) =
          |              (observation.received_at, observation.observation_id)
          |      )
          |    ORDER BY observation.received_at, observation.observation_id
          |    LIMIT 1
          |  ) AS candidate
          |)
          |SELECT lifecycle_id, received_at, observation_id FROM candidates""".stripMargin
      )
    ) { statement =>
      Using.resource(statement.executeQuery()) { rows =>
        val plan = Vector.newBuilder[String]
        while rows.next() do plan += rows.getString(1)
        plan.result()
      }
    }

  private def readConcurrentProgress(
      database: Database,
      runId: String
  ): IO[ConcurrentProgress] =
    database
      .transaction { connection =>
        ConcurrentProgress(
          count(
            connection,
            """SELECT count(*)
            |FROM toolycity.realtime_vehicle_observations AS observation
            |JOIN toolycity.realtime_trip_instances AS instance
            |  ON instance.trip_instance_id = observation.trip_instance_id
            |WHERE instance.provider_id LIKE ? AND instance.trip_id LIKE 'due-%'""".stripMargin,
            runId + "-region-%"
          ),
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_vehicle_observations
            |WHERE provider_id LIKE ? AND trip_instance_id IS NULL
            |  AND source_trip_id LIKE ?""".stripMargin,
            runId + "-region-%",
            "%orphan-" + runId + "-%"
          ),
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state IN ('finalized', 'purged')""".stripMargin,
            runId + "-region-%"
          ),
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state = 'terminal'
            |  AND terminal_cutoff_at <= transaction_timestamp()""".stripMargin,
            runId + "-region-%"
          ),
          Vector.tabulate(RegionCount)(index =>
            count(
              connection,
              """SELECT count(*)
              |FROM toolycity.realtime_vehicle_observations AS observation
              |JOIN toolycity.realtime_trip_instances AS instance
              |  ON instance.trip_instance_id = observation.trip_instance_id
              |WHERE instance.provider_id = ? AND instance.trip_id LIKE 'due-%'""".stripMargin,
              runId + "-region-" + index
            )
          ),
          Vector.tabulate(RegionCount)(index =>
            count(
              connection,
              """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
              |WHERE provider_id = ? AND trip_id LIKE 'due-%'
              |  AND lifecycle_state IN ('finalized', 'purged')""".stripMargin,
              runId + "-region-" + index
            )
          ),
          Vector.tabulate(RegionCount)(index =>
            count(
              connection,
              """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
              |WHERE provider_id = ? AND trip_id LIKE 'due-%'
              |  AND lifecycle_state IN ('active', 'stale')""".stripMargin,
              runId + "-region-" + index
            )
          ),
          Vector.tabulate(RegionCount)(index =>
            count(
              connection,
              """SELECT count(*) FROM toolycity.realtime_vehicle_observations
              |WHERE provider_id = ? AND trip_instance_id IS NULL
              |  AND source_trip_id LIKE ?""".stripMargin,
              runId + "-region-" + index,
              "%orphan-" + runId + "-%"
            )
          ),
          Duration.Zero
        )
      }
      .flatMap(progress =>
        IO.monotonic.map(at => progress.copy(observedAt = at))
      )

  private def readCounts(database: Database, runId: String): IO[Counts] =
    database.transaction { connection =>
      val regionPattern = runId + "-region-%"
      val dueSummariesByRegion = queryLongs(
        connection,
        """SELECT provider_id, count(*)
          |FROM toolycity.realtime_trip_summary
          |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
          |GROUP BY provider_id ORDER BY provider_id""".stripMargin,
        regionPattern
      )
      Counts(
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state <> 'purged'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*)
            |FROM toolycity.realtime_vehicle_observations AS observation
            |JOIN toolycity.realtime_trip_instances AS instance
            |  ON instance.trip_instance_id = observation.trip_instance_id
            |WHERE instance.provider_id LIKE ? AND instance.trip_id LIKE 'due-%'""".stripMargin,
          regionPattern
        ),
        Vector.tabulate(RegionCount)(index =>
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
              |WHERE provider_id = ? AND trip_id LIKE 'due-%'
              |  AND lifecycle_state <> 'purged'""".stripMargin,
            runId + "-region-" + index
          )
        ),
        Vector.tabulate(RegionCount)(index =>
          count(
            connection,
            """SELECT count(*)
              |FROM toolycity.realtime_vehicle_observations AS observation
              |JOIN toolycity.realtime_trip_instances AS instance
              |  ON instance.trip_instance_id = observation.trip_instance_id
              |WHERE instance.provider_id = ? AND instance.trip_id LIKE 'due-%'""".stripMargin,
            runId + "-region-" + index
          )
        ),
        Vector.tabulate(RegionCount)(index =>
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
              |WHERE provider_id = ? AND trip_id LIKE 'due-%'
              |  AND lifecycle_state IN ('active', 'stale')""".stripMargin,
            runId + "-region-" + index
          )
        ),
        Vector.tabulate(RegionCount)(index =>
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
              |WHERE provider_id = ? AND trip_id LIKE 'due-%'
              |  AND lifecycle_state IN ('finalized', 'purged')""".stripMargin,
            runId + "-region-" + index
          )
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_vehicle_observations
            |WHERE provider_id LIKE ? AND trip_instance_id IS NULL
            |  AND source_trip_id LIKE ?""".stripMargin,
          regionPattern,
          "%orphan-" + runId + "-%"
        ),
        Vector.tabulate(RegionCount)(index =>
          count(
            connection,
            """SELECT count(*) FROM toolycity.realtime_vehicle_observations
              |WHERE provider_id = ? AND trip_instance_id IS NULL
              |  AND source_trip_id LIKE ?""".stripMargin,
            runId + "-region-" + index,
            "%orphan-" + runId + "-%"
          )
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'retention-%'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary
            |WHERE provider_id LIKE ? AND trip_id LIKE 'retention-%'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(DISTINCT latest.provider_id)
            |FROM toolycity.realtime_latest_vehicle_state AS latest
            |JOIN toolycity.realtime_vehicle_observations AS observation
            |  ON (latest.position_received_at, latest.position_observation_id) =
            |     (observation.received_at, observation.observation_id)
            |  OR (latest.status_received_at, latest.status_observation_id) =
            |     (observation.received_at, observation.observation_id)
            |JOIN toolycity.realtime_trip_instances AS instance
            |  ON instance.trip_instance_id = observation.trip_instance_id
            |WHERE latest.provider_id LIKE ? AND instance.trip_id = 'protected-current'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id = 'protected-current'
            |  AND lifecycle_state = 'active'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id = 'protected-grace'
            |  AND lifecycle_state = 'terminal'
            |  AND terminal_cutoff_at > transaction_timestamp()""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.schedule_version
            |WHERE provider_id LIKE ? AND visibility_state = 'active'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id = 'protected-overnight'
            |  AND lifecycle_state = 'active'""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_lifecycle
            |WHERE provider_id LIKE ? AND trip_id LIKE 'due-%'
            |  AND lifecycle_state = 'purged'
            |  AND replay_protection_until > transaction_timestamp()""".stripMargin,
          regionPattern
        ),
        count(
          connection,
          """SELECT count(*) FROM toolycity.realtime_trip_summary AS summary
            |JOIN toolycity.realtime_trip_lifecycle AS lifecycle
            |  ON lifecycle.provider_id = summary.provider_id
            | AND lifecycle.dataset_id = summary.dataset_id
            | AND lifecycle.version_id = summary.version_id
            | AND lifecycle.trip_id = summary.trip_id
            | AND lifecycle.service_date = summary.service_date
            | AND lifecycle.occurrence_kind = summary.occurrence_kind
            | AND lifecycle.occurrence_start_seconds IS NOT DISTINCT FROM
            |     summary.occurrence_start_seconds
            |WHERE summary.provider_id LIKE ? AND summary.trip_id LIKE 'due-%'
            |  AND lifecycle.lifecycle_state = 'purged'
            |  AND lifecycle.replay_protection_until > transaction_timestamp()""".stripMargin,
          regionPattern
        ),
        dueSummariesByRegion
      )
    }

  private def regionFixture(runId: String, index: Int): RegionFixture =
    val regionDefinition = RegionDefinitions
      .lift(index)
      .getOrElse(
        throw new IllegalArgumentException("mixed workload region is invalid")
      )
    val regionId = regionDefinition.id
    val regionName = regionDefinition.name
    val providerId = right(
      ProviderId.from(runId + "-region-" + index)
    )
    val datasetId = right(DatasetId.from(providerId, "schedule"))
    val namespace = SourceNamespace.forDataset(datasetId)
    val vehicleFeedId = right(FeedId.from(providerId, "positions"))
    val scheduleFeedId = right(FeedId.from(providerId, "static"))
    val metadata = providerMetadata(
      providerId,
      datasetId,
      namespace,
      vehicleFeedId,
      scheduleFeedId
    )
    val scheduleRequest = right(
      ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
    )
    val serviceDate = LocalDate.now(ZoneOffset.UTC)
    val serviceDateValue = right(ServiceDate.from(serviceDate))
    val versionId = right(
      ScheduleVersionId.from(datasetId, "mixed-v1-" + runId.take(12))
    )
    val effective = right(
      EffectivePeriod.from(serviceDate.minusDays(1), serviceDate.plusDays(2))
    )
    val version = right(
      ScheduleVersion.from(
        versionId,
        Some("mixed-source-v1"),
        None,
        Some(Instant.now().truncatedTo(java.time.temporal.ChronoUnit.MICROS)),
        Some(effective),
        Some(ZoneOffset.UTC)
      )
    )
    val routeId = right(RouteId.from(namespace, "route"))
    val route = right(
      Route.from(routeId, Some("M"), None, TransportMode.Bus, None)
    )
    val firstStopId = right(StopId.from(namespace, "first"))
    val lastStopId = right(StopId.from(namespace, "last"))
    val position = right(
      GeoPosition
        .from(regionDefinition.latitude, regionDefinition.longitude)
        .toEither
        .left
        .map(_.head)
    )
    val firstStop = right(
      Stop.from(firstStopId, Some("First"), Some(position), None, None)
    )
    val lastStop = right(
      Stop.from(lastStopId, Some("Last"), Some(position), None, None)
    )
    val serviceId = right(ServiceId.from(namespace, "service"))
    val weekly = right(
      WeeklyService.from(
        right(ServiceDate.from(serviceDate.minusDays(1))),
        right(ServiceDate.from(serviceDate.plusDays(2))),
        DayOfWeek.values().toSet
      )
    )
    val calendar = right(
      ServiceCalendar.from(versionId, serviceId, Some(weekly), Vector.empty)
    )
    val trips =
      (0 until DueTripsPerRegion).toVector.map { dueIndex =>
        val tripId = "due-" + index + "-" + dueIndex
        val times =
          if dueIndex == 0 then ("08:00:00", "08:10:00")
          else ("08:20:00", "08:30:00")
        tripFixture(
          namespace,
          versionId,
          version,
          routeId,
          serviceId,
          firstStopId,
          lastStopId,
          serviceDateValue,
          calendar,
          tripId,
          times._1,
          times._2
        )
      }
    val protectedCurrent = tripFixture(
      namespace,
      versionId,
      version,
      routeId,
      serviceId,
      firstStopId,
      lastStopId,
      serviceDateValue,
      calendar,
      ProtectedCurrentTripId,
      "23:00:00",
      "24:30:00"
    )
    val protectedOvernight = tripFixture(
      namespace,
      versionId,
      version,
      routeId,
      serviceId,
      firstStopId,
      lastStopId,
      serviceDateValue,
      calendar,
      ProtectedOvernightTripId,
      "23:50:00",
      "25:10:00"
    )
    val protectedGrace = tripFixture(
      namespace,
      versionId,
      version,
      routeId,
      serviceId,
      firstStopId,
      lastStopId,
      serviceDateValue,
      calendar,
      ProtectedGraceTripId,
      "08:00:00",
      "08:10:00"
    )
    val retentionTripIds = Vector.tabulate(
      RetentionLifecycleCount / RegionCount
    )(offset => RetentionTripPrefix + index + "-" + offset)
    val scope = right(
      FeedSnapshotScope.from(
        right(
          metadata.admitSourceScope(
            vehicleFeedId,
            datasetId,
            namespace,
            TransitCapability.VehiclePositions,
            region = Some(regionId),
            mode = Some(TransportMode.Bus),
            purpose = AdmissionPurpose.Production
          )
        )
      )
    )
    RegionFixture(
      index,
      regionId,
      regionName,
      providerId,
      datasetId,
      versionId,
      namespace,
      vehicleFeedId,
      metadata,
      scheduleRequest,
      version,
      serviceDateValue,
      calendar,
      scope,
      position,
      trips,
      protectedCurrent,
      protectedOvernight,
      protectedGrace,
      retentionTripIds
    )

  private def tripFixture(
      namespace: SourceNamespace,
      versionId: ScheduleVersionId,
      version: ScheduleVersion,
      routeId: RouteId,
      serviceId: ServiceId,
      firstStopId: StopId,
      lastStopId: StopId,
      serviceDate: ServiceDate,
      calendar: ServiceCalendar,
      tripValue: String,
      firstTimeValue: String,
      lastTimeValue: String
  ): TripFixture =
    val firstTime = right(ServiceTime.parse(firstTimeValue))
    val lastTime = right(ServiceTime.parse(lastTimeValue))
    val firstStopTime = right(
      StopTime.from(
        right(StopSequence.from(1)),
        firstStopId,
        Some(firstTime),
        Some(firstTime),
        Some(TimepointPrecision.Exact),
        None,
        None
      )
    )
    val lastStopTime = right(
      StopTime.from(
        right(StopSequence.from(2)),
        lastStopId,
        Some(lastTime),
        Some(lastTime),
        Some(TimepointPrecision.Exact),
        None,
        None
      )
    )
    val tripId = right(TripId.from(namespace, tripValue))
    val trip = right(
      Trip.from(
        tripId,
        versionId,
        routeId,
        serviceId,
        None,
        None,
        None,
        Vector(firstStopTime, lastStopTime),
        Vector.empty,
        Some(ZoneOffset.UTC)
      )
    )
    TripFixture(
      trip,
      resolvedReference(namespace, trip, version, calendar, serviceDate)
    )

  private def scheduleRecords(region: RegionFixture): Vector[ScheduleRecord] =
    val routeId = region.dueTrips.head.trip.routeId
    val firstStopId = region.dueTrips.head.trip.stopTimes.head.stopId
    val lastStopId = region.dueTrips.head.trip.stopTimes.last.stopId
    val firstStop = right(
      Stop.from(
        firstStopId,
        Some("First"),
        Some(region.position),
        None,
        None
      )
    )
    val lastStop = right(
      Stop.from(
        lastStopId,
        Some("Last"),
        Some(region.position),
        None,
        None
      )
    )
    val route = right(
      Route.from(routeId, Some("M"), None, TransportMode.Bus, None)
    )
    val allTrips =
      region.dueTrips ++ Vector(
        region.protectedCurrent,
        region.protectedOvernight,
        region.protectedGrace
      )
    val retentionTrips = region.retentionTripIds.map { tripValue =>
      tripFixture(
        region.namespace,
        region.versionId,
        region.version,
        routeId,
        region.calendar.serviceId,
        firstStopId,
        lastStopId,
        region.serviceDate,
        region.calendar,
        tripValue,
        "09:00:00",
        "09:10:00"
      )
    }
    Vector(
      ScheduleRecord.RouteValue(route),
      ScheduleRecord.StopValue(firstStop),
      ScheduleRecord.StopValue(lastStop),
      ScheduleRecord.CalendarValue(region.calendar)
    ) ++ (allTrips ++ retentionTrips).map(value =>
      ScheduleRecord.TripValue(value.trip)
    )

  private def providerMetadata(
      provider: ProviderId,
      dataset: DatasetId,
      namespace: SourceNamespace,
      vehicleFeed: FeedId,
      scheduleFeed: FeedId
  ): ProviderMetadata =
    val datasetDescriptor = right(
      DatasetDescriptor.from(
        dataset,
        Some("Mixed lifecycle schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set.empty
      )
    )
    val vehicleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Vehicle,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Route
        )
      )
    )
    val scheduleScope = right(
      FeedIdentityScope.from(
        namespace,
        Set(dataset),
        Set(
          SourceReferenceRole.Agency,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Trip
        )
      )
    )
    val vehicleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.VehiclePositions,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val scheduleCapability = right(
      CapabilityDeclaration.from(
        TransitCapability.StaticSchedule,
        CapabilitySupport.Supported,
        DeclaredCoverage.ProviderWide,
        DeclaredCoverage.ProviderWide
      )
    )
    val vehicleDescriptor = right(
      FeedDescriptor.from(
        vehicleFeed,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(vehicleScope),
        Vector(vehicleCapability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
      )
    )
    val scheduleDescriptor = right(
      FeedDescriptor.from(
        scheduleFeed,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(scheduleScope),
        Vector(scheduleCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    right(
      ProviderMetadata.from(
        provider,
        Some("Mixed lifecycle fixture"),
        right(
          ProviderCoverage
            .from(DeclaredCoverage.ProviderWide, DeclaredCoverage.ProviderWide)
        ),
        Vector(datasetDescriptor),
        Vector(vehicleDescriptor, scheduleDescriptor),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )

  private def resolvedReference(
      namespace: SourceNamespace,
      trip: Trip,
      version: ScheduleVersion,
      calendar: ServiceCalendar,
      serviceDate: ServiceDate
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(serviceDate),
        None,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(TripReference.resolved(source, trip, Some(version), Some(calendar)))

  private def unresolvedReference(
      namespace: SourceNamespace,
      tripValue: String
  ): TripReference =
    val tripId = right(TripId.from(namespace, tripValue))
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(tripId),
        None,
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    right(
      TripReference.unresolved(source, TripResolutionReason.MissingServiceDate)
    )

  private def count(
      connection: Connection,
      sql: String,
      parameters: String*
  ): Long =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      parameters.zipWithIndex.foreach { case (value, index) =>
        statement.setString(index + 1, value)
      }
      Using.resource(statement.executeQuery()) { rows =>
        if !rows.next() then
          throw new IllegalStateException(
            "mixed workload count query returned no row"
          )
        rows.getLong(1)
      }
    }

  private def queryLongs(
      connection: Connection,
      sql: String,
      parameter: String
  ): Vector[Long] =
    Using.resource(connection.prepareStatement(sql)) { statement =>
      statement.setString(1, parameter)
      Using.resource(statement.executeQuery()) { rows =>
        val values = Vector.newBuilder[Long]
        while rows.next() do values += rows.getLong(2)
        values.result()
      }
    }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )
