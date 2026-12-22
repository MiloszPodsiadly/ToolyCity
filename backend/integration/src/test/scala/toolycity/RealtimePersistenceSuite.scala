package toolycity

import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all.*
import java.sql.{Connection, PreparedStatement, SQLException, Types}
import java.time.*
import java.time.temporal.ChronoUnit
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import munit.CatsEffectSuite
import org.http4s.implicits.*
import scala.concurrent.duration.*
import scala.util.Using
import toolycity.domain.*
import toolycity.persistence.*
import toolycity.provider.{ScheduleRecord, ScheduleRequest}

class RealtimePersistenceSuite extends CatsEffectSuite:
  override val munitIOTimeout = 2.minutes
  override val munitTimeout = 3.minutes

  test(
    "production vehicle snapshots persist evidence and conditionally project latest state"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (
        metadata,
        providerId,
        datasetId,
        datasetB,
        feedId,
        namespace,
        namespaceB,
        authorityNamespace
      ) = scopeFixture()
      val now = instantNow()
      val firstObserved = now.minusSeconds(30)
      val firstReceived = now.minusSeconds(20)
      val vehicle = right(VehicleId.from(namespace, "vehicle-42"))
      val stopId = right(StopId.from(namespace, "stop-42"))
      val firstReference = unresolvedTrip(namespace, "missing-trip")
      val position =
        right(GeoPosition.from(52.2297, 21.0122).toEither.left.map(_.head))
      val mainScope = admittedScope(metadata, feedId, datasetId, namespace)
      val firstSnapshot = snapshot(
        mainScope,
        datasetId,
        feedId,
        namespace,
        Some(vehicle),
        Some(firstObserved),
        None,
        firstReceived,
        Some(position),
        Some(PositionEvidence.Estimated),
        Some(firstReference),
        Some(stopId),
        None,
        Some(OccupancyStatus.Unknown(None)),
        Some(VehicleStopStatus.Unknown("future-stop-state")),
        Some("entity-main"),
        Some("source-main"),
        firstReceived
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database.copy(maxPoolSize = 4)).use {
          db =>
            for
              _ <- db.catalog.registerProviderMetadata(metadata)
              north <- IO.pure(right(RegionId.from("north")))
              south <- IO.pure(right(RegionId.from("south")))
              _ <- db.catalog.putRegion(right(Region.from(north, None)))
              _ <- db.catalog.putRegion(right(Region.from(south, None)))
              firstResult <- db.realtime.writeSnapshot(firstSnapshot)
              _ = assertEquals(firstResult.storedObservations, 1)
              _ = assertEquals(firstResult.latestPositionsApplied, 1)
              firstStored <- readStoredObservation(db, "source-main")
              _ = assertEquals(firstStored._1, "positioned")
              _ = assertEquals(firstStored._2, Some("unresolved"))
              _ = assertEquals(firstStored._3, Some("missing_service_date"))
              _ = assertEquals(firstStored._4, Some("estimated"))
              _ = assertEquals(firstStored._5, Some("unknown"))
              _ = assertEquals(firstStored._6, Some("future-stop-state"))
              _ = assertEquals(firstStored._7, Some("entity-main"))
              _ = assertEquals(firstStored._8, Some("source-main"))
              _ = assertNotEquals(firstStored._9, Some("source-main"))

              positionlessObserved = now.minusSeconds(5)
              statusSnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                Some(vehicle),
                Some(positionlessObserved),
                None,
                now,
                None,
                None,
                None,
                Some(stopId),
                Some(right(StopSequence.from(12))),
                None,
                Some(VehicleStopStatus.At),
                Some("entity-status"),
                None,
                now
              )
              statusResult <- db.realtime.writeSnapshot(statusSnapshot)
              _ = assertEquals(statusResult.latestStatusesApplied, 1)
              stateAfterStatus <- readLatestState(
                db,
                providerId,
                namespace,
                "vehicle-42"
              )
              _ = assertEquals(stateAfterStatus._1, 21.0122)
              _ = assertEquals(stateAfterStatus._2, 52.2297)
              _ = assertEquals(stateAfterStatus._3, firstObserved)
              _ = assertEquals(stateAfterStatus._4, Some(positionlessObserved))
              _ = assertEquals(stateAfterStatus._5, Some("at"))

              olderSnapshot <- IO.pure(
                snapshot(
                  mainScope,
                  datasetId,
                  feedId,
                  namespace,
                  Some(vehicle),
                  Some(now.minusSeconds(60)),
                  None,
                  now.plusSeconds(1),
                  Some(
                    right(
                      GeoPosition
                        .from(52.2300, 21.0122)
                        .toEither
                        .left
                        .map(_.head)
                    )
                  ),
                  Some(PositionEvidence.Observed),
                  None,
                  None,
                  None,
                  None,
                  None,
                  Some("entity-older"),
                  None,
                  now.plusSeconds(1)
                )
              )
              olderResult <- db.realtime.writeSnapshot(olderSnapshot)
              _ = assertEquals(olderResult.latestPositionsApplied, 0)
              _ = assertEquals(olderResult.olderOrConflictingLatestWrites, 1)
              stateAfterOlder <- readLatestState(
                db,
                providerId,
                namespace,
                "vehicle-42"
              )
              _ = assertEquals(stateAfterOlder._1, 21.0122)
              _ = assertEquals(stateAfterOlder._3, firstObserved)

              futureOne = now.plusSeconds(2)
              futureTwo = now.plusSeconds(3)
              concurrent = Vector(
                snapshot(
                  mainScope,
                  datasetId,
                  feedId,
                  namespace,
                  Some(vehicle),
                  Some(futureOne),
                  None,
                  now.plusSeconds(4),
                  Some(
                    right(
                      GeoPosition
                        .from(52.2310, 21.0122)
                        .toEither
                        .left
                        .map(_.head)
                    )
                  ),
                  Some(PositionEvidence.Observed),
                  None,
                  None,
                  None,
                  None,
                  None,
                  Some("entity-concurrent-1"),
                  None,
                  now.plusSeconds(4)
                ),
                snapshot(
                  mainScope,
                  datasetId,
                  feedId,
                  namespace,
                  Some(vehicle),
                  Some(futureTwo),
                  None,
                  now.plusSeconds(4),
                  Some(
                    right(
                      GeoPosition
                        .from(52.2320, 21.0122)
                        .toEither
                        .left
                        .map(_.head)
                    )
                  ),
                  Some(PositionEvidence.Observed),
                  None,
                  None,
                  None,
                  None,
                  None,
                  Some("entity-concurrent-2"),
                  None,
                  now.plusSeconds(4)
                )
              )
              _ <- concurrent.map(db.realtime.writeSnapshot).parSequence
              stateAfterConcurrent <- readLatestState(
                db,
                providerId,
                namespace,
                "vehicle-42"
              )
              _ = assertEquals(stateAfterConcurrent._2, 52.2320)
              _ = assertEquals(stateAfterConcurrent._3, futureTwo)

              anonymousSnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                None,
                Some(now),
                None,
                now,
                Some(position),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("anonymous-entity"),
                None,
                now
              )
              anonymousResult <- db.realtime.writeSnapshot(anonymousSnapshot)
              _ = assertEquals(anonymousResult.anonymousObservations, 1)
              anonymousIdentityCount <- db.transaction(connection =>
                queryLong(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_identity"
                )
              )
              _ = assertEquals(anonymousIdentityCount, 1L)
              unknownClockVehicle = right(
                VehicleId.from(namespace, "unknown-clock")
              )
              unresolvedTime = right(
                UnresolvedLocalTimestamp.from(
                  LocalDateTime.ofInstant(now, ZoneOffset.UTC),
                  ZoneId.of("Europe/Warsaw")
                )
              )
              unknownClockSnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                Some(unknownClockVehicle),
                None,
                Some(unresolvedTime),
                now,
                Some(position),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("entity-unknown-clock"),
                None,
                now
              )
              unknownClockResult <- db.realtime.writeSnapshot(
                unknownClockSnapshot
              )
              _ = assertEquals(unknownClockResult.orderingUnavailable, 1)
              unknownClockState <- latestStateExists(
                db,
                providerId,
                namespace,
                "unknown-clock"
              )
              _ = assertEquals(unknownClockState, false)
              unresolvedTimeEvidence <- readUnresolvedTimestamp(
                db,
                "entity-unknown-clock"
              )
              _ = assertEquals(unresolvedTimeEvidence._1, true)
              _ = assertEquals(unresolvedTimeEvidence._2, Some("Europe/Warsaw"))

              controlledScope = admittedScope(
                metadata,
                feedId,
                datasetId,
                namespace,
                AdmissionPurpose.ControlledValidation
              )
              controlled = snapshot(
                controlledScope,
                datasetId,
                feedId,
                namespace,
                Some(vehicle),
                Some(now),
                None,
                now,
                Some(position),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("controlled"),
                None,
                now
              )
              controlledResult <- db.realtime.writeSnapshot(controlled).attempt
              _ = assertEquals(
                controlledResult.left.toOption.collect {
                  case error: RealtimePersistenceRejected => error.kind
                },
                Some(RealtimePersistenceRejectionKind.ControlledValidation)
              )
              controlledLookup <- db.realtime
                .latestPositionsInViewport(
                  controlledScope,
                  right(
                    BoundingBox.from(
                      right(Latitude.from(52.22)),
                      right(Longitude.from(21.0)),
                      right(Latitude.from(52.24)),
                      right(Longitude.from(21.03))
                    )
                  ),
                  100
                )
                .attempt
              _ = assertEquals(
                controlledLookup.left.toOption.collect {
                  case error: RealtimePersistenceRejected => error.kind
                },
                Some(RealtimePersistenceRejectionKind.ControlledValidation)
              )

              viewport = right(
                BoundingBox.from(
                  right(Latitude.from(52.22)),
                  right(Longitude.from(21.0)),
                  right(Latitude.from(52.24)),
                  right(Longitude.from(21.03))
                )
              )
              visible <- db.realtime.latestPositionsInViewport(
                mainScope,
                viewport,
                100
              )
              _ = assertEquals(visible.map(_.vehicleId), Vector(vehicle))
              _ = assertEquals(
                visible.head.position,
                right(
                  GeoPosition.from(52.2320, 21.0122).toEither.left.map(_.head)
                )
              )

              selectorVehicle = right(
                VehicleId.from(namespace, "selector-vehicle")
              )
              selectorPosition = right(
                GeoPosition.from(52.20, 21.0).toEither.left.map(_.head)
              )
              northScope = admittedScope(
                metadata,
                feedId,
                datasetId,
                namespace,
                region = Some(north)
              )
              southScope = admittedScope(
                metadata,
                feedId,
                datasetId,
                namespace,
                region = Some(south)
              )
              northSelectorSnapshot = snapshot(
                northScope,
                datasetId,
                feedId,
                namespace,
                Some(selectorVehicle),
                Some(now.minusSeconds(2)),
                None,
                now,
                Some(selectorPosition),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("selector-shared"),
                None,
                now
              )
              southSelectorSnapshot = snapshot(
                southScope,
                datasetId,
                feedId,
                namespace,
                Some(selectorVehicle),
                Some(now.minusSeconds(1)),
                None,
                now,
                Some(selectorPosition),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("selector-shared"),
                None,
                now
              )
              _ <- db.realtime.writeSnapshot(northSelectorSnapshot)
              _ <- db.realtime.writeSnapshot(southSelectorSnapshot)
              selectorEvidence <- db.transaction(connection =>
                queryLong(
                  connection,
                  "SELECT count(DISTINCT scope_region_id) FROM toolycity.realtime_vehicle_observations WHERE feed_entity_id = 'selector-shared'"
                )
              )
              _ = assertEquals(selectorEvidence, 2L)

              namespaceBScope = admittedScope(
                metadata,
                feedId,
                datasetB,
                namespaceB
              )
              namespaceBVehicle = right(
                VehicleId.from(namespaceB, "vehicle-42")
              )
              namespaceBSnapshot = snapshot(
                namespaceBScope,
                datasetB,
                feedId,
                namespaceB,
                Some(namespaceBVehicle),
                Some(now),
                None,
                now,
                Some(
                  right(GeoPosition.from(40.0, 20.0).toEither.left.map(_.head))
                ),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("other-dataset-entity"),
                None,
                now
              )
              authorityScope = admittedScope(
                metadata,
                feedId,
                datasetId,
                authorityNamespace
              )
              authorityVehicle = right(
                VehicleId.from(authorityNamespace, "vehicle-42")
              )
              authoritySnapshot = snapshot(
                authorityScope,
                datasetId,
                feedId,
                authorityNamespace,
                Some(authorityVehicle),
                Some(now),
                None,
                now,
                Some(
                  right(GeoPosition.from(39.0, 20.0).toEither.left.map(_.head))
                ),
                Some(PositionEvidence.Observed),
                None,
                None,
                None,
                None,
                None,
                Some("authority-entity"),
                None,
                now
              )
              crossNamespaceSnapshot = snapshot(
                authorityScope,
                datasetId,
                feedId,
                authorityNamespace,
                Some(
                  right(
                    VehicleId
                      .from(authorityNamespace, "cross-namespace-vehicle")
                  )
                ),
                Some(now),
                None,
                now,
                Some(
                  right(GeoPosition.from(38.0, 20.0).toEither.left.map(_.head))
                ),
                Some(PositionEvidence.Observed),
                Some(
                  unresolvedTrip(
                    namespaceB,
                    "cross-namespace-trip",
                    Some(right(DirectionId.from(namespaceB, "outbound")))
                  )
                ),
                Some(right(StopId.from(namespaceB, "cross-namespace-stop"))),
                None,
                None,
                None,
                Some("cross-namespace-entity"),
                None,
                now
              )
              _ <- db.realtime.writeSnapshot(namespaceBSnapshot)
              _ <- db.realtime.writeSnapshot(authoritySnapshot)
              crossNamespaceWrite <- db.realtime.writeSnapshot(
                crossNamespaceSnapshot
              )
              _ = assertEquals(crossNamespaceWrite.storedObservations, 1)
              identityCollisions <- db.transaction(connection =>
                queryLong(
                  connection,
                  "SELECT count(*) FROM toolycity.realtime_vehicle_identity WHERE vehicle_id = 'vehicle-42'"
                )
              )
              _ = assertEquals(identityCollisions, 3L)

              utcDay = LocalDate.now(ZoneOffset.UTC)
              todayStart = utcDay.atStartOfDay().toInstant(ZoneOffset.UTC)
              priorBoundary = todayStart.minusNanos(1000)
              priorBoundarySnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                None,
                None,
                None,
                priorBoundary,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                now
              )
              todayBoundarySnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                None,
                None,
                None,
                todayStart,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                now
              )
              _ <- db.realtime.writeSnapshot(priorBoundarySnapshot)
              _ <- db.realtime.writeSnapshot(todayBoundarySnapshot)
              outOfRangeSnapshot = snapshot(
                mainScope,
                datasetId,
                feedId,
                namespace,
                None,
                None,
                None,
                now.minus(10, ChronoUnit.DAYS),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                now
              )
              outOfRangeResult <- db.realtime
                .writeSnapshot(outOfRangeSnapshot)
                .attempt
              _ = assertEquals(
                outOfRangeResult.left.toOption.collect {
                  case error: RealtimePersistenceRejected => error.kind
                },
                Some(RealtimePersistenceRejectionKind.PartitionOutOfRange)
              )

              partitionEvidence <- db
                .transaction(connection => inspectPartitions(connection, now))
              _ = assert(partitionEvidence._1)
              _ = assert(partitionEvidence._2)
              _ = assert(partitionEvidence._3)
              _ = assert(partitionEvidence._4)
              _ = assert(partitionEvidence._5)
              _ = assert(partitionEvidence._6)
              _ = assert(partitionEvidence._7)
              _ <- db.transaction { connection =>
                val savepoint = connection.setSavepoint()
                val statement = connection.createStatement()
                try
                  val denied =
                    try
                      statement.execute(
                        "CREATE TABLE toolycity.realtime_forbidden (id integer)"
                      )
                      false
                    catch
                      case error: java.sql.SQLException =>
                        error.getSQLState == "42501"
                  assert(denied)
                finally
                  connection.rollback(savepoint)
                  statement.close()
              }
            yield ()
        }
      yield ()
    }
  }

  test(
    "realtime writes recheck current catalog admission at persistence time"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val now = instantNow()
      val vehicle = right(VehicleId.from(namespace, "stale-catalog-vehicle"))
      val position =
        right(GeoPosition.from(52.21, 21.01).toEither.left.map(_.head))
      val staleSnapshot = snapshot(
        admittedScope(metadata, feedId, datasetId, namespace),
        datasetId,
        feedId,
        namespace,
        Some(vehicle),
        Some(now),
        None,
        now,
        Some(position),
        Some(PositionEvidence.Observed),
        None,
        None,
        None,
        None,
        None,
        Some("stale-catalog-entity"),
        Some("stale-catalog-source"),
        now
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    "UPDATE toolycity.catalog_provider SET operational_state = 'disabled' WHERE provider_id = ?"
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            }
            write <- db.realtime.writeSnapshot(staleSnapshot).attempt
            observations <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
              )
            )
            rejected = write.left.toOption.exists {
              case failure: RealtimePersistenceRejected =>
                failure.kind == RealtimePersistenceRejectionKind.MissingAdmittedScope
              case _ => false
            }
            _ = assert(rejected)
            _ = assertEquals(observations, 0L)
          yield ()
        }
      yield ()
    }
  }

  test(
    "realtime catalog revocation commits first and rejects the blocked write"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val candidate = authorizationCandidate(
        metadata,
        datasetId,
        feedId,
        namespace,
        "revocation-wins-vehicle",
        "revocation-wins-entity"
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            Resource
              .make(
                IO.blocking(
                  beginProviderRevocation(fixture, providerId.value)
                )
              ) { case (connection, _) =>
                IO.blocking {
                  if !connection.isClosed then
                    try connection.rollback()
                    finally connection.close()
                }
              }
              .use { case (revocation, revokerPid) =>
                db.realtime.writeSnapshot(candidate).attempt.start.flatMap {
                  writer =>
                    val coordinated = for
                      blockedWriter <- awaitAppBlockedBy(
                        fixture,
                        revokerPid,
                        "lock_realtime_snapshot_scope",
                        5.seconds
                      )
                      _ = assert(
                        blockedWriter.nonEmpty,
                        "realtime writer did not wait on the uncommitted revocation"
                      )
                      _ <- IO.blocking(revocation.commit())
                      result <- writer.joinWithNever
                      state <- authorizationPersistenceState(
                        db,
                        providerId,
                        datasetId,
                        namespace,
                        "revocation-wins-vehicle",
                        "revocation-wins-entity"
                      )
                      rejection = result.left.toOption.collect {
                        case error: RealtimePersistenceRejected => error.kind
                      }
                      _ = assertEquals(
                        rejection,
                        Some(
                          RealtimePersistenceRejectionKind.MissingAdmittedScope
                        )
                      )
                      _ = assertEquals(state, (0L, 0L, 0L, 0L, 0L))
                    yield ()
                    coordinated.guarantee(
                      IO.blocking(revocation.rollback()) *>
                        writer.join.attempt.void
                    )
                }
              }
        }
      yield ()
    }
  }

  test(
    "realtime authorization locks let the protected write precede revocation"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val firstWrite = authorizationCandidate(
        metadata,
        datasetId,
        feedId,
        namespace,
        "write-wins-vehicle",
        "write-wins-first-entity"
      )
      val staleWrite = authorizationCandidate(
        metadata,
        datasetId,
        feedId,
        namespace,
        "write-wins-stale-vehicle",
        "write-wins-stale-entity"
      )
      val lockKey = UUID.randomUUID().getLeastSignificantBits & Long.MaxValue
      val suffix = UUID.randomUUID().toString.replace("-", "")
      val triggerName = s"tc_realtime_auth_barrier_$suffix"
      val functionName = s"tc_realtime_auth_barrier_fn_$suffix"

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            Resource
              .make(
                IO.blocking(
                  installRealtimeInsertBarrier(
                    fixture,
                    triggerName,
                    functionName,
                    lockKey
                  )
                )
              )(_ =>
                IO.blocking(
                  dropRealtimeInsertBarrier(
                    fixture,
                    triggerName,
                    functionName
                  )
                )
              )
              .use { _ =>
                Resource
                  .make(IO.blocking(acquireBarrierLock(fixture, lockKey))) {
                    connection =>
                      IO.blocking(releaseBarrierLock(connection, lockKey))
                  }
                  .use { barrier =>
                    db.realtime
                      .writeSnapshot(firstWrite)
                      .attempt
                      .start
                      .flatMap { writer =>
                        val coordinated = Resource
                          .make(IO.blocking(openAdminConnection(fixture))) {
                            connection => IO.blocking(connection.close())
                          }
                          .use { revoker =>
                            for
                              barrierPid <- IO.blocking(databasePid(barrier))
                              writerPid <- awaitAppBlockedBy(
                                fixture,
                                barrierPid,
                                "INSERT INTO toolycity.realtime_vehicle_observations",
                                5.seconds
                              )
                              _ = assert(
                                writerPid.nonEmpty,
                                "writer did not reach the protected realtime insert"
                              )
                              revokerPid <- IO.blocking(databasePid(revoker))
                              revokerFiber <- IO
                                .blocking(
                                  updateProviderDisabled(
                                    revoker,
                                    providerId.value
                                  )
                                )
                                .start
                              revocationBlocked <- awaitPidBlockedBy(
                                fixture,
                                revokerPid,
                                writerPid.get,
                                "UPDATE toolycity.catalog_provider",
                                5.seconds
                              )
                              _ = assert(
                                revocationBlocked,
                                "catalog revocation was not blocked by the protected writer"
                              )
                              _ <- IO.blocking(
                                releaseBarrierLock(barrier, lockKey)
                              )
                              firstResult <- writer.joinWithNever
                              _ = assert(firstResult.isRight)
                              _ <- revokerFiber.joinWithNever
                              beforeStale <- authorizationPersistenceState(
                                db,
                                providerId,
                                datasetId,
                                namespace,
                                "write-wins-vehicle",
                                "write-wins-first-entity"
                              )
                              staleResult <- db.realtime
                                .writeSnapshot(staleWrite)
                                .attempt
                              afterStale <- authorizationPersistenceState(
                                db,
                                providerId,
                                datasetId,
                                namespace,
                                "write-wins-stale-vehicle",
                                "write-wins-stale-entity"
                              )
                              staleRejection = staleResult.left.toOption
                                .collect {
                                  case error: RealtimePersistenceRejected =>
                                    error.kind
                                }
                              _ = assertEquals(
                                staleRejection,
                                Some(
                                  RealtimePersistenceRejectionKind.MissingAdmittedScope
                                )
                              )
                              _ = assertEquals(
                                beforeStale,
                                (1L, 1L, 0L, 1L, 1L)
                              )
                              _ = assertEquals(afterStale, (0L, 0L, 0L, 1L, 0L))
                            yield ()
                          }
                        coordinated.guarantee(
                          IO.blocking(releaseBarrierLock(barrier, lockKey)) *>
                            writer.join.attempt.void
                        )
                      }
                  }
              }
        }
      yield ()
    }
  }

  test("realtime writes recheck exact cross-namespace reference roles") {
    IntegrationServices.postgres.use { fixture =>
      val (
        metadata,
        _,
        datasetId,
        _,
        feedId,
        _,
        namespaceB,
        authorityNamespace
      ) =
        scopeFixture()
      val now = instantNow()
      val authorityScope = admittedScope(
        metadata,
        feedId,
        datasetId,
        authorityNamespace
      )
      val candidate = snapshot(
        authorityScope,
        datasetId,
        feedId,
        authorityNamespace,
        Some(
          right(VehicleId.from(authorityNamespace, "revoked-reference-vehicle"))
        ),
        Some(now),
        None,
        now,
        Some(right(GeoPosition.from(52.21, 21.01).toEither.left.map(_.head))),
        Some(PositionEvidence.Observed),
        Some(
          unresolvedTrip(
            namespaceB,
            "revoked-reference-trip",
            Some(
              right(DirectionId.from(namespaceB, "revoked-reference-direction"))
            )
          )
        ),
        Some(right(StopId.from(namespaceB, "revoked-reference-stop"))),
        None,
        None,
        None,
        Some("revoked-reference-entity"),
        None,
        now
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """DELETE FROM toolycity.catalog_feed_identity_scope_role AS identity_role
                      |USING toolycity.catalog_feed_identity_scope AS identity_scope
                      |WHERE identity_scope.provider_id = ? AND identity_scope.feed_id = ?
                      |  AND identity_scope.namespace_kind = 'dataset'
                      |  AND identity_scope.namespace_value = ?
                      |  AND identity_role.provider_id = identity_scope.provider_id
                      |  AND identity_role.feed_id = identity_scope.feed_id
                      |  AND identity_role.scope_id = identity_scope.scope_id
                      |  AND identity_role.reference_role = 'route'""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, datasetId.providerId.value)
                  statement.setString(2, feedId.value)
                  statement.setString(3, namespaceB.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            }
            write <- db.realtime.writeSnapshot(candidate).attempt
            observations <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
              )
            )
            latestState <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_latest_vehicle_state"
              )
            )
            consumedRows <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT COALESCE(sum(realtime_consumed_rows), 0) FROM toolycity.storage_reservation"
              )
            )
            rejected = write.left.toOption.exists {
              case failure: RealtimePersistenceRejected =>
                failure.kind == RealtimePersistenceRejectionKind.MissingAdmittedScope
              case _ => false
            }
            _ = assert(rejected)
            _ = assertEquals(observations, 0L)
            _ = assertEquals(latestState, 0L)
            _ = assertEquals(consumedRows, 0L)
          yield ()
        }
      yield ()
    }
  }

  test("empty valid realtime snapshots do no persistence work") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val scope = admittedScope(metadata, feedId, datasetId, namespace)
      val now = instantNow()
      val emptyResult = right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector.empty
        )
      )
      val emptySnapshot = right(
        FeedSnapshot.vehiclePositions(scope, emptyResult, None, now)
      )
      val diagnostic = right(
        SnapshotDiagnostics.from(
          Some(1L),
          None,
          Set(SnapshotDiagnosticCategory.MalformedRecords)
        )
      )
      val diagnosticResult = right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Partial,
          Vector.empty,
          diagnostics = Some(diagnostic)
        )
      )
      val diagnosticSnapshot = right(
        FeedSnapshot.vehiclePositions(scope, diagnosticResult, None, now)
      )
      val removedEntity = right(FeedEntityId.from(feedId, "removed-entity"))
      val removedKey = right(FeedEntityKey.from(scope, removedEntity))
      val removalResult = right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Complete,
          Vector.empty,
          removals = Vector(removedKey)
        )
      )
      val removalSnapshot = right(
        FeedSnapshot.vehiclePositions(scope, removalResult, None, now)
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            emptyWrite <- db.realtime.writeSnapshot(emptySnapshot).attempt
            diagnosticWrite <- db.realtime
              .writeSnapshot(diagnosticSnapshot)
              .attempt
            removalWrite <- db.realtime.writeSnapshot(removalSnapshot).attempt
            reservationRows <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.storage_reservation"
              )
            )
            observationRows <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_vehicle_observations"
              )
            )
            diagnosticKind = diagnosticWrite.left.toOption.collect {
              case failure: RealtimePersistenceRejected => failure.kind
            }
            removalKind = removalWrite.left.toOption.collect {
              case failure: RealtimePersistenceRejected => failure.kind
            }
            _ = assertEquals(
              emptyWrite.toOption,
              Some(RealtimeWriteResult(0, 0, 0, 0, 0, 0))
            )
            _ = assert(diagnosticKind.nonEmpty)
            _ = assertEquals(
              removalKind,
              Some(RealtimePersistenceRejectionKind.UnsupportedSnapshotMutation)
            )
            _ = assertNotEquals(diagnosticKind, removalKind)
            _ = assertEquals(reservationRows, 0L)
            _ = assertEquals(observationRows, 0L)
          yield ()
        }
      yield ()
    }
  }

  test("trip instances retain scheduled and frequency occurrence identity") {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val scheduleFeedId = right(FeedId.from(providerId, "schedule-feed"))
      val scheduleRequest = right(
        ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
      )
      val now = instantNow()
      val serviceDate = LocalDate.now(ZoneOffset.UTC)
      val serviceDateValue = right(ServiceDate.from(serviceDate))
      val effective = right(
        EffectivePeriod.from(serviceDate.minusDays(1), serviceDate.plusDays(2))
      )
      val versionId =
        right(ScheduleVersionId.from(datasetId, "schedule-realtime"))
      val version = right(
        ScheduleVersion.from(
          versionId,
          Some("source-v"),
          None,
          Some(now),
          Some(effective),
          Some(ZoneOffset.UTC)
        )
      )
      val routeId = right(RouteId.from(namespace, "route-realtime"))
      val route =
        right(Route.from(routeId, Some("R"), None, TransportMode.Bus, None))
      val stopId = right(StopId.from(namespace, "stop-realtime"))
      val position =
        right(GeoPosition.from(52.1, 21.1).toEither.left.map(_.head))
      val stop =
        right(Stop.from(stopId, Some("Stop"), Some(position), None, None))
      val serviceId = right(ServiceId.from(namespace, "service-realtime"))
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
      val departure = right(ServiceTime.parse("08:00:00"))
      val stopTime = right(
        StopTime.from(
          right(StopSequence.from(1)),
          stopId,
          Some(departure),
          Some(departure),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      )
      val scheduledTripId = right(TripId.from(namespace, "scheduled-trip"))
      val scheduledTrip = right(
        Trip.from(
          scheduledTripId,
          versionId,
          routeId,
          serviceId,
          None,
          None,
          None,
          Vector(stopTime),
          Vector.empty,
          Some(ZoneOffset.UTC)
        )
      )
      val frequencyTripId = right(TripId.from(namespace, "frequency-trip"))
      val window = right(
        FrequencyWindow.from(
          right(ServiceTime.parse("09:00:00")),
          right(ServiceTime.parse("10:00:00")),
          300,
          FrequencySemantics.ExactHeadwaySchedule
        )
      )
      val frequencyTrip = right(
        Trip.from(
          frequencyTripId,
          versionId,
          routeId,
          serviceId,
          None,
          None,
          None,
          Vector(stopTime),
          Vector(window),
          Some(ZoneOffset.UTC)
        )
      )
      val scope = admittedScope(metadata, feedId, datasetId, namespace)
      val scheduledReference = resolvedReference(
        namespace,
        scheduledTrip,
        version,
        calendar,
        serviceDateValue,
        None
      )
      val repeatedScheduledReference = resolvedReference(
        namespace,
        scheduledTrip,
        version,
        calendar,
        serviceDateValue,
        None
      )
      val frequencyReferenceOne = resolvedReference(
        namespace,
        frequencyTrip,
        version,
        calendar,
        serviceDateValue,
        Some(right(ServiceTime.parse("09:05:00")))
      )
      val frequencyReferenceTwo = resolvedReference(
        namespace,
        frequencyTrip,
        version,
        calendar,
        serviceDateValue,
        Some(right(ServiceTime.parse("09:10:00")))
      )
      val refs = Vector(
        scheduledReference,
        repeatedScheduledReference,
        frequencyReferenceOne,
        frequencyReferenceTwo
      )
      val records = refs.zipWithIndex.map { case (reference, index) =>
        val vehicle = right(VehicleId.from(namespace, s"trip-vehicle-$index"))
        val observation = positionedObservation(
          datasetId,
          feedId,
          namespace,
          Some(vehicle),
          Some(reference),
          Some(now.minusSeconds(10 - index)),
          now.minusSeconds(5),
          position,
          PositionEvidence.Observed
        )
        val entity = right(FeedEntityId.from(feedId, s"trip-entity-$index"))
        right(
          FeedRecord.from(
            Some(right(FeedEntityKey.from(scope, entity))),
            observation
          )
        )
      }
      val batch = right(
        FeedSnapshotResult.records(
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          records
        )
      )
      val snapshot =
        right(FeedSnapshot.vehiclePositions(scope, batch, None, now))

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              version,
              Vector(
                ScheduleRecord.RouteValue(route),
                ScheduleRecord.StopValue(stop),
                ScheduleRecord.CalendarValue(calendar),
                ScheduleRecord.TripValue(scheduledTrip),
                ScheduleRecord.TripValue(frequencyTrip)
              )
            )
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """UPDATE toolycity.schedule_version
                      |SET visibility_state = 'ready',
                      |  content_identity = decode(repeat('00', 32), 'hex')
                      |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  statement.setString(2, datasetId.value)
                  statement.setString(3, versionId.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            }
            result <- db.realtime.writeSnapshot(snapshot)
            _ = assertEquals(result.storedObservations, 4)
            offGridInstance <- insertFrequencyTripInstance(
              db,
              providerId,
              datasetId,
              versionId,
              frequencyTripId,
              serviceId,
              serviceDate,
              9 * 60 * 60 + 6 * 60
            ).attempt
            endBoundaryInstance <- insertFrequencyTripInstance(
              db,
              providerId,
              datasetId,
              versionId,
              frequencyTripId,
              serviceId,
              serviceDate,
              10 * 60 * 60
            ).attempt
            _ = assert(offGridInstance.isLeft)
            _ = assert(endBoundaryInstance.isLeft)
            counts <- db.transaction { connection =>
              queryLongs(
                connection,
                """SELECT occurrence_kind, count(*) FROM toolycity.realtime_trip_instances
                  |GROUP BY occurrence_kind ORDER BY occurrence_kind""".stripMargin
              )
            }
            _ = assertEquals(
              counts,
              Vector(("frequency", 2L), ("scheduled", 1L))
            )
            invalidStart <- IO.pure(
              TripInstanceKey.from(
                frequencyTrip,
                serviceDateValue,
                Some(right(ServiceTime.parse("10:00:00")))
              )
            )
            _ = assert(invalidStart.isLeft)
            unresolvedDate = right(ServiceDate.from(serviceDate.plusDays(4)))
            offCalendarReference = resolvedReference(
              namespace,
              scheduledTrip,
              version,
              calendar,
              unresolvedDate,
              None
            )
            _ = assert(offCalendarReference.status match
              case TripReferenceStatus.Unresolved(_) => true
              case _                                 => false)
          yield ()
        }
      yield ()
    }
  }

  test(
    "retention deletes only unmatched evidence strictly before the cutoff in bounded batches"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val now = instantNow()
      val cutoff = now.minusSeconds(15 * 60L)
      val scope = admittedScope(metadata, feedId, datasetId, namespace)
      val positionedVehicle = right(VehicleId.from(namespace, "retention-live"))
      val position =
        right(GeoPosition.from(52.22, 21.01).toEither.left.map(_.head))
      val observations = Vector(
        snapshot(
          scope,
          datasetId,
          feedId,
          namespace,
          None,
          None,
          None,
          cutoff.minusSeconds(1),
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          Some("retention-old-unmatched"),
          None,
          now
        ),
        snapshot(
          scope,
          datasetId,
          feedId,
          namespace,
          None,
          None,
          None,
          cutoff,
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          Some("retention-at-cutoff"),
          None,
          now
        ),
        snapshot(
          scope,
          datasetId,
          feedId,
          namespace,
          None,
          None,
          None,
          cutoff.plusSeconds(1),
          None,
          None,
          None,
          None,
          None,
          None,
          None,
          Some("retention-fresh"),
          None,
          now
        ),
        snapshot(
          scope,
          datasetId,
          feedId,
          namespace,
          Some(positionedVehicle),
          Some(cutoff.minusSeconds(1)),
          None,
          cutoff.minusSeconds(1),
          Some(position),
          Some(PositionEvidence.Observed),
          None,
          None,
          None,
          None,
          None,
          Some("retention-latest"),
          None,
          now
        )
      )

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- observations.traverse_(db.realtime.writeSnapshot)
            first <- db.retention.cleanup(RetentionPolicy(batchRows = 1), now)
            _ = assertEquals(first.unmatchedObservationsDeleted, 1)
            _ = assert(first.workRemains)
            presentAfterFirst <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.realtime_vehicle_observations WHERE feed_entity_id LIKE 'retention-%'"
              )
            )
            _ = assertEquals(presentAfterFirst, 3L)
            second <- db.retention.cleanup(RetentionPolicy(batchRows = 1), now)
            _ = assertEquals(second.unmatchedObservationsDeleted, 0)
            _ = assert(!second.workRemains)
            remaining <- db.transaction { connection =>
              Using.Manager { use =>
                val statement = use(
                  connection.prepareStatement(
                    """SELECT feed_entity_id FROM toolycity.realtime_vehicle_observations
                      |WHERE feed_entity_id LIKE 'retention-%' ORDER BY feed_entity_id""".stripMargin
                  )
                )
                val result = use(statement.executeQuery())
                val values = Vector.newBuilder[String]
                while result.next() do values += result.getString(1)
                values.result()
              }.get
            }
            _ = assertEquals(
              remaining,
              Vector(
                "retention-at-cutoff",
                "retention-fresh",
                "retention-latest"
              )
            )
            _ = assert(RetentionPolicy(batchRows = 10001).validate.isLeft)
          yield ()
        }
      yield ()
    }
  }

  test(
    "retention SQL rejects invalid application parameters and keeps privileges bounded"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val now = instantNow()
      val nowValue = now.atOffset(ZoneOffset.UTC)
      val abandonedBefore = now
        .minusSeconds(2 * 60 * 60L)
        .atOffset(ZoneOffset.UTC)
      val failedBefore = now
        .minusSeconds(7 * 24 * 60 * 60L)
        .atOffset(ZoneOffset.UTC)
      val oldCutoff = now.minusSeconds(15 * 60L).atOffset(ZoneOffset.UTC)
      val timestampType = Types.TIMESTAMP_WITH_TIMEZONE

      def setValidFailed(statement: PreparedStatement): Unit =
        statement.setObject(1, nowValue)
        statement.setObject(2, abandonedBefore)
        statement.setObject(3, failedBefore)
        statement.setInt(4, 10000)
        statement.setInt(5, 100)

      def setValidVersions(statement: PreparedStatement): Unit =
        statement.setObject(1, nowValue)
        statement.setObject(
          2,
          now.minusSeconds(30 * 24 * 60 * 60L).atOffset(ZoneOffset.UTC)
        )
        statement.setObject(3, failedBefore)
        statement.setInt(4, 100)

      def setValidStaging(statement: PreparedStatement): Unit =
        statement.setObject(1, nowValue)
        statement.setObject(
          2,
          now.minusSeconds(24 * 60 * 60L).atOffset(ZoneOffset.UTC)
        )
        statement.setInt(3, 100)

      def expectRejected(
          connection: java.sql.Connection,
          sql: String
      )(bind: PreparedStatement => Unit): Unit =
        val savepoint = connection.setSavepoint()
        try
          Using.resource(connection.prepareStatement(sql)) { statement =>
            bind(statement)
            Using.resource(statement.executeQuery()) { result =>
              while result.next() do ()
            }
          }
          fail("invalid retention arguments were accepted")
        catch case _: SQLException => ()
        finally connection.rollback(savepoint)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- IO.blocking {
          val app = fixture.database.target.dataSource(
            fixture.database.credentials
          )
          Using.resource(app.getConnection()) { connection =>
            connection.setAutoCommit(false)
            val before = Using.resource(
              connection.prepareStatement(
                "SELECT (SELECT count(*) FROM toolycity.realtime_vehicle_observations), (SELECT count(*) FROM toolycity.realtime_latest_vehicle_state), (SELECT count(*) FROM toolycity.schedule_version)"
              )
            ) { statement =>
              Using.resource(statement.executeQuery()) { result =>
                assert(result.next())
                (result.getLong(1), result.getLong(2), result.getLong(3))
              }
            }

            val unmatched =
              "SELECT toolycity.cleanup_unmatched_vehicle_observations(?, ?)"
            expectRejected(connection, unmatched) { statement =>
              statement.setNull(1, timestampType)
              statement.setInt(2, 1)
            }
            expectRejected(connection, unmatched) { statement =>
              statement.setObject(1, oldCutoff)
              statement.setNull(2, Types.INTEGER)
            }
            expectRejected(connection, unmatched) { statement =>
              statement.setObject(
                1,
                now.plusSeconds(60).atOffset(ZoneOffset.UTC)
              )
              statement.setInt(2, 1)
            }
            List(0, -1, 10001).foreach { limit =>
              expectRejected(connection, unmatched) { statement =>
                statement.setObject(1, oldCutoff)
                statement.setInt(2, limit)
              }
            }

            val failed =
              "SELECT * FROM toolycity.cleanup_failed_schedule_attempt_batch(?, ?, ?, ?, ?)"
            (1 to 5).foreach { nullIndex =>
              expectRejected(connection, failed) { statement =>
                setValidFailed(statement)
                if nullIndex <= 3 then
                  statement.setNull(nullIndex, timestampType)
                else statement.setNull(nullIndex, Types.INTEGER)
              }
            }
            expectRejected(connection, failed) { statement =>
              statement.setObject(1, nowValue)
              statement.setObject(
                2,
                now.plusSeconds(1).atOffset(ZoneOffset.UTC)
              )
              statement.setObject(3, failedBefore)
              statement.setInt(4, 100)
              statement.setInt(5, 1)
            }
            expectRejected(connection, failed) { statement =>
              statement.setObject(1, nowValue)
              statement.setObject(
                2,
                now.minusSeconds(8 * 24 * 60 * 60L).atOffset(ZoneOffset.UTC)
              )
              statement.setObject(3, failedBefore)
              statement.setInt(4, 100)
              statement.setInt(5, 1)
            }
            expectRejected(connection, failed) { statement =>
              setValidFailed(statement)
              statement.setInt(4, 0)
            }
            expectRejected(connection, failed) { statement =>
              setValidFailed(statement)
              statement.setInt(5, 10001)
            }

            val versions =
              "SELECT * FROM toolycity.cleanup_schedule_version_batch(?, ?, ?, ?)"
            (1 to 4).foreach { nullIndex =>
              expectRejected(connection, versions) { statement =>
                setValidVersions(statement)
                if nullIndex <= 3 then
                  statement.setNull(nullIndex, timestampType)
                else statement.setNull(nullIndex, Types.INTEGER)
              }
            }
            expectRejected(connection, versions) { statement =>
              statement.setObject(1, nowValue)
              statement.setObject(2, failedBefore)
              statement.setObject(
                3,
                now.minusSeconds(30 * 24 * 60 * 60L).atOffset(ZoneOffset.UTC)
              )
              statement.setInt(4, 1)
            }
            expectRejected(connection, versions) { statement =>
              setValidVersions(statement)
              statement.setInt(4, 0)
            }

            val staging =
              "SELECT * FROM toolycity.cleanup_completed_schedule_staging_batch(?, ?, ?)"
            (1 to 3).foreach { nullIndex =>
              expectRejected(connection, staging) { statement =>
                setValidStaging(statement)
                if nullIndex <= 2 then
                  statement.setNull(nullIndex, timestampType)
                else statement.setNull(nullIndex, Types.INTEGER)
              }
            }
            expectRejected(
              connection,
              "SELECT * FROM toolycity.cleanup_empty_realtime_partition_batch(?, ?)"
            ) { statement =>
              statement.setNull(1, timestampType)
              statement.setInt(2, 1)
            }
            expectRejected(
              connection,
              "SELECT * FROM toolycity.cleanup_empty_realtime_partition_batch(?, ?)"
            ) { statement =>
              statement.setObject(1, nowValue)
              statement.setInt(2, 0)
            }
            expectRejected(
              connection,
              "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
            ) { statement =>
              statement.setNull(1, timestampType)
            }

            val boundaryCalls = List(
              (
                "SELECT toolycity.cleanup_unmatched_vehicle_observations(?, ?)",
                (statement: PreparedStatement) => {
                  statement.setObject(1, oldCutoff)
                  statement.setInt(2, 10000)
                }
              ),
              (
                "SELECT * FROM toolycity.cleanup_failed_schedule_attempt_batch(?, ?, ?, ?, ?)",
                (statement: PreparedStatement) => {
                  statement.setObject(1, nowValue)
                  statement.setObject(2, abandonedBefore)
                  statement.setObject(3, failedBefore)
                  statement.setInt(4, 100000)
                  statement.setInt(5, 10000)
                }
              ),
              (
                "SELECT * FROM toolycity.cleanup_schedule_version_batch(?, ?, ?, ?)",
                (statement: PreparedStatement) => {
                  setValidVersions(statement)
                  statement.setInt(4, 10000)
                }
              ),
              (
                "SELECT * FROM toolycity.cleanup_completed_schedule_staging_batch(?, ?, ?)",
                (statement: PreparedStatement) => {
                  setValidStaging(statement)
                  statement.setInt(3, 10000)
                }
              ),
              (
                "SELECT * FROM toolycity.cleanup_empty_realtime_partition_batch(?, ?)",
                (statement: PreparedStatement) => {
                  statement.setObject(1, nowValue)
                  statement.setInt(2, 100)
                }
              )
            )
            boundaryCalls.foreach { (sql, bind) =>
              Using.resource(connection.prepareStatement(sql)) { statement =>
                bind(statement)
                Using.resource(statement.executeQuery()) { result =>
                  assert(result.next())
                  assertEquals(result.getInt(1), 0)
                }
              }
            }
            Using.resource(
              connection.prepareStatement(
                "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
              )
            ) { statement =>
              statement.setObject(1, nowValue)
              Using.resource(statement.executeQuery()) { result =>
                assert(result.next() && result.getBoolean(1))
              }
            }

            val privileges = Using.resource(
              connection.prepareStatement(
                """SELECT has_function_privilege(current_user, 'toolycity.cleanup_unmatched_vehicle_observations(timestamptz,integer)'::regprocedure, 'EXECUTE'),
                  |has_function_privilege(current_user, 'toolycity.cleanup_unmatched_vehicle_observations_v7(timestamptz,integer)'::regprocedure, 'EXECUTE'),
                  |has_schema_privilege(current_user, 'toolycity', 'CREATE'),
                  |EXISTS (SELECT 1 FROM pg_proc p CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl, acldefault('f', p.proowner))) acl WHERE p.oid = 'toolycity.cleanup_unmatched_vehicle_observations(timestamptz,integer)'::regprocedure AND acl.grantee = 0 AND acl.privilege_type = 'EXECUTE')""".stripMargin
              )
            ) { statement =>
              Using.resource(statement.executeQuery()) { result =>
                assert(result.next())
                (
                  result.getBoolean(1),
                  result.getBoolean(2),
                  result.getBoolean(3),
                  result.getBoolean(4)
                )
              }
            }
            assertEquals(privileges, (true, false, false, false))

            val after = Using.resource(
              connection.prepareStatement(
                "SELECT (SELECT count(*) FROM toolycity.realtime_vehicle_observations), (SELECT count(*) FROM toolycity.realtime_latest_vehicle_state), (SELECT count(*) FROM toolycity.schedule_version)"
              )
            ) { statement =>
              Using.resource(statement.executeQuery()) { result =>
                assert(result.next())
                (result.getLong(1), result.getLong(2), result.getLong(3))
              }
            }
            assertEquals(after, before)
            connection.rollback()
          }
        }
      yield ()
    }
  }

  test(
    "retention advances past protected realtime partitions in bounded sweeps"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, _, datasetId, _, feedId, namespace, _, _) = scopeFixture()
      val today = LocalDate.now(ZoneOffset.UTC)
      val snapshotTime = instantNow()
      val now = snapshotTime.plus(java.time.Duration.ofDays(25))
      val protectedDays = Vector(today.plusDays(12), today.plusDays(13))
      val emptyDays = Vector(
        today.plusDays(14),
        today.plusDays(15),
        today.plusDays(16),
        today.plusDays(17)
      )
      def partitionName(day: LocalDate): String =
        s"realtime_vehicle_observations_${day.format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)}"

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- IO.blocking {
          val migrator = fixture.database.target.dataSource(fixture.migrator)
          Using.resource(migrator.getConnection()) { connection =>
            emptyDays.foreach { day =>
              val name = partitionName(day)
              val start = day.atStartOfDay().toInstant(ZoneOffset.UTC)
              val end = day.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC)
              Using.resource(connection.createStatement()) { statement =>
                statement.execute(
                  s"""CREATE TABLE toolycity."$name" PARTITION OF toolycity.realtime_vehicle_observations
                     |FOR VALUES FROM ('$start') TO ('$end')""".stripMargin
                )
              }
            }
          }
        }
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *>
            protectedDays.traverse_ { day =>
              val receivedAt = day.atTime(12, 0).toInstant(ZoneOffset.UTC)
              val vehicle = right(
                VehicleId.from(namespace, s"protected-${day.getDayOfMonth}")
              )
              val position = right(
                GeoPosition.from(52.21, 21.01).toEither.left.map(_.head)
              )
              db.realtime
                .writeSnapshot(
                  snapshot(
                    admittedScope(metadata, feedId, datasetId, namespace),
                    datasetId,
                    feedId,
                    namespace,
                    Some(vehicle),
                    Some(receivedAt),
                    None,
                    receivedAt,
                    Some(position),
                    Some(PositionEvidence.Observed),
                    None,
                    None,
                    None,
                    None,
                    None,
                    Some(s"protected-partition-${day.getDayOfMonth}"),
                    None,
                    now
                  )
                )
                .void
            } *> Vector
              .fill(3)(())
              .traverse { _ =>
                db.transaction { connection =>
                  Using.resource(
                    connection.prepareStatement(
                      "SELECT partitions_deleted, work_remains FROM toolycity.cleanup_empty_realtime_partition_batch(?, 2)"
                    )
                  ) { statement =>
                    statement.setObject(1, now.atOffset(ZoneOffset.UTC))
                    Using.resource(statement.executeQuery()) { result =>
                      assert(result.next())
                      (result.getInt(1), result.getBoolean(2))
                    }
                  }
                }
              }
              .flatMap { passes =>
                db.transaction { connection =>
                  Using.resource(
                    connection.prepareStatement(
                      "SELECT to_regclass(?), to_regclass(?), to_regclass(?), to_regclass(?), to_regclass(?), to_regclass(?)"
                    )
                  ) { statement =>
                    (protectedDays ++ emptyDays).zipWithIndex.foreach {
                      (day, index) =>
                        statement.setString(
                          index + 1,
                          s"toolycity.${partitionName(day)}"
                        )
                    }
                    Using.resource(statement.executeQuery()) { result =>
                      assert(result.next())
                      Vector.tabulate(6)(index =>
                        Option(result.getString(index + 1))
                      )
                    }
                  }
                }.map { remaining =>
                  assertEquals(passes.map(_._1).sum, 4)
                  assert(passes(0)._2)
                  assert(passes(1)._2)
                  assert(!passes(2)._2)
                  assert(remaining.take(2).forall(_.nonEmpty))
                  assert(remaining.drop(2).forall(_.isEmpty))
                }
              }
        }
      yield ()
    }
  }

  test(
    "realtime writers share admission for an existing observation partition"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val receivedAt = instantNow()
      def ensurePartition(connection: Connection): Boolean =
        Using.resource(
          connection.prepareStatement(
            "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
          )
        ) { statement =>
          statement.setObject(1, receivedAt.atOffset(ZoneOffset.UTC))
          Using.resource(statement.executeQuery()) { result =>
            assert(result.next())
            result.getBoolean(1)
          }
        }

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          db.transaction(ensurePartition).flatMap { admitted =>
            assert(admitted)
            val holdingConnection = Resource.make(
              IO.blocking {
                val connection = fixture.database.target
                  .dataSource(
                    fixture.database.credentials
                  )
                  .getConnection()
                connection.setAutoCommit(false)
                assert(ensurePartition(connection))
                connection
              }
            )(connection =>
              IO.blocking {
                if !connection.isClosed then
                  try connection.rollback()
                  finally connection.close()
              }
            )
            holdingConnection
              .use { connection =>
                db.transaction(ensurePartition).start.flatMap { secondWriter =>
                  secondWriter.joinWithNever.timeout(2.seconds).attempt.map {
                    result => (result, secondWriter)
                  }
                }
              }
              .flatMap { (completedWhileHeld, secondWriter) =>
                secondWriter.joinWithNever.flatMap { completedAfterRelease =>
                  assert(completedWhileHeld.toOption.contains(true))
                  assert(completedAfterRelease)
                  IO.unit
                }
              }
          }
        }
      yield ()
    }
  }

  test(
    "concurrent writers safely create a missing observation partition"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val receivedAt = LocalDate
        .now(ZoneOffset.UTC)
        .plusDays(20)
        .atTime(12, 0)
        .toInstant(ZoneOffset.UTC)
      def ensurePartition(connection: Connection): Boolean =
        Using.resource(
          connection.prepareStatement(
            "SELECT toolycity.ensure_realtime_vehicle_observation_partition(?)"
          )
        ) { statement =>
          statement.setObject(1, receivedAt.atOffset(ZoneOffset.UTC))
          Using.resource(statement.executeQuery()) { result =>
            assert(result.next())
            result.getBoolean(1)
          }
        }

      def awaitAdvisoryLockWait(
          database: toolycity.DatabaseConfig,
          remaining: Int
      ): IO[Unit] =
        IO.blocking {
          val dataSource = database.target.dataSource(database.credentials)
          Using.resource(dataSource.getConnection()) { connection =>
            Using.resource(
              connection.prepareStatement(
                """SELECT EXISTS (
                  |  SELECT 1 FROM pg_stat_activity
                  |  WHERE usename = current_user
                  |    AND wait_event_type = 'Lock'
                  |    AND query LIKE '%ensure_realtime_vehicle_observation_partition%'
                  |)""".stripMargin
              )
            ) { statement =>
              Using.resource(statement.executeQuery()) { result =>
                assert(result.next())
                result.getBoolean(1)
              }
            }
          }
        }.flatMap { waiting =>
          if waiting then IO.unit
          else if remaining <= 0 then
            IO.raiseError(
              new AssertionError(
                "second writer did not wait for the missing partition lock"
              )
            )
          else
            IO.sleep(10.millis) *> awaitAdvisoryLockWait(
              database,
              remaining - 1
            )
        }

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database.copy(maxPoolSize = 4)).use {
          db =>
            val holdingConnection = Resource.make(
              IO.blocking {
                val connection = fixture.database.target
                  .dataSource(fixture.database.credentials)
                  .getConnection()
                connection.setAutoCommit(false)
                assert(ensurePartition(connection))
                connection
              }
            )(connection =>
              IO.blocking {
                if !connection.isClosed then
                  try connection.rollback()
                  finally connection.close()
              }
            )

            holdingConnection.use { connection =>
              db.transaction(ensurePartition).start.flatMap { secondWriter =>
                awaitAdvisoryLockWait(fixture.database, remaining = 300) *>
                  IO.blocking(connection.commit()) *>
                  secondWriter.joinWithNever.timeout(5.seconds).flatMap {
                    admitted => IO(assert(admitted))
                  }
              }
            }
        }
      yield ()
    }
  }

  test(
    "retention drops only old empty partitions and serializes concurrent inserts"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, _, _, _) = scopeFixture()
      val now = instantNow()
      val today = LocalDate.now(ZoneOffset.UTC)
      def partitionName(day: LocalDate): String =
        s"realtime_vehicle_observations_${day.format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)}"
      val emptyDay = today.minusDays(10)
      val nonemptyDay = today.minusDays(9)
      val futureDay = today.plusDays(2)
      val emptyName = partitionName(emptyDay)
      val nonemptyName = partitionName(nonemptyDay)
      val currentName = partitionName(today)
      val futureName = partitionName(futureDay)
      val observationId = UUID.randomUUID()
      val vehicleId = "retention-partition-race"
      val receivedAt = nonemptyDay.atTime(12, 0).toInstant(ZoneOffset.UTC)
      def createPartition(
          connection: java.sql.Connection,
          day: LocalDate
      ): Unit =
        val name = partitionName(day)
        val start = day.atStartOfDay().toInstant(ZoneOffset.UTC)
        val end = day.plusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC)
        Using.resource(connection.createStatement()) { statement =>
          statement.execute(
            s"""CREATE TABLE toolycity."$name" PARTITION OF toolycity.realtime_vehicle_observations
               |FOR VALUES FROM ('$start') TO ('$end')""".stripMargin
          )
        }

      for
        _ <- IntegrationServices.migrate(fixture)
        writerStarted <- Deferred[IO, Unit]
        allowWriterCommit <- Deferred[IO, Unit]
        _ <- Database.resource(fixture.database).use { db =>
          db.catalog.registerProviderMetadata(metadata) *> IO.blocking {
            val migrator = fixture.database.target.dataSource(fixture.migrator)
            Using.resource(migrator.getConnection()) { connection =>
              List(emptyDay, nonemptyDay, today, futureDay).foreach(
                createPartition(connection, _)
              )
            }
          } *> db
            .transaction { connection =>
              val scopeId = Using.resource(
                connection.prepareStatement(
                  "SELECT scope_id FROM toolycity.catalog_feed_identity_scope WHERE provider_id = ? AND feed_id = ? AND namespace_kind = 'dataset' AND namespace_value = ?"
                )
              ) { statement =>
                statement.setString(1, providerId.value)
                statement.setString(2, feedId.value)
                statement.setString(3, datasetId.value)
                Using.resource(statement.executeQuery()) { result =>
                  assert(result.next())
                  result.getLong(1)
                }
              }
              (scopeId, ())
            }
            .flatMap { (scopeId, _) =>
              val writer = IO
                .blocking {
                  val app = fixture.database.target.dataSource(
                    fixture.database.credentials
                  )
                  val connection = app.getConnection()
                  connection.setAutoCommit(false)
                  try
                    Using.resource(
                      connection.prepareStatement(
                        """INSERT INTO toolycity.realtime_vehicle_identity
                      |(provider_id, namespace_kind, namespace_value, dataset_namespace_id,
                      | authority_namespace_id, vehicle_id, first_received_at, last_received_at)
                      |VALUES (?, 'dataset', ?, ?, NULL, ?, ?, ?)""".stripMargin
                      )
                    ) { statement =>
                      statement.setString(1, providerId.value)
                      statement.setString(2, datasetId.value)
                      statement.setString(3, datasetId.value)
                      statement.setString(4, vehicleId)
                      statement.setObject(
                        5,
                        receivedAt.atOffset(ZoneOffset.UTC)
                      )
                      statement.setObject(
                        6,
                        receivedAt.atOffset(ZoneOffset.UTC)
                      )
                      assertEquals(statement.executeUpdate(), 1)
                    }
                    Using.resource(
                      connection.prepareStatement(
                        """INSERT INTO toolycity.realtime_vehicle_observations
                      |(received_at, observation_id, provider_id, dataset_id, feed_id,
                      | feed_scope_id, scope_namespace_kind, scope_namespace_value, capability,
                      | admission_purpose, snapshot_mode, snapshot_completeness, snapshot_received_at,
                      | source_identity_evidence, freshness_relation, payload_kind, position,
                      | position_evidence, vehicle_namespace_kind, vehicle_namespace_value, vehicle_id)
                      |VALUES (?, ?, ?, ?, ?, ?, 'dataset', ?, 'vehicle_positions', 'production',
                      |'full', 'complete', ?, 'unknown', 'unknown_time', 'positioned',
                      |ST_SetSRID(ST_MakePoint(21.01, 52.22), 4326), 'observed', 'dataset', ?, ?)""".stripMargin
                      )
                    ) { statement =>
                      statement.setObject(
                        1,
                        receivedAt.atOffset(ZoneOffset.UTC)
                      )
                      statement.setObject(2, observationId)
                      statement.setString(3, providerId.value)
                      statement.setString(4, datasetId.value)
                      statement.setString(5, feedId.value)
                      statement.setLong(6, scopeId)
                      statement.setString(7, datasetId.value)
                      statement.setObject(8, now.atOffset(ZoneOffset.UTC))
                      statement.setString(9, datasetId.value)
                      statement.setString(10, vehicleId)
                      assertEquals(statement.executeUpdate(), 1)
                    }
                    Using.resource(
                      connection.prepareStatement(
                        """INSERT INTO toolycity.realtime_latest_vehicle_state
                      |(provider_id, namespace_kind, namespace_value, vehicle_id, position,
                      | position_observed_at, position_evidence, position_received_at,
                      | position_observation_id, position_dataset_id)
                      |VALUES (?, 'dataset', ?, ?, ST_SetSRID(ST_MakePoint(21.01, 52.22), 4326),
                      |?, 'observed', ?, ?, ?)""".stripMargin
                      )
                    ) { statement =>
                      statement.setString(1, providerId.value)
                      statement.setString(2, datasetId.value)
                      statement.setString(3, vehicleId)
                      statement.setObject(
                        4,
                        receivedAt.atOffset(ZoneOffset.UTC)
                      )
                      statement.setObject(
                        5,
                        receivedAt.atOffset(ZoneOffset.UTC)
                      )
                      statement.setObject(6, observationId)
                      statement.setString(7, datasetId.value)
                      assertEquals(statement.executeUpdate(), 1)
                    }
                    connection
                  catch
                    case error =>
                      connection.rollback()
                      connection.close()
                      throw error
                }
                .flatMap { connection =>
                  writerStarted.complete(()).void *> allowWriterCommit.get *>
                    IO.blocking(connection.commit())
                      .guarantee(IO.blocking(connection.close()))
                }

              for
                writerFiber <- writer.start
                _ <- writerStarted.get
                duringInsert <- db.retention.cleanup(
                  RetentionPolicy(batchRows = 100),
                  now
                )
                _ = assert(duringInsert.workRemains)
                _ <- allowWriterCommit.complete(())
                _ <- writerFiber.joinWithNever
                afterCommit <- db.retention.cleanup(
                  RetentionPolicy(batchRows = 100),
                  now
                )
                partitions <- db.transaction { connection =>
                  Using.resource(
                    connection.prepareStatement(
                      "SELECT to_regclass(?), to_regclass(?), to_regclass(?), to_regclass(?), (SELECT count(*) FROM toolycity.realtime_latest_vehicle_state WHERE vehicle_id = ?)"
                    )
                  ) { statement =>
                    statement.setString(1, s"toolycity.$emptyName")
                    statement.setString(2, s"toolycity.$nonemptyName")
                    statement.setString(3, s"toolycity.$currentName")
                    statement.setString(4, s"toolycity.$futureName")
                    statement.setString(5, vehicleId)
                    Using.resource(statement.executeQuery()) { result =>
                      assert(result.next())
                      (
                        Option(result.getString(1)),
                        Option(result.getString(2)),
                        Option(result.getString(3)),
                        Option(result.getString(4)),
                        result.getLong(5)
                      )
                    }
                  }
                }
                _ = assertEquals(afterCommit.realtimePartitionsDeleted, 1)
                _ = assert(!afterCommit.workRemains)
                _ = assertEquals(partitions._1, None)
                _ = assert(partitions._2.nonEmpty)
                _ = assert(partitions._3.nonEmpty)
                _ = assert(partitions._4.nonEmpty)
                _ = assertEquals(partitions._5, 1L)
              yield ()
            }
        }
      yield ()
    }
  }

  test(
    "retention skips an active import owner and resumes bounded cleanup after abandonment"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val now = instantNow()
      val serviceDate = LocalDate.now(ZoneOffset.UTC)
      val versionId =
        right(ScheduleVersionId.from(datasetId, "retention-import"))
      val version = right(
        ScheduleVersion.from(
          versionId,
          Some("retention-source"),
          None,
          Some(now),
          Some(
            right(
              EffectivePeriod
                .from(serviceDate.minusDays(1), serviceDate.plusDays(2))
            )
          ),
          Some(ZoneOffset.UTC)
        )
      )
      val scheduleFeedId = right(FeedId.from(providerId, "schedule-feed"))
      val owner = ScheduleImportOwner(
        providerId,
        datasetId,
        scheduleFeedId,
        AdmissionPurpose.Production
      )
      val attemptId = UUID.randomUUID()
      val policy = RetentionPolicy(batchRows = 1)

      for
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            protectedPass <- db.scheduleImports.importOwnerLock(attemptId).use {
              acquired =>
                if !acquired then
                  IO.raiseError(
                    new IllegalStateException(
                      "test could not acquire import owner lock"
                    )
                  )
                else
                  db.storageAdmission
                    .reserve(
                      attemptId,
                      datasetId,
                      maxRows = 100L,
                      maxBytes = 100000L
                    )
                    .flatMap { reservation =>
                      db.scheduleImports
                        .begin(
                          attemptId,
                          owner,
                          version,
                          2,
                          reservation.reservationId,
                          reservation.fenceEpoch
                        ) *> db.transaction { connection =>
                        Using.resource(
                          connection.prepareStatement(
                            """INSERT INTO toolycity.schedule_import_staged_agency
                            |  (attempt_id, agency_id, name, time_zone_id)
                            |VALUES (?, ?, 'Retention test', 'UTC')""".stripMargin
                          )
                        ) { statement =>
                          Vector("a", "b", "c").foreach { id =>
                            statement.setObject(1, attemptId)
                            statement.setString(2, id)
                            statement.addBatch()
                          }
                          assertEquals(statement.executeBatch().length, 3)
                        }
                      } *> reservation.commit(1L, 1024L) *> IO.blocking {
                        val admin =
                          fixture.database.target.dataSource(fixture.admin)
                        Using.resource(admin.getConnection()) { connection =>
                          Using.resource(
                            connection.prepareStatement(
                              """UPDATE toolycity.schedule_import_attempt
                              |SET content_version_id = ?, phase = 'materializing', updated_at = ?
                              |WHERE attempt_id = ?""".stripMargin
                            )
                          ) { statement =>
                            statement.setString(1, versionId.value)
                            statement.setObject(
                              2,
                              now
                                .minusSeconds(3 * 60 * 60L)
                                .atOffset(ZoneOffset.UTC)
                            )
                            statement.setObject(3, attemptId)
                            assertEquals(statement.executeUpdate(), 1)
                          }
                        }
                      }
                    } *> db.retention.cleanup(policy, now)
            }
            _ = assertEquals(protectedPass.abandonedAttemptsMarkedFailed, 0)
            _ = assert(protectedPass.workRemains)
            afterProtectedPass <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterProtectedPass, (Some("staging"), 3L))

            first <- db.retention.cleanup(policy, now)
            _ = assertEquals(first.abandonedAttemptsMarkedFailed, 1)
            _ = assertEquals(first.attemptRowsDeleted, 1)
            afterFirst <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterFirst, (Some("failed"), 2L))
            failedVersionState <- db.transaction(connection =>
              queryLong(
                connection,
                "SELECT count(*) FROM toolycity.schedule_version WHERE provider_id = ? AND dataset_id = ? AND version_id = ? AND visibility_state = 'failed'",
                providerId.value,
                datasetId.value,
                versionId.value
              )
            )
            _ = assertEquals(failedVersionState, 1L)

            second <- db.retention.cleanup(policy, now)
            _ = assertEquals(second.attemptRowsDeleted, 1)
            afterSecond <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterSecond, (Some("failed"), 1L))

            third <- db.retention.cleanup(policy, now)
            _ = assertEquals(third.attemptRowsDeleted, 1)
            afterThird <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterThird, (Some("failed"), 0L))
            fourth <- db.retention.cleanup(policy, now)
            _ = assertEquals(fourth.attemptsDeleted, 0)
            afterFourth <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterFourth, (Some("failed"), 0L))
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                Using.resource(
                  connection.prepareStatement(
                    "UPDATE toolycity.schedule_version SET retired_at = ? WHERE provider_id = ? AND dataset_id = ? AND version_id = ?"
                  )
                ) { statement =>
                  statement.setObject(
                    1,
                    now
                      .minusSeconds(8 * 24 * 60 * 60L)
                      .atOffset(ZoneOffset.UTC)
                  )
                  statement.setString(2, providerId.value)
                  statement.setString(3, datasetId.value)
                  statement.setString(4, versionId.value)
                  assertEquals(statement.executeUpdate(), 1)
                }
              }
            }
            agingPass <- db.retention.cleanup(policy, now)
            _ = assertEquals(agingPass.scheduleVersionsMarkedDeleting, 1)
            _ = assertEquals(agingPass.attemptsDeletedWithSchedules, 1)
            _ = assertEquals(agingPass.scheduleVersionsDeleted, 0)
            _ = assert(agingPass.workRemains)
            resumedPass <- db.retention.cleanup(policy, now)
            _ = assertEquals(resumedPass.scheduleVersionsDeleted, 1)
            afterAgedCleanup <- db.transaction(connection =>
              readAttemptAndStagedCount(connection, attemptId)
            )
            _ = assertEquals(afterAgedCleanup, (None, 0L))
            invalidPolicy <- db.retention
              .cleanup(RetentionPolicy(batchRows = 10001), now)
              .attempt
            _ = assert(
              invalidPolicy.left.toOption
                .exists(_.isInstanceOf[RetentionRejected])
            )
          yield ()
        }
      yield ()
    }
  }

  test(
    "retention preserves matched old-partition history and protected schedules"
  ) {
    IntegrationServices.postgres.use { fixture =>
      val (metadata, providerId, datasetId, _, feedId, namespace, _, _) =
        scopeFixture()
      val scheduleFeedId = right(FeedId.from(providerId, "schedule-feed"))
      val scheduleRequest = right(
        ScheduleRequest.from(metadata, scheduleFeedId, datasetId, namespace)
      )
      val now = instantNow()
      val today = LocalDate.now(ZoneOffset.UTC)
      val oldServiceDate = today.minusDays(40)
      val oldPeriod = right(
        EffectivePeriod.from(
          oldServiceDate.minusDays(2),
          oldServiceDate.plusDays(2)
        )
      )
      val futurePeriod = right(
        EffectivePeriod.from(today.plusDays(10), today.plusDays(90))
      )
      val currentPeriod = right(
        EffectivePeriod.from(today.minusDays(30), today.plusDays(30))
      )
      def version(value: String, period: EffectivePeriod): ScheduleVersion =
        right(
          ScheduleVersion.from(
            right(ScheduleVersionId.from(datasetId, value)),
            Some(value),
            None,
            Some(now),
            Some(period),
            Some(ZoneOffset.UTC)
          )
        )
      def versionAgency(value: String): Agency =
        right(
          Agency.from(
            right(AgencyId.from(namespace, s"$value-agency")),
            Some(value),
            Some(ZoneOffset.UTC)
          )
        )
      val referencedVersion = version("retention-referenced", oldPeriod)
      val purgeVersion = version("retention-purge", oldPeriod)
      val futureVersion = version("retention-future", futurePeriod)
      val activeVersion = version("retention-active", currentPeriod)
      val referencedVersionId = referencedVersion.id
      val routeId = right(RouteId.from(namespace, "retention-route"))
      val route =
        right(Route.from(routeId, Some("R"), None, TransportMode.Bus, None))
      val stopId = right(StopId.from(namespace, "retention-stop"))
      val position =
        right(GeoPosition.from(52.1, 21.1).toEither.left.map(_.head))
      val stop =
        right(Stop.from(stopId, Some("Stop"), Some(position), None, None))
      val serviceId = right(ServiceId.from(namespace, "retention-service"))
      val weekly = right(
        WeeklyService.from(
          right(ServiceDate.from(oldServiceDate.minusDays(2))),
          right(ServiceDate.from(oldServiceDate.plusDays(2))),
          DayOfWeek.values().toSet
        )
      )
      val calendar = right(
        ServiceCalendar.from(
          referencedVersion.id,
          serviceId,
          Some(weekly),
          Vector.empty
        )
      )
      val departure = right(ServiceTime.parse("08:00:00"))
      val stopTime = right(
        StopTime.from(
          right(StopSequence.from(1)),
          stopId,
          Some(departure),
          Some(departure),
          Some(TimepointPrecision.Exact),
          None,
          None
        )
      )
      val trip = right(
        Trip.from(
          right(TripId.from(namespace, "retention-trip")),
          referencedVersion.id,
          routeId,
          serviceId,
          None,
          None,
          None,
          Vector(stopTime),
          Vector.empty,
          Some(ZoneOffset.UTC)
        )
      )
      val serviceDate = right(ServiceDate.from(oldServiceDate))
      val reference = resolvedReference(
        namespace,
        trip,
        referencedVersion,
        calendar,
        serviceDate,
        None
      )
      val receivedAt = now.minusSeconds(36 * 60 * 60L)
      val scope = admittedScope(metadata, feedId, datasetId, namespace)
      val matchedOldObservation = snapshot(
        scope,
        datasetId,
        feedId,
        namespace,
        None,
        Some(receivedAt),
        None,
        receivedAt,
        None,
        None,
        Some(reference),
        None,
        None,
        None,
        None,
        Some("retention-matched-old"),
        None,
        now
      )

      for
        metrics <- IntegrationServices.runtimeMetrics
        _ <- IntegrationServices.migrate(fixture)
        _ <- Database.resource(fixture.database, metrics, metrics).use { db =>
          for
            _ <- db.catalog.registerProviderMetadata(metadata)
            _ <- db.transaction { connection =>
              Using.resource(
                connection.prepareStatement(
                  """INSERT INTO toolycity.schedule_dataset_control (provider_id, dataset_id)
                    |VALUES (?, ?) ON CONFLICT DO NOTHING""".stripMargin
                )
              ) { statement =>
                statement.setString(1, providerId.value)
                statement.setString(2, datasetId.value)
                statement.executeUpdate()
              }
            }
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              referencedVersion,
              Vector(
                ScheduleRecord.RouteValue(route),
                ScheduleRecord.StopValue(stop),
                ScheduleRecord.CalendarValue(calendar),
                ScheduleRecord.TripValue(trip)
              )
            )
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              purgeVersion,
              Vector(ScheduleRecord.AgencyValue(versionAgency("purge")))
            )
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              futureVersion,
              Vector(ScheduleRecord.AgencyValue(versionAgency("future")))
            )
            _ <- IntegrationServices.importSchedule(
              db,
              scheduleRequest,
              activeVersion,
              Vector(ScheduleRecord.AgencyValue(versionAgency("active")))
            )
            _ <- IO.blocking {
              val admin = fixture.database.target.dataSource(fixture.admin)
              Using.resource(admin.getConnection()) { connection =>
                val statement = connection.prepareStatement(
                  """UPDATE toolycity.schedule_version
                    |SET visibility_state = ?, content_identity = decode(repeat(?, 32), 'hex'),
                    |  activated_for_service_date = ?, activation_revision = ?, retired_at = ?
                    |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin
                )
                try
                  val expiredAt = now.minusSeconds(40 * 24 * 60 * 60L)
                  val versions = Vector(
                    (
                      referencedVersion,
                      "superseded",
                      "01",
                      Some(oldServiceDate),
                      Some(1L),
                      Some(
                        expiredAt.minusSeconds(10 * 24 * 60 * 60L)
                      )
                    ),
                    (
                      purgeVersion,
                      "superseded",
                      "02",
                      Some(oldServiceDate),
                      Some(2L),
                      Some(expiredAt)
                    ),
                    (futureVersion, "ready", "03", None, None, Some(expiredAt)),
                    (activeVersion, "active", "04", Some(today), Some(3L), None)
                  )
                  versions.foreach {
                    case (
                          schedule,
                          state,
                          identity,
                          activated,
                          revision,
                          retired
                        ) =>
                      statement.setString(1, state)
                      statement.setString(2, identity)
                      activated match
                        case Some(date) => statement.setObject(3, date)
                        case None => statement.setNull(3, java.sql.Types.DATE)
                      revision match
                        case Some(value) => statement.setLong(4, value)
                        case None => statement.setNull(4, java.sql.Types.BIGINT)
                      retired match
                        case Some(value) =>
                          statement.setObject(5, value.atOffset(ZoneOffset.UTC))
                        case None =>
                          statement.setNull(
                            5,
                            java.sql.Types.TIMESTAMP_WITH_TIMEZONE
                          )
                      statement.setString(6, providerId.value)
                      statement.setString(7, datasetId.value)
                      statement.setString(8, schedule.id.value)
                      assertEquals(statement.executeUpdate(), 1)
                  }
                finally statement.close()
              }
            }
            race <- {
              val lockHeld = new CountDownLatch(1)
              val allowReference = new CountDownLatch(1)
              val writer = db.transaction { connection =>
                Using.resource(
                  connection.prepareStatement(
                    """SELECT 1 FROM toolycity.schedule_version
                      |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?
                      |FOR SHARE""".stripMargin
                  )
                ) { statement =>
                  statement.setString(1, providerId.value)
                  statement.setString(2, datasetId.value)
                  statement.setString(3, referencedVersionId.value)
                  Using.resource(statement.executeQuery()) { result =>
                    if !result.next() then
                      throw new IllegalStateException(
                        "test schedule version was not available"
                      )
                  }
                }
                lockHeld.countDown()
                if !allowReference.await(5, TimeUnit.SECONDS) then
                  throw new IllegalStateException(
                    "test writer did not receive the retention race release"
                  )
                insertTripInstance(
                  connection,
                  providerId.value,
                  datasetId.value,
                  referencedVersionId.value,
                  trip.id.value,
                  serviceId.value,
                  oldServiceDate
                )
              }

              (for
                writerFiber <- writer.start
                writerStarted <- IO.blocking(
                  lockHeld.await(2, TimeUnit.SECONDS)
                )
                _ = assert(
                  writerStarted,
                  "writer did not acquire the schedule lock"
                )
                cleaner <- db.retention.cleanup(RetentionPolicy(), now).start
                cleanerBlocked <- awaitRetentionLock(fixture, 2.seconds)
                _ <- IO.blocking(allowReference.countDown())
                _ <- writerFiber.joinWithNever
                cleanup <- cleaner.joinWithNever
              yield (cleanerBlocked, cleanup)).guarantee(
                IO.blocking(allowReference.countDown())
              )
            }
            _ = assert(
              race._1,
              "retention did not wait for the schedule writer"
            )
            _ = assertEquals(race._2.scheduleVersionsDeleted, 0)
            _ = assert(race._2.workRemains)
            _ <- db.realtime.writeSnapshot(matchedOldObservation)
            result <- db.retention.cleanup(RetentionPolicy(), now)
            _ = assertEquals(result.scheduleVersionsDeleted, 1)
            versions <- db.transaction { connection =>
              Using.Manager { use =>
                val statement = use(
                  connection.prepareStatement(
                    """SELECT version_id FROM toolycity.schedule_version
                      |WHERE provider_id = ? AND dataset_id = ?
                      |ORDER BY version_id""".stripMargin
                  )
                )
                statement.setString(1, providerId.value)
                statement.setString(2, datasetId.value)
                val rows = use(statement.executeQuery())
                val values = Vector.newBuilder[String]
                while rows.next() do values += rows.getString(1)
                values.result()
              }.get
            }
            _ = assertEquals(
              versions,
              Vector(
                "retention-active",
                "retention-future",
                "retention-referenced"
              )
            )
            retainedEvidence <- db.transaction(connection =>
              queryLong(
                connection,
                """SELECT count(*) FROM toolycity.realtime_vehicle_observations
                  |WHERE feed_entity_id = 'retention-matched-old' AND trip_instance_id IS NOT NULL""".stripMargin
              )
            )
            _ = assertEquals(retainedEvidence, 1L)
            retainedTrip <- db.transaction(connection =>
              queryLong(
                connection,
                """SELECT count(*) FROM toolycity.realtime_trip_instances
                  |WHERE provider_id = ? AND dataset_id = ? AND version_id = ?""".stripMargin,
                providerId.value,
                datasetId.value,
                referencedVersionId.value
              )
            )
            _ = assertEquals(retainedTrip, 1L)
            metricsResponse <- metrics.routes.orNotFound
              .run(org.http4s.Request[IO](uri = uri"/metrics"))
            metricsBody <- metricsResponse.bodyText.compile.string
            _ = assert(
              metricsBody.matches(
                "(?s).*toolycity_retention_operations_total\\{outcome=\"success\"\\} [1-9][0-9]*.*"
              )
            )
            _ = assert(
              metricsBody.matches(
                "(?s).*toolycity_retention_deleted_rows_total [1-9][0-9]*.*"
              )
            )
          yield ()
        }
      yield ()
    }
  }

  private def scopeFixture(): (
      ProviderMetadata,
      ProviderId,
      DatasetId,
      DatasetId,
      FeedId,
      SourceNamespace,
      SourceNamespace,
      SourceNamespace
  ) =
    val provider = right(ProviderId.from("realtime-persistence-provider"))
    val dataset = right(DatasetId.from(provider, "city-schedule"))
    val datasetB = right(DatasetId.from(provider, "city-schedule-b"))
    val feed = right(FeedId.from(provider, "vehicle-feed"))
    val scheduleFeed = right(FeedId.from(provider, "schedule-feed"))
    val namespace = SourceNamespace.forDataset(dataset)
    val namespaceB = SourceNamespace.forDataset(datasetB)
    val authorityId = right(
      IdentityAuthorityId.from(provider, "fleet-authority")
    )
    val authorityNamespace = SourceNamespace.forIdentityAuthority(authorityId)
    val descriptor = right(
      DatasetDescriptor.from(
        dataset,
        Some("City schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set(datasetB)
      )
    )
    val descriptorB = right(
      DatasetDescriptor.from(
        datasetB,
        Some("Other schedule"),
        SourceFormat.GtfsSchedule,
        Some(ZoneOffset.UTC),
        Set(dataset)
      )
    )
    val identityScope = right(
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
    val identityScopeB = right(
      FeedIdentityScope.from(
        namespaceB,
        Set(dataset, datasetB),
        Set(
          SourceReferenceRole.Vehicle,
          SourceReferenceRole.Trip,
          SourceReferenceRole.Stop,
          SourceReferenceRole.Route,
          SourceReferenceRole.Direction
        )
      )
    )
    val authorityScope = right(
      FeedIdentityScope.from(
        authorityNamespace,
        Set(dataset, datasetB),
        Set(SourceReferenceRole.Vehicle)
      )
    )
    val capability = right(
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
    val feedDescriptor = right(
      FeedDescriptor.from(
        feed,
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(identityScope, identityScopeB, authorityScope),
        Vector(capability),
        FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
      )
    )
    val scheduleFeedDescriptor = right(
      FeedDescriptor.from(
        scheduleFeed,
        FeedKind.StaticSchedule,
        SourceFormat.GtfsSchedule,
        Vector(identityScope),
        Vector(scheduleCapability),
        FeedUpdateSemantics.NotApplicable
      )
    )
    val metadata = right(
      ProviderMetadata.from(
        provider,
        Some("Realtime provider"),
        right(
          ProviderCoverage
            .from(DeclaredCoverage.ProviderWide, DeclaredCoverage.ProviderWide)
        ),
        Vector(descriptor, descriptorB),
        Vector(feedDescriptor, scheduleFeedDescriptor),
        ProviderCertification.Verified,
        ProviderOperationalState.Healthy
      )
    )
    (
      metadata,
      provider,
      dataset,
      datasetB,
      feed,
      namespace,
      namespaceB,
      authorityNamespace
    )

  private def admittedScope(
      metadata: ProviderMetadata,
      feed: FeedId,
      dataset: DatasetId,
      namespace: SourceNamespace,
      purpose: AdmissionPurpose = AdmissionPurpose.Production,
      region: Option[RegionId] = None
  ): FeedSnapshotScope =
    right(
      FeedSnapshotScope.from(
        right(
          metadata.admitSourceScope(
            feed,
            dataset,
            namespace,
            TransitCapability.VehiclePositions,
            region = region,
            network = None,
            mode = Some(TransportMode.Bus),
            purpose = purpose
          )
        )
      )
    )

  private def insertFrequencyTripInstance(
      db: Database,
      providerId: ProviderId,
      datasetId: DatasetId,
      versionId: ScheduleVersionId,
      tripId: TripId,
      serviceId: ServiceId,
      serviceDate: LocalDate,
      occurrenceStartSeconds: Long
  ): IO[Unit] =
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """INSERT INTO toolycity.realtime_trip_instances
            |(provider_id, dataset_id, version_id, trip_id, service_id,
            | service_date, occurrence_kind, occurrence_start_seconds)
            |VALUES (?, ?, ?, ?, ?, ?, 'frequency', ?)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, providerId.value)
        statement.setString(2, datasetId.value)
        statement.setString(3, versionId.value)
        statement.setString(4, tripId.value)
        statement.setString(5, serviceId.value)
        statement.setObject(6, serviceDate)
        statement.setLong(7, occurrenceStartSeconds)
        statement.executeUpdate()
        ()
      }
    }

  private def authorizationCandidate(
      metadata: ProviderMetadata,
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      vehicleValue: String,
      entityValue: String
  ): FeedSnapshot[VehicleObservation] =
    val now = instantNow()
    val vehicle = right(VehicleId.from(namespace, vehicleValue))
    val position = right(
      GeoPosition.from(52.21, 21.01).toEither.left.map(_.head)
    )
    snapshot(
      admittedScope(metadata, feed, dataset, namespace),
      dataset,
      feed,
      namespace,
      Some(vehicle),
      Some(now),
      None,
      now,
      Some(position),
      Some(PositionEvidence.Observed),
      None,
      None,
      None,
      None,
      None,
      Some(entityValue),
      Some(s"$entityValue-source"),
      now
    )

  private def snapshot(
      scope: FeedSnapshotScope,
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      vehicleId: Option[VehicleId],
      observedAt: Option[Instant],
      unresolvedObservedAt: Option[UnresolvedLocalTimestamp],
      recordReceivedAt: Instant,
      position: Option[GeoPosition],
      evidence: Option[PositionEvidence],
      trip: Option[TripReference],
      stop: Option[StopId],
      sequence: Option[StopSequence],
      occupancy: Option[OccupancyStatus],
      stopStatus: Option[VehicleStopStatus],
      entityId: Option[String],
      sourceId: Option[String],
      snapshotReceivedAt: Instant
  ): FeedSnapshot[VehicleObservation] =
    val source = right(RealtimeSourceContext.from(dataset, namespace, feed))
    val identity = sourceId match
      case Some(value) =>
        ObservationIdentityEvidence.AuthoritativeSourceId(
          right(SourceObservationId.from(feed, value))
        )
      case None => ObservationIdentityEvidence.Unknown
    val metadata = right(
      ObservationMetadata.from(
        source,
        identity,
        observedAt,
        unresolvedObservedAt,
        None,
        recordReceivedAt
      )
    )
    val observation = position match
      case Some(value) =>
        right(
          PositionedVehicleObservation.from(
            metadata,
            value,
            evidence.get,
            vehicleId,
            trip,
            None,
            None,
            None,
            None,
            stop,
            sequence,
            occupancy,
            stopStatus
          )
        )
      case None =>
        right(
          PositionlessVehicleUpdate.from(
            metadata,
            vehicleId,
            trip,
            stop,
            sequence,
            occupancy,
            stopStatus
          )
        )
    val key = entityId.map { value =>
      right(
        FeedEntityKey.from(scope, right(FeedEntityId.from(feed, value)))
      )
    }
    val record = right(FeedRecord.from(key, observation))
    val result = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(record)
      )
    )
    right(
      FeedSnapshot.vehiclePositions(scope, result, None, snapshotReceivedAt)
    )

  private def positionedObservation(
      dataset: DatasetId,
      feed: FeedId,
      namespace: SourceNamespace,
      vehicle: Option[VehicleId],
      trip: Option[TripReference],
      observed: Option[Instant],
      received: Instant,
      position: GeoPosition,
      evidence: PositionEvidence
  ): PositionedVehicleObservation =
    val source = right(RealtimeSourceContext.from(dataset, namespace, feed))
    val metadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        observed,
        None,
        None,
        received
      )
    )
    right(
      PositionedVehicleObservation.from(
        metadata,
        position,
        evidence,
        vehicle,
        trip,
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

  private def unresolvedTrip(
      namespace: SourceNamespace,
      tripValue: String,
      directionId: Option[DirectionId] = None
  ): TripReference =
    val tripId = right(TripId.from(namespace, tripValue))
    val routeId = right(RouteId.from(namespace, "source-route-hint"))
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(tripId),
        Some(routeId),
        Some(right(SourceReferenceValue.from("Route label"))),
        None,
        None,
        directionId,
        Some(right(SourceReferenceValue.from("Block 7"))),
        SourceTripRelationship.Unknown(None)
      )
    )
    right(
      TripReference.unresolved(source, TripResolutionReason.MissingServiceDate)
    )

  private def resolvedReference(
      namespace: SourceNamespace,
      trip: Trip,
      version: ScheduleVersion,
      calendar: ServiceCalendar,
      date: ServiceDate,
      start: Option[ServiceTime]
  ): TripReference =
    val source = right(
      SourceTripReference.from(
        namespace,
        Some(trip.id),
        Some(trip.routeId),
        None,
        Some(date),
        start,
        None,
        None,
        SourceTripRelationship.Scheduled
      )
    )
    right(TripReference.resolved(source, trip, Some(version), Some(calendar)))

  private def readStoredObservation(
      db: Database,
      sourceId: String
  ): IO[
    (
        String,
        Option[String],
        Option[String],
        Option[String],
        Option[String],
        Option[String],
        Option[String],
        Option[String],
        Option[String]
    )
  ] =
    db.transaction { connection =>
      Using.Manager { use =>
        val statement = use(
          connection.prepareStatement(
            """SELECT payload_kind, trip_resolution, trip_resolution_reason,
            |position_evidence, occupancy_status, stop_status_source_code,
          |feed_entity_id, source_observation_id, observation_id::text
            |FROM toolycity.realtime_vehicle_observations
            |WHERE source_observation_id = ?""".stripMargin
          )
        )
        statement.setString(1, sourceId)
        val result = use(statement.executeQuery())
        assert(result.next())
        (
          result.getString(1),
          Option(result.getString(2)),
          Option(result.getString(3)),
          Option(result.getString(4)),
          Option(result.getString(5)),
          Option(result.getString(6)),
          Option(result.getString(7)),
          Option(result.getString(8)),
          Option(result.getString(9))
        )
      }.get
    }

  private def readLatestState(
      db: Database,
      provider: ProviderId,
      namespace: SourceNamespace,
      vehicleId: String
  ): IO[(Double, Double, Instant, Option[Instant], Option[String])] =
    db.transaction { connection =>
      Using.Manager { use =>
        val statement = use(
          connection.prepareStatement(
            """SELECT ST_X(position), ST_Y(position), position_observed_at,
            |status_observed_at, status_vehicle_stop_status
            |FROM toolycity.realtime_latest_vehicle_state
            |WHERE provider_id = ? AND namespace_kind = ? AND namespace_value = ? AND vehicle_id = ?""".stripMargin
          )
        )
        val (kind, value) = namespace match
          case id: DatasetId           => ("dataset", id.value)
          case id: IdentityAuthorityId => ("identity_authority", id.value)
        statement.setString(1, provider.value)
        statement.setString(2, kind)
        statement.setString(3, value)
        statement.setString(4, vehicleId)
        val result = use(statement.executeQuery())
        assert(result.next())
        (
          result.getDouble(1),
          result.getDouble(2),
          result.getObject(3, classOf[java.time.OffsetDateTime]).toInstant,
          Option(result.getObject(4, classOf[java.time.OffsetDateTime]))
            .map(_.toInstant),
          Option(result.getString(5))
        )
      }.get
    }

  private def latestStateExists(
      db: Database,
      provider: ProviderId,
      namespace: SourceNamespace,
      vehicleId: String
  ): IO[Boolean] =
    db.transaction { connection =>
      Using.Manager { use =>
        val statement = use(
          connection.prepareStatement(
            """SELECT EXISTS (SELECT 1 FROM toolycity.realtime_latest_vehicle_state
            |WHERE provider_id = ? AND namespace_value = ? AND vehicle_id = ?)""".stripMargin
          )
        )
        val (_, namespaceValue) = namespace match
          case id: DatasetId           => ("dataset", id.value)
          case id: IdentityAuthorityId => ("identity_authority", id.value)
        statement.setString(1, provider.value)
        statement.setString(2, namespaceValue)
        statement.setString(3, vehicleId)
        val result = use(statement.executeQuery())
        result.next() && result.getBoolean(1)
      }.get
    }

  private def readUnresolvedTimestamp(
      db: Database,
      feedEntityId: String
  ): IO[(Boolean, Option[String])] =
    db.transaction { connection =>
      Using.Manager { use =>
        val statement = use(
          connection.prepareStatement(
            """SELECT unresolved_observed_local IS NOT NULL, unresolved_observed_zone
            |FROM toolycity.realtime_vehicle_observations WHERE feed_entity_id = ?""".stripMargin
          )
        )
        statement.setString(1, feedEntityId)
        val result = use(statement.executeQuery())
        assert(result.next())
        (result.getBoolean(1), Option(result.getString(2)))
      }.get
    }

  private def inspectPartitions(
      connection: java.sql.Connection,
      now: Instant
  ): (Boolean, Boolean, Boolean, Boolean, Boolean, Boolean, Boolean) =
    Using.Manager { use =>
      val primaryKey = use(
        connection.prepareStatement(
          """SELECT pg_get_constraintdef(oid) FROM pg_constraint
          |WHERE conrelid = 'toolycity.realtime_vehicle_observations'::regclass AND contype = 'p'""".stripMargin
        )
      )
      val primaryKeyResult = use(primaryKey.executeQuery())
      assert(primaryKeyResult.next())
      val keyContainsPartition =
        primaryKeyResult.getString(1).contains("received_at")
      val indexes = use(
        connection.prepareStatement(
          """SELECT count(*) FILTER (WHERE indexname = 'realtime_vehicle_observations_received_brin'),
          |count(*) FILTER (WHERE indexname = 'realtime_latest_vehicle_state_position_gist'),
          |(SELECT count(*) FROM pg_inherits AS inheritance
          |  JOIN pg_class AS child ON child.oid = inheritance.inhrelid
          |  WHERE inheritance.inhparent = 'toolycity.realtime_vehicle_observations'::regclass
          |    AND child.relname LIKE '%default%')
          |FROM pg_indexes WHERE schemaname = 'toolycity'""".stripMargin
        )
      )
      val indexResult = use(indexes.executeQuery())
      assert(indexResult.next())
      val brin = indexResult.getInt(1) == 1
      val gist = indexResult.getInt(2) == 1
      val noDefaultPartition = indexResult.getInt(3) == 0
      val day = LocalDate.ofInstant(now, ZoneOffset.UTC)
      val partitionName =
        s"realtime_vehicle_observations_${day.format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)}"
      val previousPartitionName =
        s"realtime_vehicle_observations_${day.minusDays(1).format(java.time.format.DateTimeFormatter.BASIC_ISO_DATE)}"
      val partitionsStatement = use(
        connection.prepareStatement(
          "SELECT to_regclass(?), to_regclass(?)"
        )
      )
      partitionsStatement.setString(1, s"toolycity.$previousPartitionName")
      partitionsStatement.setString(2, s"toolycity.$partitionName")
      val partitions = use(partitionsStatement.executeQuery())
      assert(partitions.next())
      val utcEdgesCreated =
        partitions.getString(1) != null && partitions.getString(2) != null
      val planStatement = use(
        connection.prepareStatement(
          "EXPLAIN (ANALYZE, BUFFERS) SELECT count(*) FROM toolycity.realtime_vehicle_observations WHERE received_at >= ? AND received_at < ?"
        )
      )
      planStatement.setObject(1, day.atStartOfDay().atOffset(ZoneOffset.UTC))
      planStatement.setObject(
        2,
        day.plusDays(1).atStartOfDay().atOffset(ZoneOffset.UTC)
      )
      val plan = use(planStatement.executeQuery())
      val planText = new StringBuilder
      while plan.next() do planText.append(plan.getString(1))
      println(
        s"Capacity evidence: realtime time-range partition pruning\n$planText"
      )
      val pruned = planText.toString.contains(partitionName) &&
        !planText.toString.contains(previousPartitionName)
      val result = use(
        connection.prepareStatement(
          "SELECT has_schema_privilege(current_user, 'toolycity', 'CREATE'), has_function_privilege(current_user, 'toolycity.ensure_realtime_vehicle_observation_partition(timestamp with time zone)', 'EXECUTE')"
        )
      )
      val resultSet = use(result.executeQuery())
      assert(resultSet.next())
      val privileges = !resultSet.getBoolean(1) && resultSet.getBoolean(2)
      (
        keyContainsPartition,
        brin,
        gist,
        noDefaultPartition,
        pruned,
        utcEdgesCreated,
        privileges
      )
    }.get

  private def insertTripInstance(
      connection: java.sql.Connection,
      providerId: String,
      datasetId: String,
      versionId: String,
      tripId: String,
      serviceId: String,
      serviceDate: LocalDate
  ): Unit =
    Using.resource(
      connection.prepareStatement(
        """INSERT INTO toolycity.realtime_trip_instances
          |  (provider_id, dataset_id, version_id, trip_id, service_id,
          |   service_date, occurrence_kind, occurrence_start_seconds)
          |VALUES (?, ?, ?, ?, ?, ?, 'scheduled', NULL)""".stripMargin
      )
    ) { statement =>
      statement.setString(1, providerId)
      statement.setString(2, datasetId)
      statement.setString(3, versionId)
      statement.setString(4, tripId)
      statement.setString(5, serviceId)
      statement.setObject(6, serviceDate)
      assertEquals(statement.executeUpdate(), 1)
    }

  private def awaitRetentionLock(
      fixture: IntegrationServices.Postgres,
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
                |  SELECT 1 FROM pg_stat_activity
                |  WHERE datname = current_database()
                |    AND usename = 'toolycity_app'
                |    AND state = 'active'
                |    AND wait_event_type = 'Lock'
                |    AND query LIKE '%cleanup_schedule_version_batch%'
                |)""".stripMargin
            )
          ) { statement =>
            Using.resource(statement.executeQuery()) { result =>
              result.next() && result.getBoolean(1)
            }
          }
        }
      }.flatMap {
        case true                                   => IO.pure(true)
        case false if System.nanoTime() >= deadline => IO.pure(false)
        case false => IO.sleep(25.millis) *> poll
      }
    poll

  private def openAdminConnection(
      fixture: IntegrationServices.Postgres
  ): Connection =
    fixture.database.target.dataSource(fixture.admin).getConnection()

  private def databasePid(connection: Connection): Int =
    Using.resource(connection.prepareStatement("SELECT pg_backend_pid()")) {
      statement =>
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException("database returned no backend pid")
          result.getInt(1)
        }
    }

  private def updateProviderDisabled(
      connection: Connection,
      providerId: String
  ): Unit =
    Using.resource(
      connection.prepareStatement(
        "UPDATE toolycity.catalog_provider SET operational_state = 'disabled' WHERE provider_id = ?"
      )
    ) { statement =>
      statement.setString(1, providerId)
      assertEquals(statement.executeUpdate(), 1)
    }

  private def beginProviderRevocation(
      fixture: IntegrationServices.Postgres,
      providerId: String
  ): (Connection, Int) =
    val connection = openAdminConnection(fixture)
    connection.setAutoCommit(false)
    try
      val pid = databasePid(connection)
      updateProviderDisabled(connection, providerId)
      (connection, pid)
    catch
      case error =>
        try connection.close()
        catch case closeError => error.addSuppressed(closeError)
        throw error

  private def installRealtimeInsertBarrier(
      fixture: IntegrationServices.Postgres,
      triggerName: String,
      functionName: String,
      lockKey: Long
  ): Unit =
    val connection = openAdminConnection(fixture)
    try
      Using.resource(connection.createStatement()) { statement =>
        statement.execute(
          s"""CREATE FUNCTION toolycity.$functionName() RETURNS trigger
             |LANGUAGE plpgsql AS $$barrier$$
             |BEGIN
             |  PERFORM pg_advisory_xact_lock($lockKey);
             |  RETURN NEW;
             |END
             |$$barrier$$""".stripMargin
        )
        statement.execute(
          s"""CREATE TRIGGER $triggerName
             |BEFORE INSERT ON toolycity.realtime_vehicle_observations
             |FOR EACH ROW EXECUTE FUNCTION toolycity.$functionName()""".stripMargin
        )
      }
    finally connection.close()

  private def dropRealtimeInsertBarrier(
      fixture: IntegrationServices.Postgres,
      triggerName: String,
      functionName: String
  ): Unit =
    val connection = openAdminConnection(fixture)
    try
      Using.resource(connection.createStatement()) { statement =>
        statement.execute(
          s"DROP TRIGGER IF EXISTS $triggerName ON toolycity.realtime_vehicle_observations"
        )
        statement.execute(
          s"DROP FUNCTION IF EXISTS toolycity.$functionName()"
        )
      }
    finally connection.close()

  private def acquireBarrierLock(
      fixture: IntegrationServices.Postgres,
      lockKey: Long
  ): Connection =
    val connection = openAdminConnection(fixture)
    try
      Using.resource(
        connection.prepareStatement("SELECT pg_advisory_lock(?)")
      ) { statement =>
        statement.setLong(1, lockKey)
        Using.resource(statement.executeQuery()) { result =>
          if !result.next() then
            throw new IllegalStateException("barrier lock was not acquired")
        }
      }
      connection
    catch
      case error =>
        try connection.close()
        catch case closeError => error.addSuppressed(closeError)
        throw error

  private def releaseBarrierLock(
      connection: Connection,
      lockKey: Long
  ): Unit =
    if !connection.isClosed then
      Using.resource(
        connection.prepareStatement("SELECT pg_advisory_unlock(?)")
      ) { statement =>
        statement.setLong(1, lockKey)
        Using.resource(statement.executeQuery())(_ => ())
      }

  private def awaitAppBlockedBy(
      fixture: IntegrationServices.Postgres,
      blockerPid: Int,
      queryFragment: String,
      timeout: FiniteDuration
  ): IO[Option[Int]] =
    val deadline = System.nanoTime() + timeout.toNanos
    def poll: IO[Option[Int]] =
      IO.blocking {
        Using.resource(openAdminConnection(fixture)) { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT activity.pid FROM pg_stat_activity AS activity
                |WHERE activity.datname = current_database()
                |  AND activity.usename = 'toolycity_app'
                |  AND activity.state = 'active'
                |  AND activity.wait_event_type = 'Lock'
                |  AND ? = ANY(pg_blocking_pids(activity.pid))
                |  AND activity.query ILIKE ?
                |ORDER BY activity.pid LIMIT 1""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, blockerPid)
            statement.setString(2, s"%$queryFragment%")
            Using.resource(statement.executeQuery()) { result =>
              Option.when(result.next())(result.getInt(1))
            }
          }
        }
      }.flatMap {
        case found @ Some(_)                       => IO.pure(found)
        case None if System.nanoTime() >= deadline => IO.pure(None)
        case None => IO.sleep(10.millis) *> poll
      }
    poll

  private def awaitPidBlockedBy(
      fixture: IntegrationServices.Postgres,
      blockedPid: Int,
      blockerPid: Int,
      queryFragment: String,
      timeout: FiniteDuration
  ): IO[Boolean] =
    val deadline = System.nanoTime() + timeout.toNanos
    def poll: IO[Boolean] =
      IO.blocking {
        Using.resource(openAdminConnection(fixture)) { connection =>
          Using.resource(
            connection.prepareStatement(
              """SELECT EXISTS (
                |  SELECT 1 FROM pg_stat_activity AS activity
                |  WHERE activity.pid = ?
                |    AND activity.state = 'active'
                |    AND activity.wait_event_type = 'Lock'
                |    AND ? = ANY(pg_blocking_pids(activity.pid))
                |    AND activity.query ILIKE ?
                |)""".stripMargin
            )
          ) { statement =>
            statement.setInt(1, blockedPid)
            statement.setInt(2, blockerPid)
            statement.setString(3, s"%$queryFragment%")
            Using.resource(statement.executeQuery()) { result =>
              result.next() && result.getBoolean(1)
            }
          }
        }
      }.flatMap {
        case true                                   => IO.pure(true)
        case false if System.nanoTime() >= deadline => IO.pure(false)
        case false => IO.sleep(10.millis) *> poll
      }
    poll

  private def authorizationPersistenceState(
      db: Database,
      provider: ProviderId,
      dataset: DatasetId,
      namespace: SourceNamespace,
      vehicleId: String,
      entityId: String
  ): IO[(Long, Long, Long, Long, Long)] =
    val (kind, namespaceValue) = namespace match
      case id: DatasetId           => ("dataset", id.value)
      case id: IdentityAuthorityId => ("identity_authority", id.value)
    db.transaction { connection =>
      Using.resource(
        connection.prepareStatement(
          """SELECT
            |  (SELECT count(*) FROM toolycity.realtime_vehicle_observations
            |    WHERE feed_entity_id = ?),
            |  (SELECT count(*) FROM toolycity.realtime_latest_vehicle_state
            |    WHERE provider_id = ? AND namespace_kind = ?
            |      AND namespace_value = ? AND vehicle_id = ?),
            |  (SELECT count(*) FROM toolycity.realtime_trip_instances
            |    WHERE provider_id = ? AND dataset_id = ?),
            |  (SELECT COALESCE(sum(realtime_consumed_rows), 0)
            |    FROM toolycity.storage_reservation),
            |  (SELECT count(*) FROM toolycity.realtime_vehicle_identity
            |    WHERE provider_id = ? AND namespace_kind = ?
            |      AND namespace_value = ? AND vehicle_id = ?)""".stripMargin
        )
      ) { statement =>
        statement.setString(1, entityId)
        statement.setString(2, provider.value)
        statement.setString(3, kind)
        statement.setString(4, namespaceValue)
        statement.setString(5, vehicleId)
        statement.setString(6, provider.value)
        statement.setString(7, dataset.value)
        statement.setString(8, provider.value)
        statement.setString(9, kind)
        statement.setString(10, namespaceValue)
        statement.setString(11, vehicleId)
        Using.resource(statement.executeQuery()) { result =>
          assert(result.next())
          (
            result.getLong(1),
            result.getLong(2),
            result.getLong(3),
            result.getLong(4),
            result.getLong(5)
          )
        }
      }
    }

  private def queryLongs(
      connection: java.sql.Connection,
      sql: String
  ): Vector[(String, Long)] =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      val result = use(statement.executeQuery())
      val values = Vector.newBuilder[(String, Long)]
      while result.next() do
        values += ((result.getString(1), result.getLong(2)))
      values.result()
    }.get

  private def queryLong(
      connection: java.sql.Connection,
      sql: String,
      parameters: String*
  ): Long =
    Using.Manager { use =>
      val statement = use(connection.prepareStatement(sql))
      parameters.zipWithIndex.foreach { (value, index) =>
        statement.setString(index + 1, value)
      }
      val result = use(statement.executeQuery())
      assert(result.next())
      result.getLong(1)
    }.get

  private def readAttemptAndStagedCount(
      connection: java.sql.Connection,
      attemptId: UUID
  ): (Option[String], Long) =
    Using.Manager { use =>
      val statement = use(
        connection.prepareStatement(
          """SELECT (SELECT state FROM toolycity.schedule_import_attempt WHERE attempt_id = ?),
            |  (SELECT count(*) FROM toolycity.schedule_import_staged_agency WHERE attempt_id = ?)""".stripMargin
        )
      )
      statement.setObject(1, attemptId)
      statement.setObject(2, attemptId)
      val result = use(statement.executeQuery())
      assert(result.next())
      (Option(result.getString(1)), result.getLong(2))
    }.get

  private def instantNow(): Instant =
    Instant.now().truncatedTo(ChronoUnit.MICROS)

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(
      error => throw new IllegalStateException(error.message),
      identity
    )
