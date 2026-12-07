package toolycity.domain

import java.time.Instant
import munit.FunSuite
import ProviderMetadataFixtures.*

final class ProviderSnapshotIdentitySuite extends FunSuite:
  test("a declared vehicle identity authority can span realtime feeds") {
    val positionsScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val combinedScope = snapshotScope(
      combinedFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val vehicleId = right(VehicleId.from(sharedNamespace, "shared-vehicle-1"))
    val position = right(
      GeoPosition.from(0.0, 0.0).toEither.left.map(_.head)
    )
    val received = Instant.parse("2026-12-07T10:00:15Z")

    def snapshotFor(
        scope: FeedSnapshotScope
    ): Either[DomainError, FeedSnapshot[VehicleObservation]] =
      val source =
        right(
          RealtimeSourceContext.from(
            scope.datasetId,
            scope.identityNamespace,
            scope.feedId
          )
        )
      val observationMetadata = right(
        ObservationMetadata.from(
          source,
          ObservationIdentityEvidence.NoStableId,
          Some(Instant.parse("2026-12-07T10:00:00Z")),
          None,
          None,
          received
        )
      )
      val observation = right(
        PositionedVehicleObservation.from(
          observationMetadata,
          position,
          PositionEvidence.Observed,
          Some(vehicleId),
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
      val records = right(
        FeedSnapshotResult.records(
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector(unkeyed(observation))
        )
      )
      FeedSnapshot.vehiclePositions(scope, records, None, received)

    assert(snapshotFor(positionsScope).isRight)
    assert(snapshotFor(combinedScope).isRight)
  }

  test("delta entity keys bind feed, dataset, capability and independent IDs") {
    val deltaFeed = feed(
      "partitioned-delta-feed",
      FeedKind.CombinedRealtime,
      Set(datasetA, datasetM),
      Vector(
        capability(TransitCapability.VehiclePositions),
        capability(TransitCapability.TripUpdates)
      ),
      FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Supported)
    )
    val feedList = Vector(deltaFeed)
    val scopeA = snapshotScope(
      deltaFeed,
      datasetA,
      TransitCapability.VehiclePositions,
      feedList
    )
    val scopeM = snapshotScope(
      deltaFeed,
      datasetM,
      TransitCapability.VehiclePositions,
      feedList
    )
    val tripScope = snapshotScope(
      deltaFeed,
      datasetA,
      TransitCapability.TripUpdates,
      feedList
    )
    val otherFeedScope = snapshotScope(
      positionsFeed,
      datasetA,
      TransitCapability.VehiclePositions
    )
    val feedEntityId = right(FeedEntityId.from(deltaFeed.id, "entity-17"))
    val key = right(FeedEntityKey.from(scopeA, feedEntityId))
    val sameKey = right(FeedEntityKey.from(scopeA, feedEntityId))
    val source =
      right(RealtimeSourceContext.from(datasetA, sharedNamespace, deltaFeed.id))
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val observationId = right(
      SourceObservationId.from(deltaFeed.id, "entity-17")
    )
    val observationMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.AuthoritativeSourceId(observationId),
        Some(Instant.parse("2026-12-07T10:00:00Z")),
        None,
        None,
        receivedAt
      )
    )
    val observation = right(
      PositionlessVehicleUpdate.from(
        observationMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val secondObservationId = right(
      SourceObservationId.from(deltaFeed.id, "measurement-2")
    )
    val secondObservationMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.AuthoritativeSourceId(
          secondObservationId
        ),
        Some(Instant.parse("2026-12-07T10:00:05Z")),
        None,
        None,
        receivedAt
      )
    )
    val secondObservation = right(
      PositionlessVehicleUpdate.from(
        secondObservationMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val keyedRecord: FeedRecord[VehicleObservation] = right(
      FeedRecord.from[VehicleObservation](Some(key), observation)
    )
    val secondKeyedRecord: FeedRecord[VehicleObservation] = right(
      FeedRecord.from[VehicleObservation](Some(key), secondObservation)
    )
    val anonymousRecord: FeedRecord[VehicleObservation] = right(
      FeedRecord.from[VehicleObservation](None, observation)
    )
    val diagnostic = right(
      SnapshotDiagnostics.from(
        None,
        None,
        Set(SnapshotDiagnosticCategory.IncompleteCoverage)
      )
    )
    val partialDiagnostics = Some(diagnostic)
    val deltaUpsert = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector(keyedRecord),
        diagnostics = partialDiagnostics
      )
    )
    val deltaUpsertWithNewObservationId = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector(secondKeyedRecord),
        diagnostics = partialDiagnostics
      )
    )
    val deltaRemoval = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector.empty,
        Vector(sameKey),
        partialDiagnostics
      )
    )
    val fullAnonymous = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(anonymousRecord)
      )
    )
    val deltaAnonymous = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector(anonymousRecord),
        diagnostics = partialDiagnostics
      )
    )
    val deltaRecord =
      deltaUpsert.asInstanceOf[FeedSnapshotResult.Records[VehicleObservation]]
    val tripUpdate = right(
      TripUpdate.from(
        observationMetadata,
        None,
        None,
        Vector.empty,
        SourceTripRelationship.Unknown(None),
        Some(Instant.parse("2026-12-07T10:00:05Z"))
      )
    )
    val tripEntityKey = right(FeedEntityKey.from(tripScope, feedEntityId))
    val tripRecord = right(
      FeedRecord.from(Some(tripEntityKey), tripUpdate)
    )
    val tripRecords = right(
      FeedSnapshotResult.records[TripUpdate](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(tripRecord)
      )
    )
    val tripSnapshot = right(
      FeedSnapshot.tripUpdates(tripScope, tripRecords, None, receivedAt)
    )

    assertEquals(key.entityId, feedEntityId)
    assertEquals(observationId.value, feedEntityId.value)
    assertEquals(
      keyedRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(observationId)
    )
    assertEquals(deltaRecord.upserts.head.entityKey, Some(sameKey))
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaUpsert, None, receivedAt)
        .isRight
    )
    assertNotEquals(
      observationMetadata.identity,
      secondObservationMetadata.identity
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          deltaUpsertWithNewObservationId,
          None,
          receivedAt
        )
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaRemoval, None, receivedAt)
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, fullAnonymous, None, receivedAt)
        .isRight
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, deltaAnonymous, None, receivedAt)
        .isLeft
    )
    val tripSnapshotRecord = tripSnapshot.result
      .asInstanceOf[AdmittedFeedSnapshotResult.Records[TripUpdate]]
      .upserts
      .head
    assertEquals(tripSnapshotRecord.entityKey, Some(tripEntityKey))
    assertEquals(
      tripSnapshotRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(observationId)
    )
    assertEquals(
      tripSnapshotRecord.value.calculatedAt,
      Some(Instant.parse("2026-12-07T10:00:05Z"))
    )

    val wrongDatasetKey = right(FeedEntityKey.from(scopeM, feedEntityId))
    val wrongCapabilityKey = right(FeedEntityKey.from(tripScope, feedEntityId))
    val wrongFeedKey = right(
      FeedEntityKey.from(
        otherFeedScope,
        right(FeedEntityId.from(positionsFeed.id, "entity-17"))
      )
    )
    assertNotEquals(key, wrongDatasetKey)
    assertNotEquals(key, wrongFeedKey)
    def removalResult(entityKey: FeedEntityKey) =
      right(
        FeedSnapshotResult.records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector.empty,
          Vector(entityKey),
          partialDiagnostics
        )
      )

    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          removalResult(wrongDatasetKey),
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          removalResult(wrongCapabilityKey),
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .vehiclePositions(scopeA, removalResult(wrongFeedKey), None, receivedAt)
        .isLeft
    )
    val unrelatedSource = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, positionsFeed.id)
    )
    val mismatchedSourceMetadata = right(
      ObservationMetadata.from(
        unrelatedSource,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        None,
        receivedAt
      )
    )
    val mismatchedSourceValue = right(
      PositionlessVehicleUpdate.from(
        mismatchedSourceMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val mismatchedSourceRecord = right(
      FeedRecord.from[VehicleObservation](Some(key), mismatchedSourceValue)
    )
    val mismatchedSourceRecords = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(mismatchedSourceRecord)
      )
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          mismatchedSourceRecords,
          None,
          receivedAt
        )
        .isLeft
    )
    val stalePublicationMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.NoStableId,
        None,
        None,
        Some(Instant.parse("2026-12-07T10:00:00Z")),
        receivedAt
      )
    )
    val stalePublicationValue = right(
      PositionlessVehicleUpdate.from(
        stalePublicationMetadata,
        None,
        None,
        None,
        None,
        None
      )
    )
    val stalePublicationRecord = right(
      FeedRecord.from[VehicleObservation](Some(key), stalePublicationValue)
    )
    val stalePublicationRecords = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(stalePublicationRecord)
      )
    )
    assert(
      FeedSnapshot
        .vehiclePositions(
          scopeA,
          stalePublicationRecords,
          Some(Instant.parse("2026-12-07T10:00:01Z")),
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector(keyedRecord, keyedRecord),
          diagnostics = partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector.empty,
          Vector(key, sameKey),
          partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Delta,
          SnapshotCompleteness.Partial,
          Vector(keyedRecord),
          Vector(sameKey),
          partialDiagnostics
        )
        .isLeft
    )
    assert(
      FeedSnapshotResult
        .records[VehicleObservation](
          SnapshotUpdateMode.Full,
          SnapshotCompleteness.Complete,
          Vector.empty,
          Vector(key)
        )
        .isLeft
    )
  }
