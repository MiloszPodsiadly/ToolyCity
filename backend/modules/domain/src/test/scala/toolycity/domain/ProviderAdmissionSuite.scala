package toolycity.domain

import java.time.Instant
import munit.FunSuite
import ProviderMetadataFixtures.*

final class ProviderAdmissionSuite extends FunSuite:
  test("network alert selectors require declared network coverage") {
    val feedId = right(FeedId.from(providerId, "network-alerts"))
    val alertRoles = right(
      FeedIdentityScope.from(
        sharedNamespace,
        Set(datasetA),
        Set(SourceReferenceRole.Alert)
      )
    )
    val alertFeed = right(
      FeedDescriptor.from(
        feedId,
        FeedKind.ServiceAlerts,
        SourceFormat.GtfsRealtime,
        Vector(alertRoles),
        Vector(capability(TransitCapability.ServiceAlerts)),
        FeedUpdateSemantics.FullOnly
      )
    )
    val provider = metadata(feeds = Vector(alertFeed))
    val authorized = right(
      provider.admitSourceScope(
        feedId,
        datasetA,
        sharedNamespace,
        TransitCapability.ServiceAlerts,
        region = Some(regionA),
        network = Some(networkId),
        purpose = AdmissionPurpose.ControlledValidation
      )
    )
    val snapshotScope = right(FeedSnapshotScope.from(authorized))
    val source = right(
      RealtimeSourceContext.from(datasetA, sharedNamespace, feedId)
    )
    val receivedAt = Instant.parse("2026-12-07T10:00:15Z")
    val alertObservationId = right(
      SourceObservationId.from(feedId, "alert-observation-1")
    )
    val alertRecordMetadata = right(
      ObservationMetadata.from(
        source,
        ObservationIdentityEvidence.AuthoritativeSourceId(alertObservationId),
        None,
        None,
        None,
        receivedAt
      )
    )
    val text = right(LocalizedText.from(Some("en"), "Service update"))
    val alertId = right(AlertId.from(sharedNamespace, "alert-1"))
    val allowedSelector = right(
      AlertSelector.from(Vector(AlertTarget.Network(networkId)))
    )
    val outsideNetwork = right(NetworkId.from("outside-network"))
    val rejectedSelector = right(
      AlertSelector.from(Vector(AlertTarget.Network(outsideNetwork)))
    )
    val unrelatedDataset = right(
      DatasetId.from(providerId, "unrelated-alert-target")
    )
    val unrelatedNamespace = SourceNamespace.forDataset(unrelatedDataset)
    val unrelatedTrip = right(TripId.from(unrelatedNamespace, "trip-1"))
    val unrelatedRoute = right(RouteId.from(unrelatedNamespace, "route-1"))
    val unrelatedTripHints = right(
      SourceTripReference.from(
        unrelatedNamespace,
        Some(unrelatedTrip),
        Some(unrelatedRoute),
        None,
        None,
        None,
        None,
        None,
        SourceTripRelationship.Unknown(None)
      )
    )
    val unrelatedTripReference = right(
      TripReference.unresolved(
        unrelatedTripHints,
        TripResolutionReason.InsufficientIdentity
      )
    )
    val unrelatedTripSelector = right(
      AlertSelector.from(Vector(AlertTarget.Trip(unrelatedTripReference)))
    )
    val allowedAlert = right(
      ServiceAlert.from(
        alertRecordMetadata,
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(allowedSelector))
      )
    )
    val rejectedAlert = right(
      ServiceAlert.from(
        alertMetadata(source, receivedAt),
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(rejectedSelector))
      )
    )
    val unauthorizedTargetAlert = right(
      ServiceAlert.from(
        alertMetadata(source, receivedAt),
        Some(alertId),
        Vector.empty,
        Vector(text),
        None,
        None,
        Some(Vector(unrelatedTripSelector))
      )
    )
    val alertEntityKey = right(
      FeedEntityKey.from(
        snapshotScope,
        right(FeedEntityId.from(feedId, "alert-entity-1"))
      )
    )
    val allowedAlertRecord = right(
      FeedRecord.from(Some(alertEntityKey), allowedAlert)
    )
    val allowedRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(allowedAlertRecord)
      )
    )
    val rejectedRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(rejectedAlert))
      )
    )
    val unauthorizedTargetRecords = right(
      FeedSnapshotResult.records(
        SnapshotUpdateMode.Full,
        SnapshotCompleteness.Complete,
        Vector(unkeyed(unauthorizedTargetAlert))
      )
    )
    val acceptedAlertSnapshot = right(
      FeedSnapshot.serviceAlerts(
        snapshotScope,
        allowedRecords,
        None,
        receivedAt
      )
    )
    val acceptedAlertRecord = acceptedAlertSnapshot.result
      .asInstanceOf[AdmittedFeedSnapshotResult.Records[ServiceAlert]]
      .upserts
      .head
    assertEquals(acceptedAlertRecord.entityKey, Some(alertEntityKey))
    assertEquals(
      acceptedAlertRecord.value.metadata.identity,
      ObservationIdentityEvidence.AuthoritativeSourceId(alertObservationId)
    )
    assertEquals(acceptedAlertRecord.value.metadata.observedAt, None)
    assert(
      FeedSnapshot
        .serviceAlerts(
          snapshotScope,
          rejectedRecords,
          None,
          receivedAt
        )
        .isLeft
    )
    assert(
      FeedSnapshot
        .serviceAlerts(
          snapshotScope,
          unauthorizedTargetRecords,
          None,
          receivedAt
        )
        .isLeft
    )
  }

  test(
    "request admission keeps invalid, unknown, unsupported and unavailable distinct"
  ) {
    val provider = metadata()
    val supported = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram),
      purpose = AdmissionPurpose.ControlledValidation
    )
    val missingCoverageSelector = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      mode = Some(TransportMode.Tram)
    )
    val unknownFeed = provider.admitSourceScope(
      right(FeedId.from(providerId, "not-declared")),
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val unknownCapability = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.TripUpdates,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val outsideCoverage = provider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(right(RegionId.from("outside-region"))),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )
    val unavailableProvider = metadata(
      certification = ProviderCertification.Verified,
      operationalState = ProviderOperationalState.Unavailable
    )
    val unavailable = unavailableProvider.admitSourceScope(
      positionsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram)
    )

    assert(supported.isRight)
    assertEquals(
      missingCoverageSelector.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assertEquals(
      unknownFeed.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      unknownCapability.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.UnknownCapability)
    )
    assertEquals(
      outsideCoverage.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.OutOfDeclaredCoverage)
    )
    assertEquals(
      unavailable.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.ProviderUnavailable)
    )
  }

  test(
    "unknown realtime semantics remain unverified and unknown removals stay disabled"
  ) {
    val unknownSemanticsFeed = feed(
      "unknown-update-semantics",
      FeedKind.VehiclePositions,
      Set(datasetA),
      Vector(capability(TransitCapability.VehiclePositions)),
      FeedUpdateSemantics.Unknown
    )
    val unknownSemanticsProvider =
      metadata(feeds = Vector(unknownSemanticsFeed))
    val unknownSemanticsAdmission = unknownSemanticsProvider.admitSourceScope(
      unknownSemanticsFeed.id,
      datasetA,
      sharedNamespace,
      TransitCapability.VehiclePositions,
      region = Some(regionA),
      network = Some(networkId),
      mode = Some(TransportMode.Tram),
      purpose = AdmissionPurpose.ControlledValidation
    )
    val unknownRemovalFeed = feed(
      "unknown-removal-semantics",
      FeedKind.VehiclePositions,
      Set(datasetA),
      Vector(capability(TransitCapability.VehiclePositions)),
      FeedUpdateSemantics.FullAndDelta(DeltaRemovalSupport.Unknown)
    )
    val unknownRemovalProvider = metadata(feeds = Vector(unknownRemovalFeed))
    val unknownRemovalScope = right(
      FeedSnapshotScope.from(
        right(
          unknownRemovalProvider.admitSourceScope(
            unknownRemovalFeed.id,
            datasetA,
            sharedNamespace,
            TransitCapability.VehiclePositions,
            region = Some(regionA),
            network = Some(networkId),
            mode = Some(TransportMode.Tram),
            purpose = AdmissionPurpose.ControlledValidation
          )
        )
      )
    )
    val entityKey = right(
      FeedEntityKey.from(
        unknownRemovalScope,
        right(FeedEntityId.from(unknownRemovalFeed.id, "removed-entity"))
      )
    )
    val diagnostics = Some(
      right(
        SnapshotDiagnostics.from(
          None,
          None,
          Set(SnapshotDiagnosticCategory.IncompleteCoverage)
        )
      )
    )
    val removalCandidates = right(
      FeedSnapshotResult.records[VehicleObservation](
        SnapshotUpdateMode.Delta,
        SnapshotCompleteness.Partial,
        Vector.empty,
        Vector(entityKey),
        diagnostics
      )
    )
    val invalidNestedSemantics = Vector(
      FeedUpdateSemantics.DeltaOnly(null),
      FeedUpdateSemantics.FullAndDelta(null)
    ).map(semantics =>
      FeedDescriptor.from(
        right(
          FeedId.from(providerId, s"null-semantics-${semantics.productPrefix}")
        ),
        FeedKind.VehiclePositions,
        SourceFormat.GtfsRealtime,
        Vector(feedScope(Set(datasetA))),
        Vector(capability(TransitCapability.VehiclePositions)),
        semantics
      )
    )

    assertEquals(
      unknownSemanticsProvider.capabilitySupport(
        unknownSemanticsFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        Some(regionA),
        Some(networkId),
        Some(TransportMode.Tram)
      ),
      CapabilitySupport.Unknown
    )
    assertEquals(
      unknownSemanticsAdmission.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CapabilityUnverified)
    )
    assert(invalidNestedSemantics.forall(_.isLeft))
    assert(
      FeedSnapshot
        .vehiclePositions(
          unknownRemovalScope,
          removalCandidates,
          None,
          Instant.parse("2026-12-07T10:00:15Z")
        )
        .isLeft
    )
  }

  test(
    "admission requires an explicit purpose and verified production source"
  ) {
    val provider = metadata(
      certification = ProviderCertification.Proposed,
      operationalState = ProviderOperationalState.Healthy
    )
    def admit(
        value: ProviderMetadata,
        purpose: AdmissionPurpose = AdmissionPurpose.Production
    ) =
      value.admitSourceScope(
        positionsFeed.id,
        datasetA,
        sharedNamespace,
        TransitCapability.VehiclePositions,
        region = Some(regionA),
        network = Some(networkId),
        mode = Some(TransportMode.Tram),
        purpose = purpose
      )

    val proposedProduction = admit(provider)
    val proposedValidation = admit(
      provider,
      AdmissionPurpose.ControlledValidation
    )
    val rejectedValidation = admit(
      metadata(
        certification = ProviderCertification.Rejected,
        operationalState = ProviderOperationalState.Healthy
      ),
      AdmissionPurpose.ControlledValidation
    )
    val verifiedProduction = admit(
      metadata(
        certification = ProviderCertification.Verified,
        operationalState = ProviderOperationalState.Healthy
      )
    )
    val disabledProduction = admit(
      metadata(
        certification = ProviderCertification.Verified,
        operationalState = ProviderOperationalState.Disabled
      )
    )

    assertEquals(
      proposedProduction.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CertificationRequired)
    )
    assertEquals(
      proposedValidation.map(_.purpose),
      Right(AdmissionPurpose.ControlledValidation)
    )
    assertEquals(
      rejectedValidation.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.CertificationRejected)
    )
    assertEquals(
      verifiedProduction.map(_.purpose),
      Right(AdmissionPurpose.Production)
    )
    assertEquals(
      disabledProduction.left.toOption.map(_.problem),
      Some(RequestAdmissionProblem.ProviderUnavailable)
    )
  }
