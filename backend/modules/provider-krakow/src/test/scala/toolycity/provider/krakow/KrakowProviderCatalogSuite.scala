package toolycity.provider.krakow

import java.time.ZoneId
import munit.FunSuite
import toolycity.domain.*
import toolycity.provider.{RealtimeFeedScope, ScheduleRequest}

class KrakowProviderCatalogSuite extends FunSuite:
  test("catalog contains three datasets and exactly four feeds per dataset") {
    assertEquals(
      KrakowProviderCatalog.datasetCodes.map(_.value),
      Vector("A", "M", "T")
    )
    assertEquals(KrakowProviderCatalog.datasets.size, 3)
    assertEquals(KrakowProviderCatalog.feeds.size, 12)

    KrakowProviderCatalog.datasetCodes.foreach { code =>
      val datasetId = KrakowProviderCatalog.datasetIdFor(code)
      val feeds = KrakowProviderCatalog.feeds.filter(_.datasetId == datasetId)
      assertEquals(feeds.size, 4)
      assertEquals(feeds.map(_.feedKind).toSet, KrakowFeedKind.values.toSet)
      assertEquals(
        KrakowProviderCatalog.datasets
          .find(_.id == datasetId)
          .flatMap(_.timeZone),
        Some(ZoneId.of("Europe/Warsaw"))
      )
      assertEquals(
        KrakowProviderCatalog.datasets
          .find(_.id == datasetId)
          .map(_.companionDatasetIds),
        Some(Set.empty[DatasetId])
      )
    }
  }

  test("all endpoints are the fixed official HTTPS resources") {
    val expected = Set(
      "/GTFS_KRK_A.zip",
      "/VehiclePositions_A.pb",
      "/TripUpdates_A.pb",
      "/ServiceAlerts_A.pb",
      "/GTFS_KRK_M.zip",
      "/VehiclePositions_M.pb",
      "/TripUpdates_M.pb",
      "/ServiceAlerts_M.pb",
      "/GTFS_KRK_T.zip",
      "/VehiclePositions_T.pb",
      "/TripUpdates_T.pb",
      "/ServiceAlerts_T.pb"
    )
    val endpoints = KrakowProviderCatalog.feeds.map(_.endpoint)

    assertEquals(endpoints.size, endpoints.map(_.renderString).distinct.size)
    assertEquals(
      endpoints.map(_.path.renderString).toSet,
      expected
    )
    assert(
      endpoints.forall(_.renderString.startsWith("https://gtfs.ztp.krakow.pl/"))
    )
  }

  test("static and realtime identifiers remain isolated by dataset and feed") {
    val realtimeFeeds = KrakowProviderCatalog.feeds.filterNot(
      _.feedKind == KrakowFeedKind.StaticSchedule
    )
    val realtimeNamespaces = realtimeFeeds.map(_.identityNamespace)
    assertEquals(realtimeNamespaces.distinct.size, 9)
    assert(realtimeNamespaces.forall(_.isInstanceOf[IdentityAuthorityId]))
    assert(
      realtimeFeeds.forall { feed =>
        KrakowProviderCatalog.metadata.feeds
          .find(_.id == feed.id)
          .exists(_.scopes.forall(_.referenceRoles.isEmpty))
      }
    )

    KrakowProviderCatalog.datasetCodes.foreach { code =>
      val datasetId = KrakowProviderCatalog.datasetIdFor(code)
      val staticFeed = KrakowProviderCatalog
        .feed(datasetId, KrakowFeedKind.StaticSchedule)
        .get
      assertEquals(
        staticFeed.identityNamespace,
        SourceNamespace.forDataset(datasetId)
      )
      assertEquals(
        KrakowProviderCatalog.feed(staticFeed.id, datasetId).map(_.id),
        Some(staticFeed.id)
      )
      val otherDataset = KrakowProviderCatalog.datasetCodes
        .find(_ != code)
        .map(KrakowProviderCatalog.datasetIdFor)
        .get
      assertEquals(
        KrakowProviderCatalog.feed(staticFeed.id, otherDataset),
        None
      )
      assertEquals(
        ScheduleRequest
          .from(
            KrakowProviderCatalog.metadata,
            staticFeed.id,
            otherDataset,
            SourceNamespace.forDataset(otherDataset),
            AdmissionPurpose.ControlledValidation,
            region = Some(KrakowProviderCatalog.regionId),
            network = Some(KrakowProviderCatalog.networkId)
          )
          .left
          .toOption
          .collect { case error: RequestNotAdmitted => error.problem },
        Some(RequestAdmissionProblem.InvalidScope)
      )
    }
  }

  test("proposed catalog admits only controlled validation and fails closed") {
    val dataset = KrakowProviderCatalog.datasets.head
    val schedule = KrakowProviderCatalog
      .feed(dataset.id, KrakowFeedKind.StaticSchedule)
      .get

    assertEquals(
      KrakowProviderCatalog.metadata.certification,
      ProviderCertification.Proposed
    )
    assertEquals(
      KrakowProviderCatalog.metadata.operationalState,
      ProviderOperationalState.NotMeasured
    )
    assertEquals(
      ScheduleRequest
        .from(
          KrakowProviderCatalog.metadata,
          schedule.id,
          dataset.id,
          schedule.identityNamespace,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId)
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.CertificationRequired)
    )
    assert(
      ScheduleRequest
        .from(
          KrakowProviderCatalog.metadata,
          schedule.id,
          dataset.id,
          schedule.identityNamespace,
          AdmissionPurpose.ControlledValidation,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId)
        )
        .isRight
    )
    assertEquals(
      KrakowProviderCatalog.metadata
        .admitSourceScope(
          schedule.id,
          dataset.id,
          schedule.identityNamespace,
          TransitCapability.VehiclePositions,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId),
          purpose = AdmissionPurpose.ControlledValidation
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.UnknownCapability)
    )
    val otherProviderId = right(ProviderId.from("other-provider"))
    val otherDatasetId =
      right(DatasetId.from(otherProviderId, dataset.id.value))
    val otherFeedId = right(FeedId.from(otherProviderId, schedule.id.value))
    assertEquals(
      ScheduleRequest
        .from(
          KrakowProviderCatalog.metadata,
          otherFeedId,
          otherDatasetId,
          SourceNamespace.forDataset(otherDatasetId),
          AdmissionPurpose.ControlledValidation,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId)
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.InvalidScope)
    )
    val unverifiedAuthority = right(
      IdentityAuthorityId.from(KrakowProviderCatalog.providerId, "a-static")
    )
    assertEquals(
      ScheduleRequest
        .from(
          KrakowProviderCatalog.metadata,
          schedule.id,
          dataset.id,
          SourceNamespace.forIdentityAuthority(unverifiedAuthority),
          AdmissionPurpose.ControlledValidation,
          region = Some(KrakowProviderCatalog.regionId),
          network = Some(KrakowProviderCatalog.networkId)
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.InvalidScope)
    )
    assertEquals(
      KrakowProviderCatalog.metadata.capabilitySupport(
        schedule.id,
        dataset.id,
        schedule.identityNamespace,
        TransitCapability.StopDepartures
      ),
      CapabilitySupport.Unknown
    )
    val otherRegion = right(RegionId.from("other-region"))
    assertEquals(
      ScheduleRequest
        .from(
          KrakowProviderCatalog.metadata,
          schedule.id,
          dataset.id,
          schedule.identityNamespace,
          AdmissionPurpose.ControlledValidation,
          region = Some(otherRegion),
          network = Some(KrakowProviderCatalog.networkId)
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.OutOfDeclaredCoverage)
    )

    val rejected = withState(
      ProviderCertification.Rejected,
      ProviderOperationalState.NotMeasured
    )
    val disabled = withState(
      ProviderCertification.Proposed,
      ProviderOperationalState.Disabled
    )
    assertEquals(
      requestProblem(rejected, dataset.id, schedule),
      Some(RequestAdmissionProblem.CertificationRejected)
    )
    assertEquals(
      requestProblem(disabled, dataset.id, schedule),
      Some(RequestAdmissionProblem.ProviderUnavailable)
    )
  }

  test("every advertised feed is isolated to controlled validation") {
    KrakowProviderCatalog.feeds.foreach { feed =>
      val controlled =
        if feed.feedKind == KrakowFeedKind.StaticSchedule then
          ScheduleRequest.from(
            KrakowProviderCatalog.metadata,
            feed.id,
            feed.datasetId,
            feed.identityNamespace,
            AdmissionPurpose.ControlledValidation,
            region = Some(KrakowProviderCatalog.regionId),
            network = Some(KrakowProviderCatalog.networkId)
          )
        else
          RealtimeFeedScope.from(
            KrakowProviderCatalog.metadata,
            feed.id,
            feed.datasetId,
            feed.identityNamespace,
            feed.feedKind.capability,
            region = Some(KrakowProviderCatalog.regionId),
            network = Some(KrakowProviderCatalog.networkId),
            purpose = AdmissionPurpose.ControlledValidation
          )
      assert(
        controlled.isRight,
        s"controlled request rejected for ${feed.id.value}"
      )
      assertEquals(
        KrakowProviderCatalog.metadata.certification,
        ProviderCertification.Proposed
      )

      val production =
        if feed.feedKind == KrakowFeedKind.StaticSchedule then
          ScheduleRequest.from(
            KrakowProviderCatalog.metadata,
            feed.id,
            feed.datasetId,
            feed.identityNamespace,
            region = Some(KrakowProviderCatalog.regionId),
            network = Some(KrakowProviderCatalog.networkId)
          )
        else
          RealtimeFeedScope.from(
            KrakowProviderCatalog.metadata,
            feed.id,
            feed.datasetId,
            feed.identityNamespace,
            feed.feedKind.capability,
            region = Some(KrakowProviderCatalog.regionId),
            network = Some(KrakowProviderCatalog.networkId)
          )
      assertEquals(
        production.left.toOption.collect { case error: RequestNotAdmitted =>
          error.problem
        },
        Some(RequestAdmissionProblem.CertificationRequired)
      )
    }
  }

  private def withState(
      certification: ProviderCertification,
      operationalState: ProviderOperationalState
  ): ProviderMetadata =
    val metadata = KrakowProviderCatalog.metadata
    ProviderMetadata
      .from(
        metadata.providerId,
        metadata.name,
        metadata.coverage,
        metadata.datasets,
        metadata.feeds,
        certification,
        operationalState
      )
      .fold(error => fail(error.message), identity)

  private def requestProblem(
      metadata: ProviderMetadata,
      datasetId: DatasetId,
      schedule: KrakowFeed
  ): Option[RequestAdmissionProblem] =
    ScheduleRequest
      .from(
        metadata,
        schedule.id,
        datasetId,
        schedule.identityNamespace,
        AdmissionPurpose.ControlledValidation,
        region = Some(KrakowProviderCatalog.regionId),
        network = Some(KrakowProviderCatalog.networkId)
      )
      .left
      .toOption
      .collect { case error: RequestNotAdmitted => error.problem }

  private def right[A](value: Either[DomainError, A]): A =
    value.fold(error => fail(error.message), identity)
