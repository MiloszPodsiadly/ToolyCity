package toolycity.provider.warsaw

import cats.effect.{IO, Resource}
import fs2.Stream
import java.time.ZoneId
import java.util.concurrent.atomic.AtomicBoolean
import munit.FunSuite
import toolycity.domain.*
import toolycity.gtfs.{GtfsArchiveIdentity, ReplayableZipInput}
import toolycity.provider.ScheduleRequest

class WarsawProviderCatalogSuite extends FunSuite:
  test("candidate keeps operator, publisher, and source terms distinct") {
    val source = WarsawProviderCatalog.staticSource

    assertEquals(
      source.operatorName,
      "Zarząd Transportu Miejskiego w Warszawie"
    )
    assertEquals(source.publisherName, "Mikołaj Kuranowski")
    assertEquals(source.uri.toString, "https://mkuran.pl/gtfs/warsaw.zip")
    assertEquals(source.publisherUri.toString, "https://mkuran.pl/gtfs/")
    assertEquals(
      source.terms.map(_.appliesTo),
      Vector("GTFS schedule data", "bus shapes")
    )
    assert(source.ownerApprovalRequired)
    assert(!source.ownerApproved)
    assert(source.terms.forall(_.uri.getScheme == "https"))
  }

  test(
    "candidate metadata is bounded to Warsaw and remains off in production"
  ) {
    val metadata = WarsawProviderCatalog.metadata
    val requestArguments = (
      metadata,
      WarsawProviderCatalog.staticFeedId,
      WarsawProviderCatalog.datasetId,
      WarsawProviderCatalog.staticNamespace
    )

    assertEquals(metadata.certification, ProviderCertification.Proposed)
    assertEquals(
      metadata.operationalState,
      ProviderOperationalState.NotMeasured
    )
    assertEquals(
      WarsawProviderCatalog.candidateStaticModes,
      Set(
        TransportMode.Bus,
        TransportMode.Tram,
        TransportMode.Metro,
        TransportMode.Rail
      )
    )
    assertEquals(
      WarsawProviderCatalog.sourceProvenance.terms.map(_.appliesTo),
      Vector("GTFS schedule data", "bus shapes")
    )
    assertEquals(
      metadata.coverage.regions,
      DeclaredCoverage.subset(Set(WarsawProviderCatalog.regionId)).toOption.get
    )
    assertEquals(
      WarsawProviderCatalog.dataset.timeZone,
      Some(ZoneId.of("Europe/Warsaw"))
    )
    assertEquals(
      ScheduleRequest
        .from(
          requestArguments._1,
          requestArguments._2,
          requestArguments._3,
          requestArguments._4,
          region = Some(WarsawProviderCatalog.regionId),
          network = Some(WarsawProviderCatalog.networkId)
        )
        .left
        .toOption
        .collect { case error: RequestNotAdmitted => error.problem },
      Some(RequestAdmissionProblem.CertificationRequired)
    )
    assert(
      ScheduleRequest
        .from(
          requestArguments._1,
          requestArguments._2,
          requestArguments._3,
          requestArguments._4,
          AdmissionPurpose.ControlledValidation,
          region = Some(WarsawProviderCatalog.regionId),
          network = Some(WarsawProviderCatalog.networkId)
        )
        .isRight
    )
    val controlledRequest = ScheduleRequest
      .from(
        requestArguments._1,
        requestArguments._2,
        requestArguments._3,
        requestArguments._4,
        AdmissionPurpose.ControlledValidation,
        region = Some(WarsawProviderCatalog.regionId),
        network = Some(WarsawProviderCatalog.networkId)
      )
      .toOption
      .get
    val sourceOpened = new AtomicBoolean(false)
    val source = ReplayableZipInput
      .from[IO](() =>
        Resource
          .make(IO(sourceOpened.set(true)))(_ => IO.unit)
          .map(_ => Stream.empty[IO])
      )
      .toOption
      .get
    val input = WarsawStaticScheduleAdapter.input(controlledRequest, source)

    assert(input.isRight)
    assertEquals(
      input.toOption.get.sourceProvenance,
      Some(WarsawProviderCatalog.sourceProvenance)
    )
    assert(!sourceOpened.get())
    val unscopedVersion =
      GtfsArchiveIdentity.versionId(controlledRequest, "a" * 64)
    val scopedVersion = GtfsArchiveIdentity.versionId(
      controlledRequest,
      "a" * 64,
      Some(WarsawProviderCatalog.sourceProvenance)
    )
    assertNotEquals(unscopedVersion, scopedVersion)
    assertEquals(
      scopedVersion,
      GtfsArchiveIdentity.versionId(
        controlledRequest,
        "a" * 64,
        Some(WarsawProviderCatalog.sourceProvenance)
      )
    )
  }
