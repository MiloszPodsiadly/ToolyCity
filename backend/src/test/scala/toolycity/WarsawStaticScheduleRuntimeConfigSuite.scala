package toolycity

import munit.FunSuite
import scala.concurrent.duration.*

final class WarsawStaticScheduleRuntimeConfigSuite extends FunSuite:
  test("static schedule refresh is disabled and unauthorised by default") {
    val config = WarsawStaticScheduleRuntimeConfig.disabled

    assert(!config.enabled)
    assert(!config.authorized)
    assertEquals(config.refreshInterval, 24.hours)
    assertEquals(
      config.activationBlockers,
      Vector("terms_not_accepted", "source_contract_not_verified")
    )
  }

  test("both explicit approvals are required and refresh is daily or slower") {
    val termsOnly = WarsawStaticScheduleRuntimeConfig
      .create(true, true, false, 24.hours)
      .toOption
      .get
    val contractOnly = WarsawStaticScheduleRuntimeConfig
      .create(true, false, true, 24.hours)
      .toOption
      .get
    val approved = WarsawStaticScheduleRuntimeConfig
      .create(true, true, true, 48.hours)
      .toOption
      .get

    assert(!termsOnly.authorized)
    assert(!contractOnly.authorized)
    assert(approved.authorized)
    assertEquals(approved.refreshInterval, 48.hours)
    assert(
      WarsawStaticScheduleRuntimeConfig
        .create(true, true, true, 23.hours)
        .isLeft
    )
    assert(
      WarsawStaticScheduleRuntimeConfig
        .create(true, true, true, 169.hours)
        .isLeft
    )
  }
