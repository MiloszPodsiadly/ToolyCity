package toolycity

import cats.effect.ExitCode
import munit.FunSuite
import scala.concurrent.duration.*
import toolycity.provider.krakow.*

final class KrakowValidationCliOutcomeSuite extends FunSuite:
  private def report(outcome: KrakowValidationOutcome) =
    KrakowValidationSessionReport(
      elapsed = 1.second,
      attempts = 0,
      bytes = 0L,
      maxConcurrency = 1,
      stopReason = "http_attempt_cap",
      feeds = Vector.empty,
      operationalStates = Vector.empty,
      outcome = outcome
    )

  test("validation CLI exits successfully only for accepted evidence") {
    assertEquals(
      Main.validationExitCode(KrakowValidationOutcome.Accepted),
      ExitCode.Success
    )
    assertEquals(
      Main.validationExitCode(KrakowValidationOutcome.Partial).code,
      2
    )
    assertEquals(
      Main.validationExitCode(KrakowValidationOutcome.Failed),
      ExitCode.Error
    )
  }

  test("validation summary prints the aggregate evidence outcome") {
    assert(
      Main
        .describeKrakowSession(report(KrakowValidationOutcome.Partial))
        .startsWith("Krakow validation partial;")
    )
  }
