package toolycity

import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

class PortSuite extends ScalaCheckSuite:
  property(
    "configured ports round-trip exactly within the inclusive TCP port range"
  ) {
    forAll(Gen.chooseNum(-65535, 131070, 0, 1, 65535, 65536)) { port =>
      val expected = Option.when(port >= 1 && port <= 65535)(port)
      assertEquals(AppConfig.parsePort(port).map(_.value), expected)
    }
  }
