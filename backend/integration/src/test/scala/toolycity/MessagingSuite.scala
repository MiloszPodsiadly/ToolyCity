package toolycity

import munit.CatsEffectSuite
import scala.concurrent.duration.*

class MessagingSuite extends CatsEffectSuite:
  override val munitIOTimeout = 90.seconds
  override val munitTimeout = 2.minutes

  test("Kafka KRaft round-trip on the pinned image") {
    IntegrationServices.kafka.use(container =>
      MessagingChecks.kafka(container.getBootstrapServers)
    )
  }

  test("Redis authenticates, reads and expires the integration key") {
    IntegrationServices.redis.use((_, config) => MessagingChecks.redis(config))
  }
