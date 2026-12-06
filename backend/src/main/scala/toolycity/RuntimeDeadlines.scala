package toolycity

import scala.concurrent.duration.*

private[toolycity] object RuntimeDeadlines:
  val kafkaRequest: FiniteDuration = 1500.millis
  val kafkaApi: FiniteDuration = 2.seconds
  val kafkaClose: FiniteDuration = 2.seconds
  val redis: FiniteDuration = 2.seconds

  def minimumHealthTimeout(databaseTimeoutSeconds: Int): FiniteDuration =
    List(databaseTimeoutSeconds.seconds, kafkaApi, redis).max
