package toolycity.realtime

import munit.CatsEffectSuite

final class RealtimeEventConsumerSuite extends CatsEffectSuite:
  test("consumer database concurrency preserves bounded shared-pool headroom") {
    assertEquals(RealtimeEventConsumer.consumerDatabaseConcurrency(16), 10)
    assertEquals(RealtimeEventConsumer.consumerDatabaseConcurrency(8), 2)
    assertEquals(RealtimeEventConsumer.consumerDatabaseConcurrency(1), 1)
    intercept[IllegalArgumentException](
      RealtimeEventConsumer.consumerDatabaseConcurrency(0)
    )
  }

  test("receipt cleanup sweeps rotate their starting shard fairly") {
    val orders = Vector.tabulate(16)(RealtimeEventConsumer.cleanupShardOrder)

    assertEquals(orders.map(_.head), (0 until 16).toVector)
    assert(orders.forall(_.size == 16))
    assert(orders.forall(order => order.distinct.size == 16))
    assertEquals(
      RealtimeEventConsumer.cleanupShardOrder(-1),
      Vector(15) ++ (0 until 15).toVector
    )
  }
