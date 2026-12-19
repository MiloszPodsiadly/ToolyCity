package toolycity.gtfs

import cats.effect.{IO, Ref, Resource}
import fs2.Stream
import munit.CatsEffectSuite
import scala.concurrent.duration.*

final class GtfsLimitsSuite extends CatsEffectSuite:
  test("default parser limits stay within downstream admission bounds") {
    val limits = GtfsLimits.defaults
    assert(limits.maxCompressedZipBytes <= 5L * 1024L * 1024L * 1024L)
    assert(limits.maxLogicalRows <= 10_000_000L)
    assert(limits.maxChildrenPerAggregate <= 10_000)
    assert(limits.maxConcurrentAcquisitions <= 2)
    assert(limits.maxElapsed <= 30.minutes)
  }

  test(
    "reject zero, negative, overflow-scale and internally inconsistent limits"
  ) {
    val invalid = List(
      GtfsLimits.DefaultValues.copy(maxCompressedZipBytes = 0L),
      GtfsLimits.DefaultValues.copy(maxLogicalRows = Long.MaxValue),
      GtfsLimits.DefaultValues
        .copy(maxZipEntryInflatedBytes = 2L * 1024L * 1024L * 1024L),
      GtfsLimits.DefaultValues.copy(maxCsvFieldBytes = 3 * 1024 * 1024),
      GtfsLimits.DefaultValues.copy(maxElapsed = (-1).seconds)
    )
    invalid.foreach(values =>
      assertEquals(
        GtfsLimits.create(values),
        Left(GtfsLimitError.InvalidConfiguration)
      )
    )
  }

  test("replayable input releases each acquired source on normal completion") {
    for
      closed <- Ref.of[IO, Int](0)
      source <- IO.delay(
        ReplayableZipInput
          .from[IO](() =>
            Resource.make(
              IO.pure(Stream.emits[IO, Byte](Vector[Byte](1, 2, 3)))
            )(_ => closed.update(_ + 1))
          )
          .fold(error => fail(error.toString), identity)
      )
      _ <- source.open.use(_.compile.drain)
      _ <- source.open.use(_.compile.drain)
      count <- closed.get
    yield assertEquals(count, 2)
  }
