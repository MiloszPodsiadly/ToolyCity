package toolycity.gtfs

import cats.effect.IO
import java.nio.charset.StandardCharsets
import munit.CatsEffectSuite

final class GtfsCsvSuite extends CatsEffectSuite:
  private def csv(
      bytes: Array[Byte],
      limits: GtfsLimits = GtfsLimits.defaults
  ): IO[Either[GtfsParseFailure, (Long, Vector[Map[String, String]])]] =
    val rows = Vector.newBuilder[Map[String, String]]
    GtfsCsv
      .foreachRow[IO](
        "table.txt",
        bytes,
        limits,
        Set("name", "description"),
        Set("name", "description")
      )((_, row) => rows += row)
      .map(_.map(count => count -> rows.result()))

  test("accepts BOM, escaped quotes, commas, multiline fields and final rows") {
    val input =
      "\uFEFFname,description\r\n" +
        "Central,\"platform \"\"A\"\", east\r\nupper level\"\n" +
        "Terminal,plain"
    csv(input.getBytes(StandardCharsets.UTF_8)).map { result =>
      val (count, rows) = result.fold(error => fail(error.toString), identity)
      assertEquals(count, 2L)
      assertEquals(
        rows.head("description"),
        "platform \"A\", east\r\nupper level"
      )
      assertEquals(rows.last("description"), "plain")
    }
  }

  test("rejects malformed UTF-8 before parsing CSV") {
    val invalid = Array[Byte](
      'n'.toByte,
      'a'.toByte,
      'm'.toByte,
      'e'.toByte,
      ','.toByte,
      'd'.toByte,
      'e'.toByte,
      's'.toByte,
      'c'.toByte,
      'r'.toByte,
      'i'.toByte,
      'p'.toByte,
      't'.toByte,
      'i'.toByte,
      'o'.toByte,
      'n'.toByte,
      '\n'.toByte,
      0xc3.toByte,
      0x28.toByte
    )
    csv(invalid).map { result =>
      assertEquals(
        result.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.UnsupportedEncoding)
      )
    }
  }

  test("rejects malformed quotes and bounded oversized fields") {
    val malformed = "name,description\na,\"unterminated".getBytes(
      StandardCharsets.UTF_8
    )
    val small = GtfsLimits
      .create(
        GtfsLimits.DefaultValues.copy(
          maxCsvFieldBytes = 8,
          maxCsvRecordBytes = 16,
          maxCsvBytes = 4096L,
          maxZipEntryInflatedBytes = 4096L,
          maxTotalInflatedBytes = 4096L
        )
      )
      .toOption
      .get
    val oversized = "name,description\na,123456789".getBytes(
      StandardCharsets.UTF_8
    )

    for
      malformedResult <- csv(malformed)
      oversizedResult <- csv(oversized, small)
    yield
      assertEquals(
        malformedResult.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.Malformed)
      )
      assertEquals(
        oversizedResult.swap.toOption.map(_.diagnostic.category),
        Some(GtfsFailureCategory.LimitExceeded)
      )
  }
