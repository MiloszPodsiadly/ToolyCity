package toolycity

import io.circe.Json
import io.circe.jawn.{parse as parseJson}
import munit.FunSuite

class CollectorAdmissionVerificationSuite extends FunSuite:
  private val databaseId = "00000000-0000-4000-8000-000000000001"

  private val compactSnapshot =
    """{"database_incarnation_id":"00000000-0000-4000-8000-000000000001","legacy_identity_reconciliation":true,"coverage":{"complete":true,"sources":["postgres","kafka"]},"storage_identity":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","persistent_inventory_identity":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}"""

  private val prettySnapshot =
    """{
      |  "database_incarnation_id": "00000000-0000-4000-8000-000000000001",
      |  "legacy_identity_reconciliation": true,
      |  "coverage": {
      |    "complete": true,
      |    "sources": ["postgres", "kafka"]
      |  },
      |  "storage_identity": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      |  "persistent_inventory_identity": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      |}""".stripMargin

  private val reorderedSnapshot =
    """{"persistent_inventory_identity":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","coverage":{"sources":["postgres","kafka"],"complete":true},"storage_identity":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","legacy_identity_reconciliation":true,"database_incarnation_id":"00000000-0000-4000-8000-000000000001"}"""

  test("collector negative snapshots mutate only their named top-level field") {
    Vector(compactSnapshot, prettySnapshot, reorderedSnapshot).foreach {
      input =>
        val original = parseJson(input).toOption.get
        val snapshots = CollectorReconciliationSnapshot
          .create(input, Some(databaseId))
          .toOption
          .get
        val unauthorized =
          parseJson(snapshots.incompleteAuthorization).toOption.get
        val foreignDatabase =
          parseJson(snapshots.mismatchedDatabase).toOption.get

        assertEquals(
          unauthorized.hcursor
            .get[Boolean]("legacy_identity_reconciliation")
            .toOption,
          Some(false)
        )
        assertEquals(
          unauthorized.hcursor
            .get[String]("database_incarnation_id")
            .toOption,
          Some(databaseId)
        )
        assertEquals(
          unauthorized.asObject.get.remove("legacy_identity_reconciliation"),
          original.asObject.get.remove("legacy_identity_reconciliation")
        )

        val changedDatabaseId = foreignDatabase.hcursor
          .get[String]("database_incarnation_id")
          .toOption
          .get
        assertNotEquals(changedDatabaseId, databaseId)
        assertEquals(
          foreignDatabase.hcursor
            .get[Boolean]("legacy_identity_reconciliation")
            .toOption,
          Some(true)
        )
        assertEquals(
          foreignDatabase.asObject.get.remove("database_incarnation_id"),
          original.asObject.get.remove("database_incarnation_id")
        )
    }
  }

  test(
    "collector verification rejects absent or false explicit authorization"
  ) {
    val missing =
      """{"database_incarnation_id":"00000000-0000-4000-8000-000000000001"}"""
    val falseAuthorization =
      """{"database_incarnation_id":"00000000-0000-4000-8000-000000000001","legacy_identity_reconciliation":false}"""

    assert(
      CollectorReconciliationSnapshot
        .create(missing, Some(databaseId))
        .left
        .toOption
        .exists(_.contains("missing boolean legacy_identity_reconciliation"))
    )
    assert(
      CollectorReconciliationSnapshot
        .create(falseAuthorization, Some(databaseId))
        .left
        .toOption
        .exists(_.contains("must publish legacy_identity_reconciliation=true"))
    )
  }

  test(
    "collector verification binds the published database id to decoded evidence"
  ) {
    val foreign =
      """{"database_incarnation_id":"00000000-0000-4000-8000-000000000002","legacy_identity_reconciliation":true}"""

    assert(
      CollectorReconciliationSnapshot
        .create(foreign, Some(databaseId))
        .left
        .toOption
        .exists(_.contains("does not match the decoded measurement"))
    )
  }
