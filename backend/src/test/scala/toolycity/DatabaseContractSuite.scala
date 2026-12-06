package toolycity

import munit.FunSuite

class DatabaseContractSuite extends FunSuite:
  private def validTarget(
      serverVersionNum: Int = 190000,
      postgisVersion: Option[String] = Some("3.7.0")
  ) =
    DatabaseContract.targetRejection(
      expectedDatabase = "toolycity",
      actualDatabase = "toolycity",
      currentUser = DatabaseContract.migrationRole,
      serverVersionNum = serverVersionNum,
      postgisVersion = postgisVersion,
      schemaOwner = Some(DatabaseContract.migrationRole),
      migrationRoleIsElevated = false
    )

  test("accepts only PostgreSQL 19 and the compatible PostGIS 3.7 line") {
    assert(DatabaseContract.supportsPostgresVersionNum(190000))
    assert(DatabaseContract.supportsPostgresVersionNum(190001))
    assert(!DatabaseContract.supportsPostgresVersionNum(180000))
    assert(!DatabaseContract.supportsPostgresVersionNum(200000))
    assert(DatabaseContract.supportsPostgisVersion("3.7.0"))
    assert(DatabaseContract.supportsPostgisVersion("3.7.12"))
    assert(!DatabaseContract.supportsPostgisVersion("3.6.4"))
    assert(!DatabaseContract.supportsPostgisVersion("3.8.0"))
  }

  test("rejects missing PostGIS and an invalid migration target") {
    assertEquals(
      validTarget(postgisVersion = None),
      Some("PostGIS version 3.7.x is required")
    )
    assertEquals(
      validTarget(serverVersionNum = 180000),
      Some("PostgreSQL major 19 is required")
    )
    assertEquals(
      DatabaseContract.targetRejection(
        expectedDatabase = "toolycity",
        actualDatabase = "other",
        currentUser = DatabaseContract.migrationRole,
        serverVersionNum = 190000,
        postgisVersion = Some("3.7.0"),
        schemaOwner = Some(DatabaseContract.migrationRole),
        migrationRoleIsElevated = false
      ),
      Some("connected database does not match configured target")
    )
    assertEquals(
      validTarget().map(_ => DatabaseContract.requiredSchemaVersion),
      None
    )
  }
