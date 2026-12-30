package toolycity

private[toolycity] object DatabaseContract:
  val schemaName = "toolycity"
  val migrationRole = "toolycity_migrator"
  val requiredSchemaVersion = "39"
  val realtimeProjectionAdvisoryLock = "toolycity:realtime-projection-worker"
  val providerIngestionAdvisoryLock = "toolycity:provider-ingestion-runtime"
  val warsawStaticScheduleAdvisoryLock =
    "toolycity:warsaw-static-schedule-runtime"
  val requiredPostgresMajor = 19

  private val compatiblePostgisVersion = """3\.7\.\d+""".r

  def supportsPostgresVersionNum(versionNum: Int): Boolean =
    versionNum >= 0 && versionNum / 10000 == requiredPostgresMajor

  def supportsPostgisVersion(version: String): Boolean =
    compatiblePostgisVersion.matches(version)

  def targetRejection(
      expectedDatabase: String,
      actualDatabase: String,
      currentUser: String,
      serverVersionNum: Int,
      postgisVersion: Option[String],
      schemaOwner: Option[String],
      migrationRoleIsElevated: Boolean
  ): Option[String] =
    if actualDatabase != expectedDatabase then
      Some("connected database does not match configured target")
    else if currentUser != migrationRole then
      Some(s"migration must connect as $migrationRole")
    else if migrationRoleIsElevated then
      Some(
        s"$migrationRole must not have superuser or role-management privileges"
      )
    else if !supportsPostgresVersionNum(serverVersionNum) then
      Some(s"PostgreSQL major $requiredPostgresMajor is required")
    else if !postgisVersion.exists(supportsPostgisVersion) then
      Some("PostGIS version 3.7.x is required")
    else if !schemaOwner.contains(migrationRole) then
      Some(s"schema $schemaName must be owned by $migrationRole")
    else None
