import java.util.jar.JarFile

ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "toolycity"

lazy val runtimeDistribution =
  taskKey[File]("Stage the application runtime classpath")

val http4sVersion = "0.23.39"
val catsCoreVersion = "2.13.0"
val catsEffectVersion = "3.7.1"
val fs2Version = "3.16.0"
val munitVersion = "1.3.6"
val munitScalaCheckVersion = "1.3.1"
val scalaCheckVersion = "1.20.0"
// Redgate verifies through PostgreSQL 18; the owner keeps PG19 because migrations pass there.
val flywayVersion = "13.13.0"
val testcontainersVersion = "2.0.5"
val effectTestLibraries = Seq(
  "org.scalameta" %% "munit" % munitVersion % Test,
  "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test
)
val domainTestLibraries = Seq(
  "org.scalameta" %% "munit" % munitVersion % Test,
  "org.scalameta" %% "munit-scalacheck" % munitScalaCheckVersion % Test,
  "org.scalacheck" %% "scalacheck" % scalaCheckVersion % Test
)

lazy val domain = (project in file("modules/domain"))
  .settings(
    name := "toolycity-domain",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-core" % catsCoreVersion
    ) ++ domainTestLibraries
  )

lazy val providerSpi = (project in file("modules/provider-spi"))
  .dependsOn(domain)
  .settings(
    name := "toolycity-provider-spi",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "co.fs2" %% "fs2-core" % fs2Version
    ) ++ effectTestLibraries ++ domainTestLibraries
  )

lazy val persistence = (project in file("modules/persistence"))
  .dependsOn(domain)
  .settings(
    name := "toolycity-persistence",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "com.zaxxer" % "HikariCP" % "7.1.0"
    )
  )

lazy val gtfs = (project in file("modules/gtfs"))
  .dependsOn(domain, providerSpi)
  .settings(
    name := "toolycity-gtfs",
    Test / parallelExecution := false,
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "co.fs2" %% "fs2-core" % fs2Version,
      "org.gnieh" %% "fs2-data-csv" % "1.15.0",
      "org.mobilitydata" % "gtfs-realtime-bindings" % "0.2.0"
    ) ++ effectTestLibraries
  )

lazy val krakowProvider = (project in file("modules/provider-krakow"))
  .dependsOn(domain, providerSpi, gtfs)
  .settings(
    name := "toolycity-provider-krakow",
    Test / parallelExecution := false,
    libraryDependencies ++= Seq(
      "org.http4s" %% "http4s-ember-client" % http4sVersion
    ) ++ effectTestLibraries
  )

lazy val warsawProvider = (project in file("modules/provider-warsaw"))
  .dependsOn(domain, providerSpi, gtfs)
  .settings(
    name := "toolycity-provider-warsaw",
    libraryDependencies ++= Seq(
      "org.http4s" %% "http4s-ember-client" % http4sVersion,
      "io.circe" %% "circe-parser" % "0.14.17"
    ) ++ effectTestLibraries ++ domainTestLibraries
  )

lazy val root = (project in file("."))
  .aggregate(
    domain,
    providerSpi,
    persistence,
    gtfs,
    krakowProvider,
    warsawProvider
  )
  .dependsOn(
    providerSpi,
    persistence,
    domain,
    gtfs,
    krakowProvider,
    warsawProvider
  )
  .settings(
    name := "toolycity-backend",
    Compile / mainClass := Some("toolycity.Main"),
    Compile / run / fork := true,
    runtimeDistribution := Def.uncached {
      val _ = (Compile / compile).value
      val output = baseDirectory.value / "target" / "runtime"
      val converter = fileConverter.value
      val applicationJar = converter.toPath((Compile / packageBin).value).toFile
      val domainJar =
        converter.toPath((domain / Compile / packageBin).value).toFile
      val providerSpiJar =
        converter.toPath((providerSpi / Compile / packageBin).value).toFile
      val persistenceJar =
        converter.toPath((persistence / Compile / packageBin).value).toFile
      val gtfsJar = converter.toPath((gtfs / Compile / packageBin).value).toFile
      val krakowProviderJar =
        converter.toPath((krakowProvider / Compile / packageBin).value).toFile
      val warsawProviderJar =
        converter.toPath((warsawProvider / Compile / packageBin).value).toFile
      val projectJars = Vector(
        applicationJar,
        domainJar,
        providerSpiJar,
        persistenceJar,
        gtfsJar,
        krakowProviderJar,
        warsawProviderJar
      ).map { jar =>
        require(
          jar.isFile,
          s"Packaged project artifact is missing: ${jar.getName}"
        )
        jar -> jar.getName
      }
      val projectJarPaths = projectJars.map(_._1.getCanonicalPath).toSet
      val classpath = (Runtime / fullClasspath).value
        .map(entry => converter.toPath(entry.data).toFile)
      val packagedClassDirectories = Vector(
        (Compile / classDirectory).value,
        (domain / Compile / classDirectory).value,
        (providerSpi / Compile / classDirectory).value,
        (persistence / Compile / classDirectory).value,
        (gtfs / Compile / classDirectory).value,
        (krakowProvider / Compile / classDirectory).value,
        (warsawProvider / Compile / classDirectory).value
      ).map(_.getCanonicalFile)
      val unhandledDirectories =
        classpath.filter(_.isDirectory).filterNot { entry =>
          packagedClassDirectories.contains(entry.getCanonicalFile)
        }
      if (unhandledDirectories.nonEmpty) {
        sys.error(
          s"Runtime classpath contains unhandled directories: ${unhandledDirectories.map(_.getName).mkString(", ")}"
        )
      }
      val runtimeFiles = classpath.filter(_.isFile).filterNot { entry =>
        projectJarPaths.contains(entry.getCanonicalPath)
      }
      val nonJarFiles = runtimeFiles.filterNot(_.getName.endsWith(".jar"))
      if (nonJarFiles.nonEmpty) {
        sys.error(
          s"Runtime classpath contains non-JAR files: ${nonJarFiles.map(_.getName).mkString(", ")}"
        )
      }
      val runtimeEntries =
        runtimeFiles.map(entry => entry -> entry.getName) ++ projectJars
      val nameCollisions = runtimeEntries.groupBy(_._2).collect {
        case (name, entries)
            if entries.map(_._1.getCanonicalPath).distinct.size > 1 =>
          name
      }
      if (nameCollisions.nonEmpty) {
        sys.error(
          s"Runtime artifact filename collision: ${nameCollisions.toVector.sorted.mkString(", ")}"
        )
      }

      def requireEntries(jar: File, entries: Set[String]): Unit = {
        val archive = new JarFile(jar)
        try {
          val missing = entries.filter(entry => archive.getEntry(entry) == null)
          if (missing.nonEmpty) {
            sys.error(
              s"Runtime artifact ${jar.getName} is missing: ${missing.toVector.sorted.mkString(", ")}"
            )
          }
        } finally {
          archive.close()
        }
      }

      def containsEntry(jar: File, entry: String): Boolean = {
        val archive = new JarFile(jar)
        try archive.getEntry(entry) != null
        finally archive.close()
      }

      requireEntries(
        applicationJar,
        Set(
          "toolycity/Main.class",
          "toolycity/KrakowProviderBootstrap$.class",
          "toolycity/HealthProbe.class",
          "db/migration/V1__grant_foundation_access.sql",
          "db/migration/V9__persistence_admission_hardening.sql",
          "db/migration/V10__storage_growth_coverage.sql",
          "db/migration/V12__persistent_storage_identity.sql",
          "db/migration/V13__retention_progress_and_validation_staging.sql",
          "db/migration/V14__completed_staging_global_progress.sql",
          "db/migration/V15__atomic_realtime_authorization.sql",
          "db/migration/V16__atomic_schedule_import_authorization.sql",
          "db/migration/V20__canonical_schedule_retention_age.sql",
          "db/migration/V21__backfill_canonical_schedule_retention_age.sql",
          "db/migration/V22__schedule_import_geographic_scope.sql",
          "db/migration/V23__bounded_realtime_receipts.sql",
          "db/migration/V24__bounded_realtime_typed_current_state.sql",
          "db/migration/V25__storage_watermark_transfer.sql",
          "db/migration/V26__family_scoped_realtime_receipt_capacity.sql",
          "db/migration/V27__durable_realtime_projection_revisions.sql",
          "db/migration/V28__fair_realtime_projection_queue.sql",
          "db/migration/V31__durable_trip_lifecycle_evidence.sql",
          "db/migration/V35__schedule_source_provenance.sql",
          "db/migration/V36__schedule_provenance_content_identity.sql",
          "db/migration/V37__expire_obsolete_vehicle_state_references.sql",
          "db/migration/V38__bounded_retention_recovery_admission.sql",
          "db/migration/V41__typed_realtime_scope_reconciliation.sql",
          "db/migration/V42__shared_realtime_partition_admission.sql",
          "db/migration/V43__catalog_initialized_vehicle_identity_capacity.sql",
          "db/migration/V44__batched_realtime_projection_acknowledgement.sql",
          "db/migration/V45__separate_realtime_receipt_shard_identity.sql",
          "db/migration/V46__batch_realtime_advisory_lock_acquisition.sql",
          "db/migration/V47__set_based_realtime_projection_acknowledgement.sql"
        )
      )
      requireEntries(domainJar, Set("toolycity/domain/ProviderMetadata.class"))
      requireEntries(
        providerSpiJar,
        Set("toolycity/provider/TransitProvider.class")
      )
      requireEntries(
        persistenceJar,
        Set("toolycity/persistence/JdbcTransactionRunner.class")
      )
      requireEntries(
        gtfsJar,
        Set("toolycity/gtfs/GtfsLimits.class")
      )
      requireEntries(
        krakowProviderJar,
        Set(
          "toolycity/provider/krakow/KrakowProviderCatalog$.class",
          "toolycity/provider/krakow/KrakowHttpTransport$.class",
          "toolycity/provider/krakow/KrakowHttpTransport.class",
          "toolycity/provider/krakow/KrakowValidationSession$.class",
          "toolycity/provider/krakow/KrakowValidationSession.class",
          "toolycity/provider/krakow/KrakowValidationSessionConfig$.class",
          "toolycity/provider/krakow/KrakowValidationSessionConfig.class",
          "toolycity/provider/krakow/KrakowFeedOperationalState.class",
          "toolycity/provider/krakow/KrakowFeedFreshness.class",
          "toolycity/provider/krakow/KrakowTimestampQuality.class",
          "toolycity/provider/krakow/KrakowStaticDateCoverage.class"
        )
      )
      val realtimeFeedMessageClass =
        "com/google/transit/realtime/GtfsRealtime$FeedMessage.class"
      val realtimeFeedMessageCopies = runtimeEntries.count { case (jar, _) =>
        containsEntry(jar, realtimeFeedMessageClass)
      }
      if (realtimeFeedMessageCopies != 1) {
        sys.error(
          s"Runtime distribution must contain $realtimeFeedMessageClass exactly once (found $realtimeFeedMessageCopies)"
        )
      }
      val runtimeLibraries = output / "lib"

      IO.delete(output)
      IO.createDirectory(runtimeLibraries)
      runtimeEntries.foreach { case (source, name) =>
        IO.copyFile(source, runtimeLibraries / name)
      }
      output
    },
    libraryDependencies ++= effectTestLibraries ++ Seq(
      "org.typelevel" %% "cats-core" % catsCoreVersion,
      "org.typelevel" %% "cats-effect" % catsEffectVersion,
      "co.fs2" %% "fs2-core" % fs2Version,
      "org.http4s" %% "http4s-ember-server" % http4sVersion,
      "org.http4s" %% "http4s-dsl" % http4sVersion,
      "org.http4s" %% "http4s-circe" % http4sVersion,
      "com.softwaremill.sttp.tapir" %% "tapir-http4s-server" % "1.14.5",
      "com.softwaremill.sttp.tapir" %% "tapir-json-circe" % "1.14.5",
      "com.softwaremill.sttp.tapir" %% "tapir-openapi-docs" % "1.14.5",
      "com.softwaremill.sttp.apispec" %% "openapi-circe" % "0.12.1",
      "io.circe" %% "circe-core" % "0.14.17",
      "is.cir" %% "ciris" % "3.15.2",
      "org.typelevel" %% "log4cats-slf4j" % "2.8.0",
      "ch.qos.logback" % "logback-classic" % "1.6.8",
      "org.postgresql" % "postgresql" % "42.7.15",
      "com.zaxxer" % "HikariCP" % "7.1.0",
      "org.flywaydb" % "flyway-core" % flywayVersion,
      "org.flywaydb" % "flyway-database-postgresql" % flywayVersion,
      "org.typelevel" %% "fs2-kafka" % "4.3.0",
      "dev.profunktor" %% "redis4cats-effects" % "2.0.6",
      // redis4cats 2.x tracks Lettuce 6.x; replace its prerelease auth module with stable AuthX 0.2.0.
      "io.lettuce" % "lettuce-core" % "6.8.2.RELEASE",
      "redis.clients.authentication" % "redis-authx-core" % "0.2.0",
      "org.scalameta" %% "munit-scalacheck" % munitScalaCheckVersion % Test,
      "org.scalacheck" %% "scalacheck" % scalaCheckVersion % Test
    )
  )

lazy val integration = (project in file("integration"))
  .dependsOn(root % "test->compile")
  .settings(
    name := "toolycity-integration",
    publish / skip := true,
    Test / run / fork := true,
    Test / run / javaOptions ++= Seq(
      "-Xms256m",
      "-Xmx1g",
      "-XX:+UseG1GC"
    ),
    Test / parallelExecution := false,
    libraryDependencies ++= effectTestLibraries ++ Seq(
      "org.testcontainers" % "testcontainers-postgresql" % testcontainersVersion % Test,
      "org.testcontainers" % "testcontainers-kafka" % testcontainersVersion % Test
    )
  )
