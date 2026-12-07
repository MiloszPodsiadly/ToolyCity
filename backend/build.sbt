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

lazy val root = (project in file("."))
  .aggregate(domain, providerSpi)
  .dependsOn(providerSpi, domain)
  .settings(
    name := "toolycity-backend",
    Compile / run / fork := true,
    runtimeDistribution := Def.uncached {
      val _ = (Compile / compile).value
      val output = baseDirectory.value / "target" / "runtime"
      val converter = fileConverter.value
      val _ = (Compile / packageBin).value
      val _ = (domain / Compile / packageBin).value
      val _ = (providerSpi / Compile / packageBin).value
      val applicationArtifactName =
        (Compile / artifactName).value(
          sbt.librarymanagement.ScalaVersion(
            (Compile / scalaVersion).value,
            (Compile / scalaBinaryVersion).value
          ),
          sbt.librarymanagement
            .ModuleID(
              (Compile / organization).value,
              (Compile / moduleName).value,
              (Compile / version).value
            )
            .withCrossVersion((Compile / crossVersion).value),
          (Compile / artifact).value
        )
      val domainArtifactName =
        (domain / Compile / artifactName).value(
          sbt.librarymanagement.ScalaVersion(
            (domain / Compile / scalaVersion).value,
            (domain / Compile / scalaBinaryVersion).value
          ),
          sbt.librarymanagement
            .ModuleID(
              (domain / Compile / organization).value,
              (domain / Compile / moduleName).value,
              (domain / Compile / version).value
            )
            .withCrossVersion((domain / Compile / crossVersion).value),
          (domain / Compile / artifact).value
        )
      val providerSpiArtifactName =
        (providerSpi / Compile / artifactName).value(
          sbt.librarymanagement.ScalaVersion(
            (providerSpi / Compile / scalaVersion).value,
            (providerSpi / Compile / scalaBinaryVersion).value
          ),
          sbt.librarymanagement
            .ModuleID(
              (providerSpi / Compile / organization).value,
              (providerSpi / Compile / moduleName).value,
              (providerSpi / Compile / version).value
            )
            .withCrossVersion((providerSpi / Compile / crossVersion).value),
          (providerSpi / Compile / artifact).value
        )
      val applicationJar = (Compile / target).value / applicationArtifactName
      val domainJar = (domain / Compile / target).value / domainArtifactName
      val providerSpiJar =
        (providerSpi / Compile / target).value / providerSpiArtifactName
      val projectJars = Vector(
        applicationJar -> applicationArtifactName,
        domainJar -> domainArtifactName,
        providerSpiJar -> providerSpiArtifactName
      )
      val projectJarPaths = projectJars.map(_._1.getCanonicalPath).toSet
      val classpath = (Runtime / fullClasspath).value
        .map(entry => converter.toPath(entry.data).toFile)
      val packagedClassDirectories = Vector(
        (Compile / classDirectory).value,
        (domain / Compile / classDirectory).value,
        (providerSpi / Compile / classDirectory).value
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

      requireEntries(
        applicationJar,
        Set(
          "toolycity/Main.class",
          "toolycity/HealthProbe.class",
          "db/migration/V1__grant_foundation_access.sql"
        )
      )
      requireEntries(domainJar, Set("toolycity/domain/ProviderMetadata.class"))
      requireEntries(
        providerSpiJar,
        Set("toolycity/provider/TransitProvider.class")
      )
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
    Test / parallelExecution := false,
    libraryDependencies ++= effectTestLibraries ++ Seq(
      "org.testcontainers" % "testcontainers-postgresql" % testcontainersVersion % Test,
      "org.testcontainers" % "testcontainers-kafka" % testcontainersVersion % Test
    )
  )
