ThisBuild / scalaVersion := "3.10.1"
ThisBuild / organization := "toolycity"

val http4sVersion = "0.23.39"
val flywayVersion = "13.13.0"
val testcontainersVersion = "2.0.5"
val effectTestLibraries = Seq(
  "org.scalameta" %% "munit" % "1.3.6" % Test,
  "org.typelevel" %% "munit-cats-effect" % "2.2.1" % Test
)

lazy val root = (project in file(".")).settings(
  name := "toolycity-backend",
  Compile / run / fork := true,
  libraryDependencies ++= effectTestLibraries ++ Seq(
    "org.typelevel" %% "cats-core" % "2.13.0",
    "org.typelevel" %% "cats-effect" % "3.7.1",
    "co.fs2" %% "fs2-core" % "3.16.0",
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
    // The published redis4cats 2.0.6 graph gets a beta auth module from Lettuce 6.8.2.
    "io.lettuce" % "lettuce-core" % "7.9.0.RELEASE",
    "org.scalameta" %% "munit-scalacheck" % "1.3.1" % Test,
    "org.scalacheck" %% "scalacheck" % "1.20.0" % Test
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
