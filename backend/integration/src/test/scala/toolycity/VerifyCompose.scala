package toolycity

import cats.effect.{IO, IOApp}
import cats.syntax.all.*

object VerifyCompose extends IOApp.Simple:
  override def run: IO[Unit] =
    for
      database <- DatabaseConfig.load
      migration <- DatabaseConfig.migration
      messaging <- MessagingConfig.load
      _ <- Database.migrate(migration._1, migration._2)
      _ <- Database.resource(database).use { connector =>
        connector.ready.flatMap(isReady =>
          IO.raiseUnless(isReady)(
            new IllegalStateException("PostgreSQL is unavailable")
          )
        )
      }
      _ <- IO.println("Compose PostgreSQL and Flyway PASS")
      _ <- MessagingChecks.kafka(messaging.broker.toString)
      _ <- IO.println("Compose Kafka key and payload round-trip PASS")
      _ <- MessagingChecks.redis(messaging.cache)
      _ <- IO.println("Compose Redis authenticated connection and TTL PASS")
      _ <- RuntimeChecks.client.use { http =>
        val runtime = RuntimeChecks.server(database, messaging)
        runtime.use(server =>
          RuntimeChecks
            .live(http, server) *> RuntimeChecks.awaitReady(http, server, 200)
        ) *>
          runtime.use(server =>
            RuntimeChecks
              .live(http, server) *> RuntimeChecks.awaitReady(http, server, 200)
          )
      }
      _ <- IO.println("Compose backend start, readiness and restart PASS")
    yield ()
