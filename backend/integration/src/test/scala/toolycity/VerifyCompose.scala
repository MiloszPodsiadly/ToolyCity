package toolycity

import cats.effect.{IO, IOApp}
import cats.syntax.all.*

object VerifyCompose extends IOApp.Simple:
  override def run: IO[Unit] =
    for
      database <- DatabaseConfig.load
      messaging <- MessagingConfig.load
      app <- AppConfig.load
      // Compose's migrate service has already applied the schema before the
      // backend starts and acquires the projection ownership lock.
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
        RuntimeChecks.compose(http, app.http.port)
      }
      _ <- IO.println("Packaged Compose backend liveness and readiness PASS")
      _ <- ComposeRealtimeVerification.verify(database, messaging)
    yield ()
