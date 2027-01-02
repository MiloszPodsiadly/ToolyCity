package toolycity.api

import cats.effect.IO
import io.circe.Json
import munit.CatsEffectSuite
import org.http4s.{Header, Method, Request, Response, Status}
import org.http4s.circe.CirceEntityDecoder.*
import org.http4s.implicits.*
import org.typelevel.ci.CIString
import org.typelevel.log4cats.slf4j.Slf4jLogger
import scala.concurrent.duration.*
import toolycity.{ApiGatewayConfig, ProbeSnapshot, RuntimeMetrics}

final class ApiFoundationSuite extends CatsEffectSuite:
  private val requestIdHeader = CIString("X-Request-Id")

  test("static and view database permits fit the public pool budget") {
    assertEquals(
      ApiFoundation.publicPoolConcurrency(4, ApiGatewayConfig.defaults),
      (1, 1)
    )
    assertEquals(
      ApiFoundation.publicPoolConcurrency(16, ApiGatewayConfig.defaults),
      (2, 4)
    )
    intercept[IllegalArgumentException] {
      ApiFoundation.publicPoolConcurrency(2, ApiGatewayConfig.defaults)
    }
  }

  test("interpreted v1 index returns a typed envelope and safe request ID") {
    ApiFoundation.resource(() => "generated-safe-001").use { routes =>
      val request = Request[IO](Method.GET, uri"/api/v1")
        .putHeaders(Header.Raw(requestIdHeader, "client_request-7"))

      routes.orNotFound.run(request).flatMap { response =>
        for
          body <- response.as[ApiEnvelope[ApiIndex]]
          responseRequestId = response.headers.headers
            .find(_.name == requestIdHeader)
            .map(_.value)
          _ = assertEquals(response.status, Status.Ok)
          _ = assertEquals(
            response.contentType.map(_.mediaType),
            Some(org.http4s.MediaType.application.json)
          )
          _ = assertEquals(responseRequestId, Some("client_request-7"))
          _ = assertEquals(body.requestId, "client_request-7")
          _ = assertEquals(body.data.apiVersion, "v1")
          _ = assertEquals(body.data.openApi, "/api/v1/openapi.json")
        yield ()
      }
    }
  }

  test("REST response metrics include first chunk and body stream completion") {
    for
      snapshot <- ProbeSnapshot.create(1.minute)
      metrics <- RuntimeMetrics.create(
        Slf4jLogger.getLoggerFromName[IO](
          "toolycity-api-response-metrics-test"
        ),
        snapshot
      )
      _ <- ApiRequestAdmission.resource(ApiGatewayConfig.defaults).use {
        admission =>
          val routes = ApiFoundation.routes(
            () => "api-body-metrics-test",
            ApiFoundation.openApiDocument(includeCatalog = false),
            None,
            admission,
            Some(metrics)
          )
          for
            response <- routes.orNotFound.run(
              Request[IO](Method.GET, uri"/api/v1")
            )
            body <- response.as[ApiEnvelope[ApiIndex]]
            rendered <- metrics.renderedMetrics
          yield {
            assertEquals(body.data.apiVersion, "v1")
            assert(
              rendered.contains(
                "toolycity_api_response_first_chunk_emission_seconds_count{endpoint=\"index\"} 1"
              )
            )
            assert(
              rendered.contains(
                "toolycity_api_response_body_stream_lifetime_seconds_count{endpoint=\"index\"} 1"
              )
            )
            assert(
              rendered.contains(
                "toolycity_api_response_body_emitted_bytes_total{endpoint=\"index\"} "
              )
            )
          }
      }
    yield ()
  }

  test(
    "invalid request IDs return a safe typed problem without echoing input"
  ) {
    ApiFoundation.resource(() => "generated-safe-002").use { routes =>
      val request = Request[IO](Method.GET, uri"/api/v1")
        .putHeaders(Header.Raw(requestIdHeader, "bad\r\nX-Injected: yes"))

      routes.orNotFound.run(request).flatMap { response =>
        response.as[ApiProblem].map { problem =>
          val responseRequestId = response.headers.headers
            .find(_.name == requestIdHeader)
            .map(_.value)
          assertEquals(response.status, Status.BadRequest)
          assertEquals(problem.code, ApiProblemKind.InvalidRequestId.code)
          assertEquals(problem.status, Status.BadRequest.code)
          assertEquals(problem.requestId, "generated-safe-002")
          assertEquals(responseRequestId, Some("generated-safe-002"))
          assert(!problem.message.contains("bad"))
        }
      }
    }
  }

  test("OpenAPI is generated from interpreted endpoints and is deterministic") {
    ApiFoundation.resource(() => "generated-safe-003").use { routes =>
      val request = Request[IO](Method.GET, uri"/api/v1/openapi.json")
      for
        first <- routes.orNotFound.run(request).flatMap(_.as[Json])
        second <- routes.orNotFound.run(request).flatMap(_.as[Json])
        pathObject = first.hcursor.downField("paths").focus.flatMap(_.asObject)
        _ = assertEquals(first.noSpaces, second.noSpaces)
        _ = assert(pathObject.exists(_.contains("/api/v1")))
        _ = assert(pathObject.exists(_.contains("/api/v1/openapi.json")))
        _ = assert(first.hcursor.downField("openapi").as[String].isRight)
      yield ()
    }
  }

  test("unknown v1 resources return a JSON 404 problem") {
    ApiFoundation.resource(() => "generated-safe-004").use { routes =>
      val request = Request[IO](Method.GET, uri"/api/v1/not-implemented")
        .putHeaders(Header.Raw(requestIdHeader, "client-404"))
      routes.orNotFound.run(request).flatMap { response =>
        response.as[ApiProblem].map { problem =>
          val responseRequestId = response.headers.headers
            .find(_.name == requestIdHeader)
            .map(_.value)
          assertEquals(response.status, Status.NotFound)
          assertEquals(problem.code, ApiProblemKind.NotFound.code)
          assertEquals(problem.requestId, "client-404")
          assertEquals(responseRequestId, Some(problem.requestId))
        }
      }
    }
  }

  test("unknown v1 resources replace malformed request IDs with a safe ID") {
    ApiFoundation.resource(() => "generated-safe-005").use { routes =>
      val request = Request[IO](Method.GET, uri"/api/v1/not-implemented")
        .putHeaders(Header.Raw(requestIdHeader, "bad\r\nX-Injected: yes"))
      routes.orNotFound.run(request).flatMap { response =>
        response.as[ApiProblem].map { problem =>
          val responseRequestId = response.headers.headers
            .find(_.name == requestIdHeader)
            .map(_.value)
          assertEquals(response.status, Status.BadRequest)
          assertEquals(problem.code, ApiProblemKind.InvalidRequestId.code)
          assertEquals(problem.requestId, "generated-safe-005")
          assertEquals(responseRequestId, Some(problem.requestId))
          assert(!problem.requestId.contains("bad"))
        }
      }
    }
  }

  test("shared problem mapping preserves the agreed HTTP semantics") {
    val statuses = ApiProblemKind.values.map(_.status).toList
    assertEquals(statuses.toSet, Set(400, 404, 409, 422, 429, 503))
  }

  test("all rate-limited responses carry Retry-After") {
    val limited = ApiFoundation.withRetryAfter(
      Response[IO](Status.TooManyRequests)
    )
    val successful = ApiFoundation.withRetryAfter(Response[IO](Status.Ok))

    assertEquals(
      limited.headers.headers
        .find(_.name == CIString("Retry-After"))
        .map(_.value),
      Some("1")
    )
    assertEquals(
      successful.headers.headers
        .find(_.name == CIString("Retry-After"))
        .map(_.value),
      None
    )
  }

  test("generated contract declares its response and error schemas") {
    ApiFoundation.resource(() => "generated-safe-007").use { routes =>
      routes.orNotFound
        .run(Request[IO](Method.GET, uri"/api/v1/openapi.json"))
        .flatMap(_.as[Json])
        .map { document =>
          val schemas = document.hcursor
            .downField("components")
            .downField("schemas")
            .focus
            .flatMap(_.asObject)
            .map(_.keys.toSet)
          assert(
            schemas.exists(
              Set("ApiEnvelope_A", "ApiIndex", "ApiProblem").subsetOf
            )
          )
        }
    }
  }
