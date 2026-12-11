/*
 * Copyright (c) 2020 Worxbend
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of
 * the Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER
 * IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
 * CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

package com.worxbend.wolfram

import com.worxbend.observability.AuthMetrics
import com.worxbend.observability.Meters
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.nio.charset.StandardCharsets.UTF_8
import munit.FunSuite
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.DurationInt
import scala.util.Try
import sttp.client3.*
import sttp.client3.testing.SttpBackendStub
import sttp.model.StatusCode
import sttp.tapir.server.stub.TapirStubInterpreter

/** `http.server.requests`, the one meter family that must be identical in all three services.
  *
  * The assertions are on the *tags*, because that is what a shared dashboard joins on: a wolfram panel grouping by
  * `uri` and a ferrite panel grouping by `path` is two dashboards, not one.
  */
final class HttpMetricsSuite extends FunSuite:

  test("the uri tag is the route template, never a raw path — the cardinality rule of ADR §7.1"):
    assertEquals(HttpMetrics.route(Endpoints.createEvent), "/v1/events")
    // The colon is part of the template and must survive into the tag: a custom method that reported the same `uri`
    // as its collection would merge two operations' latency into one series.
    assertEquals(HttpMetrics.route(Endpoints.batchCreateEvents), "/v1/events:batchCreate")
    assertEquals(HttpMetrics.route(Endpoints.validateEvent), "/v1/events:validate")

  test("the status tag is the status served"):
    val registry = SimpleMeterRegistry()
    val response = createEvent(registry, Fixtures.StubPublisher(), "{ not json")
    assertEquals(response.map(_.code).toOption, Some(StatusCode.BadRequest))
    assertEquals(requests(registry, "400"), 1L)

  test("server logic that throws is timed as a 500, not dropped from the family"):
    val registry = SimpleMeterRegistry()
    val bug = Fixtures.StubPublisher(_ => throw IllegalStateException("publisher bug"))
    val _ = createEvent(registry, bug, Fixtures.structuredBody())
    assertEquals(requests(registry, "500"), 1L)

  private given ExecutionContext = ExecutionContext.parasitic

  /** One authenticated `POST /v1/events` through the real routes with only [[HttpMetrics.interceptor]] installed, so an
    * exception reaches the interceptor's `onException` instead of being turned into a response by a handler first.
    */
  private def createEvent(
    registry: MeterRegistry,
    publisher: EventPublisher,
    body: String
  ): Try[Response[Either[String, String]]] =
    val service = IngestionService(
      publisher,
      TimeClamp.from(Fixtures.ingest),
      Fixtures.ingest,
      IngestMetrics(registry),
      () => Fixtures.now
    )
    val backend = TapirStubInterpreter(List(HttpMetrics.interceptor(registry)), SttpBackendStub.asynchronousFuture)
      .whenServerEndpointsRunLogic(IngestApi(service, Tokens.verifier(), AuthMetrics(registry, "wolfram")).routes)
      .backend()
    val request = (Fixtures.structuredHeaders ++ Tokens.bearerHeader)
      .foldLeft(basicRequest.post(uri"http://wolfram.test/v1/events"))((req, header) =>
        req.header(header._1, header._2, true)
      )
      .body(body.getBytes(UTF_8))
    Try(Await.result(request.send(backend), 5.seconds))

  /** `http.server.requests` count for `POST /v1/events` with one status; zero when the timer was never created. */
  private def requests(registry: MeterRegistry, status: String): Long =
    Option(
      registry
        .find(Meters.HttpServerRequests)
        .tag(Meters.TagKeys.Method, "POST")
        .tag(Meters.TagKeys.Uri, "/v1/events")
        .tag(Meters.TagKeys.Status, status)
        .timer()
    ).fold(0L)(_.count())
