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

package com.worxbend.ferrite.controllers

import com.worxbend.ferrite.Fixtures
import com.worxbend.ferrite.wiring.Readiness
import com.worxbend.observability.Telemetry
import munit.FunSuite
import play.api.http.HeaderNames
import play.api.http.Status
import play.api.libs.json.Json
import play.api.mvc.Result
import play.api.test.FakeRequest
import play.api.test.Helpers
import play.api.test.Helpers.contentAsJson
import play.api.test.Helpers.defaultAwaitTimeout
import play.api.test.Helpers.header
import play.api.test.Helpers.status
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future

/** The probes report a state; they never fail with one.
  *
  * Readiness has four outcomes an orchestrator must tell apart only by status — ready, a pool with no usable
  * connection, a check that failed with a reason, and one that failed without a message. Only the first is ever seen by
  * the integration suite, so the three "not ready" arms are pinned here against a stub [[Readiness]].
  */
final class OpsControllerSuite extends FunSuite:

  private val withTelemetry = FunFixture[Telemetry](_ => Fixtures.telemetry(), _.close())

  private def controller(telemetry: Telemetry, check: => Future[Boolean]): OpsController =
    val readiness: Readiness = () => check
    OpsController(Helpers.stubControllerComponents(), telemetry, readiness)(using ExecutionContext.parasitic)

  private def ready(telemetry: Telemetry, check: => Future[Boolean]): Future[Result] =
    controller(telemetry, check).ready(FakeRequest())

  withTelemetry.test("a usable pool is ready, and the answer is never cached"): telemetry =>
    val result = ready(telemetry, Future.successful(true))
    assertEquals(status(result), Status.OK)
    assertEquals(contentAsJson(result), Json.obj("status" -> "UP"))
    assertEquals(header(HeaderNames.CACHE_CONTROL, result), Some("no-store"))

  withTelemetry.test("a pool with no usable connection is not ready"): telemetry =>
    val result = ready(telemetry, Future.successful(false))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assertEquals(
      contentAsJson(result),
      Json.obj("status" -> "DOWN", "detail" -> "the read pool has no usable connection")
    )

  withTelemetry.test("a check that fails is not ready rather than a 500, and says why"): telemetry =>
    val result = ready(telemetry, Future.failed(java.sql.SQLException("connection refused")))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assertEquals(contentAsJson(result), Json.obj("status" -> "DOWN", "detail" -> "connection refused"))

  withTelemetry.test("a failure without a message is named by its class"): telemetry =>
    val result = ready(telemetry, Future.failed(RuntimeException()))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assertEquals(contentAsJson(result), Json.obj("status" -> "DOWN", "detail" -> "java.lang.RuntimeException"))

  withTelemetry.test("liveness is up without consulting readiness"): telemetry =>
    val result = controller(telemetry, Future.failed(IllegalStateException("not consulted"))).live(FakeRequest())
    assertEquals(status(result), Status.OK)
    assertEquals(contentAsJson(result), Json.obj("status" -> "UP"))
    assertEquals(header(HeaderNames.CACHE_CONTROL, result), Some("no-store"))

  withTelemetry.test("metrics is served with the registry's own content type"): telemetry =>
    val result = controller(telemetry, Future.successful(true)).metrics(FakeRequest())
    assertEquals(status(result), Status.OK)
    assertEquals(Await.result(result, defaultAwaitTimeout.duration).body.contentType, Some(Telemetry.ContentType))
