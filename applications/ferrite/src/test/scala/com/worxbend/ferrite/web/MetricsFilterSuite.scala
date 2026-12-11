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

package com.worxbend.ferrite.web

import com.worxbend.ferrite.Fixtures
import com.worxbend.ferrite.TelemetryFixture
import com.worxbend.observability.Meters
import com.worxbend.observability.Telemetry
import munit.FunSuite
import org.apache.pekko.stream.Materializer
import play.api.http.Status
import play.api.libs.streams.Accumulator
import play.api.mvc.EssentialAction
import play.api.mvc.Result
import play.api.mvc.Results
import play.api.test.FakeRequest
import play.api.test.Helpers
import play.api.test.Helpers.defaultAwaitTimeout
import play.api.test.Helpers.status
import play.api.test.Helpers.writeableOf_AnyContentAsEmpty
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*

/** The filter's two decisions: whether a request is timed at all, and which tags the timing carries (ADR §7.1).
  *
  * [[RouteTemplateSuite]] pins the mapping; this pins that the filter applies it — a filter that timed the raw path,
  * or timed the health probes, would pass that suite and still fork or inflate `http.server.requests`.
  */
final class MetricsFilterSuite extends FunSuite, TelemetryFixture:

  private given Materializer = Materializer(Fixtures.system)

  private def run(telemetry: Telemetry, result: Result, url: String): Future[Result] =
    val next = EssentialAction(_ => Accumulator.done(result))
    val filtered = MetricsFilter(telemetry)(using ExecutionContext.parasitic)(next)
    Helpers.call(filtered, FakeRequest("GET", url))

  withTelemetry.test("a page request is timed under its route template, status and outcome"): telemetry =>
    val url = Urls.event(Fixtures.Now, Fixtures.FirstUid, "v=1")
    assertEquals(status(run(telemetry, Results.NotFound, url)), Status.NOT_FOUND)
    val timers = telemetry.registry.find(Meters.HttpServerRequests).timers().asScala.toList
    assertEquals(timers.size, 1)
    val timer = timers.head
    assertEquals(timer.getId.getTag(Meters.TagKeys.Method), "GET")
    assertEquals(timer.getId.getTag(Meters.TagKeys.Uri), s"${Urls.Events}/{eventUid}")
    assertEquals(timer.getId.getTag(Meters.TagKeys.Status), "404")
    assertEquals(timer.getId.getTag(Meters.TagKeys.Outcome), Meters.HttpOutcomes.ClientError)
    assertEquals(timer.count(), 1L)

  withTelemetry.test("a health probe passes through untimed"): telemetry =>
    assertEquals(status(run(telemetry, Results.Ok, Urls.HealthReady)), Status.OK)
    assert(telemetry.registry.find(Meters.HttpServerRequests).timers().isEmpty)
