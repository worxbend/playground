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

package com.worxbend.observability

import io.micrometer.core.instrument.simple.SimpleMeterRegistry

/** The four tags a cross-service dashboard joins `http.server.requests` on, pinned to their exact values. */
final class HttpServerMetricsSuite extends munit.FunSuite:

  test("one recorded request carries method, uri, status and outcome under the shared meter name"):
    val registry = SimpleMeterRegistry()
    HttpServerMetrics.record(registry, "GET", "/events/{eventUid}", 404, 2_000_000L)
    val timer = registry
      .find(Meters.HttpServerRequests)
      .tag(Meters.TagKeys.Method, "GET")
      .tag(Meters.TagKeys.Uri, "/events/{eventUid}")
      .tag(Meters.TagKeys.Status, "404")
      .tag(Meters.TagKeys.Outcome, Meters.HttpOutcomes.ClientError)
      .timer()
    assert(timer != null, registry.getMeters.toString)
    assertEquals(timer.getId.getTags.size, 4)
    assertEquals(timer.count(), 1L)
