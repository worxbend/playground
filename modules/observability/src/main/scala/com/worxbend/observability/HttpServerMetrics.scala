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

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import java.util.concurrent.TimeUnit

/** `http.server.requests`, recorded the same way by every service that times HTTP.
  *
  * **Here, and not in each service's own filter or interceptor.** wolfram and ferrite time requests on two different
  * stacks, and one Grafana dashboard joins the family across both (ADR §7.1). That join holds only while both emit the
  * same four tags spelled the same way, so the tag set is decided once, in this module. Callers own the two decisions
  * that depend on their stack: where the clock starts and stops, and how a request maps to a bounded route template.
  */
object HttpServerMetrics:

  /** Records one completed request. `uri` must already be a route template, never a raw path — `Telemetry`'s cap on
    * this tag is a backstop, not the bound.
    */
  def record(registry: MeterRegistry, method: String, uri: String, status: Int, nanos: Long): Unit =
    registry
      .timer(
        Meters.HttpServerRequests,
        Tags.of(
          Meters.TagKeys.Method,
          method,
          Meters.TagKeys.Uri,
          uri,
          Meters.TagKeys.Status,
          status.toString,
          Meters.TagKeys.Outcome,
          Meters.HttpOutcomes.of(status)
        )
      )
      .record(nanos, TimeUnit.NANOSECONDS)
