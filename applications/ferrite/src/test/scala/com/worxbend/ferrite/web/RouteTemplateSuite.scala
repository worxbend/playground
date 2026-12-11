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
import com.worxbend.observability.Meters
import munit.FunSuite
import play.api.test.FakeRequest

/** The `uri` tag of `http.server.requests` is bounded by [[RouteTemplate]] and nothing else (ADR §7.1).
  *
  * A raw path leaking through here is one Prometheus series per permalink, so each case pins the template a real URL
  * collapses to — built with [[Urls]], the same builders the templates link with.
  */
final class RouteTemplateSuite extends FunSuite:

  private def templateOf(url: String): String = RouteTemplate.of(FakeRequest("GET", url))

  private def uninstrumented(url: String): Boolean = RouteTemplate.uninstrumented(FakeRequest("GET", url))

  test("each fixed page is its own template, whatever query it carries"):
    assertEquals(templateOf(Urls.Root), Urls.Root)
    assertEquals(templateOf(Urls.overview("range=7d")), Urls.Root)
    assertEquals(templateOf(Urls.events("v=1&device=kitchen-1")), Urls.Events)
    assertEquals(templateOf(Urls.live("v=1&device=kitchen-1")), Urls.Live)

  test("every event detail URL collapses to one template, not one series per event"):
    val url = Urls.event(Fixtures.Now, Fixtures.FirstUid, "v=1")
    assertEquals(templateOf(url), s"${Urls.Events}/{eventUid}")

  test("every asset collapses to one template"):
    assertEquals(templateOf(Urls.asset("css/app.css")), s"${Urls.AssetsPrefix}/*file")
    assertEquals(templateOf(Urls.asset("lib/htmx.org/dist/htmx.min.js")), s"${Urls.AssetsPrefix}/*file")

  test("an unknown path degrades to other instead of leaking itself into the tag"):
    assertEquals(templateOf("/nope/0f9c1e8a?q=secret"), RouteTemplate.Other)
    assertEquals(templateOf("/eventsx"), RouteTemplate.Other)

  test("the scrape endpoint and the whole health subtree are not timed"):
    assert(uninstrumented(Meters.MetricsPath))
    assert(uninstrumented(Meters.HealthPath))
    assert(uninstrumented(Urls.HealthLive))
    assert(uninstrumented(Urls.HealthReady))

  test("exclusion is by path segment, so a lookalike path and the pages are still timed"):
    assert(!uninstrumented("/healthy"))
    assert(!uninstrumented("/metricsx"))
    assert(!uninstrumented(Urls.Events))
    assert(!uninstrumented(Urls.Root))
