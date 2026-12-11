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

import com.worxbend.kernel.Rfc3339
import com.worxbend.observability.Meters
import com.worxbend.observability.TelemetryConfig
import java.time.OffsetDateTime
import java.util.UUID

/** Every URL this application can produce, in one place.
  *
  * There is no `conf/routes` file (ADR §8.1), so there is no reverse router either. That is a deliberate trade: SIRD
  * keeps routing as ordinary, testable Scala, and the price is that nothing generates URLs for the templates. Paying it
  * with string interpolation scattered through Twirl would be the worst of both worlds — a typo in a link is invisible
  * until someone clicks it — so the builders live here, are the *only* sanctioned way to build a path, and are checked
  * against the routers by `UrlRoutingSuite`. If a builder and its route ever disagree, that suite fails at compile-test
  * time rather than in a browser.
  *
  * Paths only. Query strings are composed by [[Query]] and appended by [[events]], [[overview]], [[live]] and
  * [[event]], because a permalink is data the user can edit (ADR §6.3) and must not be assembled by concatenation at
  * each call site.
  */
object Urls:

  /** The overview. The landing page is a page, not a redirect: "what is this system doing right now" is a different
    * question from "find me these events", and a redirect to the search would answer the second when the user asked the
    * first.
    */
  val Root: String = "/"

  val Events: String = "/events"

  /** The live tail's Server-Sent Events stream.
    *
    * A top-level path and **not** `/events/stream`, which would read better and be a latent bug: `Paths.Event` matches
    * `/events/{anything}`, so the stream would only work while its `case` happened to be listed before the detail
    * route. Nothing about that ordering is visible at either site, and getting it wrong turns the tail into a 400 that
    * says "'stream' is not an event id". A path that cannot collide costs one line and removes the hazard.
    */
  val Live: String = "/live"

  val Metrics: String = Meters.MetricsPath

  val HealthLive: String = s"${Meters.HealthPath}/live"

  val HealthReady: String = s"${Meters.HealthPath}/ready"

  val AssetsPrefix: String = "/assets"

  /** The query parameter carrying an event's `occurred_at`.
    *
    * The detail route is `/events/{event_uid}?at={rfc3339}` and not `/events/{at}/{uid}`, because `occurred_at` is a
    * partition key that has to be handed to the repository verbatim and RFC 3339 is full of characters (`:`, `+`) that
    * a path segment has to percent-encode and every intermediary is then free to re-normalise. As a query parameter it
    * survives proxies, `curl`, and a user editing the link.
    */
  val AtParam: String = "at"

  /** The list page, with an already-rendered query string (no leading `?`). */
  def events(query: String): String = if query.isEmpty then Events else s"$Events?$query"

  /** The overview, with an already-rendered query string (no leading `?`). */
  def overview(query: String): String = if query.isEmpty then Root else s"$Root?$query"

  /** The live-tail stream for a filter, with an already-rendered query string (no leading `?`). */
  def live(query: String): String = if query.isEmpty then Live else s"$Live?$query"

  /** The detail page for one event, **carrying the search it was opened from**.
    *
    * Takes the two halves of the primary key rather than a repository type: this object is presentation, and letting a
    * `EventRef` in here would put a persistence type on the path from a Twirl template to the router.
    *
    * `search` is an already-rendered list query string, and it rides along verbatim so the detail page can hand it
    * straight back as "Back to results" — the detail request's own query string, minus [[AtParam]], *is* the list URL.
    * Without it that reconstruction would produce the bare `/events`, and an operator triaging a filtered feed would
    * lose their filter on every event they opened. It is a required argument rather than a defaulted one because a
    * default would let a caller drop it without noticing.
    *
    * `at` is rendered first so it survives a hand-truncated link: it is half of a partitioned primary key and the page
    * cannot be served without it, whereas losing the tail of the search only widens the list behind the back button.
    */
  def event(occurredAt: OffsetDateTime, eventUid: UUID, search: String): String =
    val at = Query.render(Vector(AtParam -> Rfc3339.render(occurredAt)))
    if search.isEmpty then s"$Events/$eventUid?$at" else s"$Events/$eventUid?$at&$search"

  /** A static asset, cache-busted by the build version.
    *
    * `?v=` rather than a content hash in the filename: ADR §8.3 rejects `sbt-digest_sbt2_3` (a milestone artifact) and
    * a version query is enough for an application whose assets change only with a deployment.
    */
  def asset(path: String): String =
    s"$AssetsPrefix/${path.stripPrefix("/")}?${Query.render(Vector("v" -> BuildVersion.value))}"

/** The version stamped onto asset URLs.
  *
  * Read from the jar manifest so it is the real artifact version in a packaged run; without a manifest,
  * `SERVICE_VERSION` if set, else a constant — in a `sbt run` or a test, where cache-busting is meaningless anyway.
  */
object BuildVersion:

  private val Development: String = "dev"

  val value: String =
    Option(getClass.getPackage)
      .flatMap(pkg => Option(pkg.getImplementationVersion))
      .orElse(sys.env.get(TelemetryConfig.VersionEnv))
      .getOrElse(Development)
