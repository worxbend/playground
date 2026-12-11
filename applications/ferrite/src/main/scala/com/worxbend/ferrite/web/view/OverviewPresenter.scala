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

package com.worxbend.ferrite.web.view

import com.worxbend.ferrite.overview.Overview
import com.worxbend.ferrite.overview.OverviewRange
import com.worxbend.ferrite.overview.OverviewService
import com.worxbend.ferrite.search.SearchQuery
import com.worxbend.ferrite.search.TimeWindow
import com.worxbend.ferrite.web.Query
import com.worxbend.ferrite.web.Urls
import com.worxbend.kernel.Rfc3339
import com.worxbend.persistence.repository.RollupDimension
import com.worxbend.persistence.repository.RollupSlice
import com.worxbend.persistence.repository.VolumePoint
import java.time.OffsetDateTime
import java.util.Locale
import scala.concurrent.duration.FiniteDuration

/** [[Overview]] in, [[OverviewPage]] out. Pure, total, and the only place the two meet.
  *
  * **Every element on the overview is a way into `/events`.** That is the design constraint this object exists to
  * enforce: a dashboard whose panels are dead ends makes an operator retype what they just read into a search box, and
  * a number retyped is a number mistyped. So each link is built here, through [[SearchQuery]] and [[Query]] — never by
  * concatenating a query string at a call site, because the permalink grammar is versioned and the version has to be
  * re-stamped on anything the UI emits.
  *
  * Every link also carries the *window* the number was computed over. Clicking "1,204 events" and landing on a search
  * over a different period would show a different number, and the user would be right to conclude the dashboard is
  * wrong.
  */
object OverviewPresenter:

  /** The stylesheet class carrying a meter's width, on [[Format.quantisedPercent]]'s steps. Prefixed `bar-w-` so it
    * cannot collide with a Tailwind width utility.
    */
  private def widthClass(percent: Int): String = s"bar-w-${Format.quantisedPercent(percent)}"

  /** The breakdown panels and their headings, in render order. */
  private val PanelHeadings: Vector[(RollupDimension, String)] = Vector(
    RollupDimension.Source -> "Busiest sources",
    RollupDimension.Type -> "Event types",
    RollupDimension.Severity -> "Severity mix"
  )

  /** A range label as it reads mid-sentence: "in the last 24 hours". */
  private def rangePhrase(range: OverviewRange): String = range.label.toLowerCase(Locale.ROOT)

  def page(overview: Overview, now: OffsetDateTime): OverviewPage =
    val base = windowQuery(overview.window)
    val alerts = alertQuery(base)
    OverviewPage(
      ranges = ranges(overview.range),
      fromLabel = Format.absolute(overview.window.from),
      untilLabel = Format.absolute(overview.window.until),
      tiles = tiles(overview, base, alerts),
      volume = volume(overview.volume, overview.range.step.width, overview.window, base),
      panels = PanelHeadings.map((dimension, heading) =>
        panel(dimension, heading, overview.breakdown(dimension), overview.totals.events, base)
      ),
      alerts = overview.alerts.map(Presenter.row(_, now, alerts)),
      alertsUrl = Urls.events(alerts.permalink),
      alertsNote =
        if overview.alerts.nonEmpty then ""
        else s"Nothing at $severityLabel or above in the last ${rangePhrase(overview.range)}.",
      freshness = freshness(overview.freshness),
      stale = overview.freshness.isEmpty,
      searchUrl = Urls.events(base.permalink)
    )

  /** The three range links, each preserving nothing but the range — there is no other state on this page. */
  def ranges(selected: OverviewRange): Vector[RangeOption] =
    OverviewRange.values.toVector.map { range =>
      RangeOption(
        key = range.key,
        label = range.label,
        url = Urls.overview(Query.render(Vector(OverviewRange.Key -> range.key))),
        selected = range == selected
      )
    }

  /** The headline numbers.
    *
    * Three, not six. Every tile is a claim an operator has to hold in their head while reading the panels below, and
    * the fourth one is where a dashboard starts being scenery.
    */
  def tiles(overview: Overview, base: SearchQuery, alerts: SearchQuery): Vector[Tile] =
    val events = overview.totals.events
    val errors = overview.totals.errors
    val peak = overview.volume.maxByOption(_.events)
    Vector(
      Tile(
        label = "Events",
        value = Format.count(events),
        detail = s"in the last ${rangePhrase(overview.range)}",
        url = Urls.events(base.permalink),
        tone = ""
      ),
      Tile(
        label = "Errors",
        value = Format.count(errors),
        // The share is the reading, not the count: "412" means nothing without the denominator, and an operator
        // comparing two days is comparing rates whether or not the page helps them.
        detail = s"${percent(errors, events)} of traffic at $severityLabel or above",
        url = Urls.events(alerts.permalink),
        tone = if errors > 0 then Presenter.tone(OverviewService.AlertLevel) else ""
      ),
      peak.fold(
        Tile("Busiest bucket", Format.Absent, "no events in this window", Urls.events(base.permalink), "")
      ) { point =>
        Tile(
          label = "Busiest bucket",
          value = Format.count(point.events),
          detail = s"beginning ${Format.bucket(point.bucket)}",
          url = Presenter.bucketLink(base, point.bucket, overview.range.step.width),
          tone = ""
        )
      }
    )

  /** The volume chart, as the same [[Histogram]] model the search page's timeline uses.
    *
    * Sharing the model is what keeps the two charts legible as the same object: identical bar heights, identical
    * quantisation, identical "empty window" wording. What is *not* shared is the template — the search timeline drives
    * an htmx swap of `#results`, which does not exist on this page, and pointing `hx-target` at a missing element is a
    * click that silently does nothing.
    */
  private def volume(
    points: Vector[VolumePoint],
    width: FiniteDuration,
    window: TimeWindow,
    base: SearchQuery
  ): Histogram =
    // The rollup computed `errors` in the same pass as `events`, so the two describe the same rows. A second query
    // would be a comparison between two populations, which is what makes "3 % of traffic is errors" a lie.
    val chartPoints = points.map(p => Presenter.ChartPoint(p.bucket, p.events, Some(p.errors)))
    Presenter.chart(chartPoints, width, window, base)

  /** One breakdown panel.
    *
    * Shares are computed against the window total rather than against the largest row, unlike the histogram. The
    * question a leaderboard answers is "how much of the traffic is this", and scaling to the leader would make the
    * busiest source a full bar on every system, whether it is 90 % of traffic or 9 %.
    */
  def panel(
    dimension: RollupDimension,
    heading: String,
    slices: Vector[RollupSlice],
    total: Long,
    base: SearchQuery
  ): Panel =
    Panel(
      key = dimension.filterKey,
      heading = heading,
      note = "Nothing in this window.",
      rows = slices.map { slice =>
        val share = Format.visiblePercent(slice.events, total)
        MeterRow(
          label = slice.value,
          count = Format.count(slice.events),
          errorCount = if slice.errors > 0 then Format.count(slice.errors) else "",
          share = share,
          shareClass = widthClass(share),
          url = link(dimension, slice.value, base).map(Urls.events),
          tone = dimension match
            case RollupDimension.Severity                      => Presenter.tone(Some(slice.value))
            case RollupDimension.Type | RollupDimension.Source => ""
        )
      }
    )

  /** The search one breakdown row stands for, or `None` when the grammar cannot express it.
    *
    * Severity is the case that forces the `Option`: the filter grammar has only `SeverityAtLeast` (ADR §6.1), so the
    * rollup's own `'none'` placeholder for events that carried no severity has no expressible search. The guard is
    * [[com.worxbend.ferrite.search.SearchQuery.severityAtLeast]] and not a local `Severity.parse`, because the search
    * facet panel needs the same one, and a second copy is one that can be left out or drift.
    */
  def link(dimension: RollupDimension, value: String, base: SearchQuery): Option[String] = dimension match
    case RollupDimension.Severity                      => base.severityAtLeast(value)
    case RollupDimension.Type | RollupDimension.Source =>
      Option.when(value.nonEmpty)(base.toggled(dimension.filterKey, value))

  /** The window every link on the page carries.
    *
    * Built as a `SearchQuery` and not as a string: `SearchQuery.link` re-stamps the grammar version on anything
    * non-empty and refuses to carry a cursor over, and both of those are invariants no call site should be trusted to
    * remember.
    */
  private def windowQuery(window: TimeWindow): SearchQuery =
    SearchQuery.lenient(
      Query.render(
        Vector(
          SearchQuery.FromKey -> Rfc3339.render(window.from),
          SearchQuery.UntilKey -> Rfc3339.render(window.until)
        )
      )
    )

  /** The page window narrowed to "at least an alert", which the errors tile, the alert feed's link and the rows in that
    * feed all stand for. One value, so the three cannot describe different searches.
    */
  def alertQuery(base: SearchQuery): SearchQuery =
    SearchQuery.lenient(base.withSeverity(OverviewService.AlertLevel))

  /** Whole percent. A positive share that rounds to zero stays visible as `<1%`. */
  private def percent(part: Long, whole: Long): String =
    if whole <= 0L then "0%"
    else
      val rounded = math.round(part.toDouble / whole.toDouble * 100.0)
      if part > 0L && rounded == 0L then "<1%" else s"$rounded%"

  /** What the alert tile and the alert feed mean by "error or above", spelled once so the tile, the feed's link and the
    * query that produced the rows cannot disagree.
    */
  private val severityLabel: String = OverviewService.AlertLevel.label

  /** The staleness sentence.
    *
    * Two cases, and the distinction between them is the useful part. An empty rollup is an operational fact — the
    * refresh job is not running — and can be stated as one. A rollup whose newest bucket is old is *ambiguous*: on a
    * quiet system that is simply correct. So the second case reports the time and names the metric that tells the two
    * apart, rather than guessing on the operator's behalf.
    */
  def freshness(newest: Option[OffsetDateTime]): String = newest match
    case None =>
      "The hourly rollup holds no rows, so every count here is zero regardless of what has been ingested. " +
        "Nothing refreshes a materialized view on its own: check cobalt's maintenance schedule."
    case Some(bucket) =>
      s"Counts come from the hourly rollup, current to ${Format.bucket(bucket)}. It is refreshed on a schedule, so " +
        "the newest few minutes are in search and in the live tail but not here. If that time is far behind the " +
        """clock, maintenance_job_duration_seconds{job="rollup-refresh"} says whether the job stopped or the """ +
        "system is simply quiet."
