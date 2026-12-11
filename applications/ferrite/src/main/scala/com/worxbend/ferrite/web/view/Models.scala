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

import io.circe.Json
import java.time.OffsetDateTime

/** The view model: flat records whose template-facing fields are display-ready (ADR §8.4).
  *
  * Templates never see a domain entity, a repository row or a `Filter`. That is not ceremony — Twirl templates are the
  * one place in this build where the compiler's help is thinnest, and every piece of logic that leaks into them
  * (formatting a timestamp, deciding a colour, building a URL) becomes untestable and duplicated across the fragment
  * and the page that wraps it. Every decision is made in [[Presenter]], asserted by unit tests, and arrives here as a
  * `String` the template only has to place. The typed exceptions — [[Bar]]'s `start`, `count` and `errors` — exist only
  * to feed [[Histogram.series]], the JSON island that derives its own bucket width; no template reads them.
  *
  * The corollary: **no field in this package may contain markup**. Twirl escapes everything by default and nothing in
  * these templates uses `@Html` on a value derived from user input or from the database. A field that needed markup
  * would be a decision made in the wrong layer.
  */
object ViewModels

/** One row of the results table.
  *
  * `occurredAt` is the machine-readable RFC 3339 form for `<time datetime>`, `occurredAtLabel` the human one and
  * `relative` the "3 minutes ago" text. All three are rendered: the relative form is what a person scanning a feed
  * actually reads, and the absolute form is what they need the moment they are comparing against another system's log.
  *
  * @param severityTone
  *   a stable token (`debug`, `info`, …, `unknown`) the stylesheet keys colour off. A CSS class, not a colour: the
  *   template must not know what red means.
  */
final case class EventRow(
  detailUrl: String,
  occurredAt: String,
  occurredAtLabel: String,
  relative: String,
  eventUid: String,
  ceId: String,
  source: String,
  eventType: String,
  subject: String,
  device: String,
  room: String,
  person: String,
  severity: String,
  severityTone: String,
  metric: String
)

/** One bar of the timeline strip.
  *
  * The height is computed server-side against the tallest bar and handed to the template as `heightClass`, so the
  * template contains no arithmetic, and `url` narrows the search to this bucket — the histogram is a control, not a
  * decoration.
  *
  * `heightClass` exists because the height cannot be an inline `style` attribute: the Content-Security-Policy in
  * `application.conf` deliberately omits `'unsafe-inline'` from `style-src`, and a per-bar inline style is exactly what
  * that directive blocks. Quantising to twenty-one stylesheet classes costs a few percent of visual precision and buys
  * a policy with no inline-style hole in it — for a chart whose job is to show *shape*, that is the right side of the
  * trade.
  */
final case class Bar(
  start: OffsetDateTime,
  startLabel: String,
  count: Long,
  countLabel: String,
  heightClass: String,
  url: String,
  /** Events at error severity or above in this bucket, where the source knows.
    *
    * `Option` and not `0`, because "no errors" and "this series does not carry errors" are different claims and only
    * one of them belongs on a chart. The search histogram counts rows matching an arbitrary filter and has no error
    * split; the overview reads a rollup that does. Drawing a flat zero line for the first would assert something the
    * query never measured.
    */
  errors: Option[Long] = None
)

/** The timeline strip above the results.
  *
  * @param empty
  *   true when every bucket is zero. Rendered as an explicit "no events in this window" strip rather than 90 invisible
  *   bars, which read as a broken chart.
  */
final case class Histogram(
  bars: Vector[Bar],
  widthLabel: String,
  fromLabel: String,
  untilLabel: String,
  peakLabel: String,
  empty: Boolean
):

  /** [[series]] rendered for embedding in a `<script type="application/json">` element.
    *
    * **`<`, `>` and `&` are escaped as `\u003c`, `\u003e` and `\u0026`, and that is a security fix, not tidiness.** The
    * island carries the per-bucket drill-down URLs, and those are built from the *user's own filter values* — so a
    * filter containing the literal text `</script>` would terminate the element early and everything after it would be
    * parsed as markup. That is stored XSS through a chart.
    *
    * circe does not escape those characters, because they need no escaping in JSON; an HTML parser disagrees. The three
    * `\uXXXX` forms are valid JSON that decodes to exactly the same string, so `JSON.parse` on the other side is
    * unaffected and the element can no longer be closed from inside it. `TemplateSuite` asserts a hostile value
    * survives the round trip without emitting a `<`.
    */
  def seriesJson: String =
    series.noSpaces.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")

  /** The same series as data, for the canvas chart that progressively enhances the bars.
    *
    * **A JSON island rather than attributes on each bar.** The Content-Security-Policy has no `'unsafe-inline'` in
    * `script-src`, so the data cannot be a `<script>` literal; it goes in a `<script type="application/json">`, which
    * is inert data and not script, and the CSP does not govern it. Reading ninety `data-` attributes back out of the
    * DOM would work too and would make the parse cost linear in the number of bars for no benefit.
    *
    * `[timestamps, counts]` is uPlot's own column-major shape, so the client hands it straight to the constructor
    * without a transform — and a transform is where a chart quietly starts disagreeing with the table beside it.
    */
  def series: Json =
    val seconds = bars.map(bar => Json.fromLong(bar.start.toEpochSecond))
    val counts = bars.map(bar => Json.fromLong(bar.count))
    // The error overlay, present only when every bucket carries one. A partially populated series would draw a line
    // that dips to nothing where the data is merely absent, which is the most misleading thing a chart can do.
    val errors =
      Option.when(bars.nonEmpty && bars.forall(_.errors.isDefined))(bars.flatMap(_.errors).map(Json.fromLong))
    Json.obj(
      "t" -> Json.arr(seconds*),
      "v" -> Json.arr(counts*),
      "e" -> errors.fold(Json.Null)(values => Json.arr(values*)),
      // Where a click on bucket *i* should go. The canvas is a control, not a picture: drilling into a spike is one
      // click, and it lands on the same shareable URL the fallback bar links to.
      "u" -> Json.arr(bars.map(bar => Json.fromString(bar.url))*),
      // The bucket width, so the chart sizes every bar alike — the last bucket has no successor to measure against.
      // Taken from the spacing of the first two starts, which is the width because the repositories emit a gap-free
      // generate_series skeleton; 0 for fewer than two buckets, which app.js answers with a fixed fallback.
      "widthSeconds" -> Json.fromLong(
        if bars.sizeIs >= 2 then bars(1).start.toEpochSecond - bars.head.start.toEpochSecond else 0L
      )
    )

/** One selectable value within a facet. `count` is pre-formatted because it may be an approximation ("1,024" or the
  * capped form), and deciding which belongs to [[Presenter]].
  *
  * `url` is optional for the same reason [[MeterRow.url]] is, and it is the same case: `events.severity` is a
  * producer-supplied string, so a device emitting `"severity": "low"` puts a `low` entry in this panel that the filter
  * grammar has no `SeverityAtLeast` for. A row that cannot be turned into a search is rendered as text rather than as a
  * link that 400s.
  */
final case class FacetEntry(label: String, count: String, selected: Boolean, url: Option[String])

/** One facet dimension. `key` is the permalink parameter name (`type`, `device`, …) so the panel and the URL agree. */
final case class Facet(key: String, label: String, entries: Vector[FacetEntry])

/** An active filter, rendered as a dismissible chip above the results. */
final case class Chip(label: String, value: String, removeUrl: String)

/** A parameter the permalink codec rejected, positioned on the input that caused it. */
final case class Problem(parameter: String, message: String)

/** One entry of the severity dropdown, already resolved against the current search.
  *
  * Built in [[Presenter]] and not compared in the template, because "is this option the selected one" is a question
  * about the filter grammar: `warning`, `err` and `emerg` are all accepted by `Severity.parse` and all generated by the
  * facet panel, and a template matching on the canonical label alone reported an applied filter as "Any" — after which
  * the next submit sent `severity=` and cleared it.
  */
final case class SeverityOption(value: String, label: String, selected: Boolean)

/** The filter bar.
  *
  * The text fields are the raw strings from the query string, *not* values re-rendered from the parsed AST: a user who
  * typed `frm=yesterday` must see what they typed next to the error, and an AST cannot hold a value that failed
  * validation.
  *
  * `hidden` is **everything else in the search**, not merely the filter parameters with no input: a control the bar
  * cannot show still has to survive a submit, or a user on `?sort=oldest&limit=200` who types one character is flipped
  * back to newest-first and 50 rows with nothing to tell them so. It is
  * [[com.worxbend.ferrite.search.SearchQuery.fields]] minus the keys rendered above, which is what makes "the form
  * submits the search it is showing" true by construction rather than by review.
  */
final case class FilterBar(
  action: String,
  version: String,
  text: String,
  from: String,
  until: String,
  severities: Vector[SeverityOption],
  hidden: Vector[(String, String)],
  chips: Vector[Chip],
  /** The payload and extension predicates (`data.<path>`, `ext.<name>`), chipped like [[chips]] but kept apart from
    * them: these names are invented by the user, so their chips are read off the hidden fields rather than from the
    * presenter's fixed table of parameters.
    */
  predicates: Vector[Chip],
  problems: Vector[Problem],
  permalink: String,
  clearUrl: String
)

/** The results region: everything that is swapped when the filter changes.
  *
  * @param emptiness
  *   present exactly when there are no rows, and carries a *reason* rather than a generic apology — the empty state is
  *   the screen a user sees when they are already confused, and "no events in the last 24 hours; widen the window" is a
  *   different problem from "no events match device=kitchen-1".
  */
final case class Results(
  rows: Vector[EventRow],
  histogram: Histogram,
  facets: Vector[Facet],
  totalIsExact: Boolean,
  facetsCapped: Boolean,
  statusLabel: String,
  moreUrl: Option[String],
  emptiness: Option[Emptiness],
  sort: SortControl,
  /** `newest` or `oldest`, rendered onto the row container as `data-order`.
    *
    * The live tail prepends arriving rows, which is only the right place for them when the list is newest-first. It
    * reads this attribute rather than being told at page load, because the sort button swaps the results region on its
    * own and a value captured outside that region would go stale the moment somebody flipped the order.
    */
  order: String
)

/** The time column's sort button: where it flips the order to, the `aria-sort` of the current order, and its text. */
final case class SortControl(url: String, aria: String, label: String)

/** The empty state: what was searched, why nothing came back, and the two things worth trying next. */
final case class Emptiness(headline: String, explanation: String, suggestions: Vector[Suggestion])

/** One actionable way out of an empty or failed state. */
final case class Suggestion(label: String, url: String)

/** A label/value pair in the detail view's attribute tables. */
final case class Field(label: String, value: String)

/** The decoded [[com.worxbend.kernel.event.Observation]].
  *
  * `reason` is present exactly when the event was not refined, and it is not an error: ADR §4.2 makes `Unrecognised`
  * the total fallback, so an event this build has never seen still renders — with its raw payload and the reason the
  * registry could not refine it. The UI says so plainly instead of showing an empty panel.
  */
final case class ObservationView(kind: String, fields: Vector[Field], reason: Option[String]):

  def unrecognised: Boolean = reason.isDefined

/** The event detail page. */
final case class Detail(
  row: EventRow,
  attributes: Vector[Field],
  extensions: Vector[Field],
  observation: ObservationView,
  raw: String,
  backUrl: String
)

/** The error state.
  *
  * Carries the offending parameters and a way back, because a bare status code on a search UI leaves the user holding a
  * URL they cannot fix. `status` drives the HTTP response code too, so the page and the response can never disagree.
  */
final case class Failure(
  status: Int,
  title: String,
  message: String,
  problems: Vector[Problem],
  suggestions: Vector[Suggestion]
)

/** Everything the full list page needs. */
final case class EventsPage(bar: FilterBar, results: Results)

// -------------------------------------------------------------------------------------------------------- overview

/** One entry of the overview's range selector. A link, not a `<select>`: the range is in the URL, so it must be
  * shareable and it must work without JavaScript.
  */
final case class RangeOption(key: String, label: String, url: String, selected: Boolean)

/** A headline number.
  *
  * `url` is never empty. A dashboard number an operator cannot click is a number they then have to reproduce by hand in
  * the search bar, which is the moment they stop trusting it.
  */
final case class Tile(label: String, value: String, detail: String, url: String, tone: String)

/** One row of a breakdown panel: a dimension value, its share of the window, and the search it stands for.
  *
  * `shareClass` carries the bar width for the same reason [[Bar.heightClass]] carries the height — the
  * Content-Security-Policy has no `'unsafe-inline'` in `style-src`, so a per-row `style="width:…"` would not render.
  *
  * `url` is optional, and the case that makes it so is real: the rollup stores `coalesce(severity, 'none')`, and "no
  * severity" is not something the filter grammar can express. A row that cannot be turned into a search is rendered as
  * text rather than as a link that would quietly search for something else.
  */
final case class MeterRow(
  label: String,
  count: String,
  errorCount: String,
  share: Int,
  shareClass: String,
  url: Option[String],
  tone: String
)

/** One breakdown panel. `note` is shown in place of the rows when there are none. */
final case class Panel(key: String, heading: String, note: String, rows: Vector[MeterRow])

/** The overview.
  *
  * @param freshness
  *   a sentence about how current the rollup is, always rendered. Every count on this page comes from a materialized
  *   view refreshed on a schedule, so it is stale by up to one refresh interval — a dashboard that does not say so is a
  *   dashboard that will be quoted against a search result it disagrees with.
  * @param stale
  *   true only when the rollup has never been refreshed against a populated fact table. Deliberately not inferred from
  *   "the newest bucket is old": on a quiet system that is the correct answer, and an alarm that fires on quiet is an
  *   alarm people turn off.
  */
final case class OverviewPage(
  ranges: Vector[RangeOption],
  fromLabel: String,
  untilLabel: String,
  tiles: Vector[Tile],
  volume: Histogram,
  panels: Vector[Panel],
  alerts: Vector[EventRow],
  alertsUrl: String,
  alertsNote: String,
  freshness: String,
  stale: Boolean,
  searchUrl: String
)
