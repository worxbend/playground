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

import com.typesafe.scalalogging.StrictLogging
import com.worxbend.ferrite.search.SearchOutcome
import com.worxbend.ferrite.search.SearchQuery
import com.worxbend.ferrite.search.SearchService
import com.worxbend.ferrite.search.TimeWindow
import com.worxbend.ferrite.web.Query
import com.worxbend.ferrite.web.Urls
import com.worxbend.kernel.Rfc3339
import com.worxbend.kernel.event.Envelope
import com.worxbend.kernel.event.Observation
import com.worxbend.kernel.event.Payload
import com.worxbend.kernel.search.FilterError
import com.worxbend.kernel.search.FilterQuery
import com.worxbend.kernel.search.Severity
import com.worxbend.persistence.repository.EventDetail
import com.worxbend.persistence.repository.EventSummary
import com.worxbend.persistence.repository.FacetDimension
import com.worxbend.persistence.repository.Facets
import com.worxbend.persistence.repository.FacetValue
import com.worxbend.persistence.repository.HistogramBucket
import com.worxbend.persistence.repository.SearchPage
import com.worxbend.persistence.search.SortDirection
import io.circe.Json
import java.time.OffsetDateTime
import scala.concurrent.duration.FiniteDuration

/** Domain and repository values in, [[ViewModels]] out. The only place either is allowed to meet the other.
  *
  * Pure and total by construction: no `Future`, no I/O beyond one warning for a stored row whose envelope will not
  * decode, no clock of its own — `now` is a parameter so that every relative timestamp in a rendered page is measured
  * against the same instant and so tests are deterministic. That makes the whole of the presentation logic — colour
  * tokens, empty-state wording, facet URLs, bar heights — testable without a database, a browser or a Play application,
  * which is the point.
  */
object Presenter extends StrictLogging:

  /** Unknown or absent severities get their own token rather than being folded into `info`: "this event did not say"
    * and "this event said info" are different facts and an operator triaging an incident needs to tell them apart.
    */
  val UnknownSeverity: String = "unknown"

  /** Facet dimensions in panel order: the declaration order of the enum. The permalink parameter each one edits is
    * `FacetDimension.filterKey`, owned by the dimension so a rename there cannot leave a facet panel that silently
    * stops filtering. The heading comes from `facetLabel`, an exhaustive match, so adding a dimension without a heading
    * is a compile error rather than a gap a test has to notice.
    */
  val FacetOrder: Vector[FacetDimension] = FacetDimension.values.toVector

  private def facetLabel(dimension: FacetDimension): String = dimension match
    case FacetDimension.Type     => "Event type"
    case FacetDimension.Source   => "Source"
    case FacetDimension.Device   => "Device"
    case FacetDimension.Room     => "Room"
    case FacetDimension.Person   => "Person"
    case FacetDimension.Severity => "Severity"

  /** The permalink parameter for the tag facet, which is not a [[FacetDimension]] — see [[tagFacet]]. */
  val TagKey: String = FilterQuery.Keys.Tag

  /** Filter parameters that get a chip; each chip is labelled with its parameter name. `q`, `from` and `until` are
    * absent on purpose: they have their own inputs in the filter bar, and a chip duplicating a visible text field is
    * noise. Severity is absent for the same reason — it has the dropdown.
    */
  private val ChipKeys: Vector[String] =
    FacetOrder.filterNot(_ == FacetDimension.Severity).map(_.filterKey) :+ TagKey

  // ---------------------------------------------------------------------------------------------------------------
  // Rows
  // ---------------------------------------------------------------------------------------------------------------

  /** One row of a list, and the list it belongs to.
    *
    * `search` is not decoration: the detail page reconstructs "Back to results" from its own query string, so the
    * drill-down link is the only thing that can carry the filter across. A link carrying `at=` alone would silently
    * land the operator back on an unfiltered list. It is a required parameter rather than a defaulted one, so no caller
    * can leave the search behind by omission.
    */
  def row(summary: EventSummary, now: OffsetDateTime, search: SearchQuery): EventRow =
    EventRow(
      detailUrl = Urls.event(summary.occurredAt, summary.eventUid, search.permalink),
      occurredAt = Rfc3339.render(summary.occurredAt),
      occurredAtLabel = Format.absolute(summary.occurredAt),
      relative = Format.relative(summary.occurredAt, now),
      eventUid = summary.eventUid.toString,
      ceId = summary.ceId,
      source = summary.ceSource,
      eventType = summary.ceType,
      subject = Format.orAbsent(summary.ceSubject),
      device = Format.orAbsent(summary.deviceId),
      room = Format.orAbsent(summary.roomId),
      person = Format.orAbsent(summary.personId),
      severity = summary.severity.filter(_.nonEmpty).getOrElse(UnknownSeverity),
      severityTone = tone(summary.severity),
      metric = Format.metric(summary.metricValue)
    )

  /** Maps a producer-supplied severity string onto one of the eight known tokens.
    *
    * Goes through `Severity.parse` rather than lowercasing the string, so the aliases the database's
    * `events.severity_rank()` folds (`warning`, `crit`, `emerg`, …) colour the same way they rank. Colouring `warning`
    * differently from `warn` would be a UI that disagrees with its own filter.
    */
  def tone(severity: Option[String]): String =
    severity.flatMap(raw => Severity.parse(raw).toOption).fold(UnknownSeverity)(tone)

  /** The tone of an already-typed severity, so a caller holding a [[Severity]] does not render and re-parse it. */
  def tone(severity: Severity): String = severity.label

  // ---------------------------------------------------------------------------------------------------------------
  // Histogram
  // ---------------------------------------------------------------------------------------------------------------

  /** The timeline strip.
    *
    * Bars are scaled against the tallest bucket, not against a fixed maximum: the question this chart answers is "when
    * did the shape change", and an absolute scale flattens every quiet window into nothing. Each bar links to its own
    * half-open window, which is the only drill-down interaction in the UI that is not a facet.
    */
  def histogram(
    buckets: Vector[HistogramBucket],
    width: FiniteDuration,
    window: TimeWindow,
    query: SearchQuery
  ): Histogram =
    chart(buckets.map(b => ChartPoint(b.bucket, b.count)), width, window, query)

  /** One bucket of either chart, before it is scaled. `errors` is `None` for a series that has no error split — see
    * [[Bar.errors]].
    */
  final private[view] case class ChartPoint(start: OffsetDateTime, count: Long, errors: Option[Long] = None)

  /** The one [[Histogram]] builder behind the search timeline and the overview volume chart, so the two cannot drift
    * apart in scaling, quantisation or "empty window" wording.
    */
  private[view] def chart(
    points: Vector[ChartPoint],
    width: FiniteDuration,
    window: TimeWindow,
    query: SearchQuery
  ): Histogram =
    val peak = points.map(_.count).maxOption.getOrElse(0L)
    val bars = points.map { point =>
      val height = Format.visiblePercent(point.count, peak)
      Bar(
        start = point.start,
        startLabel = Format.bucket(point.start),
        count = point.count,
        countLabel = Format.count(point.count),
        heightClass = heightClass(height),
        url = bucketLink(query, point.start, width),
        errors = point.errors
      )
    }
    Histogram(
      bars = bars,
      widthLabel = Format.duration(width),
      fromLabel = Format.absolute(window.from),
      untilLabel = Format.absolute(window.until),
      peakLabel = Format.count(peak),
      empty = peak == 0L
    )

  /** The search narrowed to one bucket's half-open window, replacing whatever window `query` carried.
    *
    * The end is capped at RFC 3339's last instant: the final bucket of a window that ends there would otherwise reach
    * into year 10000 and throw from `Rfc3339.render`.
    */
  private[view] def bucketLink(query: SearchQuery, start: OffsetDateTime, width: FiniteDuration): String =
    val end = Rfc3339.atOrBeforeMax(start.plusSeconds(width.toSeconds))
    Urls.events(query.within(start, end))

  /** The stylesheet class carrying a bar's height, on [[Format.quantisedPercent]]'s steps.
    *
    * Prefixed: a bare `h-5` would collide with Tailwind's own height utility, which means 1.25rem and not 5 %.
    */
  def heightClass(percent: Int): String = s"bar-h-${Format.quantisedPercent(percent)}"

  // ---------------------------------------------------------------------------------------------------------------
  // Facets
  // ---------------------------------------------------------------------------------------------------------------

  /** The facet panel.
    *
    * Every dimension is emitted even when it has no values, so the panel does not reflow as the filter narrows — a
    * control that moves under the pointer between clicks is a control that gets misclicked.
    *
    * Severity is the one dimension whose link is not a toggle: the grammar has only `SeverityAtLeast` (ADR §6.1), so
    * selecting `warn` means `severity=>=warn` and selecting it again clears it. Modelling it as a set membership would
    * produce a URL the filter codec cannot express.
    */
  def facets(source: Facets, query: SearchQuery): Vector[Facet] =
    val floor = query.severityFloor
    FacetOrder.map { dimension =>
      val values = source.dimensions.getOrElse(dimension, Vector.empty)
      Facet(
        key = dimension.filterKey,
        label = facetLabel(dimension),
        entries = entries(values, source.capped, entryState(query, floor, dimension))
      )
    } :+ tagFacet(source, query)

  /** Tags are a facet, but not a *dimension*: they live in a `text[]` column and the repository counts them with a
    * separate `unnest` pass (ADR §6.3), so they arrive alongside the grouping-sets result rather than inside it. They
    * are rendered last because containment (`tags @> ?`) narrows harder than any single-value dimension.
    */
  private def tagFacet(source: Facets, query: SearchQuery): Facet =
    Facet(key = TagKey, label = "Tag", entries = entries(source.tags, source.capped, toggle(query, TagKey)))

  private def entries(values: Vector[FacetValue], capped: Boolean, state: String => EntryState): Vector[FacetEntry] =
    values.map { value =>
      val EntryState(selected, url) = state(value.value)
      FacetEntry(
        label = value.value,
        count = facetCount(value.count, capped),
        selected = selected,
        url = url.map(Urls.events)
      )
    }

  /** Above the candidate cap every count is a lower bound, so it is rendered with a `+` and never as a number — ADR
    * §6.3 makes that honesty a product decision, not an implementation detail.
    */
  private def facetCount(count: Long, capped: Boolean): String =
    if capped then s"${Format.count(count)}+" else Format.count(count)

  /** Whether one facet value is selected, and the search it stands for — `None` when the grammar cannot express it. */
  final private case class EntryState(selected: Boolean, url: Option[String])

  /** The [[EntryState]] of each value of one facet.
    *
    * Decided once per dimension, because severity differs in both halves at once. Its selection compares canonicalised
    * levels, so `>=warning` in the URL recognises the `warn` entry it selected; its link is the floor rather than a
    * toggle, and the guard that forces the `Option` is [[com.worxbend.ferrite.search.SearchQuery.severityAtLeast]] —
    * the same one [[OverviewPresenter.link]] uses, because it is the same fact about the same grammar and a second
    * private copy is one that can drift.
    */
  private def entryState(query: SearchQuery, floor: Option[Severity], dimension: FacetDimension): String => EntryState =
    dimension match
      case FacetDimension.Severity =>
        value =>
          val selected = floor.exists(level => SearchQuery.parseSeverity(value).contains(level))
          EntryState(selected, if selected then Some(query.withoutSeverity) else query.severityAtLeast(value))
      case FacetDimension.Type | FacetDimension.Source | FacetDimension.Device | FacetDimension.Room |
          FacetDimension.Person =>
        toggle(query, dimension.filterKey)

  /** Set membership: a value is selected when the query carries it, and its link toggles it. Every facet but severity. */
  private def toggle(query: SearchQuery, key: String): String => EntryState =
    val selected = Query.values(query.raw, key).toSet
    value => EntryState(selected.contains(value), Some(query.toggled(key, value)))

  // ---------------------------------------------------------------------------------------------------------------
  // Filter bar
  // ---------------------------------------------------------------------------------------------------------------

  /** Parameters the bar renders a control for. Everything else in the search travels as a hidden field, so this set is
    * the *whole* of the difference between "what the form shows" and "what the form submits".
    *
    * `v` is in it because the template emits the version itself — it is mandatory and unconditional, not a value
    * carried over — and a second hidden input would send it twice.
    */
  private val BoundKeys: Set[String] = Set(
    SearchQuery.VersionKey,
    SearchQuery.TextKey,
    SearchQuery.FromKey,
    SearchQuery.UntilKey,
    SearchQuery.SeverityKey
  )

  /** The filter bar, built from the *raw* query pairs rather than from the parsed AST.
    *
    * That is what lets a broken permalink render: `?from=yesterday` has no AST, but the user still has to see
    * `yesterday` in the From box with the error attached to it. Re-rendering from the AST would blank the field and
    * leave them guessing which parameter the message referred to.
    *
    * **`hidden` is [[com.worxbend.ferrite.search.SearchQuery.fields]] minus [[BoundKeys]], and that subtraction is the
    * whole contract.** `query.raw` is the filter half only — by construction it excludes `sort` and `limit`, so a bar
    * built from it would throw them away on submit. Taking the complement of what is rendered means a parameter can
    * only be lost by being rendered wrong, never by being forgotten, and `TemplateSuite` submits the rendered form back
    * to prove it.
    */
  def filterBar(query: SearchQuery, errors: Vector[FilterError]): FilterBar =
    def first(key: String): String = Query.first(query.raw, key).getOrElse("")
    val hidden = query.fields.filterNot((key, _) => BoundKeys(key))
    val permalink = Urls.events(query.permalink)

    FilterBar(
      action = Urls.Events,
      version = FilterQuery.Version,
      text = first(SearchQuery.TextKey),
      from = first(SearchQuery.FromKey),
      until = first(SearchQuery.UntilKey),
      severities = severities(query),
      hidden = hidden,
      chips = chips(query),
      predicates = predicateChips(hidden, query.permalink),
      problems = problems(errors),
      permalink = permalink,
      clearUrl = Urls.Events
    )

  /** The severity dropdown, with the current floor already resolved.
    *
    * The option *values* are the permalink spelling and the selection is decided against the canonicalised floor, so
    * every alias the grammar accepts — and the facet panel emits — comes back as the level it means rather than as
    * "Any". A dropdown that shows "Any" for an applied filter is not merely wrong on screen: the next submit sends what
    * it is showing, which is how a filter the user never touched disappears.
    */
  private def severities(query: SearchQuery): Vector[SeverityOption] =
    val floor = query.severityFloor
    SeverityOption("", "Any", floor.isEmpty) +:
      Severity.values.toVector.map { level =>
        SeverityOption(FilterQuery.severityParam(level), level.label, floor.contains(level))
      }

  private def chips(query: SearchQuery): Vector[Chip] =
    ChipKeys.flatMap(key =>
      Query.values(query.raw, key).map(value => Chip(key, value, Urls.events(query.without(key, value))))
    )

  /** The payload and extension predicates, as dismissible chips.
    *
    * These two families are the only active filters with neither an input of their own nor a facet to click, so without
    * a chip they are invisible: they travel through a form submit as hidden fields, and a user looking at a link
    * somebody sent them has no way to see — let alone remove — the `data.temperature=>21` that is excluding most of the
    * rows. An applied filter the user cannot see is the same defect as a dropped one, pointing the other way.
    *
    * `label` is the parameter name verbatim and `value` the raw text, rather than a prose rendering: the chip is then a
    * legend for the URL, which is the thing the user is actually expected to edit and share. It also keeps the chip
    * honest for a value the codec rejected — `data.temperature=warm` still shows what was typed.
    *
    * Not a [[ChipKeys]] entry, because their parameter names are invented by the user. `hidden` already carries exactly
    * the pairs with no input, and `queryString` is this search's permalink, so removing one pair from it is the whole
    * of the edit — the same `Query.remove` [[com.worxbend.ferrite.search.SearchQuery.without]] performs.
    */
  private def predicateChips(hidden: Vector[(String, String)], queryString: String): Vector[Chip] =
    val pairs = Query.parse(queryString)
    hidden.collect {
      case (key, value) if key.startsWith(SearchQuery.PathPrefix) || key.startsWith(SearchQuery.ExtensionPrefix) =>
        Chip(key, value, Urls.events(Query.render(Query.remove(pairs, key, value))))
    }

  /** Errors, positioned on the parameter that caused them.
    *
    * The parameter name is carried separately from the message so the filter bar can attach `aria-describedby` to the
    * exact input, which is the difference between a screen-reader user hearing "invalid" and hearing which box to fix.
    */
  def problems(errors: Vector[FilterError]): Vector[Problem] =
    errors.map(error => Problem(error.parameter, error.message))

  // ---------------------------------------------------------------------------------------------------------------
  // Results
  // ---------------------------------------------------------------------------------------------------------------

  def results(outcome: SearchOutcome, query: SearchQuery, now: OffsetDateTime): Results =
    val rows = outcome.page.rows.map(row(_, now, query))
    val total = Format.boundedCount(outcome.total, SearchService.TotalCap.toLong)
    val toggle = sortToggle(query.sort)
    Results(
      rows = rows,
      histogram = histogram(outcome.histogram, outcome.bucketWidth, outcome.window, query),
      facets = facets(outcome.facets, query),
      totalIsExact = outcome.totalIsExact,
      facetsCapped = outcome.facets.capped,
      statusLabel =
        if rows.isEmpty then "No events match this search"
        else s"Showing ${Format.count(rows.size.toLong)} of $total events",
      moreUrl = moreUrl(outcome.page, query),
      emptiness = Option.when(rows.isEmpty)(emptiness(query, outcome)),
      sortUrl = Urls.events(flippedSort(query, toggle.flipped)),
      sortAria = toggle.aria,
      sortLabel = toggle.label,
      order = SearchQuery.sortLabel(query.sort)
    )

  /** The infinite-scroll sentinel's URL, or none on the last page. Shared by the first page and every continuation so
    * the two cannot disagree about where the next page lives.
    */
  def moreUrl(page: SearchPage, query: SearchQuery): Option[String] =
    page.nextCursor.map(cursor => Urls.events(query.continuation(cursor)))

  /** The sort control for the current order: the order it flips to, the `aria-sort` of the current one, and the button
    * text. One match, so adding a direction is a compile error here rather than a silent `else` branch.
    */
  final private case class SortToggle(flipped: SortDirection, aria: String, label: String)

  private def sortToggle(current: SortDirection): SortToggle = current match
    case SortDirection.Newest => SortToggle(SortDirection.Oldest, "descending", "Sort oldest first")
    case SortDirection.Oldest => SortToggle(SortDirection.Newest, "ascending", "Sort newest first")

  /** The same search with the time order reversed.
    *
    * Derived by re-parsing the permalink rather than by editing `SearchQuery.raw`, because `sort` is a *control* and
    * lives outside the filter half of the query string — `SearchQuery.link` would re-append the current sort and undo
    * the flip. Sorting is the one dimension of this UI that is not a filter, and this is where that shows.
    */
  private def flippedSort(query: SearchQuery, flipped: SortDirection): String =
    Query.render(Query.set(Query.parse(query.permalink), SearchQuery.SortKey, SearchQuery.sortLabel(flipped)))

  /** The empty state, phrased against what was actually searched.
    *
    * Two headlines, because an unfiltered search that finds nothing — possibly an ingestion incident — and a filter
    * that is too narrow are different problems; one "no results" message makes the first look like the second. A window
    * that is too narrow is not a third headline but a suggestion on either, from `widenSuggestion`. A window that
    * already ended is not called "the last 7 days"; whether it ends now is `TimeWindow.endsNow`, decided where the
    * window was computed.
    */
  def emptiness(query: SearchQuery, outcome: SearchOutcome): Emptiness =
    val hasFilter = query.raw.exists((key, _) => key != SearchQuery.VersionKey)
    val everything = Suggestion("Clear all filters", Urls.Events)
    val widen = widenSuggestion(query, outcome)
    if !hasFilter then
      Emptiness(
        headline = s"No events in the last ${SearchService.DefaultWindow.toHours} hours",
        explanation =
          "Nothing has been ingested in the default window. If devices are publishing, check that cobalt is " +
            "consuming and that its consumer-group lag is not growing.",
        suggestions = widen.toVector
      )
    else
      Emptiness(
        headline = "No events match this search",
        explanation =
          "Every filter below is applied at once. Remove the narrowest one — usually a device or a tag — or widen " +
            "the time window, then try again.",
        suggestions = everything +: widen.toVector
      )

  /** A 7-day link only when that span strictly contains the current window and ends at `now`.
    *
    * `within` replaces the window with `[until - 7 days, until]`. Offering it for a wider search narrows the window,
    * and offering it for a historical `until` is not the last 7 days from now. Those cases name the real bounds, or
    * offer nothing when the span would not grow, or when it would reach before year 0, which RFC 3339 cannot spell and
    * no stored event can carry.
    */
  private def widenSuggestion(query: SearchQuery, outcome: SearchOutcome): Option[Suggestion] =
    val until = outcome.window.until
    val widenedFrom = until.minusDays(7)
    if !outcome.window.from.isAfter(widenedFrom) || !Rfc3339.inRange(widenedFrom) then None
    else
      val href = Urls.events(query.within(widenedFrom, until))
      val label =
        if outcome.window.endsNow then "Widen to the last 7 days"
        else s"Widen to ${Format.absolute(widenedFrom)} – ${Format.absolute(until)}"
      Some(Suggestion(label, href))

  // ---------------------------------------------------------------------------------------------------------------
  // Detail
  // ---------------------------------------------------------------------------------------------------------------

  /** The detail view: the decoded observation *and* the raw CloudEvent, never one without the other.
    *
    * The decode is lossy by design (ADR §4.2) — `Unrecognised` keeps the payload but not the attributes — so showing
    * only the refined form would hide exactly the information someone opens this page to find. The raw JSON is the
    * authority; the decoded panel is the convenience.
    */
  def detail(detail: EventDetail, now: OffsetDateTime, search: SearchQuery): Detail =
    val envelope = Envelope.decoder.decodeJson(detail.raw) match
      case Right(decoded) => Some(decoded)
      case Left(failure)  =>
        logger.warn(s"stored event ${detail.summary.eventUid} does not decode as an envelope: ${failure.getMessage}")
        None
    Detail(
      row = row(detail.summary, now, search),
      attributes = attributes(detail),
      extensions = envelope.toVector.flatMap(
        _.extensions.toVector.sortBy((name, _) => name).map((name, value) => Field(name, value.toJson.noSpaces))
      ),
      observation = envelope.fold(undecodable)(e => observation(Observation.from(e))),
      raw = detail.raw.spaces2,
      backUrl = Urls.events(search.permalink)
    )

  private def attributes(detail: EventDetail): Vector[Field] =
    val summary = detail.summary
    Vector(
      Field("id", summary.ceId),
      Field("source", summary.ceSource),
      Field("type", summary.ceType),
      Field("subject", Format.orAbsent(summary.ceSubject)),
      Field("time", Format.absolute(summary.occurredAt)),
      Field("ingested", Format.absolute(summary.ingestedAt)),
      Field("dataschema", stringAttribute(detail.raw, "dataschema")),
      Field("datacontenttype", stringAttribute(detail.raw, "datacontenttype")),
      Field("event_uid", summary.eventUid.toString)
    )

  private def stringAttribute(raw: Json, name: String): String =
    Format.orAbsent(raw.hcursor.get[String](name).toOption)

  private val undecodable: ObservationView =
    ObservationView(
      kind = "Undecodable",
      fields = Vector.empty,
      reason = Some("the stored JSON is not a CloudEvent this build can parse; the raw payload below is authoritative")
    )

  def observation(value: Observation): ObservationView = value match
    case Observation.Telemetry(device, metric, reading, unit) =>
      ObservationView(
        "Telemetry",
        Vector(
          Field("device", device),
          Field("metric", metric),
          Field("value", Format.metric(Some(reading))),
          Field("unit", unit)
        ),
        reason = None
      )
    case Observation.StateChanged(device, from, to) =>
      ObservationView(
        "State changed",
        Vector(Field("device", device), Field("from", from), Field("to", to)),
        reason = None
      )
    case Observation.Alarm(device, severity, message) =>
      ObservationView(
        "Alarm",
        Vector(Field("device", device), Field("severity", severity.toString), Field("message", message)),
        reason = None
      )
    case Observation.Unrecognised(eventType, payload, reason) =>
      ObservationView(
        "Unrecognised",
        Vector(Field("type", eventType), Field("payload", payloadKind(payload))),
        reason = Some(reason.getOrElse("no decoder is registered for this event type and schema major"))
      )

  private def payloadKind(payload: Payload): String = payload match
    case Payload.Structured(_)        => "JSON"
    case Payload.Opaque(_, mediaType) => mediaType
    case Payload.Empty                => "none"

  // ---------------------------------------------------------------------------------------------------------------
  // Failure
  // ---------------------------------------------------------------------------------------------------------------

  /** The permalink-rejected state: 400, every offending parameter named, and a way back to a search that works. */
  def badQuery(errors: Vector[FilterError]): Failure =
    Failure(
      status = 400,
      title = "That search link could not be read",
      message =
        "The parameters below were rejected. Nothing was searched — showing partial results for a link this " +
          "service could not fully understand would be worse than showing none.",
      problems = problems(errors),
      suggestions = Vector(Suggestion("Start a new search", Urls.Events))
    )

  /** The not-found state for a detail URL whose event has aged out of its partition or never existed. */
  def notFound(backUrl: String): Failure =
    Failure(
      status = 404,
      title = "No such event",
      message =
        "This event is not in the store. Retention detaches whole partitions (ADR §5), so an event older than the " +
          "retention window disappears in one step rather than gradually.",
      problems = Vector.empty,
      suggestions = Vector(Suggestion("Back to events", backUrl))
    )

  /** The store-did-not-answer state: the one failure this application cannot describe in terms of the request.
    *
    * **503 and not 500.** Everything above this point is pure and covered by tests; what fails here is a query, and the
    * two ways it fails in practice — the read pool's two-second `statement_timeout` and pool exhaustion — are both
    * "this replica cannot serve right now", which is the one status a load balancer and a monitor both read correctly.
    * A 500 invites someone to look for a broken URL.
    *
    * The cause is deliberately not in the message. It is logged; a `SQLException` on a page is a stack trace with a
    * stylesheet, and the operator reading it is not the one who can act on it.
    */
  def unavailable(backUrl: String): Failure =
    Failure(
      status = 503,
      title = "The event store did not answer",
      message =
        "This search was not run, so nothing below is a partial result. Searches are given a short statement " +
          "timeout and a small read pool on purpose; if this persists, the pool and the slow-query log say which " +
          "of the two ran out.",
      problems = Vector.empty,
      suggestions = Vector(Suggestion("Try the search again", backUrl))
    )

  /** The rejected-request state: a cursor that does not belong to this filter, or a limit outside its bounds. */
  def rejected(reason: String, backUrl: String): Failure =
    Failure(
      status = 400,
      title = "That request could not be served",
      message = reason,
      problems = Vector.empty,
      suggestions = Vector(Suggestion("Start from the first page", backUrl))
    )
