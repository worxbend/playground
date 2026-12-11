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

package com.worxbend.ferrite

import com.worxbend.ferrite.search.SearchMetrics
import com.worxbend.ferrite.search.SearchOutcome
import com.worxbend.ferrite.search.SearchQuery
import com.worxbend.ferrite.search.SearchService
import com.worxbend.ferrite.search.TimeWindow
import com.worxbend.ferrite.web.Hx
import com.worxbend.ferrite.web.Query
import com.worxbend.ferrite.web.view.Format
import com.worxbend.ferrite.web.view.Presenter
import com.worxbend.kernel.Rfc3339
import com.worxbend.kernel.event.Envelope
import com.worxbend.kernel.event.Observation
import com.worxbend.persistence.repository.EventDetail
import com.worxbend.persistence.repository.FacetDimension
import com.worxbend.persistence.repository.HistogramBucket
import com.worxbend.persistence.repository.SearchPage
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.time.Clock
import java.time.Instant
import java.time.OffsetDateTime
import java.time.ZoneId
import java.time.ZoneOffset
import munit.FunSuite
import play.api.mvc.Results
import play.api.test.FakeRequest
import scala.concurrent.duration.DurationInt

/** The presentation layer, exercised without a database, a browser or a Play application.
  *
  * Everything a template displays is decided here, which is the whole reason [[Presenter]] exists: a decision made in
  * Twirl is a decision no test can reach.
  */
final class PresentationSuite extends FunSuite:

  private val now = Fixtures.Now

  // ------------------------------------------------------------------------------------------------ formatting

  test("relative time is terse, and a future timestamp is shown as future rather than clamped"):
    assertEquals(Format.relative(now, now), "just now")
    assertEquals(Format.relative(now.minusMinutes(3), now), "3 m ago")
    assertEquals(Format.relative(now.minusHours(5), now), "5 h ago")
    assertEquals(Format.relative(now.minusDays(2), now), "2 d ago")
    // A clock-skewed device is a real diagnosis; hiding it behind "just now" would suppress the evidence.
    assertEquals(Format.relative(now.plusHours(3), now), "in 3 h")

  test("counts above the cap are rendered with a plus and never as a number"):
    assertEquals(Format.boundedCount(9999L, 10000L), "9,999")
    assertEquals(Format.boundedCount(10001L, 10000L), "10,000+")

  test("a non-zero bucket never rounds away to nothing"):
    assertEquals(Format.visiblePercent(0L, 100L), 0)
    assertEquals(Format.visiblePercent(1L, 100000L), 2)
    assertEquals(Format.visiblePercent(100L, 100L), 100)
    assertEquals(Format.visiblePercent(5L, 0L), 0)

  test("absent values render as an em dash, so an empty cell is never ambiguous"):
    assertEquals(Format.orAbsent(None), Format.Absent)
    assertEquals(Format.orAbsent(Some("")), Format.Absent)
    assertEquals(Format.orAbsent(Some("kitchen-1")), "kitchen-1")

  test("a bucket width is captioned in its largest whole unit, singular for one"):
    assertEquals(Format.duration(1.hour), "1 hour")
    assertEquals(Format.duration(15.minutes), "15 minutes")
    assertEquals(Format.duration(2.days), "2 days")
    assertEquals(Format.duration(90.seconds), "90 seconds")

  test("a metric reading has fixed precision, and an absent one is the placeholder"):
    assertEquals(Format.metric(Some(21.5)), "21.500")
    assertEquals(Format.metric(Some(0.00001)), "0.000")
    assertEquals(Format.metric(None), Format.Absent)

  test("every quantised step has a bar class in the committed stylesheet"):
    // Bar sizes are classes because the CSP forbids inline styles, so a step with no rule renders as no bar at all.
    val resource = s"${routing.AssetsRouter.ClasspathRoot.stripPrefix("/")}/css/app.css"
    val css = scala.util
      .Using(scala.io.Source.fromResource(resource))(_.mkString)
      .getOrElse(fail(s"missing stylesheet: $resource"))
    val defined = """\.(bar-[hw]-\d+)""".r.findAllMatchIn(css).map(_.group(1)).toSet
    (-10 to 110).foreach: percent =>
      val step = Format.quantisedPercent(percent)
      assert(defined.contains(s"bar-h-$step"), s"no bar-h-$step rule for $percent %")
      assert(defined.contains(s"bar-w-$step"), s"no bar-w-$step rule for $percent %")
    assertEquals(Format.quantisedPercent(150), 100)
    assertEquals(Format.quantisedPercent(-3), 0)

  // ------------------------------------------------------------------------------------------- query strings

  test("an unescaped astral character survives the query-string codec"):
    // `?q=🔥` is the shape a URL pasted from a chat client has. Re-encoding one UTF-16 unit at a time turned it into
    // `??`, so the service searched for two question marks — a filter silently different from the one in the link.
    assertEquals(Query.decode("smoke 🔥"), "smoke 🔥")
    assertEquals(Query.decode(Query.encode("smoke 🔥")), "smoke 🔥")
    assertEquals(Query.parse("q=%F0%9F%94%A5"), Vector("q" -> "🔥"))
    // Still lenient: a broken escape comes back verbatim so the filter bar has something to show the user.
    assertEquals(Query.decode("100%"), "100%")

  // --------------------------------------------------------------------------------------------------- rows

  test("severity aliases colour the way they rank, so the UI agrees with its own filter"):
    assertEquals(Presenter.tone(Some("warning")), "warn")
    assertEquals(Presenter.tone(Some("WARN")), "warn")
    assertEquals(Presenter.tone(Some("emerg")), "fatal")
    assertEquals(Presenter.tone(None), Presenter.UnknownSeverity)
    assertEquals(Presenter.tone(Some("not-a-severity")), Presenter.UnknownSeverity)

  test("a row links to a detail URL carrying both halves of the primary key"):
    val query = SearchQuery.parse("v=1&device=kitchen-1").getOrElse(fail("query"))
    val row = Presenter.row(Fixtures.summary(), now, query)
    assert(row.detailUrl.startsWith(s"/events/${Fixtures.FirstUid}?"), row.detailUrl)
    assert(row.detailUrl.contains("at="), row.detailUrl)
    // And the search it was opened from, or "Back to results" lands on an unfiltered list.
    assert(row.detailUrl.contains("device=kitchen-1"), row.detailUrl)
    assertEquals(row.relative, "4 m ago")

  // ----------------------------------------------------------------------------------------------- histogram

  test("bar heights are stylesheet classes, quantised and prefixed away from Tailwind's own utilities"):
    assertEquals(Presenter.heightClass(0), "bar-h-0")
    assertEquals(Presenter.heightClass(2), "bar-h-5")
    assertEquals(Presenter.heightClass(100), "bar-h-100")
    assertEquals(Presenter.heightClass(43), "bar-h-45")

  test("each bar narrows the search to its own half-open window"):
    val query = SearchQuery.parse("v=1&type=a").getOrElse(fail("query"))
    val histogram = Presenter.histogram(Fixtures.buckets, 1.hour, TimeWindow(now.minusHours(2), now), query)
    assertEquals(histogram.bars.size, 3)
    assertEquals(histogram.empty, false)
    val first = histogram.bars.head
    val pairs = Query.parse(first.url.dropWhile(_ != '?').drop(1))
    assertEquals(pairs.collectFirst { case ("from", v) => v }, Some("2026-07-26T10:00:00Z"))
    assertEquals(pairs.collectFirst { case ("until", v) => v }, Some("2026-07-26T11:00:00Z"))

  test("the last bucket of a window ending at year 9999 links to RFC 3339's last instant"):
    val query = SearchQuery.parse("v=1&from=9999-12-31T12:00:00Z").getOrElse(fail("query"))
    val from = OffsetDateTime.parse("9999-12-31T12:00:00Z")
    val ceiling = OffsetDateTime.parse("9999-12-31T23:59:59.999999999Z")
    val late = Vector(HistogramBucket(from, 1L), HistogramBucket(from.plusHours(6), 2L))
    val bars = Presenter.histogram(late, 6.hours, TimeWindow(from, ceiling), query).bars
    val ends = bars.flatMap(bar => Query.parse(bar.url.dropWhile(_ != '?').drop(1)).toMap.get("until"))
    assertEquals(ends, Vector("9999-12-31T18:00:00Z", "9999-12-31T23:59:59.999999999Z"))

  test("an all-zero window is flagged rather than drawn as 90 invisible bars"):
    val query = SearchQuery.parse("").getOrElse(fail("query"))
    val flat = Fixtures.buckets.map(_.copy(count = 0L))
    assertEquals(Presenter.histogram(flat, 1.hour, TimeWindow(now.minusHours(2), now), query).empty, true)

  // -------------------------------------------------------------------------------------------------- facets

  test("every dimension is emitted even when empty, so the panel does not reflow as the search narrows"):
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val facets = Presenter.facets(Fixtures.facets, query)
    assertEquals(facets.map(_.key), Presenter.FacetKeys.map((_, key) => key) :+ Presenter.TagKey)
    assertEquals(facets.find(_.key == "person").map(_.entries.isEmpty), Some(true))

  test("a selected facet value is marked and its link removes it again"):
    val query = SearchQuery.parse("v=1&device=kitchen-1").getOrElse(fail("query"))
    val device = Presenter.facets(Fixtures.facets, query).find(_.key == "device").getOrElse(fail("device facet"))
    val selected = device.entries.find(_.label == "kitchen-1").getOrElse(fail("kitchen-1"))
    assertEquals(selected.selected, true)
    assert(!selected.url.exists(_.contains("device=kitchen-1")), selected.url.toString)
    val other = device.entries.find(_.label == "hall-2").getOrElse(fail("hall-2"))
    assertEquals(other.selected, false)
    assert(other.url.exists(_.contains("device=hall-2")), other.url.toString)

  test("severity is a threshold, not a set, so its facet link sets '>=' rather than accumulating values"):
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val severity = Presenter.facets(Fixtures.facets, query).find(_.key == "severity").getOrElse(fail("severity"))
    val warn = severity.entries.find(_.label == "warn").getOrElse(fail("warn"))
    assert(warn.url.exists(_.contains("severity=%3E%3Dwarn")), warn.url.toString)

  test("every facet link this panel emits is a search that parses"):
    // The severity column is `lower(raw #>> '{data,severity}')` — an arbitrary producer string. A device emitting
    // "low" put a `low` entry in the panel whose link was `?severity=%3E%3Dlow`, and clicking it was a 400.
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val odd = Fixtures.facets.copy(dimensions =
      Fixtures.facets.dimensions.updated(
        FacetDimension.Severity,
        Vector(
          com.worxbend.persistence.repository.FacetValue("warning", 4L),
          com.worxbend.persistence.repository.FacetValue("low", 2L)
        )
      )
    )
    Presenter.facets(odd, query).flatMap(_.entries).flatMap(_.url).foreach { url =>
      val parsed = SearchQuery.parse(url.dropWhile((c: Char) => c != '?').drop(1))
      assert(parsed.isRight, s"a facet link that cannot be opened: $url (${parsed.swap.getOrElse(Vector.empty)})")
    }
    // And `low` is still shown and counted — it is simply not a link, exactly as the overview does it.
    val low = Presenter
      .facets(odd, query)
      .find(_.key == SearchQuery.SeverityKey)
      .flatMap(_.entries.find(_.label == "low"))
      .getOrElse(fail("the 'low' facet value must still be visible"))
    assertEquals(low.url, None)

  test("an alias severity facet links to the canonical spelling, so it can be toggled off again"):
    val odd = Fixtures.facets.copy(dimensions =
      Fixtures.facets.dimensions
        .updated(FacetDimension.Severity, Vector(com.worxbend.persistence.repository.FacetValue("warning", 4L)))
    )
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val entry = Presenter
      .facets(odd, query)
      .find(_.key == SearchQuery.SeverityKey)
      .flatMap(_.entries.headOption)
      .getOrElse(fail("the severity facet"))
    val url = entry.url.getOrElse(fail("'warning' ranks, so it has an expressible search"))
    assert(url.contains("severity=%3E%3Dwarn&") || url.endsWith("severity=%3E%3Dwarn"), url)
    // And the same panel rendered against that link reports the entry as selected, so a second click clears it.
    val selected = SearchQuery.parse(url.dropWhile((c: Char) => c != '?').drop(1)).getOrElse(fail("the link"))
    val again = Presenter
      .facets(odd, selected)
      .find(_.key == SearchQuery.SeverityKey)
      .flatMap(_.entries.headOption)
      .getOrElse(fail("the severity facet"))
    assertEquals(again.selected, true, "a selected facet that cannot be toggled off is a filter with no way out")

  test("capped facet counts are rendered as lower bounds"):
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val capped = Fixtures.facets.copy(capped = true)
    val types = Presenter.facets(capped, query).find(_.key == "type").getOrElse(fail("type facet"))
    assertEquals(types.entries.head.count, "12+")

  // ---------------------------------------------------------------------------------------------- filter bar

  test("the filter bar shows what was typed, and carries everything it has no input for as a hidden field"):
    val query = SearchQuery.lenient("v=1&q=kitchen&from=yesterday&type=a&device=kitchen-1")
    val bar = Presenter.filterBar(query, Vector.empty)
    assertEquals(bar.text, "kitchen")
    assertEquals(bar.from, "yesterday")
    assertEquals(bar.hidden, Vector("type" -> "a", "device" -> "kitchen-1"))
    assertEquals(bar.chips.map(_.value), Vector("a", "kitchen-1"))

  test("payload and extension predicates are chipped, and each chip removes only its own pair"):
    val query = SearchQuery.lenient("v=1&data.temperature=>21&ext.tenantid=acme")
    val bar = Presenter.filterBar(query, Vector.empty)
    assertEquals(bar.chips, Vector.empty)
    assertEquals(
      bar.predicates.map(chip => chip.label -> chip.value),
      Vector("data.temperature" -> ">21", "ext.tenantid" -> "acme")
    )
    assert(bar.predicates.head.removeUrl.startsWith("/events?"), bar.predicates.head.removeUrl)
    assert(!bar.predicates.head.removeUrl.contains("temperature"), bar.predicates.head.removeUrl)
    assert(bar.predicates.head.removeUrl.contains("ext.tenantid=acme"), bar.predicates.head.removeUrl)

  test("the severity dropdown resolves its selection against the canonical level, aliases included"):
    def selected(queryString: String): Option[String] =
      Presenter.filterBar(SearchQuery.lenient(queryString), Vector.empty).severities.find(_.selected).map(_.value)
    assertEquals(selected("v=1&severity=>=warn"), Some(">=warn"))
    // Every spelling `Severity.parse` accepts, and the facet panel emits, has to land on the level it means.
    assertEquals(selected("v=1&severity=>=warning"), Some(">=warn"))
    assertEquals(selected("v=1&severity=emerg"), Some(">=fatal"))
    assertEquals(selected("v=1"), Some(""))
    // A value the grammar cannot express reports as "Any" — there is no option for it — and the error beside the
    // bar is what names it. Submitting "Any" then clears it, which is what the user is looking at.
    assertEquals(selected("v=1&severity=>=low"), Some(""))

  test("each rejected parameter is reported against the input that produced it"):
    val errors = SearchQuery.parse("v=1&from=yesterday").swap.getOrElse(Vector.empty)
    val problems = Presenter.problems(errors)
    assertEquals(problems.map(_.parameter), Vector("from"))
    assert(problems.head.message.contains("yesterday"), problems.head.message)

  // --------------------------------------------------------------------------------------------------- results

  test("the empty state distinguishes 'nothing ingested' from 'this filter matched nothing'"):
    val unfiltered = SearchQuery.parse("").getOrElse(fail("query"))
    val filtered = SearchQuery.parse("v=1&device=kitchen-1").getOrElse(fail("query"))
    val outcome = SearchOutcome(
      SearchPage(Vector.empty, None),
      SearchService.EmptyFacets,
      Vector.empty,
      0L,
      TimeWindow(now.minusHours(24), now, endsNow = true),
      15.minutes
    )
    val empty = Presenter.emptiness(unfiltered, outcome)
    assert(empty.headline.contains("last 24 hours"))
    assertEquals(empty.suggestions.map(_.label), Vector("Widen to the last 7 days"))
    assert(Presenter.emptiness(filtered, outcome).headline.contains("match this search"))
    assert(Presenter.emptiness(filtered, outcome).suggestions.nonEmpty)
    val wider = outcome.copy(window = TimeWindow(now.minusDays(8), now, endsNow = true))
    assert(!Presenter.emptiness(unfiltered, wider).suggestions.exists(_.label.contains("7 days")))
    val historical = outcome.copy(window = TimeWindow(now.minusDays(10).minusHours(1), now.minusDays(10)))
    val named = Presenter.emptiness(unfiltered, historical).suggestions.map(_.label).mkString
    assert(!named.contains("last 7 days"), named)
    assert(named.contains("Widen to "), named)

  test("no widen link reaches before year 0"):
    val query = SearchQuery.parse("v=1&until=0000-01-03T00:00:00Z").getOrElse(fail("query"))
    val window = Fixtures.service(Fixtures.StubRepository()).windowOf(query.filter)
    val outcome =
      SearchOutcome(SearchPage(Vector.empty, None), SearchService.EmptyFacets, Vector.empty, 0L, window, 15.minutes)
    val labels = Presenter.emptiness(query, outcome).suggestions.map(_.label)
    assertEquals(labels, Vector("Clear all filters"))

  test("a default window still offers 'the last 7 days' when the clock has moved on since it was computed"):
    // Each read advances a second, as the controller's own `now` would lag the service's on a real clock.
    val ticking = new Clock:
      private val reads = new java.util.concurrent.atomic.AtomicLong(0L)
      def getZone: ZoneId = ZoneOffset.UTC
      override def withZone(zone: ZoneId): Clock = Clock.fixed(instant, zone)
      def instant: Instant = now.toInstant.plusSeconds(reads.getAndIncrement())
    val service =
      SearchService(Fixtures.StubRepository(), SearchMetrics(SimpleMeterRegistry()), ticking)(using
        Fixtures.searchExecutionContext
      )
    val unfiltered = SearchQuery.parse("").getOrElse(fail("query"))
    val outcome = SearchOutcome(
      SearchPage(Vector.empty, None),
      SearchService.EmptyFacets,
      Vector.empty,
      0L,
      service.windowOf(None),
      15.minutes
    )
    val laterNow = OffsetDateTime.now(ticking)
    val labels = Presenter.results(outcome, unfiltered, laterNow).emptiness.toVector.flatMap(_.suggestions.map(_.label))
    assertEquals(labels, Vector("Widen to the last 7 days"))

  test("the results view reports an approximate total honestly"):
    val query = SearchQuery.parse("").getOrElse(fail("query"))
    val over = SearchOutcome(
      SearchPage(Vector(Fixtures.summary()), None),
      Fixtures.facets,
      Fixtures.buckets,
      SearchService.TotalCap.toLong + 1,
      TimeWindow(now.minusHours(24), now),
      1.hour
    )
    val results = Presenter.results(over, query, now)
    assertEquals(results.totalIsExact, false)
    assertEquals(results.statusLabel, "Showing 1 of 10,000+ events")

  test("the sort control flips direction and announces it"):
    val query = SearchQuery.parse("v=1&type=a").getOrElse(fail("query"))
    val outcome = SearchOutcome(
      SearchPage(Vector(Fixtures.summary()), None),
      Fixtures.facets,
      Fixtures.buckets,
      3L,
      TimeWindow(now.minusHours(24), now),
      1.hour
    )
    val results = Presenter.results(outcome, query, now)
    assertEquals(results.sortAria, "descending")
    assert(results.sortUrl.contains("sort=oldest"), results.sortUrl)

  // ---------------------------------------------------------------------------------------------------- detail

  test("a decodable event shows its refined observation"):
    val envelope = Envelope.decoder.decodeJson(Fixtures.rawEvent).getOrElse(fail("expected a CloudEvent"))
    val view = Presenter.observation(Observation.from(envelope))
    assertEquals(view.kind, "Telemetry")
    assertEquals(view.unrecognised, false)
    assertEquals(view.fields.map(_.label), Vector("device", "metric", "value", "unit"))

  test("an unrecognised event is not an error state and still carries a reason"):
    val raw = Fixtures.rawEvent.mapObject(_.add("type", io.circe.Json.fromString("com.example.never-seen")))
    val envelope = Envelope.decoder.decodeJson(raw).getOrElse(fail("expected a CloudEvent"))
    val view = Presenter.observation(Observation.from(envelope))
    assertEquals(view.kind, "Unrecognised")
    assertEquals(view.unrecognised, true)
    assertEquals(view.reason, Some("no decoder is registered for this event type and schema major"))

  test("a stored row that is not a CloudEvent is shown as undecodable, with the raw JSON intact"):
    val raw = io.circe.Json.obj("not" -> io.circe.Json.True)
    val view = Presenter.detail(EventDetail(Fixtures.summary(), raw), now, SearchQuery.lenient("v=1"))
    assertEquals(view.observation.kind, "Undecodable")
    assertEquals(view.extensions, Vector.empty)
    assertEquals(view.raw, raw.spaces2)

  test("extensions are listed by name, whatever order the stored JSON has them in"):
    val raw = Fixtures.rawEvent.mapObject(_.add("region", io.circe.Json.fromString("north")))
    val view = Presenter.detail(EventDetail(Fixtures.summary(), raw), now, SearchQuery.lenient("v=1"))
    assertEquals(view.extensions.map(_.label), Vector("region", "tenantid"))

  // -------------------------------------------------------------------------------------------------------- hx

  test("only a genuine htmx request, and never a history restore, asks for a fragment"):
    assertEquals(Hx.isFragment(FakeRequest("GET", "/events")), false)
    assertEquals(Hx.isFragment(FakeRequest("GET", "/events").withHeaders(Hx.RequestHeader -> "true")), true)
    assertEquals(Hx.isFragment(FakeRequest("GET", "/events").withHeaders(Hx.RequestHeader -> "TRUE")), true)
    assertEquals(Hx.isFragment(FakeRequest("GET", "/events").withHeaders(Hx.RequestHeader -> "false")), false)
    assertEquals(
      Hx.isFragment(
        FakeRequest("GET", "/events")
          .withHeaders(Hx.RequestHeader -> "true", Hx.HistoryRestoreHeader -> "true")
      ),
      false
    )

  test("varyOnHx merges rather than replacing an existing Vary"):
    import com.worxbend.ferrite.web.Hx.varyOnHx
    assertEquals(Results.Ok("x").varyOnHx.header.headers.get(Hx.Vary), Some(Hx.RequestHeader))
    assertEquals(
      Results.Ok("x").withHeaders(Hx.Vary -> "Accept-Encoding").varyOnHx.header.headers.get(Hx.Vary),
      Some(s"Accept-Encoding, ${Hx.RequestHeader}")
    )

  // ---------------------------------------------------------------------------------------------------- window

  test("a filter without time bounds gets the default window; one with bounds keeps them"):
    val service = Fixtures.service(Fixtures.StubRepository())
    val unbounded = service.windowOf(None)
    assertEquals(unbounded.until, now)
    assertEquals(unbounded.from, now.minusHours(24))
    assert(unbounded.endsNow)

    val from = OffsetDateTime.parse("2026-07-01T00:00:00Z")
    val until = OffsetDateTime.parse("2026-07-02T00:00:00Z")
    val bounded = com.worxbend.kernel.search.Filter.occurred(Some(from), Some(until)).getOrElse(fail("filter"))
    assertEquals(service.windowOf(Some(bounded)), TimeWindow(from, until, endsNow = false))

  test("a derived window endpoint stays inside the years RFC 3339 can spell"):
    val service = Fixtures.service(Fixtures.StubRepository())
    val late = OffsetDateTime.parse("9999-12-31T12:00:00Z")
    val fromOnly = com.worxbend.kernel.search.Filter.occurred(Some(late), None).getOrElse(fail("filter"))
    val window = service.windowOf(Some(fromOnly))
    assertEquals(window.from, late)
    assertEquals(window.until, OffsetDateTime.parse("9999-12-31T23:59:59.999999999Z"))
    assertEquals(Rfc3339.render(window.until), "9999-12-31T23:59:59.999999999Z")

    val early = OffsetDateTime.parse("0000-01-01T06:00:00Z")
    val untilOnly = com.worxbend.kernel.search.Filter.occurred(None, Some(early)).getOrElse(fail("filter"))
    assertEquals(service.windowOf(Some(untilOnly)), TimeWindow(OffsetDateTime.parse("0000-01-01T00:00:00Z"), early))

  test("facet dimension keys cover every dimension the repository can return"):
    assertEquals(Presenter.FacetKeys.map((dimension, _) => dimension).toSet, FacetDimension.values.toSet)

  test("tags are a facet of their own, counted by a separate pass and toggled like a dimension"):
    val query = SearchQuery.parse("v=1").getOrElse(fail("query"))
    val tags = Presenter.facets(Fixtures.facets, query).find(_.key == Presenter.TagKey).getOrElse(fail("tag facet"))
    val indoor = tags.entries.find(_.label == "indoor").getOrElse(fail("indoor"))
    assertEquals(indoor.selected, false)
    assert(indoor.url.exists(_.contains("tag=indoor")), indoor.url.toString)
