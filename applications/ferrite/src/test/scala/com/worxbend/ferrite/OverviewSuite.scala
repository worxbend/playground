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

import com.worxbend.ferrite.overview.OverviewRange
import com.worxbend.ferrite.search.SearchQuery
import com.worxbend.ferrite.web.Urls
import com.worxbend.ferrite.web.view.OverviewPresenter
import com.worxbend.kernel.Rfc3339
import com.worxbend.kernel.search.Filter
import com.worxbend.observability.Telemetry
import com.worxbend.persistence.repository.RollupStep
import com.worxbend.persistence.repository.RollupTotals
import java.time.OffsetDateTime
import munit.FunSuite
import org.apache.pekko.stream.Materializer
import org.jsoup.Jsoup
import org.jsoup.nodes.Document
import play.api.http.Status
import play.api.mvc.AnyContentAsEmpty
import play.api.test.FakeRequest
import play.api.test.Helpers
import play.api.test.Helpers.contentAsString
import play.api.test.Helpers.defaultAwaitTimeout
import play.api.test.Helpers.status
import play.api.test.Helpers.writeableOf_AnyContentAsEmpty
import scala.jdk.CollectionConverters.*

/** The overview: the rollup's reader, and the page it feeds.
  *
  * Two properties are worth more than the rest here and most of the suite is about them.
  *
  * **It must read the rollup and not the fact table.** That is the entire justification for the materialized view; a
  * page that quietly went back to `events.cloud_event` would look identical and cost hundreds of times more, and
  * nothing but a test that counts who was asked can tell the difference.
  *
  * **Every element must be a way into `/events`, over the same window.** A dashboard number that links to a different
  * period shows a different total when clicked, and a user is right to conclude the dashboard is wrong.
  */
final class OverviewSuite extends FunSuite, TelemetryFixture:

  private given Materializer = Materializer(Fixtures.system)

  private def get(url: String): FakeRequest[AnyContentAsEmpty.type] = FakeRequest("GET", url)

  private def render(
    telemetry: Telemetry,
    url: String = Urls.Root,
    rollup: Fixtures.StubOverviewRepository = Fixtures.StubOverviewRepository()
  ): Document =
    val controller = Fixtures.overviewController(telemetry, rollup)
    val result = Helpers.call(controller.index, get(url))
    assertEquals(status(result), Status.OK)
    Jsoup.parse(contentAsString(result))

  // ------------------------------------------------------------------------------------------------ the data path

  withTelemetry.test("the page is served from the rollup, and the fact table is touched only for the alert feed"):
    telemetry =>
      val rollup = Fixtures.StubOverviewRepository()
      val events = Fixtures.StubRepository()
      val controller = Fixtures.overviewController(telemetry, rollup, events)
      assertEquals(status(Helpers.call(controller.index, get(Urls.Root))), Status.OK)

      assert(rollup.lastRequest.get().isDefined, "the volume series did not come from the rollup")
      assertEquals(
        rollup.asked.get().sorted(Ordering.by(_.ordinal)),
        Vector(
          com.worxbend.persistence.repository.RollupDimension.Type,
          com.worxbend.persistence.repository.RollupDimension.Source,
          com.worxbend.persistence.repository.RollupDimension.Severity
        ).sorted(Ordering.by(_.ordinal)),
        "every breakdown must come from the rollup"
      )
      // One fact-table read, and it is the alert feed: newest-first, bounded, and over the page's own window.
      val search = events.lastSearch.get().getOrElse(fail("the alert feed never queried the fact table"))
      assertEquals(search.sort, com.worxbend.persistence.search.SortDirection.Newest)
      assertEquals(search.limit, com.worxbend.ferrite.overview.OverviewService.AlertCount)
      assert(
        search.filter.toVector
          .flatMap(Filter.leaves)
          .contains(Filter.SeverityAtLeast(com.worxbend.ferrite.overview.OverviewService.AlertLevel)),
        s"the alert feed must narrow to the alert severity, not be a bare 'newest events': ${search.filter}"
      )
      // The facet and histogram passes belong to search and have no business running for a dashboard.
      assertEquals(events.lastFacets.get(), None)
      assertEquals(events.lastHistogram.get(), None)

  withTelemetry.test("the range parameter chooses the window and the bucket width, and an unknown one falls back"):
    telemetry =>
      def windowOf(url: String): (Long, RollupStep) =
        val rollup = Fixtures.StubOverviewRepository()
        val controller = Fixtures.overviewController(telemetry, rollup)
        assertEquals(status(Helpers.call(controller.index, get(url))), Status.OK)
        val request = rollup.lastRequest.get().getOrElse(fail("no overview request was built"))
        (java.time.Duration.between(request.from, request.until).toHours, request.step)

      val (dayHours, dayStep) = windowOf(Urls.Root)
      assertEquals(dayStep, RollupStep.Hour)
      assertEquals(dayHours, 24L)

      val (monthHours, monthStep) = windowOf(Urls.overview(s"${OverviewRange.Key}=30d"))
      assertEquals(monthStep, RollupStep.Day)
      // 30 days back from noon is noon; the Day grid floors that to midnight, so the window runs 12 hours longer.
      assertEquals(monthHours, 30L * 24 + 12)

      // A hand-edited range is not an error: the page says which range it is showing, so the worst case is that it
      // shows the default one. Refusing to render a dashboard over a typo would be the worse outcome.
      val (fallbackHours, fallbackStep) = windowOf(Urls.overview(s"${OverviewRange.Key}=fortnight"))
      assertEquals(fallbackStep, OverviewRange.Default.step)
      assertEquals(fallbackHours, dayHours)

  withTelemetry.test("the window start is aligned to the bucket grid, so bars do not shift between reloads"):
    telemetry =>
      def fromOf(url: String): OffsetDateTime =
        val rollup = Fixtures.StubOverviewRepository()
        val controller = Fixtures.overviewController(telemetry, rollup)
        assertEquals(status(Helpers.call(controller.index, get(url))), Status.OK)
        rollup.lastRequest.get().getOrElse(fail("no overview request was built")).from

      // The fixed clock sits on the hour, so an Hour-grid start cannot tell alignment from its absence. The 30-day
      // range can: noon minus 30 days is noon, and only the Day grid floors it to midnight.
      assertEquals(fromOf(Urls.Root), Fixtures.Now.minusDays(1))
      assertEquals(fromOf(Urls.overview(s"${OverviewRange.Key}=30d")), OffsetDateTime.parse("2026-06-26T00:00:00Z"))

  // ------------------------------------------------------------------------------------------------------ links

  /** The search a headline tile links to, found by its label so a reordered row cannot point a test at another tile. */
  private def tileQuery(document: Document, label: String): SearchQuery =
    val tile = document
      .select(".tiles .tile a.tile-link")
      .asScala
      .find(_.select(".tile-label").text() == label)
      .getOrElse(fail(s"no '$label' tile"))
    val href = tile.attr("href")
    SearchQuery.parse(href.drop(Urls.Events.length + 1)).getOrElse(fail(s"unparseable link: $href"))

  withTelemetry.test("every tile links to a search over the page's own window"): telemetry =>
    val rollup = Fixtures.StubOverviewRepository()
    val document = render(telemetry, rollup = rollup)
    val tiles = document.select(".tiles .tile a.tile-link")
    assert(tiles.size() >= 3, "expected the headline tiles")
    tiles.asScala.foreach { tile =>
      val href = tile.attr("href")
      assert(href.startsWith(s"${Urls.Events}?"), href)
      val query = SearchQuery.parse(href.drop(Urls.Events.length + 1)).getOrElse(fail(s"unparseable link: $href"))
      assert(query.raw.exists((key, _) => key == SearchQuery.FromKey), href)
      assert(query.raw.exists((key, _) => key == SearchQuery.UntilKey), href)
    }
    // The busiest-bucket tile narrows to its own bucket; the two totals must be over exactly the window they count.
    val request = rollup.lastRequest.get().getOrElse(fail("no overview request was built"))
    val window =
      Vector(SearchQuery.FromKey -> Rfc3339.render(request.from), SearchQuery.UntilKey -> Rfc3339.render(request.until))
    Vector("Events", "Errors").foreach { label =>
      val bounds =
        tileQuery(document, label).raw.filter((key, _) => key == SearchQuery.FromKey || key == SearchQuery.UntilKey)
      assertEquals(bounds, window, label)
    }

  withTelemetry.test("the errors tile narrows to the same severity the alert feed uses"): telemetry =>
    val query = tileQuery(render(telemetry), "Errors")
    assertEquals(
      query.raw.collectFirst { case (SearchQuery.SeverityKey, value) => value },
      Some(s">=${com.worxbend.ferrite.overview.OverviewService.AlertLevel.label}")
    )

  withTelemetry.test("a breakdown row is a link to the filtered search, and carries the dimension's own parameter"):
    telemetry =>
      val document = render(telemetry)
      val row = document.select("section[aria-labelledby=panel-source] .meter-row a.meter-label").first()
      assert(row != null, "expected a source breakdown row")
      val href = row.attr("href")
      val query = SearchQuery.parse(href.drop(Urls.Events.length + 1)).getOrElse(fail(href))
      assertEquals(
        query.raw.collectFirst { case ("source", value) => value },
        Some("https://gateway.worxbend.io/hall")
      )

  withTelemetry.test("a severity the filter grammar cannot express is rendered as text, not as a link that 400s"):
    telemetry =>
      // The rollup stores `coalesce(severity, 'none')`, and there is no `severity=>=none`. A link would be a 400 the
      // moment anybody clicked it.
      val document = render(telemetry)
      val labels = document.select("section[aria-labelledby=panel-severity] .meter-label").asScala.toVector
      val none = labels.find(_.text() == "none").getOrElse(fail("expected the 'none' severity row"))
      assertEquals(none.tagName(), "span")
      val error = labels.find(_.text() == "error").getOrElse(fail("expected the 'error' severity row"))
      assertEquals(error.tagName(), "a")
      assert(error.attr("href").contains("severity"), error.attr("href"))

  withTelemetry.test("a rollup that will not answer is a rendered failure, not an unhandled exception"): telemetry =>
    val controller = Fixtures.overviewController(telemetry, rollup = Fixtures.FailingOverviewRepository())
    val result = Helpers.call(controller.index, get(Urls.Root))
    assertEquals(status(result), Status.SERVICE_UNAVAILABLE)
    assert(contentAsString(result).contains("<html"), "the overview has one representation and it is a document")

  withTelemetry.test("every volume bar links to its own bucket, not to the whole window"): telemetry =>
    val document = render(telemetry)
    val bars = document.select(".volume .histogram-bar a")
    assertEquals(bars.size(), Fixtures.volume.size)
    val hrefs = bars.eachAttr("href").asScala.toVector
    assertEquals(hrefs.distinct.size, hrefs.size, "two bars linked to the same window")
    hrefs.foreach(href => assert(href.contains("from=") && href.contains("until="), href))

  // --- the chart's contract with app.js ---------------------------------------------------------------------------
  //
  // There is no JavaScript test tier, so these assertions ARE the contract. Every one of them pins something the
  // chart code reads by selector: break one and the canvas silently never mounts, leaving the bars in place — which
  // looks fine, which is exactly why it needs a test.

  withTelemetry.test("the bars are the chart and the canvas is the enhancement, not the other way round"): telemetry =>
    // The <ol> must be present and visible in the server-rendered HTML. Shipping an empty div for a script to fill
    // would leave the page's most informative element blank whenever JavaScript is off, blocked or still loading.
    val document = render(telemetry)
    val bars = document.select(".volume .histogram-bars")
    assertEquals(bars.size(), 1)
    assert(!bars.first().hasAttr("hidden"), "the fallback chart starts hidden, so a no-JS page shows nothing")
    val figure = document.select(".volume figure.chart")
    assertEquals(figure.size(), 1)
    assert(figure.first().hasAttr("hidden"), "the canvas starts visible, so a no-JS page shows an empty box")

  withTelemetry.test(
    "the series travels as an inert JSON island, which the CSP permits and a script literal would not"
  ): telemetry =>
    // script-src has no 'unsafe-inline', so the data cannot be an inline <script> literal. `application/json` is
    // data rather than script and is not governed by that directive — the whole reason for this shape.
    val document = render(telemetry)
    val island = document.select("script[data-chart-series=volume]")
    assertEquals(island.size(), 1)
    assertEquals(island.first().attr("type"), "application/json")
    val parsed = io.circe.parser.parse(island.first().data()).getOrElse(fail("the island is not valid JSON"))
    val times = parsed.hcursor.get[Vector[Long]]("t").getOrElse(fail("no t series"))
    val values = parsed.hcursor.get[Vector[Long]]("v").getOrElse(fail("no v series"))
    assertEquals(times.size, Fixtures.volume.size)
    assertEquals(times.size, values.size, "the two columns must be the same length or uPlot draws nothing")
    assert(parsed.hcursor.get[Long]("widthSeconds").exists(_ > 0L), "the bucket width is needed to size the bars")

  withTelemetry.test("the chart data and the bars describe the same series"): telemetry =>
    // Two renderings of one dataset is two chances to disagree. If they ever do, the canvas and the table beside it
    // tell different stories and only one of them is right.
    val document = render(telemetry)
    val island = document.select("script[data-chart-series=volume]").first()
    val values = io.circe.parser
      .parse(island.data())
      .flatMap(_.hcursor.get[Vector[Long]]("v"))
      .getOrElse(fail("no series"))
    assertEquals(values.sum, Fixtures.volume.map(_.events).sum)

  withTelemetry.test("the mount point and readout the chart code looks for are present"): telemetry =>
    val document = render(telemetry)
    assertEquals(document.select(".volume figure.chart[data-chart=volume]").size(), 1)
    assertEquals(document.select(".volume .chart-canvas").size(), 1)
    assertEquals(document.select(".volume .chart-readout").size(), 1)

  test("a filter value that tries to close the script element cannot"):
    // The concrete attack: the drill-down URLs in the island are built from the user's own filter, so a value of
    // `</script><img src=x onerror=alert(1)>` would terminate the element early and the rest would parse as markup.
    // Escaping `<` and `>` as \uXXXX keeps it inside a JSON string. This asserts the *payload* is neutralised, not
    // merely that the escape function was called.
    val hostile = "</script><img src=x onerror=alert(1)>"
    val bar = com.worxbend.ferrite.web.view.Bar(
      start = java.time.OffsetDateTime.parse("2026-08-01T00:00:00Z"),
      startLabel = "00:00",
      count = 1L,
      countLabel = "1",
      heightClass = "h-100",
      url = s"/events?v=1&device=$hostile",
      errors = Some(0L)
    )
    val histogram = com.worxbend.ferrite.web.view.Histogram(Vector(bar), "1h", "a", "b", "1", empty = false)
    val json = histogram.seriesJson
    assert(!json.contains("</script"), json)
    assert(!json.contains("<"), json)
    // And it still decodes to the original string, so the chart navigates where the bar links.
    val decoded = io.circe.parser.parse(json).flatMap(_.hcursor.get[Vector[String]]("u")).getOrElse(fail("bad JSON"))
    assert(decoded.head.contains(hostile), decoded.head)

  withTelemetry.test("the overview drives nothing through htmx, because it has no results region to swap"): telemetry =>
    // An hx-target that matches nothing is a click that silently does nothing — the worst possible failure for a
    // control, because it looks like the data is missing rather than like the page is wrong.
    val document = render(telemetry)
    assertEquals(document.select("[hx-get]").size(), 0)
    assertEquals(document.select("[hx-target]").size(), 0)

  // ----------------------------------------------------------------------------------------------------- honesty

  withTelemetry.test("the page always states how fresh the rollup is"): telemetry =>
    // The default stub's newest bucket is `Fixtures.Now`: a populated rollup, stated plainly and not raised as an alert.
    val note = render(telemetry).select(".overview-freshness")
    assertEquals(note.text(), OverviewPresenter.freshness(Some(Fixtures.Now)))
    assertEquals(note.hasAttr("role"), false)

  withTelemetry.test("an unrefreshed rollup is called out as an operational fact, not left to be inferred from zeroes"):
    telemetry =>
      val rollup = Fixtures.StubOverviewRepository(newest = None)
      val controller = Fixtures.overviewController(telemetry, rollup)
      val document = Jsoup.parse(contentAsString(Helpers.call(controller.index, get(Urls.Root))))
      val note = document.select(".overview-freshness")
      assertEquals(note.attr("role"), "alert")
      assert(note.text().contains("no rows"), note.text())

  test("a rollup that merely looks old is not called an alarm"):
    // On a quiet system the newest bucket being hours old is the correct answer. An alarm that fires on quiet is an
    // alarm people turn off.
    val note = OverviewPresenter.freshness(Some(Fixtures.Now.minusDays(3)))
    assert(note.contains("rollup-refresh"), note)
    assertEquals(OverviewPresenter.page(overviewValue, Fixtures.Now).stale, false)

  // ----------------------------------------------------------------------------------------------- accessibility

  withTelemetry.test("the page has landmarks, a focusable heading and a labelled range selector"): telemetry =>
    val document = render(telemetry)
    assertEquals(document.select("main#main").size(), 1)
    assertEquals(document.select("#overview-heading").attr("tabindex"), "-1")
    assertEquals(document.select("nav.range-picker[aria-label]").size(), 1)
    assertEquals(document.select("nav.range-picker a[aria-current=page]").size(), 1)
    // Every panel is a section named by its own heading, so a screen reader can jump between them.
    document.select("section.panel").asScala.foreach { panel =>
      val labelled = panel.attr("aria-labelledby")
      assert(labelled.nonEmpty, "a panel with no accessible name")
      assertEquals(document.select(s"#$labelled").size(), 1, s"no heading with id $labelled")
    }

  withTelemetry.test("the nav marks the overview as the current page"): telemetry =>
    val document = render(telemetry)
    assertEquals(document.select("nav.app-nav a[aria-current=page]").text(), "Overview")

  test("one error in 250 events is not rendered as zero percent of traffic"):
    val query = SearchQuery.parse("").getOrElse(fail("query"))
    val rare = overviewValue.copy(totals = RollupTotals(250L, 1L))
    val none = overviewValue.copy(totals = RollupTotals(250L, 0L))
    val alerts = OverviewPresenter.alertQuery(query)
    val rareDetail =
      OverviewPresenter.tiles(rare, query, alerts).find(_.label == "Errors").getOrElse(fail("errors")).detail
    val noneDetail =
      OverviewPresenter.tiles(none, query, alerts).find(_.label == "Errors").getOrElse(fail("errors")).detail
    assert(rareDetail.startsWith("<1%"), rareDetail)
    assert(noneDetail.startsWith("0%"), noneDetail)

  private def overviewValue: com.worxbend.ferrite.overview.Overview =
    com.worxbend.ferrite.overview.Overview(
      range = OverviewRange.Default,
      window = com.worxbend.ferrite.search.TimeWindow(Fixtures.Now.minusHours(24), Fixtures.Now),
      totals = com.worxbend.persistence.repository.RollupTotals(17L, 5L),
      volume = Fixtures.volume,
      types = Fixtures.slices(com.worxbend.persistence.repository.RollupDimension.Type),
      sources = Fixtures.slices(com.worxbend.persistence.repository.RollupDimension.Source),
      severities = Fixtures.slices(com.worxbend.persistence.repository.RollupDimension.Severity),
      alerts = Vector(Fixtures.summary()),
      freshness = Some(Fixtures.Now.minusDays(3))
    )
