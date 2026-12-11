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

package com.worxbend.kernel.search

import com.worxbend.kernel.event.Generators.force
import io.circe.Json
import io.circe.parser
import java.time.OffsetDateTime
import org.scalacheck.Prop.forAll
import org.scalacheck.Prop.propBoolean

/** The smart constructors.
  *
  * Each rejection below corresponds to a filter that would compile to valid SQL and return a wrong answer silently — an
  * empty `= ANY('{}')`, an inverted `BETWEEN`, an unbounded `WHERE` that prunes no partitions. Those are the ones worth
  * making unrepresentable; a syntax error would have announced itself.
  */
final class FilterSuite extends munit.ScalaCheckSuite:

  private val t0 = OffsetDateTime.parse("2026-07-01T00:00:00Z")
  private val t1 = OffsetDateTime.parse("2026-08-01T00:00:00Z")

  private def refusedWith[A](result: Either[String, A], prefix: String): Unit =
    assert(result.left.exists(_.startsWith(prefix)), clue(result))

  test("a time range with no bounds is rejected"):
    assertEquals(Filter.occurred(None, None), Left("a time range needs at least one bound"))

  test("an inverted or empty time range is rejected"):
    refusedWith(Filter.occurred(Some(t1), Some(t0)), "time range is empty")
    refusedWith(Filter.occurred(Some(t0), Some(t0)), "time range is empty")

  test("a half-open time range is accepted"):
    assert(Filter.occurred(Some(t0), None).isRight)
    assert(Filter.occurred(None, Some(t1)).isRight)
    assert(Filter.occurred(Some(t0), Some(t1)).isRight)

  test("a time bound outside the storable range is rejected, like every other leaf's value"):
    // `Rfc3339.parse` guards the permalink, but this leaf is also built directly — by the histogram narrowing links
    // and by any future caller — so the bound is the constructor's, not the codec's. A year 999999999 bound compiles
    // to `occurred_at >= ?` and PostgreSQL answers `22008 datetime field overflow`.
    val far = OffsetDateTime.parse("+999999999-01-01T00:00:00Z")
    refusedWith(Filter.occurred(Some(far), None), "time bound '")
    refusedWith(Filter.occurred(None, Some(far)), "time bound '")
    refusedWith(Filter.occurred(Some(t0), Some(far)), "time bound '")
    refusedWith(Filter.occurred(Some(OffsetDateTime.MIN), Some(t0)), "time bound '")

  test("the last instant a four-digit year can name is still a legal bound"):
    assert(Filter.occurred(Some(t0), Some(OffsetDateTime.parse("9999-12-31T23:59:59Z"))).isRight)

  test("empty and blank value lists are rejected"):
    assertEquals(Filter.typeIn(Nil), Left("at least one value is required"))
    assertEquals(Filter.deviceIn(Vector("a", " ")), Left("values must not be blank"))
    assertEquals(Filter.roomIn(Vector("")), Left("values must not be blank"))

  test("value lists are deduplicated and sorted so the AST is canonical"):
    assertEquals(Filter.typeIn(Vector("b", "a", "b")), Filter.typeIn(Vector("a", "b")))
    Filter.typeIn(Vector("b", "a", "b")) match
      case Right(Filter.TypeIn(vs)) => assertEquals(vs: Vector[String], Vector("a", "b"))
      case other                    => fail(s"expected a TypeIn, got $other")

  test("tags are validated element by element"):
    assertEquals(Filter.tagsAll(Nil), Left("at least one tag is required"))
    assertEquals(Filter.tagsAll(Vector("ok", "not ok")), Left("'not ok' is not a tag"))
    assert(Filter.tagsAll(Vector("ok", "floor-1", "hvac:zone")).isRight)

  test("a tag is capped at 64 characters, at the bound and not only far past it"):
    assert(Filter.tagsAll(Vector("a" * 64)).isRight)
    assertEquals(Filter.tagsAll(Vector("a" * 65)), Left(s"'${"a" * 65}' is not a tag"))

  test("extension names must obey the CloudEvents rule and carry a value"):
    assert(Filter.extensionEq("tenantid", "acme").isRight)
    refusedWith(Filter.extensionEq("TenantId", "acme"), "'TenantId' is not a CloudEvents extension name")
    refusedWith(Filter.extensionEq("tenant-id", "acme"), "'tenant-id' is not a CloudEvents extension name")
    refusedWith(
      Filter.extensionEq("thisnameiswaytoolongforacloudevent", "acme"),
      "'thisnameiswaytoolongforacloudevent' is not a CloudEvents extension name"
    )
    assertEquals(Filter.extensionEq("tenantid", ""), Left("an extension filter needs a value"))

  test("an extension value is length-capped, because it arrives from a URL"):
    assert(Filter.extensionEq("tenantid", "a" * ExtValue.MaxLength).isRight)
    assertEquals(
      Filter.extensionEq("tenantid", "a" * (ExtValue.MaxLength + 1)),
      Left(s"an extension value must be at most ${ExtValue.MaxLength} characters")
    )
    // A `traceparent` — the longest value any spec-defined extension carries — must fit with room to spare.
    assert(Filter.extensionEq("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").isRight)

  test("payload paths reject anything that is not an identifier segment"):
    assert(Filter.payloadCmp("temperature", NumOp.Gt, BigDecimal(21)).isRight)
    assert(Filter.payloadCmp("sensor.temperature", NumOp.Gt, BigDecimal(21)).isRight)
    assertEquals(Filter.payloadCmp("", NumOp.Gt, BigDecimal(21)), Left("'' is not a payload path segment"))
    assertEquals(Filter.payloadCmp("a b", NumOp.Gt, BigDecimal(21)), Left("'a b' is not a payload path segment"))
    assertEquals(Filter.payloadCmp("1st", NumOp.Gt, BigDecimal(21)), Left("'1st' is not a payload path segment"))
    assertEquals(
      Filter.payloadCmp("a'; DROP TABLE events.cloud_event; --", NumOp.Gt, BigDecimal(21)),
      Left("'a'; DROP TABLE events' is not a payload path segment")
    )
    assertEquals(
      Filter.payloadCmp("a.b.c.d.e.f.g.h.i", NumOp.Gt, BigDecimal(21)),
      Left(s"a payload path may have at most ${JsonPath.MaxSegments} segments")
    )
    assert(Filter.payloadCmp(Vector.fill(JsonPath.MaxSegments)("a").mkString("."), NumOp.Gt, BigDecimal(21)).isRight)

  test("a comparison value is bounded in both directions, so its rendered form is bounded too"):
    // Neither bound can be reached by a sensor reading. Both can be reached by a hand-edited permalink, and the
    // rendered length is `precision + |scale|`, so an unbounded scale is a multi-gigabyte string built out of a URL.
    assert(NumLit(BigDecimal("21.5")).isRight)
    val tooManyPlaces = s"a payload comparison value may have at most ${NumLit.MaxScale} decimal places"
    assertEquals(NumLit(BigDecimal("1E+2000000000")), Left(tooManyPlaces))
    assertEquals(NumLit(BigDecimal("1E-2000000000")), Left(tooManyPlaces))
    // `BigDecimal(String)` is exact in Scala 2.13+ — it does not round to the default MathContext — so a 39-digit
    // literal from a URL really does arrive with 39 significant digits and really is rejected here.
    assertEquals(
      NumLit(BigDecimal("1" * (NumLit.MaxPrecision + 1))),
      Left(s"a payload comparison value may have at most ${NumLit.MaxPrecision} significant digits")
    )
    assert(NumLit(BigDecimal("1" * NumLit.MaxPrecision)).isRight)
    assertEquals(Filter.payloadCmp("t", NumOp.Gt, BigDecimal("1E+2000000000")), Left(tooManyPlaces))
    // The widest accepted value still renders short enough to read.
    val widest = force(NumLit(BigDecimal("1E-18")))
    assertEquals(widest.bigDecimal.toPlainString, "0.000000000000000001")

  property("NumLit is idempotent and canonical"):
    // Compared as `java.math.BigDecimal`, whose `equals` sees scale: Scala's `==` calls `1E+8` and `100000000` equal,
    // which is exactly the difference canonicalising removes and `sortKey`'s `toString` tie-break would see.
    forAll(FilterGenerators.genNumber): number =>
      val once = NumLit(number).map(_.bigDecimal)
      val twice = NumLit(number).flatMap(n => NumLit(n)).map(_.bigDecimal)
      val fromPlain = NumLit(BigDecimal(number.bigDecimal.toPlainString)).map(_.bigDecimal)
      (twice == once) :| s"re-validating $once gave $twice" &&
      (fromPlain == once) :| s"the plain spelling of $number gave $fromPlain, not $once"

  test("a validated path renders a jsonpath expression with nothing to escape"):
    val path = force(JsonPath.parse("sensor.temperature"))
    val value = force(NumLit(BigDecimal("21.5")))
    assertEquals(path.jsonPath, "$.sensor.temperature")
    assertEquals(path.jsonPathPredicate(NumOp.Gte, value), "$.sensor.temperature ? (@ >= 21.5)")
    assert(!path.jsonPathPredicate(NumOp.Gt, value).contains("'"))

  test("payload containment must be a bounded JSON object"):
    assert(Filter.payloadContains(Json.obj("room" -> Json.fromString("kitchen"))).isRight)
    val notAnObject = Left("a payload containment filter must be a JSON object")
    assertEquals(Filter.payloadContains(Json.fromString("kitchen")), notAnObject)
    assertEquals(Filter.payloadContains(Json.arr(Json.fromInt(1))), notAnObject)
    def nested(depth: Int): Json = (0 until depth).foldLeft(Json.obj())((acc, _) => Json.obj("n" -> acc))
    assert(Filter.payloadContains(nested(JsonLit.MaxDepth)).isRight)
    assertEquals(
      Filter.payloadContains(nested(JsonLit.MaxDepth + 1)),
      Left(s"a payload containment filter may nest at most ${JsonLit.MaxDepth} deep")
    )

  test("free text is trimmed, must be non-blank, and is length-capped"):
    assertEquals(Filter.fullText("   "), Left("search text must not be blank"))
    assert(Filter.fullText("a" * UserText.MaxLength).isRight)
    assertEquals(
      Filter.fullText("a" * (UserText.MaxLength + 1)),
      Left(s"search text must be at most ${UserText.MaxLength} characters")
    )
    assertEquals(Filter.fullText("  kitchen  "), Filter.fullText("kitchen"))

  test("operators the user would actually type are accepted"):
    assertEquals(NumOp.parse(">="), Some(NumOp.Gte))
    assertEquals(NumOp.parse("="), Some(NumOp.Eq))
    assertEquals(NumOp.parse("<>"), Some(NumOp.Ne))
    assertEquals(NumOp.parse("=>"), None)

  test("severity accepts the aliases the SQL rank function folds"):
    assertEquals(Severity.parse("WARNING"), Right(Severity.Warn))
    assertEquals(Severity.parse("emergency"), Right(Severity.Fatal))
    assertEquals(Severity.rank("crit"), Some(60))
    assertEquals(Severity.rank("nonsense"), None)
    refusedWith(Severity.parse("nonsense"), "unknown severity 'nonsense'")

  test("severity ranks match the SQL function in ADR §5"):
    val ddl = Map(
      "debug" -> 10,
      "info" -> 20,
      "notice" -> 30,
      "warn" -> 40,
      "warning" -> 40,
      "error" -> 50,
      "critical" -> 60,
      "alert" -> 70,
      "fatal" -> 80,
      "emergency" -> 80
    )
    ddl.foreach((label, rank) => assertEquals(Severity.rank(label), Some(rank), s"rank of '$label'"))

  test("boolean nodes collapse their degenerate cases"):
    val leaf = Filter.severityAtLeast(Severity.Warn)
    assertEquals(Filter.and(Nil), Left("and requires at least one filter"))
    assertEquals(Filter.or(Nil), Left("or requires at least one filter"))
    assertEquals(Filter.and(Vector(leaf)), Right(leaf))
    assertEquals(Filter.or(Vector(leaf)), Right(leaf))
    assertEquals(Filter.and(Vector(leaf, leaf)), Right(leaf))

  test("nested conjunctions are flattened so one filter has one representation"):
    val a = force(Filter.typeIn(Vector("a")))
    val b = force(Filter.deviceIn(Vector("b")))
    val c = Filter.severityAtLeast(Severity.Error)
    val nested = Filter.and(Vector(force(Filter.and(Vector(a, b))), c))
    assertEquals(nested, Filter.and(Vector(c, b, a)))

  test("double negation is eliminated"):
    val leaf = Filter.severityAtLeast(Severity.Warn)
    assertEquals(Filter.not(Filter.not(leaf)), leaf)
    assertEquals(Filter.not(leaf), Filter.Not(leaf))

  property("conjunction is commutative in its representation, not merely in its meaning"):
    forAll(FilterGenerators.genFlatFilter): filter =>
      val leaves = Filter.leaves(filter)
      Filter.and(leaves.reverse) == Filter.and(leaves)

  /** `And`, `Or` and `Not` are ordinals 0-2; every leaf case follows them, which is also what makes `sortKey` produce
    * the permalink parameter order of ADR §6.3.
    */
  property("leaves of a flat filter contain no boolean nodes"):
    forAll(FilterGenerators.genFlatFilter): filter =>
      Filter.leaves(filter).forall(leaf => leaf.ordinal >= 3)

  test("JsonLit parsing rejects text that is not JSON"):
    refusedWith(JsonLit.parse("{oops"), "not JSON: ")
    assert(JsonLit.parse("""{"a":1}""").isRight)
    assertEquals(JsonLit.parse("""{"a":1}""").map(_.noSpaces), Right("""{"a":1}"""))
    assert(parser.parse("""{"a":1}""").toOption.flatMap(j => JsonLit(j).toOption).isDefined)
