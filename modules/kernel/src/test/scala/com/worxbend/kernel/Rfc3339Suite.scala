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

package com.worxbend.kernel

import com.worxbend.kernel.event.Generators
import java.time.OffsetDateTime
import java.time.ZoneOffset
import org.scalacheck.Prop.forAll

/** RFC 3339 rendering.
  *
  * The first test is the one that matters: it is the difference between ISO 8601 and RFC 3339, it is what
  * `OffsetDateTime.toString` gets wrong, and it is undetectable from inside a Scala-only round-trip.
  */
final class Rfc3339Suite extends munit.ScalaCheckSuite:

  test("seconds are always rendered, unlike OffsetDateTime.toString"):
    val whole = OffsetDateTime.parse("2018-04-05T17:31:00Z")
    assertEquals(whole.toString, "2018-04-05T17:31Z")
    assertEquals(Rfc3339.render(whole), "2018-04-05T17:31:00Z")

  test("a zero offset renders as Z and a non-zero one as ±HH:MM"):
    assertEquals(Rfc3339.render(OffsetDateTime.parse("2026-07-26T12:00:00+00:00")), "2026-07-26T12:00:00Z")
    assertEquals(Rfc3339.render(OffsetDateTime.parse("2026-07-26T12:00:00+05:45")), "2026-07-26T12:00:00+05:45")

  test("the producer's local offset survives — it is not normalised to UTC"):
    val local = OffsetDateTime.parse("2026-07-26T12:00:00+02:00")
    assertEquals(Rfc3339.parse(Rfc3339.render(local)), Right(local))
    assertNotEquals(Rfc3339.render(local), Rfc3339.render(local.withOffsetSameInstant(ZoneOffset.UTC)))

  test("a fractional second is kept but trailing zeros are trimmed"):
    assertEquals(Rfc3339.render(OffsetDateTime.parse("2026-07-26T12:00:00.500000000Z")), "2026-07-26T12:00:00.5Z")
    assertEquals(Rfc3339.render(OffsetDateTime.parse("2026-07-26T12:00:00.000Z")), "2026-07-26T12:00:00Z")

  test("nonsense is rejected rather than thrown"):
    assert(Rfc3339.parse("yesterday").isLeft)
    assert(Rfc3339.parse("").isLeft)
    assert(Rfc3339.parse("2026-07-26").isLeft)

  test("a year outside RFC 3339's four digits is rejected, not carried on towards a timestamptz"):
    // `OffsetDateTime.parse` accepts the ISO 8601 expanded year form, RFC 3339 does not, and neither does anything
    // downstream: `?from=%2B999999999-01-01T00:00:00Z` must not reach `occurred_at >= ?` as a bind parameter.
    assert(Rfc3339.parse("+999999999-01-01T00:00:00Z").isLeft)
    assert(Rfc3339.parse("+10000-01-01T00:00:00Z").isLeft)
    assert(Rfc3339.parse("-0001-01-01T00:00:00Z").isLeft)
    assert(Rfc3339.parse("-999999999-01-01T00:00:00Z").isLeft)

  test("the whole four-digit year range is still accepted"):
    assert(Rfc3339.parse("0000-01-01T00:00:00Z").isRight)
    assert(Rfc3339.parse("0001-01-01T00:00:00Z").isRight)
    assert(Rfc3339.parse("9999-12-31T23:59:59.999999999Z").isRight)

  test("the accepted range is exactly the range render can spell"):
    assert(Rfc3339.inRange(OffsetDateTime.parse("9999-12-31T23:59:59Z")))
    assert(!Rfc3339.inRange(OffsetDateTime.parse("+10000-01-01T00:00:00Z")))
    assert(!Rfc3339.inRange(OffsetDateTime.MAX))
    assert(!Rfc3339.inRange(OffsetDateTime.MIN))

  test("atOrAfterMin clamps below year 0000 to its first instant and leaves an in-range value alone"):
    val first = OffsetDateTime.parse("0000-01-01T00:00:00Z")
    assertEquals(Rfc3339.atOrAfterMin(first.minusSeconds(1)), first)
    assertEquals(Rfc3339.atOrAfterMin(first), first)

  test("atOrBeforeMax clamps past year 9999 to its last instant and leaves an in-range value alone"):
    val last = OffsetDateTime.parse("9999-12-31T23:59:59.999999999Z")
    assertEquals(Rfc3339.atOrBeforeMax(last.plusNanos(1)), last)
    assertEquals(Rfc3339.atOrBeforeMax(last), last)

  test("render refuses an expanded year and a non-zero offset second"):
    interceptMessage[IllegalArgumentException](
      "requirement failed: year 10000 is outside 0-9999 that RFC 3339 can spell"
    )(Rfc3339.render(OffsetDateTime.parse("+10000-01-01T00:00:00Z")))
    val noSecondsField = "requirement failed: an RFC 3339 offset is ±HH:MM and has no seconds field"
    interceptMessage[IllegalArgumentException](noSecondsField)(
      Rfc3339.render(OffsetDateTime.of(2026, 7, 26, 12, 0, 0, 0, ZoneOffset.ofTotalSeconds(3601)))
    )
    interceptMessage[IllegalArgumentException](noSecondsField)(
      Rfc3339.render(OffsetDateTime.of(2026, 7, 26, 12, 0, 0, 0, ZoneOffset.ofTotalSeconds(-61)))
    )

  property("render then parse is the identity"):
    forAll(Generators.genTime): timestamp =>
      Rfc3339.parse(Rfc3339.render(timestamp)) == Right(timestamp)

  property("rendering is idempotent through a parse"):
    forAll(Generators.genTime): timestamp =>
      val rendered = Rfc3339.render(timestamp)
      Rfc3339.parse(rendered).map(Rfc3339.render) == Right(rendered)
