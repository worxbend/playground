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

package com.worxbend.kernel.event

/** `dataschema` parsing.
  *
  * `major` is half the decoder-registry key, so a URI that silently stops yielding a version changes which decoder runs.
  * The cases pin today's derived views, including the ones that yield nothing and so fall back to
  * [[Observation.DefaultMajor]].
  */
final class SchemaRefSuite extends munit.FunSuite:

  private def ref(raw: String): SchemaRef = SchemaRef.parse(raw).fold(e => fail(e), identity)

  test("a trailing major.minor.patch yields version, name and major"):
    val schema = ref("https://schemas.worxbend.io/iot/telemetry/1.7.3")
    assertEquals(schema.version, Some(SemVer(1, 7, 3)))
    assertEquals(schema.name, Some("telemetry"))
    assertEquals(schema.major, Some(1))

  test("a pre-release suffix yields no version, so no name and no major"):
    val schema = ref("https://schemas.worxbend.io/iot/telemetry/2.0.0-rc1")
    assertEquals(schema.version, None)
    assertEquals(schema.name, None)
    assertEquals(schema.major, None)

  test("a URN carries no path segments to read a version from"):
    val schema = ref("urn:worxbend:telemetry:1.0.0")
    assertEquals(schema.version, None)
    assertEquals(schema.major, None)

  test("a bare host yields nothing, not the host as a name"):
    val schema = ref("https://schemas.worxbend.io")
    assertEquals(schema.version, None)
    assertEquals(schema.name, None)

  test("a version with no segment before it has no name"):
    val schema = ref("https://schemas.worxbend.io/1.2.3")
    assertEquals(schema.version, Some(SemVer(1, 2, 3)))
    assertEquals(schema.name, None)

  test("equality is on the raw URI alone"):
    assertNotEquals(ref("https://s.io/t/1.0.0"), ref("https://s.io/t/1.0.0/"))
    assertEquals(ref("https://s.io/t/1.0.0"), ref("https://s.io/t/1.0.0"))

  test("SemVer.parse refuses pre-release, build metadata and a missing patch"):
    assertEquals(SemVer.parse("1.2.3"), Some(SemVer(1, 2, 3)))
    assertEquals(SemVer.parse("1.2.0-rc1"), None)
    assertEquals(SemVer.parse("1.2.0+build"), None)
    assertEquals(SemVer.parse("1.2"), None)
    assertEquals(SemVer.parse("v1.2.3"), None)

  test("SemVer orders by major, then minor, then patch"):
    assert(SemVer(1, 9, 9) < SemVer(2, 0, 0))
    assert(SemVer(1, 2, 9) < SemVer(1, 3, 0))
    assert(SemVer(1, 2, 3) < SemVer(1, 2, 4))
    assertEquals(SemVer(1, 2, 3).compare(SemVer(1, 2, 3)), 0)
