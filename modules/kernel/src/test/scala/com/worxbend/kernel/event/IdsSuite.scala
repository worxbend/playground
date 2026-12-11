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

/** The context-attribute smart constructors.
  *
  * The messages are pinned, not just the `Left`: an `isLeft` check stays green when a constructor rejects for the wrong
  * reason, and "empty" versus "blank" is the one hint that tells a missing field from a padded one.
  */
final class IdsSuite extends munit.FunSuite:

  test("an empty and a blank attribute are refused with different messages"):
    assertEquals(EventId(""), Left("id must not be empty"))
    assertEquals(EventId("  "), Left("id must not be blank"))

  test("a source must be a URI-reference, and a relative one is enough"):
    assert(Source("a b").left.exists(_.startsWith("source is not a URI-reference")), clue(Source("a b")))
    assertEquals(Source("/gateways/1").map(s => s: String), Right("/gateways/1"))

  test("a datacontenttype must be a media type, parameters allowed"):
    assertEquals(ContentType("json"), Left("datacontenttype 'json' is not a media type"))
    assertEquals(
      ContentType("application/json; charset=utf-8").map(ct => ct: String),
      Right("application/json; charset=utf-8")
    )
