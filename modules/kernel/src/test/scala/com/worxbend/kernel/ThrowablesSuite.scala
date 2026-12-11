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

final class ThrowablesSuite extends munit.FunSuite:

  test("a message is the description"):
    assertEquals(Throwables.describe(IllegalStateException("broker gone")), "broker gone")

  test("a null or empty message falls back to the class name"):
    assertEquals(Throwables.describe(java.util.concurrent.TimeoutException()), "java.util.concurrent.TimeoutException")
    assertEquals(Throwables.describe(IllegalStateException("")), "java.lang.IllegalStateException")

  test("a cleanup failure rides along as suppressed and the primary still escapes"):
    val primary = IllegalStateException("open failed")
    val cleanup = IllegalArgumentException("close failed")
    val thrown = intercept[IllegalStateException](Throwables.preserving(primary)(throw cleanup))
    assert(thrown eq primary)
    assertEquals(thrown.getSuppressed.toList, List(cleanup))

  test("a clean cleanup rethrows the primary with nothing suppressed"):
    val primary = IllegalStateException("open failed")
    val ran = java.util.concurrent.atomic.AtomicBoolean(false)
    val thrown = intercept[IllegalStateException](Throwables.preserving(primary)(ran.set(true)))
    assert(thrown eq primary)
    assert(ran.get)
    assertEquals(thrown.getSuppressed.toList, Nil)
