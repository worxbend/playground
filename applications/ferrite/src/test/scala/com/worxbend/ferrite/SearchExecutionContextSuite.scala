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

import com.typesafe.config.ConfigFactory
import com.worxbend.ferrite.search.SearchExecutionContext
import munit.FunSuite

/** The search dispatcher and the read pool it feeds are one number written in two files.
  *
  * The dispatcher size lives in ferrite's `application.conf`, the pool size in persistence's `reference.conf`, and
  * nothing at runtime compares them: a mismatch boots, serves, and only shows under load. This suite reads the same
  * merged configuration `Fixtures.system` boots with, so raising one value without the other fails the build.
  */
final class SearchExecutionContextSuite extends FunSuite:

  test("the search dispatcher has exactly one thread per read-pool connection"):
    val config = ConfigFactory.load()
    assertEquals(
      config.getInt(s"${SearchExecutionContext.Name}.thread-pool-executor.fixed-pool-size"),
      config.getInt("database.read.maximum-pool-size"),
      "more threads than connections block in getConnection and turn backpressure into connectionTimeout errors; " +
        "fewer leave connections that can never be used"
    )
