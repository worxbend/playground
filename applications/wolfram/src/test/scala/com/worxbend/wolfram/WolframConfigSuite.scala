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

package com.worxbend.wolfram

import com.worxbend.kernel.event.Topics

/** The shipped `application.conf`, parsed.
  *
  * A publisher whose topic name has a typo produces cleanly into a topic nobody consumes, and cobalt starts cleanly and
  * receives nothing (kernel's `Topics` says so in as many words). Asserting the shipped default against kernel's
  * constant is what turns that into a failing test. It runs without `KAFKA_TOPIC` set, so the value under test is the
  * default, not an override.
  */
final class WolframConfigSuite extends munit.FunSuite:

  private val config: WolframConfig =
    WolframConfig
      .load()
      .fold(failures => fail(s"the shipped configuration does not parse: ${failures.prettyPrint()}"), identity)

  test("the topic is kernel's constant and not a re-typed string"):
    assertEquals(config.publisher.topic, Topics.CloudEvents)
