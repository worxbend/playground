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

package com.worxbend.eventing

import scala.jdk.CollectionConverters.*

/** The producer settings that are correctness properties of the wire contract, not tuning knobs (ADR §4.3). */
class KafkaCodecsSuite extends munit.FunSuite:

  test("an override cannot turn off acks=all or idempotence, but passes every other key through"):
    val overrides = Map("acks" -> "1", "enable.idempotence" -> "false", "bootstrap.servers" -> "b:9092")
    val config = KafkaCodecs.producerConfig(overrides).asScala.toMap
    assertEquals(config, KafkaCodecs.producerDefaults + ("bootstrap.servers" -> "b:9092"))
    assertEquals(config.get("acks"), Some("all"))
    assertEquals(config.get("enable.idempotence"), Some("true"))
