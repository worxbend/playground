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

package com.worxbend.observability

/** Invariants of the shared vocabulary.
  *
  * The point of `Meters` is that three services and one dashboard agree on strings. These tests guard the two ways that
  * agreement silently breaks: a name that Micrometer's Prometheus convention mangles into a different timeseries than
  * the author expected, and two constants that collide so an edit to one appears to have no effect.
  */
final class MetersSuite extends munit.FunSuite:

  /** Every meter name in the vocabulary, discovered rather than listed.
    *
    * **This used to be a hand-written list, and it was wrong.** Three meters had been added to `Meters` without being
    * added here — `consume.batch.latency`, `dlq.replay.operations`, `dlq.replay.records` — so the naming and collision
    * invariants below silently did not cover them. A list that must be kept in step with a set of constants is a list
    * that drifts, and the drift is invisible: the suite stays green, because it is still checking the names it knows.
    *
    * Reflection is the wrong tool almost everywhere and the right one here. `Meters` is a flat object of `String`
    * constants with no companion structure to fold over, and the alternative — a macro, or restructuring the vocabulary
    * into an enum — would change production code to serve a test. The predicate is narrow: a public no-arg method on
    * `Meters` returning `String`, minus the two that are URL paths and are asserted separately.
    */
  private val meterNames: List[String] =
    stringConstants(Meters).map(_._2).filterNot(_.startsWith("/")).sorted

  /** The public no-arg `String` members of an object, paired with their names. */
  private def stringConstants(owner: AnyRef): List[(String, String)] =
    owner.getClass.getDeclaredMethods.toList
      .filter(method => method.getParameterCount == 0 && method.getReturnType == classOf[String])
      .map(method => method.getName -> method.invoke(owner).asInstanceOf[String])

  /** Every tag key, discovered for the reason `meterNames` is: the hand-written list this replaced had already missed
    * `command`, `direction`, `method`, `status` and `page`.
    *
    * `AuthReason` is excluded by name because it is a documented alias of `Reason` — the same key on purpose — and
    * would otherwise read as a collision.
    */
  private val tagKeys: List[String] =
    stringConstants(Meters.TagKeys).filterNot((name, _) => name == "AuthReason").map(_._2).sorted

  test("meter names use Micrometer's dot convention, not the Prometheus spelling"):
    // Hard-coding underscores here would produce doubled names the day a second registry with a different naming
    // convention is added.
    meterNames.foreach: name =>
      assert(!name.contains("_"), s"$name is spelled for Prometheus, not for Micrometer")
      assert(name == name.toLowerCase, s"$name is not lower case")
      assert(name.matches("[a-z][a-z0-9.]*[a-z0-9]"), s"$name is not a valid dotted meter name")

  test("no two meter constants collide"):
    assertEquals(meterNames.distinct.size, meterNames.size, s"two meters share a name: $meterNames")

  test("the discovered vocabulary covers every meter the services emit"):
    // A guard on the guard: if the reflection above ever stops finding meters — a refactor to `def`s with arguments,
    // a move into a nested object — every invariant in this suite would pass vacuously over an empty list. Naming a
    // few known members keeps that failure loud. The count is a lower bound on purpose; adding a meter must not
    // require editing a test.
    assert(meterNames.sizeIs >= 20, s"only ${meterNames.size} meters discovered — has Meters been restructured?")
    List(
      Meters.IngestReceived,
      Meters.ConsumeBatchLatency,
      Meters.DlqReplayOperations,
      Meters.DlqReplayRecords,
      Meters.HttpServerRequests
    ).foreach(name => assert(meterNames.contains(name), s"$name was not discovered"))

  test("no two tag keys collide"):
    assertEquals(tagKeys.distinct.size, tagKeys.size, s"two tag keys share a name: $tagKeys")

  test("the discovered tag keys cover the ones the services tag with"):
    // The same guard on the guard as for meter names: an empty discovery would make the collision test vacuous.
    assert(tagKeys.sizeIs >= 15, s"only ${tagKeys.size} tag keys discovered — has Meters.TagKeys been restructured?")
    List(Meters.TagKeys.EventType, Meters.TagKeys.Reason, Meters.TagKeys.Uri, Meters.TagKeys.Page).foreach: key =>
      assert(tagKeys.contains(key), s"$key was not discovered")

  test("the AuthReason alias is the Reason key, so auth and rejection panels group by one label"):
    assertEquals(Meters.TagKeys.AuthReason, Meters.TagKeys.Reason)

  test("HTTP outcomes bucket by status class, and anything outside 100-599 is UNKNOWN"):
    val cases = List(
      -1 -> Meters.HttpOutcomes.Unknown,
      99 -> Meters.HttpOutcomes.Unknown,
      100 -> Meters.HttpOutcomes.Informational,
      199 -> Meters.HttpOutcomes.Informational,
      200 -> Meters.HttpOutcomes.Success,
      299 -> Meters.HttpOutcomes.Success,
      300 -> Meters.HttpOutcomes.Redirection,
      399 -> Meters.HttpOutcomes.Redirection,
      400 -> Meters.HttpOutcomes.ClientError,
      499 -> Meters.HttpOutcomes.ClientError,
      500 -> Meters.HttpOutcomes.ServerError,
      599 -> Meters.HttpOutcomes.ServerError,
      600 -> Meters.HttpOutcomes.Unknown
    )
    cases.foreach((status, expected) => assertEquals(Meters.HttpOutcomes.of(status), expected, s"status $status"))
    // Micrometer's own spelling, which a dashboard written for its HTTP instrumentation queries by hand.
    assertEquals(Meters.HttpOutcomes.ClientError, "CLIENT_ERROR")

  test("the uninstrumented paths are the scrape and health endpoints"):
    // Leaving these in http.server.requests inflates request rate and gives the scrape endpoint a timeseries
    // describing itself (ADR §7.1).
    assertEquals(Meters.UninstrumentedPaths, Set("/metrics", "/health"))

  test("closed tag-value sets are distinct, stable kebab-case categories, not free text"):
    // Discovered for the reason `meterNames` is: a hand-written list of values misses the one added later. These end
    // up in Prometheus labels that recording rules and alerts spell out by hand, so a value must not collide with its
    // neighbour or drift in spelling. HttpOutcomes is left out: it is upper case on purpose, to match Micrometer.
    List(
      Meters.Reasons,
      Meters.AuthReasons,
      Meters.Jobs,
      Meters.Commands,
      Meters.Skews,
      Meters.Pages,
      Meters.Modes,
      Meters.Outcomes
    ).foreach: owner =>
      val values = stringConstants(owner).map(_._2)
      val ownerName = owner.getClass.getSimpleName
      assert(values.nonEmpty, s"no values discovered on $ownerName — has it been restructured?")
      assertEquals(values.distinct.size, values.size, s"two values of $ownerName collide: $values")
      values.foreach: value =>
        assert(value.matches("[a-z][a-z-]*[a-z]"), s"$value in $ownerName is not a stable kebab-case category")

  test("the Outcome enum and the Outcomes strings are the same closed set"):
    // Metric methods take the enum and readers match on the strings; a case added to one alone would emit a label no
    // reader expects, or leave a string no method can write.
    assertEquals(Meters.Outcome.values.map(_.tag).toSet, stringConstants(Meters.Outcomes).map(_._2).toSet)
