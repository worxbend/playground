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

import com.worxbend.kernel.event.AttrValue
import com.worxbend.kernel.event.Binary
import com.worxbend.kernel.event.Envelope
import com.worxbend.kernel.event.EventId
import com.worxbend.kernel.event.EventType
import com.worxbend.kernel.event.Generators
import com.worxbend.kernel.event.Generators.genContentType
import com.worxbend.kernel.event.Generators.genEventId
import com.worxbend.kernel.event.Generators.genEventType
import com.worxbend.kernel.event.Generators.genJson
import com.worxbend.kernel.event.Generators.genPayload
import com.worxbend.kernel.event.Generators.genSchemaRef
import com.worxbend.kernel.event.Generators.genSource
import com.worxbend.kernel.event.Generators.genSubject
import com.worxbend.kernel.event.Generators.genText
import com.worxbend.kernel.event.Generators.genTime
import com.worxbend.kernel.event.Payload
import com.worxbend.kernel.event.Source
import com.worxbend.kernel.event.Topics
import java.time.OffsetDateTime
import java.time.ZoneOffset
import java.util.Optional
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.record.TimestampType
import org.scalacheck.Arbitrary
import org.scalacheck.Gen

/** ScalaCheck generators for the wire round trips.
  *
  * Builds on `com.worxbend.kernel.event.Generators` (kernel's test classes are on this module's test classpath) and
  * redefines only what the wire constrains and the kernel does not: extension names, extension values, and the
  * envelopes and dead letters assembled from them.
  *
  * The one systematic difference: **extension names here are spec-valid by default**. CloudEvents restricts them to
  * lowercase letters and digits, and the SDK enforces it. Names the spec forbids are generated separately by
  * [[genInvalidExtensionName]], because "an unrepresentable name is rejected as a value, not thrown" is itself a
  * property worth proving rather than an accident that would make every other property vacuous.
  */
object WireGenerators:

  export Generators.force

  /** The fixed envelope the example-based suites vary with `copy`. The `17:31:00` time is deliberate: it is the instant
    * whose zero seconds field the SDK's own writer would drop.
    */
  val sampleEnvelope: Envelope =
    Envelope(
      id = force(EventId("event-1")),
      source = force(Source("/sensors/kitchen")),
      eventType = force(EventType("com.worxbend.iot.telemetry")),
      time = Some(OffsetDateTime.of(2024, 1, 1, 17, 31, 0, 0, ZoneOffset.UTC)),
      subject = None,
      dataContentType = None,
      schema = None,
      extensions = Map.empty,
      payload = Payload.Empty
    )

  /** A record as the consumer would hand it over from the CloudEvents topic, with only what a suite varies exposed. */
  def consumerRecord(
    headers: Headers,
    value: Array[Byte],
    partition: Int = 3,
    offset: Long = 99L,
    key: String = "k"
  ): ConsumerRecord[String, Array[Byte]] =
    ConsumerRecord[String, Array[Byte]](
      Topics.CloudEvents,
      partition,
      offset,
      1700000000000L,
      TimestampType.CREATE_TIME,
      1,
      value.length,
      key,
      value,
      headers,
      Optional.empty[Integer]
    )

  /** Lowercase alphanumerics only — everything the CloudEvents spec allows as an extension name, and nothing else. */
  val genExtensionName: Gen[String] =
    Gen.oneOf(
      Gen.oneOf("traceparent", "tracestate", "tenantid", "sequence", "partitionkey", "sampled"),
      Gen.nonEmptyListOf(Gen.oneOf(Gen.alphaLowerChar, Gen.numChar)).map(_.take(20).mkString)
    )

  /** Names the spec forbids, kept apart so the rejection path has its own property. */
  val genInvalidExtensionName: Gen[String] =
    Gen.oneOf("X-Weird-Name", "unknown_1", "ünïcödé", "a.b.c", "Sequence", "trace-parent")

  /** Every `AttrValue` shape, including the three the *structured* format keeps typed and binary mode cannot. */
  val genAttrValue: Gen[AttrValue] =
    Gen.oneOf(
      genText.map(AttrValue.Text.apply),
      Arbitrary.arbitrary[Int].map(AttrValue.Num.apply),
      Arbitrary.arbitrary[Boolean].map(AttrValue.Flag.apply),
      genTime.map(AttrValue.Time.apply),
      Gen.oneOf("urn:x:1", "https://example.test/a", "/relative").map(s => AttrValue.Ref(java.net.URI(s))),
      Gen.listOf(Arbitrary.arbitrary[Byte]).map(bytes => AttrValue.Bytes(Binary.copyOf(bytes.toArray))),
      genJson(1).map(AttrValue.Other.apply)
    )

  val genExtensions: Gen[Map[String, AttrValue]] =
    Gen
      .choose(0, 4)
      .flatMap(n => Gen.listOfN(n, Gen.zip(genExtensionName, genAttrValue)))
      .map(_.toMap.filterNot((name, _) => Envelope.ReservedAttributes(name)))

  /** Envelopes exactly as constructed, with no normalisation applied.
    *
    * Used for the SDK adapter properties, and the distinction matters: `Envelope.canonical` collapses `Time`, `Ref` and
    * `Bytes` extensions into `Text`, because kernel's *JSON* format carries no per-extension type. The SDK's extension
    * model does carry it, so canonicalising first would quietly make "typed extensions survive the adapter" untestable
    * — the very property the `AttrValue` ADT exists for.
    */
  val genRawEnvelope: Gen[Envelope] =
    for
      id <- genEventId
      source <- genSource
      eventType <- genEventType
      time <- Gen.option(genTime)
      subject <- Gen.option(genSubject)
      contentType <- Gen.option(genContentType)
      schema <- Gen.option(genSchemaRef)
      extensions <- genExtensions
      payload <- genPayload
    yield Envelope(id, source, eventType, time, subject, contentType, schema, extensions, payload)

  /** Envelopes already in `Envelope.canonical` form, so kernel's own normalisation is never what a structured-mode
    * property is measuring — only the wire's own is.
    */
  val genEnvelope: Gen[Envelope] = genRawEnvelope.map(_.canonical)

  /** An envelope carrying at least one extension name the spec forbids. */
  val genUnrepresentableEnvelope: Gen[Envelope] =
    for
      envelope <- genRawEnvelope
      name <- genInvalidExtensionName
      value <- genAttrValue
    yield envelope.copy(extensions = envelope.extensions + (name -> value))

  val genDecodeFailure: Gen[DecodeFailure] =
    for
      detail <- genText.map(t => if t.isEmpty then "no detail" else t)
      failure <- Gen.oneOf(
        DecodeFailure.UnknownEncoding(detail),
        DecodeFailure.MalformedStructured(detail),
        DecodeFailure.MalformedBinary(detail),
        DecodeFailure.Unconvertible(detail)
      )
    yield failure

  val genRecordOrigin: Gen[RecordOrigin] =
    for
      topic <- Gen.oneOf("events.cloudevents.v1", "events.cloudevents.v1.dlq", "other.topic")
      partition <- Gen.choose(0, 11)
      offset <- Gen.choose(0L, 9000000000L)
      timestamp <- Gen.option(Gen.choose(0L, 4102444800000L))
      key <- Gen.option(genText)
    yield RecordOrigin(topic, partition, offset, timestamp, key)

  val genDeadLetter: Gen[DeadLetter] =
    for
      origin <- genRecordOrigin
      failure <- genDecodeFailure
      failedAt <- genTime
      headers <- Gen
        .choose(0, 4)
        .flatMap(n => Gen.listOfN(n, Gen.zip(Gen.identifier.map(_.take(10)), genText)))
        .map(_.toMap)
      payload <- Gen.option(Gen.listOf(Arbitrary.arbitrary[Byte]).map(bytes => Binary.copyOf(bytes.toArray)))
      source <- genSource
    yield DeadLetter(origin, failure.reason, failure.detail, failedAt, headers, payload, source)
