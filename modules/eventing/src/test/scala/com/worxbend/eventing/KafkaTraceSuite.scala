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

import com.worxbend.kernel.event.Topics
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.api.trace.TraceFlags
import io.opentelemetry.api.trace.TraceState
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.`export`.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import java.util.Optional
import munit.ScalaCheckSuite
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.scalacheck.Gen
import org.scalacheck.Prop
import org.scalacheck.Prop.forAll
import org.scalacheck.Prop.propBoolean
import scala.jdk.CollectionConverters.*

/** Trace propagation over Kafka headers: inject on produce, extract on consume, and the consumer span landing in the
  * producer's trace.
  *
  * Header round trips are asserted against the OpenTelemetry API alone. The consumer span is asserted against an SDK
  * tracer feeding an `InMemorySpanExporter`, because the API's no-op tracer only wraps the parent context: a
  * `withConsumerSpan` that never started a span would still report the producer's ids from `Span.current()`. The
  * exported span is the evidence that a CONSUMER span exists, is a child of the producer's span, and carries the
  * failure status when the body throws.
  */
class KafkaTraceSuite extends ScalaCheckSuite:

  private val traceId = "4bf92f3577b34da6a3ce929d0e0e4736"
  private val spanId = "00f067aa0ba902b7"

  private def remoteContext: Context =
    val spanContext = SpanContext.createFromRemoteParent(traceId, spanId, TraceFlags.getSampled, TraceState.getDefault)
    Context.root().`with`(Span.wrap(spanContext))

  test("inject then extract preserves the trace id and the span id"):
    val headers = RecordHeaders()
    val _ = KafkaTrace.inject(remoteContext, headers)
    val extracted = Span.fromContext(KafkaTrace.extract(headers)).getSpanContext
    assertEquals(extracted.getTraceId, traceId)
    assertEquals(extracted.getSpanId, spanId)
    assert(extracted.isValid)
    assert(extracted.isRemote)

  test("the header written is a W3C traceparent, in the format any other vendor's SDK will read"):
    val headers = RecordHeaders()
    val _ = KafkaTrace.inject(remoteContext, headers)
    assertEquals(CloudEventHeaders.get(headers, KafkaTrace.TraceParent), Some(s"00-$traceId-$spanId-01"))

  test("re-injecting replaces the traceparent instead of appending a second one"):
    val headers = RecordHeaders()
    val _ = KafkaTrace.inject(remoteContext, headers)
    val other = SpanContext.createFromRemoteParent(
      "0af7651916cd43dd8448eb211c80319c",
      "b7ad6b7169203331",
      TraceFlags.getSampled,
      TraceState.getDefault
    )
    val _ = KafkaTrace.inject(Context.root().`with`(Span.wrap(other)), headers)
    val occurrences = headers.toArray.count(_.key == KafkaTrace.TraceParent)
    assertEquals(occurrences, 1)
    assertEquals(Span.fromContext(KafkaTrace.extract(headers)).getSpanContext.getSpanId, "b7ad6b7169203331")

  test("extracting from headers that carry no trace context yields root, not an error"):
    val extracted = Span.fromContext(KafkaTrace.extract(RecordHeaders())).getSpanContext
    assert(!extracted.isValid)

  test("a garbled traceparent is ignored rather than propagated as a corrupt parent"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, KafkaTrace.TraceParent, "not-a-traceparent")
    assert(!Span.fromContext(KafkaTrace.extract(headers)).getSpanContext.isValid)

  test("the consumer span continues the producer's trace, which is the whole cross-service story"):
    val headers = RecordHeaders()
    val _ = KafkaTrace.inject(remoteContext, headers)

    val span = recordedSpan(tracer => KafkaTrace.withConsumerSpan(consumerRecord(headers), tracer)(_ => ()))

    assertEquals(span.getTraceId, traceId)
    assertEquals(span.getParentSpanId, spanId)
    assertNotEquals(span.getSpanId, spanId)
    assertEquals(span.getKind, SpanKind.CONSUMER)

  test("withConsumerSpan returns the body's value and rethrows its failure"):
    val record = consumerRecord(RecordHeaders())
    val tracer = OpenTelemetry.noop().getTracer("test")
    assertEquals(KafkaTrace.withConsumerSpan(record, tracer)(_ => 7), 7)
    val span = recordedSpan: tracer =>
      val _ = intercept[IllegalStateException]:
        KafkaTrace.withConsumerSpan(record, tracer)(_ => throw IllegalStateException("boom"))
    assertEquals(span.getStatus.getStatusCode, StatusCode.ERROR)

  test("trace context travels alongside the CloudEvents headers without disturbing them"):
    val envelope = WireGenerators.force(
      for
        id <- com.worxbend.kernel.event.EventId("event-1")
        source <- com.worxbend.kernel.event.Source("/sensors/kitchen")
        eventType <- com.worxbend.kernel.event.EventType("com.worxbend.iot.telemetry")
      yield com.worxbend.kernel.event.Envelope(
        id,
        source,
        eventType,
        None,
        None,
        None,
        None,
        Map.empty,
        com.worxbend.kernel.event.Payload.Empty
      )
    )
    val record = KafkaCodecs.producerRecord(Topics.CloudEvents, envelope).getOrElse(fail("could not build the record"))
    val _ = KafkaTrace.inject(record, remoteContext)

    assertEquals(ContentMode.read(record.headers, Option(record.value)), Right(envelope))
    assertEquals(
      Span.fromContext(KafkaTrace.extract(record.headers)).getSpanContext.getTraceId,
      traceId
    )

  property("trace context leaves every generated envelope decoding as it did before inject, in both modes"):
    // `WireGenerators` draws `traceparent` and `tracestate` as extension names on purpose: in binary mode they become
    // `ce_traceparent` and `ce_tracestate`, one prefix away from the headers inject writes. The reference is the
    // record's own decode before inject, which covers binary mode without restating its header-erasure canonical form.
    forAll(WireGenerators.genEnvelope, Gen.oneOf(ContentMode.values.toIndexedSeq)): (envelope, mode) =>
      KafkaCodecs.producerRecord(Topics.CloudEvents, envelope, mode) match
        case Left(_)       => Prop.undecided
        case Right(record) =>
          val before = ContentMode.read(record.headers, Option(record.value))
          val _ = KafkaTrace.inject(record, remoteContext)
          val after = ContentMode.read(record.headers, Option(record.value))
          val extracted = Span.fromContext(KafkaTrace.extract(record.headers)).getSpanContext.getTraceId
          (after == before) :| s"decoded $before before inject but $after after" &&
          (extracted == traceId) :| s"extracted trace id $extracted"

  test("the carrier operations are the three a TextCarrier binding needs, and agree with the header helpers"):
    val headers = RecordHeaders()
    val _ = KafkaHeaderCarrier.put(headers, "k", "v")
    assertEquals(KafkaHeaderCarrier.get(headers, "k"), Some("v"))
    assertEquals(KafkaHeaderCarrier.keys(headers).toSeq, Seq("k"))
    assertEquals(KafkaHeaderCarrier.get(headers, "absent"), None)

  /** Runs `use` against an SDK tracer and returns the one span it finished. */
  private def recordedSpan(use: io.opentelemetry.api.trace.Tracer => Unit): SpanData =
    val exporter = InMemorySpanExporter.create()
    val provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()
    try
      use(provider.get("test"))
      exporter.getFinishedSpanItems.asScala.toList match
        case span :: Nil => span
        case other       => fail(s"expected exactly one finished span, got ${other.size}")
    finally
      val _ = provider.shutdown()

  private def consumerRecord(headers: RecordHeaders): ConsumerRecord[String, Array[Byte]] =
    ConsumerRecord[String, Array[Byte]](
      Topics.CloudEvents,
      3,
      99L,
      1700000000000L,
      TimestampType.CREATE_TIME,
      1,
      0,
      "device-1",
      Array.emptyByteArray,
      headers,
      Optional.empty[Integer]
    )
