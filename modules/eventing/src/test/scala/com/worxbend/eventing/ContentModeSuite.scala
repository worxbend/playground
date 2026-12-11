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
import com.worxbend.kernel.event.ContentType
import com.worxbend.kernel.event.Envelope
import com.worxbend.kernel.event.Payload
import com.worxbend.kernel.event.Topics
import io.circe.Json
import io.circe.parser
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Optional
import munit.ScalaCheckSuite
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.errors.SerializationException
import org.apache.kafka.common.header.Headers
import org.apache.kafka.common.header.internals.RecordHeaders
import org.apache.kafka.common.record.TimestampType
import org.scalacheck.Prop.forAll
import org.scalacheck.Prop.propBoolean

/** Round trips through both Kafka content modes, and the guarantee that a malformed record is a value.
  *
  * Binary is asserted against `CloudEventAdapter.binaryCanonical` rather than against the envelope itself, because a
  * header is bytes and extension *types* genuinely do not survive it. Naming that loss in a function keeps the property
  * an equation; asserting the envelope directly would only be achievable by weakening the comparison, which is how a
  * real encoding bug hides.
  */
class ContentModeSuite extends ScalaCheckSuite:

  property("binary mode round-trips every envelope up to the header-erasure canonical form"):
    forAll(WireGenerators.genEnvelope): envelope =>
      val expected = CloudEventAdapter.binaryCanonical(envelope)
      val actual = roundTrip(ContentMode.Binary, envelope)
      jsonRefusal(envelope) match
        case Some(detail) =>
          (actual == Left(DecodeFailure.MalformedBinary(detail).message)) :|
            s"expected MalformedBinary($detail) but got $actual"
        case None =>
          (actual == Right(expected)) :| s"expected Right($expected) but got $actual"

  property("structured mode round-trips every envelope exactly"):
    forAll(WireGenerators.genEnvelope): envelope =>
      val actual = roundTrip(ContentMode.Structured, envelope)
      (actual == Right(envelope)) :| s"expected Right($envelope) but got $actual"

  property("a binary record is always detected as binary and a structured one as structured"):
    forAll(WireGenerators.genEnvelope): envelope =>
      val binary = RecordHeaders()
      val structured = RecordHeaders()
      val _ = ContentMode.write(ContentMode.Binary, envelope, binary)
      val _ = ContentMode.write(ContentMode.Structured, envelope, structured)
      assertEquals(ContentMode.of(binary), Some(ContentMode.Binary))
      assertEquals(ContentMode.of(structured), Some(ContentMode.Structured))

  test("a binary record whose payload is itself a CloudEvents JSON document is not mistaken for structured mode"):
    // The ambiguity the SDK's own detection order gets wrong: `content-type` in binary mode describes the payload.
    val quoted = Json.obj("specversion" -> Json.fromString("1.0"), "id" -> Json.fromString("inner"))
    val envelope = base.copy(
      dataContentType = Some(ContentType.CloudEventsJson),
      payload = Payload.Structured(quoted)
    )
    assertEquals(roundTrip(ContentMode.Binary, envelope).map(_.payload), Right(Payload.Structured(quoted)))
    assertEquals(roundTrip(ContentMode.Binary, envelope).map(_.id: String), Right(base.id: String))

  test("an event with no data round-trips as an event with no data, not as zero bytes"):
    val envelope = base.copy(payload = Payload.Empty)
    assertEquals(roundTrip(ContentMode.Binary, envelope).map(_.payload), Right(Payload.Empty))
    assertEquals(roundTrip(ContentMode.Structured, envelope).map(_.payload), Right(Payload.Empty))

  test("binary mode puts the attributes where the binding says, and nowhere else"):
    val envelope = base.copy(
      subject = Some(WireGenerators.force(com.worxbend.kernel.event.Subject("kitchen-1"))),
      extensions = Map("tenantid" -> AttrValue.Text("acme"))
    )
    val headers = RecordHeaders()
    val value = ContentMode.write(ContentMode.Binary, envelope, headers)
    assertEquals(CloudEventHeaders.get(headers, "ce_specversion"), Some("1.0"))
    assertEquals(CloudEventHeaders.get(headers, "ce_id"), Some("event-1"))
    assertEquals(CloudEventHeaders.get(headers, "ce_source"), Some("/sensors/kitchen"))
    assertEquals(CloudEventHeaders.get(headers, "ce_type"), Some("com.worxbend.iot.telemetry"))
    assertEquals(CloudEventHeaders.get(headers, "ce_subject"), Some("kitchen-1"))
    assertEquals(CloudEventHeaders.get(headers, "ce_tenantid"), Some("acme"))
    assertEquals(value, Right(None))

  test("binary mode renders time as RFC 3339, keeping the seconds field the SDK's own writer would drop"):
    val headers = RecordHeaders()
    val _ = ContentMode.write(ContentMode.Binary, base, headers)
    assertEquals(CloudEventHeaders.get(headers, "ce_time"), Some("2024-01-01T17:31:00Z"))

  test("structured mode carries everything in the value and marks it with the CloudEvents media type"):
    val headers = RecordHeaders()
    val value = ContentMode.write(ContentMode.Structured, base, headers)
    assertEquals(CloudEventHeaders.get(headers, "content-type"), Some("application/cloudevents+json"))
    assertEquals(CloudEventHeaders.get(headers, "ce_id"), None)
    assertEquals(value.map(_.map(bytes => String(bytes, UTF_8))), Right(Some(base.render)))

  property("a write replaces whatever the binding had already put in the headers"):
    forAll(WireGenerators.genEnvelope, WireGenerators.genEnvelope): (previous, envelope) =>
      // A `Serializer` is handed the record's own headers, so "the carrier is empty" is the caller's habit and not a
      // guarantee. A replayer that copies a consumed record's headers onto a new `ProducerRecord` must not get a
      // structured record still carrying `ce_specversion` — which `of` reads as *binary*, so every attribute would come
      // from the previous event and the structured body would be mistaken for its payload.
      val binary = dirty(previous, ContentMode.Binary)
      val structured = dirty(previous, ContentMode.Structured)
      val readBinary = roundTripInto(binary, ContentMode.Binary, envelope)
      val readStructured = roundTripInto(structured, ContentMode.Structured, envelope)
      (ContentMode.of(binary) == Some(ContentMode.Binary)) :| "binary write leaves a binary record" &&
      (ContentMode.of(structured) == Some(ContentMode.Structured)) :| "structured write leaves a structured record" &&
      (jsonRefusal(envelope) match
        case Some(detail) => readBinary == Left(DecodeFailure.MalformedBinary(detail).message)
        case None         => readBinary == Right(CloudEventAdapter.binaryCanonical(envelope))
      ) :| s"binary read: $readBinary" &&
      (readStructured == Right(envelope)) :| s"structured read: $readStructured"

  test("a write does not disturb transport headers it does not own"):
    // `ce_*` and `content-type` are the binding's namespace and are replaced wholesale. Trace context and a replayer's
    // own bookkeeping describe the transport of this record, not the event in it, and must survive.
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    val _ = CloudEventHeaders.put(headers, "x-replay-of", "events.cloudevents.v1/0/17")
    val _ = ContentMode.write(ContentMode.Structured, base, headers)
    assertEquals(
      CloudEventHeaders.get(headers, "traceparent"),
      Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    )
    assertEquals(CloudEventHeaders.get(headers, "x-replay-of"), Some("events.cloudevents.v1/0/17"))

  test("an extension name the spec forbids is refused before the record is built"):
    val envelope = base.copy(extensions = Map("Tenant-Id" -> AttrValue.Text("acme")))
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.kept")
    val _ = CloudEventHeaders.put(headers, "content-type", "application/json")
    val refusal = Left(CloudEventAdapter.invalidExtensionMessage(Set("Tenant-Id")))
    assertEquals(ContentMode.write(ContentMode.Binary, envelope, headers), refusal)
    assertEquals(CloudEventHeaders.get(headers, "ce_specversion"), Some("1.0"))
    assertEquals(CloudEventHeaders.get(headers, "ce_type"), Some("com.example.kept"))
    assertEquals(CloudEventHeaders.get(headers, "content-type"), Some("application/json"))
    assertEquals(ContentMode.of(headers), Some(ContentMode.Binary))
    assertEquals(KafkaCodecs.producerRecord(Topics.CloudEvents, envelope).map(_ => ()), refusal)

  test("a record with no CloudEvents headers at all decodes to UnknownEncoding, not an exception"):
    val decoded = ContentMode.read(RecordHeaders(), Some("hello".getBytes(UTF_8)))
    assertEquals(decoded.left.map(_.reason), Left("unknown-encoding"))

  test("binary bytes declared as JSON that do not parse are MalformedBinary"):
    val bytes = "not-json".getBytes(UTF_8)
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    val _ = CloudEventHeaders.put(headers, CloudEventHeaders.ContentType, "application/json")
    val expected = parser.parse(String(bytes, UTF_8)).fold(_.message, _ => fail("fixture should not parse"))
    assertEquals(ContentMode.read(headers, Some(bytes)), Left(DecodeFailure.MalformedBinary(expected)))

  private val malformedUtf8Json: Array[Byte] =
    Array(0x7b, 0x22, 0x6b, 0x22, 0x3a, 0x22, 0x63, 0x61, 0x66, 0xff.toByte, 0x22, 0x7d)

  test("malformed UTF-8 declared as JSON is not decoded as structured JSON"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    val _ = CloudEventHeaders.put(headers, CloudEventHeaders.ContentType, "application/json")
    ContentMode.read(headers, Some(malformedUtf8Json)) match
      case Left(DecodeFailure.MalformedBinary(detail)) =>
        assert(detail.contains("UTF-8"), detail)
      case other => fail(s"expected MalformedBinary, got $other")

  test("malformed UTF-8 with no content type stays opaque"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    assertEquals(
      ContentMode.read(headers, Some(malformedUtf8Json)).map(_.payload),
      Right(Payload.Opaque(Binary.copyOf(malformedUtf8Json), ContentType.OctetStream))
    )

  test("a structured body that is not UTF-8 is MalformedStructured"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "content-type", "application/cloudevents+json")
    val prefix = """{"specversion":"1.0","id":"caf""".getBytes(UTF_8)
    val suffix = """","source":"/x","type":"com.example.a"}""".getBytes(UTF_8)
    val bytes = prefix ++ Array(0xff.toByte) ++ suffix
    ContentMode.read(headers, Some(bytes)) match
      case Left(DecodeFailure.MalformedStructured(detail)) =>
        assert(detail.contains("UTF-8"), detail)
      case other => fail(s"expected MalformedStructured, got $other")

  test("a structured body of valid non-ASCII UTF-8 still parses"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "content-type", "application/cloudevents+json")
    val json = """{"specversion":"1.0","id":"caf\u00e9","source":"/x","type":"com.example.a"}"""
    assertEquals(ContentMode.read(headers, Some(json.getBytes(UTF_8))).map(_.id: String), Right("caf\u00e9"))

  test("binary bytes with no content type that do not parse stay opaque"):
    val bytes = "not-json".getBytes(UTF_8)
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    assertEquals(
      ContentMode.read(headers, Some(bytes)).map(_.payload),
      Right(Payload.Opaque(Binary.copyOf(bytes), ContentType.OctetStream))
    )

  test("a structured record whose value is not JSON decodes to MalformedStructured"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "content-type", "application/cloudevents+json")
    val decoded = ContentMode.read(headers, Some("{not json".getBytes(UTF_8)))
    assertEquals(decoded.left.map(_.reason), Left("malformed-structured"))

  test("a structured record whose JSON is not a CloudEvent decodes to MalformedStructured"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "content-type", "application/cloudevents+json")
    val decoded = ContentMode.read(headers, Some("""{"specversion":"1.0"}""".getBytes(UTF_8)))
    assertEquals(decoded.left.map(_.reason), Left("malformed-structured"))

  test("a binary record with a broken attribute decodes to MalformedBinary"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    val _ = CloudEventHeaders.put(headers, "ce_time", "not-a-timestamp")
    assertEquals(ContentMode.read(headers, None).left.map(_.reason), Left("malformed-binary"))

  test("a bad ce_time or ce_source keeps the parse cause on the binary detail"):
    def detail(name: String, value: String): String =
      val headers = RecordHeaders()
      val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
      val _ = CloudEventHeaders.put(headers, "ce_id", "a")
      val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
      val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
      val _ = CloudEventHeaders.put(headers, name, value)
      ContentMode.read(headers, None) match
        case Left(failure) => failure.detail
        case Right(event)  => fail(s"expected MalformedBinary, decoded $event")
    val time = detail("ce_time", "not-a-timestamp")
    assert(time.contains("DateTimeParseException"), time)
    val source = detail("ce_source", "not a uri")
    assert(source.contains("URISyntaxException"), source)

  test("a binary record with an unrepresentable extension name decodes to MalformedBinary, never a throw"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "a")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    val _ = CloudEventHeaders.put(headers, "ce_tenant-id", "acme")
    assertEquals(ContentMode.read(headers, None).left.map(_.reason), Left("malformed-binary"))

  test("a binary record with a blank id is Unconvertible — the bytes are fine, the domain rejects them"):
    val headers = RecordHeaders()
    val _ = CloudEventHeaders.put(headers, "ce_specversion", "1.0")
    val _ = CloudEventHeaders.put(headers, "ce_id", "  ")
    val _ = CloudEventHeaders.put(headers, "ce_source", "/x")
    val _ = CloudEventHeaders.put(headers, "ce_type", "com.example.a")
    assertEquals(ContentMode.read(headers, None).left.map(_.reason), Left("unconvertible"))

  test("the producer record is keyed by the kernel's partition key and defaults to binary mode"):
    val envelope = base.copy(subject = Some(WireGenerators.force(com.worxbend.kernel.event.Subject("kitchen-1"))))
    val record = KafkaCodecs.producerRecord(Topics.CloudEvents, envelope)
    assertEquals(record.map(_.key), Right(envelope.partitionKey))
    assertEquals(record.map(_.topic), Right(Topics.CloudEvents))
    assertEquals(record.map(r => ContentMode.of(r.headers)), Right(Some(ContentMode.Binary)))

  test("the serializer/deserializer pair round-trips through the headers Kafka hands them"):
    val serializer = KafkaCodecs.envelopeSerializer()
    val deserializer = KafkaCodecs.envelopeDeserializer
    val headers: Headers = RecordHeaders()
    val bytes = serializer.serialize(Topics.CloudEvents, headers, base)
    assertEquals(deserializer.deserialize(Topics.CloudEvents, headers, bytes), Right(base))

  test("the deserializer turns rubbish into a Left instead of throwing into the poll loop"):
    val deserializer = KafkaCodecs.envelopeDeserializer
    val decoded = deserializer.deserialize(Topics.CloudEvents, RecordHeaders(), Array[Byte](0, 1, 2))
    assertEquals(decoded.left.map(_.reason), Left("unknown-encoding"))

  test("the two-argument serializer refuses loudly, since binary-mode attributes need the headers"):
    val thrown = intercept[SerializationException]:
      KafkaCodecs.envelopeSerializer().serialize(Topics.CloudEvents, base)
    assertEquals(
      thrown.getMessage,
      s"CloudEvents serialization for topic '${Topics.CloudEvents}' needs the record headers; use a client that calls " +
        "serialize(topic, headers, data)"
    )

  test("the two-argument deserializer is UnknownEncoding, never a throw"):
    val decoded = KafkaCodecs.envelopeDeserializer.deserialize(Topics.CloudEvents, Array[Byte](1))
    assertEquals(decoded.left.map(_.reason), Left("unknown-encoding"))

  test("the serializer maps a null envelope to a null value, as Kafka's tombstone contract expects"):
    val serializer = KafkaCodecs.envelopeSerializer()
    assertEquals(serializer.serialize(Topics.CloudEvents, RecordHeaders(), null), null)

  test("decoding a consumed record never throws, whatever is in it"):
    val record = ConsumerRecord[String, Array[Byte]](
      Topics.CloudEvents,
      3,
      99L,
      1700000000000L,
      TimestampType.CREATE_TIME,
      1,
      3,
      "k",
      Array[Byte](7, 7, 7),
      RecordHeaders(),
      Optional.empty[Integer]
    )
    assertEquals(KafkaCodecs.decode(record).left.map(_.reason), Left("unknown-encoding"))

  /** A declared JSON media type whose bytes are not JSON text. Binary mode must refuse that; an absent type stays
    * opaque.
    *
    * Invalid UTF-8 is refused before parsing: the charset constructor would substitute U+FFFD and the replaced bytes
    * can parse as a different payload.
    */
  private def jsonRefusal(envelope: Envelope): Option[String] =
    envelope.dataContentType.filter(CloudEventAdapter.isJsonMediaType).flatMap: _ =>
      CloudEventAdapter.dataOf(envelope.payload).flatMap: bytes =>
        CloudEventAdapter.utf8Text(bytes) match
          case Left(reason) => Some(reason)
          case Right(text)  => parser.parse(text).left.toOption.map(_.message)

  private def roundTrip(mode: ContentMode, envelope: Envelope): Either[String, Envelope] =
    roundTripInto(RecordHeaders(), mode, envelope)

  /** [[roundTrip]] over a carrier the caller has already used, which is the case a `Serializer` actually sees. */
  private def roundTripInto(headers: Headers, mode: ContentMode, envelope: Envelope): Either[String, Envelope] =
    ContentMode
      .write(mode, envelope, headers)
      .flatMap(value => ContentMode.read(headers, value).left.map(_.message))

  /** Headers left over from writing `previous` — the state a reused `ProducerRecord` header set is in. */
  private def dirty(previous: Envelope, mode: ContentMode): Headers =
    val headers: Headers = RecordHeaders()
    val _ = ContentMode.write(mode, previous, headers)
    val _ = CloudEventHeaders.put(headers, CloudEventHeaders.attribute("staleextension"), "left-behind")
    headers

  private val base: Envelope =
    Envelope(
      id = WireGenerators.force(com.worxbend.kernel.event.EventId("event-1")),
      source = WireGenerators.force(com.worxbend.kernel.event.Source("/sensors/kitchen")),
      eventType = WireGenerators.force(com.worxbend.kernel.event.EventType("com.worxbend.iot.telemetry")),
      time = Some(java.time.OffsetDateTime.of(2024, 1, 1, 17, 31, 0, 0, java.time.ZoneOffset.UTC)),
      subject = None,
      dataContentType = None,
      schema = None,
      extensions = Map.empty,
      payload = Payload.Empty
    )
