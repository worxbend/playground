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

import io.circe.Json
import io.circe.parser
import java.time.OffsetDateTime
import java.time.ZoneOffset
import org.scalacheck.Prop.forAll

/** The CloudEvents JSON Format 1.0 codec.
  *
  * The properties here are the contract every other module leans on: if the codec is not an identity, cobalt's
  * `raw jsonb` is not the event wolfram received, and the "explainable five years later" promise of ADR §4.2 is void.
  */
final class EnvelopeCodecSuite extends munit.ScalaCheckSuite:

  override def scalaCheckTestParameters = super.scalaCheckTestParameters.withMinSuccessfulTests(300)

  /** Fails unless parsing is rejected for the stated reason: a rejection for another cause would hide a regression. */
  private def assertRejected(text: String, reason: String)(using munit.Location): Unit =
    val result = Envelope.parse(text)
    assert(result.left.exists(_.contains(reason)), s"expected a rejection naming '$reason', got $result")

  property("decode after encode is the identity on envelopes"):
    forAll(Generators.genEnvelope): envelope =>
      Envelope.decoder.decodeJson(envelope.toJson) == Right(envelope)

  property("encode after decode is the identity on JSON, unknown fields included"):
    forAll(Generators.genEnvelope): envelope =>
      val json = envelope.toJson
      Envelope.decoder.decodeJson(json).map(_.toJson) == Right(json)

  property("the round-trip survives printing and re-parsing"):
    forAll(Generators.genEnvelope): envelope =>
      Envelope.parse(envelope.render) == Right(envelope)

  property("unknown extension attributes survive verbatim"):
    forAll(Generators.genEnvelope): envelope =>
      Envelope.parse(envelope.render).map(_.extensions) == Right(envelope.extensions)

  property("unknown payload shapes survive verbatim"):
    forAll(Generators.genEnvelope): envelope =>
      Envelope.parse(envelope.render).map(_.payload) == Right(envelope.payload)

  property("canonical is idempotent"):
    forAll(Generators.genEnvelope): envelope =>
      envelope.canonical.canonical == envelope.canonical

  /** Verbatim from the CloudEvents 1.0 JSON Format specification, extensions and all. */
  private val specExample =
    """{
      |  "specversion" : "1.0",
      |  "type" : "com.example.someevent",
      |  "source" : "/mycontext",
      |  "id" : "C234-1234-1234",
      |  "time" : "2018-04-05T17:31:00Z",
      |  "comexampleextension1" : "value",
      |  "comexampleothervalue" : 5,
      |  "datacontenttype" : "application/json",
      |  "data" : { "appinfoA" : "abc", "appinfoB" : 123, "appinfoC" : true }
      |}""".stripMargin

  test("the specification's structured-mode example round-trips exactly"):
    val json = Generators.force(parser.parse(specExample).left.map(_.getMessage))
    assertEquals(Envelope.decoder.decodeJson(json).map(_.toJson), Right(json))

  test("extensions keep their CloudEvents type through the codec"):
    val envelope = Generators.force(Envelope.parse(specExample))
    assertEquals(envelope.extensions("comexampleextension1"), AttrValue.Text("value"))
    assertEquals(envelope.extensions("comexampleothervalue"), AttrValue.Num(5))

  test("context attributes are never mistaken for extensions"):
    val envelope = Generators.force(Envelope.parse(specExample))
    assertEquals(envelope.extensions.keySet, Set("comexampleextension1", "comexampleothervalue"))
    assertEquals(envelope.eventType: String, "com.example.someevent")
    assertEquals(envelope.dataContentType.map(ct => ct: String), Some("application/json"))

  test("a reserved attribute placed in extensions is dropped rather than allowed to collide"):
    val envelope = Generators.force(Envelope.parse(specExample))
    val tampered = envelope.copy(extensions = envelope.extensions + ("id" -> AttrValue.Text("hijacked")))
    assertEquals(tampered.toJson.hcursor.get[String]("id"), Right("C234-1234-1234"))

  test("binary payloads use data_base64 and come back byte-identical"):
    val bytes = Binary.copyOf(Array[Byte](0, 1, 2, -1, -2, 127, -128))
    val envelope = Envelope(
      id = Generators.force(EventId("b-1")),
      source = Generators.force(Source("/sensors/cam")),
      eventType = Generators.force(EventType("com.example.frame")),
      time = None,
      subject = None,
      dataContentType = Some(Generators.force(ContentType("image/png"))),
      schema = None,
      extensions = Map.empty,
      payload = Payload.Opaque(bytes, Generators.force(ContentType("image/png")))
    )
    assert(envelope.toJson.hcursor.get[String]("data_base64").isRight)
    assertEquals(Envelope.parse(envelope.render), Right(envelope))

  test("data_base64 without a datacontenttype defaults to octet-stream rather than null"):
    val text = """{"specversion":"1.0","id":"x","source":"/s","type":"t","data_base64":"AAEC"}"""
    assertEquals(Envelope.parse(text).map(_.payload.isJson), Right(false))
    assertEquals(Envelope.parse(text).map(_.dataContentType), Right(None))
    assertEquals(Envelope.parse(text).map(_.render), Right(text))

  test("an explicit JSON null payload is preserved, not collapsed to an absent one"):
    val text = """{"specversion":"1.0","id":"x","source":"/s","type":"t","data":null}"""
    assertEquals(Envelope.parse(text).map(_.payload), Right(Payload.Structured(Json.Null)))
    assertEquals(Envelope.parse(text).map(_.render), Right(text))

  test("a missing required attribute is rejected"):
    assertRejected("""{"specversion":"1.0","source":"/s","type":"t"}""", "required attribute 'id' is missing")

  test("a foreign specversion is rejected rather than silently reinterpreted"):
    assertRejected("""{"specversion":"0.3","id":"x","source":"/s","type":"t"}""", "unsupported specversion '0.3'")

  test("data and data_base64 together is rejected"):
    val text = """{"specversion":"1.0","id":"x","source":"/s","type":"t","data":{},"data_base64":"AAEC"}"""
    assertRejected(text, "data and data_base64 must not both be present")

  test("a non-object is rejected"):
    assertRejected("[]", "a CloudEvent must be a JSON object")
    assertRejected("not json at all", "(line 1, column 1)") // the parser's position, so not the decoder's message

  test("an attribute of the wrong JSON type is rejected"):
    assertRejected("""{"specversion":"1.0","id":7,"source":"/s","type":"t"}""", "attribute 'id' must be a JSON string")

  test("a timestamp extension keeps a zero seconds field"):
    val when = OffsetDateTime.parse("2018-04-05T17:31:00Z")
    val time = AttrValue.Time(when)
    assertEquals(time.toJson, Json.fromString("2018-04-05T17:31:00Z"))
    assertEquals(time.canonical, AttrValue.Text("2018-04-05T17:31:00Z"))

  test("toJson does not emit an expanded year or an offset with seconds"):
    val base = Envelope(
      id = Generators.force(EventId("t-1")),
      source = Generators.force(Source("/sensors/clock")),
      eventType = Generators.force(EventType("com.example.tick")),
      time = None,
      subject = None,
      dataContentType = None,
      schema = None,
      extensions = Map.empty,
      payload = Payload.Empty
    )
    val expanded = OffsetDateTime.parse("+10000-01-01T00:00:00Z")
    val offsetSeconds = OffsetDateTime.of(2026, 7, 26, 12, 0, 0, 0, ZoneOffset.ofTotalSeconds(3601))
    intercept[IllegalArgumentException](base.copy(time = Some(expanded)).toJson)
    intercept[IllegalArgumentException](base.copy(time = Some(offsetSeconds)).toJson)

  test("an explicit null optional attribute is read as absent"):
    val text = """{"specversion":"1.0","id":"x","source":"/s","type":"t","subject":null}"""
    assertEquals(Envelope.parse(text).map(_.subject), Right(None))
