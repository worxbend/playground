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

import com.worxbend.eventing.ContentMode
import com.worxbend.kernel.event.Envelope
import io.circe.Json
import io.circe.parser
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64
import java.util.Locale

/** The CloudEvents **HTTP** protocol binding: HTTP headers plus a body, in, an [[Envelope]] out.
  *
  * `modules/eventing` owns the *Kafka* binding, and the two are deliberately not the same code. They differ in the one
  * place that matters — Kafka header names are `ce_type`, HTTP header names are `ce-type`, because Kafka historically
  * disallowed `-` in header keys and the CloudEvents spec follows each transport's convention. Sharing an
  * implementation across them would mean a prefix parameter threaded through every function and a class of bug
  * (accepting `ce_type` over HTTP, which no conformant client sends) that no test would think to look for.
  *
  * What *is* shared, and must be, is the decoding of the attributes themselves: this object assembles a CloudEvents
  * JSON Format 1.0 document from the headers and hands it to `modules/kernel`'s hand-written codec. That gives binary
  * mode and structured mode literally the same validation, the same error sentences and the same notion of what an
  * extension is — which is what makes "the same event sent in either mode produces the same row" true by construction
  * rather than by a test that compares two parsers.
  *
  * The cost is one round trip through `Json` for a binary-mode request. It is worth it: the alternative is a second
  * attribute parser in a second module, and ADR §2 exists precisely because a second copy of the wire contract drifts.
  */
object HttpBinding:

  /** The structured-mode media type (ADR §4.3). Matched on the essence, so `; charset=utf-8` is still understood. */
  val StructuredMediaType: String = ContentMode.StructuredMediaType

  /** The batch media type. A JSON array of CloudEvents documents. */
  val BatchMediaType: String = "application/cloudevents-batch+json"

  /** HTTP header prefix for context attributes in binary mode. Note the hyphen — see the object Scaladoc. */
  private val AttributePrefix: String = "ce-"

  /** The header that carries `datacontenttype` in binary mode.
    *
    * In binary mode the CloudEvents spec maps `datacontenttype` onto HTTP's own `Content-Type` rather than onto a
    * `ce-datacontenttype` header, because the body genuinely *is* the data and any intermediary must be able to see its
    * type. A producer that sends `ce-datacontenttype` anyway is being read here as well, since ignoring it would drop
    * an attribute the producer clearly meant.
    */
  val ContentTypeHeader: String = "content-type"

  /** Which content mode a request is in, or `None` when the headers claim neither.
    *
    * This follows the same decision order as `modules/eventing`'s `ContentMode.of` (HTTP compares the media type's
    * essence where Kafka matches a prefix), and the order is load-bearing for the same reason: in binary mode
    * `Content-Type` describes the *payload*, and a payload may perfectly well be a CloudEvents document (a forwarder, a
    * replay tool, an event that quotes another event). Deciding on the media type first misreads exactly those requests
    * as structured and throws away every attribute in the headers. `ce-specversion` is unambiguous — a structured
    * request never carries it, because its specversion is inside the JSON — so it is checked first.
    */
  def modeOf(headers: Map[String, String]): Option[ContentMode] =
    if headers.contains(AttributePrefix + "specversion") then Some(ContentMode.Binary)
    else if essence(headers.get(ContentTypeHeader)).contains(StructuredMediaType) then Some(ContentMode.Structured)
    else None

  /** True when the request declares itself a batch. Batch is not a [[ContentMode]] — the spec models it as its own
    * media type carrying an array of *structured* events — so it is asked about separately.
    */
  def isBatch(headers: Map[String, String]): Boolean =
    essence(headers.get(ContentTypeHeader)).contains(BatchMediaType)

  /** Lower-cases header names and keeps the last value for a repeated name.
    *
    * HTTP header names are case-insensitive and this is the only place that fact is handled, so every lookup below can
    * be a plain map lookup. "Last wins" matches what the Kafka binding does with `Headers.lastHeader` and what proxies
    * do in practice; a repeated CloudEvents attribute is a malformed request either way, and rejecting on it would
    * reject requests that traversed a proxy that appended rather than replaced.
    */
  def normalise(headers: Iterable[(String, String)]): Map[String, String] =
    headers.iterator.map((name, value) => name.toLowerCase(Locale.ROOT) -> value).toMap

  /** An envelope together with the content mode it was decoded in. */
  final case class Decoded(mode: ContentMode, envelope: Envelope)

  /** Decodes one request in whichever mode its headers declare, reporting the mode it decided on so a caller that tags
    * by mode cannot decide it differently.
    *
    * A request that declares neither mode is [[Rejection.Malformed]] rather than defaulted to structured: guessing here
    * would accept a plain `application/json` POST as a CloudEvent and then reject it three lines later with a message
    * about a missing `id`, which sends the client looking in the wrong place.
    */
  def decodeWithMode(headers: Map[String, String], body: Array[Byte]): Either[Rejection, Decoded] =
    modeOf(headers) match
      case Some(ContentMode.Binary)     => decodeBinary(headers, body).map(Decoded(ContentMode.Binary, _))
      case Some(ContentMode.Structured) => decodeStructured(body).map(Decoded(ContentMode.Structured, _))
      case None                         =>
        Left(
          Rejection.Malformed(
            s"request carries neither a '${AttributePrefix}specversion' header (binary mode) nor a " +
              s"'$ContentTypeHeader: $StructuredMediaType' header (structured mode)"
          )
        )

  /** Structured mode: the body is the whole event.
    *
    * Parsed here rather than through `Envelope.parse`, which folds a JSON syntax error into the same `String` as a
    * missing attribute; splitting them back apart would mean matching the JSON parser's message text.
    */
  def decodeStructured(body: Array[Byte]): Either[Rejection, Envelope] =
    if body.isEmpty then Left(Rejection.Malformed("structured-mode request has an empty body"))
    else parseJson(body).flatMap(envelopeOf)

  /** Binary mode: attributes are headers, the body is the data, untouched.
    *
    * The body is *not* re-encoded. When `Content-Type` says JSON it is spliced into the `data` slot as JSON so that the
    * stored `raw jsonb` is queryable; otherwise it goes into `data_base64`, which is exactly the choice the JSON format
    * makes and therefore keeps `decode(binary) == decode(structured)` for the same event.
    */
  def decodeBinary(headers: Map[String, String], body: Array[Byte]): Either[Rejection, Envelope] =
    val contentType = headers
      .get(AttributePrefix + "datacontenttype")
      .orElse(headers.get(ContentTypeHeader))
      .map(_.trim)
      .filter(_.nonEmpty)

    val attributes = headers.iterator
      .collect:
        case (name, value) if name.startsWith(AttributePrefix) =>
          name.drop(AttributePrefix.length) -> Json.fromString(value)
      .toVector

    dataField(body, contentType).flatMap: data =>
      val fields = attributes ++
        contentType.map(value => "datacontenttype" -> Json.fromString(value)).toVector ++
        data.toVector
      envelopeOf(Json.fromFields(fields))

  /** Decodes an `application/cloudevents-batch+json` document into one result per element.
    *
    * The outer failure (not JSON, not an array) is a whole-request rejection; per-element failures are *not*, because a
    * batch is a convenience for the producer and not a transaction. Losing 255 good events because the 256th has a typo
    * would make the batch endpoint strictly worse than 256 single POSTs, which is the opposite of why it exists.
    */
  def decodeBatch(body: Array[Byte]): Either[Rejection, Vector[Either[Rejection, Envelope]]] =
    batchElements(body).map(_.map(decodeElement))

  /** The batch document's outer check alone, its elements left undecoded.
    *
    * Split from [[decodeBatch]] so a caller can bound the element count first: an over-long batch is refused as a whole
    * anyway, and decoding every element of it would be work thrown away.
    */
  def batchElements(body: Array[Byte]): Either[Rejection, Vector[Json]] =
    if body.isEmpty then Left(Rejection.Malformed("batch request has an empty body"))
    else
      parseJson(body).flatMap: json =>
        json.asArray.toRight(
          Rejection.Malformed(s"a '$BatchMediaType' body must be a JSON array of CloudEvents")
        )

  /** One element of [[batchElements]], with the same failure categories as a single structured event. */
  def decodeElement(json: Json): Either[Rejection, Envelope] = envelopeOf(json)

  /** A whole-request body as JSON; a syntax error is [[Rejection.Malformed]] carrying the parser's message. */
  private def parseJson(body: Array[Byte]): Either[Rejection, Json] =
    parser.parse(String(body, UTF_8)).left.map(failure => Rejection.Malformed(failure.message))

  /** Already-parsed JSON through kernel's codec, its failure split into the two categories the API distinguishes.
    *
    * JSON that is not an object is the wrong shape of document, so [[Rejection.Malformed]]; an object that fails is an
    * object with bad attributes, so [[Rejection.InvalidAttributes]]. An HTTP client fixes those in different places,
    * and the metric tags differ too. The split is decided on the value itself rather than on kernel's error sentence,
    * so rewording that sentence cannot move a rejection between categories. JSON syntax errors never reach here,
    * because every caller parses first.
    */
  private def envelopeOf(json: Json): Either[Rejection, Envelope] =
    Envelope.decoder
      .decodeJson(json)
      .left
      .map: failure =>
        if json.isObject then Rejection.InvalidAttributes(failure.message) else Rejection.Malformed(failure.message)

  /** The `data` / `data_base64` field for a binary-mode body, or none when the body is empty. */
  private def dataField(body: Array[Byte], contentType: Option[String]): Either[Rejection, Option[(String, Json)]] =
    if body.isEmpty then Right(None)
    else if isJson(contentType) then
      parser
        .parse(String(body, UTF_8))
        .left
        .map(failure =>
          Rejection.Malformed(s"body is declared ${contentType.getOrElse("JSON")} but is not JSON: ${failure.message}")
        )
        .map(json => Some("data" -> json))
    else Right(Some("data_base64" -> Json.fromString(Base64.getEncoder.encodeToString(body))))

  /** JSON by the `+json` structured-suffix rule of RFC 6839, which is what the CloudEvents spec defers to. This decides
    * only the request's 400 and the envelope wolfram validates; a body with no declared type travels as `data_base64`.
    * The stored shape is decided on publish by eventing's `CloudEventAdapter`, which does parse an undeclared body as
    * JSON when it can.
    */
  private def isJson(contentType: Option[String]): Boolean =
    essence(contentType).exists(value => value == "application/json" || value.endsWith("+json"))

  /** The media type without parameters, lower-cased. */
  private def essence(contentType: Option[String]): Option[String] =
    contentType.map(_.takeWhile(_ != ';').trim.toLowerCase(Locale.ROOT)).filter(_.nonEmpty)
