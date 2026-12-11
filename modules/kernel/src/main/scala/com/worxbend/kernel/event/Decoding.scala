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

import io.circe.Decoder
import io.circe.DecodingFailure
import io.circe.HCursor

/** Lifts the kernel's `String => Either[String, A]` smart constructors into circe decoding, shared by every decoder
  * that reads a JSON string and then refines it (the envelope, the observation ADT, eventing's dead letter).
  *
  * The failure carries the history of the cursor the caller passes — the enclosing object, not the field — so a
  * refusal reads the same as the decoder's other hand-built failures. circe's `emap` would record the field cursor's
  * history instead and change the failure messages callers and tests pin.
  */
object Decoding:

  /** Runs `f` on a decoded string; a refusal becomes a [[io.circe.DecodingFailure]] at `cursor`. */
  def refine[A](cursor: HCursor, f: String => Either[String, A]): String => Decoder.Result[A] =
    raw => f(raw).left.map(message => DecodingFailure(message, cursor.history))

  /** Applies `f` to an optional attribute: absent stays absent, present must pass. */
  def traverse[A, B](f: A => Decoder.Result[B])(value: Option[A]): Decoder.Result[Option[B]] =
    value match
      case None    => Right(None)
      case Some(a) => f(a).map(Some.apply)
