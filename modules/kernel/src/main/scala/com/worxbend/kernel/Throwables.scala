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

package com.worxbend.kernel

import scala.util.control.NonFatal

/** The rules for turning a caught exception into a sentence a log line, an HTTP body or a DLQ `detail` can carry.
  *
  * Kafka and JSON exceptions frequently carry a null or empty message (`TimeoutException` in particular). A `null` or a
  * blank in an error body tells the reader nothing, while the class name at least says which failure it was. Code that
  * describes a throwable through here inherits that fallback instead of re-deriving it. The two variants differ on one
  * point: [[describe]], for the exception alone, keeps a whitespace-only message and falls back only on null or empty;
  * [[describeWithCause]], where the explanation is likely to sit one level down, treats blank as absent. [[preserving]]
  * owns the related rule for cleanup that runs while a failure escapes.
  */
object Throwables:

  /** The exception's message, or its class name when the message is null or empty. */
  def describe(error: Throwable): String =
    Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getName)

  /** The exception's message with its direct cause's message appended, blank counting as absent on both.
    *
    * A wrapper's own message is often null or generic, and the text that explains the failure sits on the cause, so
    * dropping the cause would store a sentence that names the wrapper and nothing else. The class name is the last
    * resort, used only when neither carries text.
    */
  def describeWithCause(error: Throwable): String =
    val own = Option(error.getMessage).filter(text => !text.isBlank)
    val cause = Option(error.getCause).flatMap(thrown => Option(thrown.getMessage)).filter(text => !text.isBlank)
    own match
      case Some(message) => cause.fold(message)(causeText => s"$message: $causeText")
      case None          => cause.getOrElse(error.getClass.getName)

  /** Runs `cleanup`. A [[scala.util.control.NonFatal]] failure there is attached to `primary`, which still escapes.
    *
    * A cleanup that throws inside a `catch` would otherwise replace the failure that explains why cleanup ran, and the
    * operator would chase a close error instead of the cause. Fatal errors are not caught: they outrank `primary`.
    */
  def preserving(primary: Throwable)(cleanup: => Unit): Nothing =
    try cleanup
    catch case NonFatal(suppressed) => primary.addSuppressed(suppressed)
    throw primary
