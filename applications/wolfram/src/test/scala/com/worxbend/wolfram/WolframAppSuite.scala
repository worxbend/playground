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

import com.worxbend.observability.Telemetry
import com.worxbend.observability.TelemetryConfig
import com.worxbend.observability.Tracing
import java.net.ServerSocket
import java.util.concurrent.atomic.AtomicBoolean
import munit.FunSuite
import scala.concurrent.duration.DurationInt

/** A failed start releases what it opened.
  *
  * Seeing telemetry closed proves the release ran rather than the exception escaping past it. It does not prove Vert.x
  * closed, because Vert.x closes after telemetry; a failed release is attached to the start error as a suppressed
  * exception, so an empty suppressed list proves every release, Vert.x included, succeeded. Vert.x's threads are not
  * daemons: a release that skipped it would leave this JVM running, which is the defect the bind test exists to catch.
  */
final class WolframAppSuite extends FunSuite:

  private def telemetry(closed: AtomicBoolean): Telemetry =
    Telemetry.start(
      TelemetryConfig("wolfram", "test", "test-0"),
      Tracing(Tracing.noop.openTelemetry, onClose = () => closed.set(true))
    )

  private def config(port: Int, auth: AuthConfig = Tokens.config): WolframConfig =
    WolframConfig(
      server = ServerConfig("127.0.0.1", port),
      ingest = Fixtures.ingest,
      auth = auth,
      publisher = PublisherConfig(
        bootstrapServers = "127.0.0.1:1",
        topic = "wolfram-app-suite",
        maxBlock = 200.millis,
        deliveryTimeout = 1.second,
        requestTimeout = 500.millis,
        closeTimeout = 1.second,
        queueCapacity = 8,
        properties = Map.empty
      )
    )

  test("an unusable auth configuration fails the start and closes telemetry"):
    val closed = AtomicBoolean(false)
    val broken = Tokens.config.copy(algorithm = "HS256", secret = None)
    val error = intercept[IllegalStateException](WolframApp.start(config(0, broken), telemetry(closed)))
    assert(error.getMessage.contains("auth configuration is unusable"), error.getMessage)
    assert(closed.get(), "telemetry was left open")

  test("a port already in use fails the start and releases everything it opened"):
    val closed = AtomicBoolean(false)
    val occupied = ServerSocket(0)
    try
      // Not BindException: on a native transport Vert.x surfaces Netty's NativeIoException instead.
      val error = intercept[Exception](WolframApp.start(config(occupied.getLocalPort), telemetry(closed)))
      assert(closed.get(), "telemetry was left open")
      assertEquals(error.getSuppressed.toList.map(_.getMessage), Nil, error.toString)
    finally occupied.close()
