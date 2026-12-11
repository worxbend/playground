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

package com.worxbend.cobalt

import com.worxbend.observability.Meters
import com.worxbend.observability.Telemetry
import io.circe.parser

/** The operational surface, asserted without binding a socket.
  *
  * Cask ships no test kit, so the alternative is an HTTP round trip in a unit test; splitting the answers out of the
  * annotated routes is what makes these three assertions cost nothing.
  */
final class AdminRoutesSuite extends munit.FunSuite:

  private given scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.parasitic

  test("the paths match the shared vocabulary, so one scrape config covers all three services"):
    assertEquals(Meters.MetricsPath, "/metrics")
    assertEquals(AdminRoutes.LivenessPath, "/health/live")
    assertEquals(AdminRoutes.ReadinessPath, "/health/ready")

  test("the admin routes live under one prefix, so an ingress can expose the probes without them"):
    // /metrics and /health are platform-owned and safe to expose; the mutating routes are not, and a prefix is what
    // lets a network policy separate the two without maintaining a path list.
    assertEquals(AdminRoutes.DlqPath, "/admin/dlq")
    assertEquals(AdminRoutes.DlqRecordsPath, "/admin/dlq/records")
    assert(!AdminRoutes.DlqPath.startsWith(Meters.HealthPath), "the replay surface must not sit under the probe path")
    assert(!AdminRoutes.ConsumerPath.startsWith(Meters.HealthPath))

  test("custom methods use a colon and sub-collections use a slash — the distinction AIP-136 exists to make"):
    // `:replay` acts on the DLQ; `/records` is part of it. Spelling both with a slash would make the second
    // indistinguishable from a resource whose id is `replay`, which is the collision the colon form prevents.
    assertEquals(AdminRoutes.DlqReplayPath, "/admin/dlq:replay")
    assertEquals(AdminRoutes.DlqRecordsPath, "/admin/dlq/records")
    List(
      AdminRoutes.ConsumerPausePath,
      AdminRoutes.ConsumerResumePath,
      AdminRoutes.ConsumerStopPath,
      AdminRoutes.ConsumerStartPath,
      AdminRoutes.ConsumerRestartPath,
      AdminRoutes.ConsumerClearCheckpointsPath
    ).foreach(path => assert(path.startsWith(AdminRoutes.ConsumerPath + ":"), path))

  test("metrics are served verbatim with the registry's own content type"):
    val reply = Fixtures.withAdminHandlers()(_.metrics())
    assertEquals(reply.status, 200)
    assertEquals(reply.contentType, Telemetry.ContentType)
    assert(reply.body.contains("jvm_"), "the JVM binders must be in the same exposition")

  test("liveness consults nothing, so a broker outage cannot crash-loop every replica"):
    val health = HealthChecks.create()
    health.broker.down("gone")
    health.database.down("gone")
    assertEquals(Fixtures.withAdminHandlers(health)(_.live()).status, 200)

  test("readiness starts out false, before anything has been probed"):
    val reply = Fixtures.withAdminHandlers()(_.ready())
    assertEquals(reply.status, 503)
    assert(reply.body.contains("not probed yet"))

  test("readiness is true only when both dependencies are reachable"):
    val health = HealthChecks.create()
    Fixtures.withAdminHandlers(health): handlers =>
      health.broker.up()
      assertEquals(handlers.ready().status, 503, "a consumer with no database is not ready")
      health.database.up()
      assertEquals(handlers.ready().status, 200)

  test("the readiness body names the failing dependency and its reason"):
    val health = HealthChecks.create()
    health.broker.up()
    health.database.down("connection refused")
    val body = Fixtures.withAdminHandlers(health)(_.ready()).body
    val json = parser.parse(body).getOrElse(fail(s"the readiness body must be JSON, got: $body")).hcursor
    assertEquals(json.get[String]("status").toOption, Some("OUT_OF_SERVICE"))
    assertEquals(json.downField("dependencies").downField("kafka").get[String]("status").toOption, Some("UP"))
    assertEquals(
      json.downField("dependencies").downField("postgresql").get[String]("detail").toOption,
      Some("connection refused")
    )
