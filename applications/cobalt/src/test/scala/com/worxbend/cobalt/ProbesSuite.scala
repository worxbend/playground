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

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import org.apache.kafka.clients.admin.Admin
import scala.concurrent.duration.DurationInt
import scala.reflect.ClassTag

/** The readiness decisions one probe round makes, against a broker that never answers and a scripted database.
  *
  * The broker side needs no stub: an admin client over an address nothing listens on, with a millisecond timeout, is
  * the unreachable broker, and it fails the same way a real outage does. The database is a proxy because `DataSource`
  * and `Connection` are interfaces too wide to implement by hand for the two calls the probe makes.
  */
final class ProbesSuite extends munit.FunSuite:

  private val unreachableAdmin: FunFixture[Admin] = FunFixture(
    _ => Admin.create(java.util.Map.of("bootstrap.servers", "127.0.0.1:1")),
    _.close(java.time.Duration.ZERO)
  )

  /** A connection answering `isValid` with `valid`, recording whether the probe closed it. */
  private def connection(valid: Boolean, closed: AtomicBoolean): Connection =
    proxy[Connection]:
      case "isValid" => Boolean.box(valid)
      case "close"   =>
        closed.set(true)
        null
      case other => throw UnsupportedOperationException(other)

  private def dataSource(connect: () => Connection): DataSource =
    proxy[DataSource]:
      case "getConnection" => connect()
      case other           => throw UnsupportedOperationException(other)

  private def proxy[A](answer: String => AnyRef)(using tag: ClassTag[A]): A =
    Proxy
      .newProxyInstance(getClass.getClassLoader, Array(tag.runtimeClass), (_, method, _) => answer(method.getName))
      .asInstanceOf[A]

  private def probes(admin: Admin, db: DataSource, health: HealthChecks, readings: () => Unit = () => ()): Probes =
    Probes(
      offsets = AdminOffsets(admin, 1.millisecond),
      gauge = ConsumerLagGauge(SimpleMeterRegistry(), Fixtures.GroupId),
      dataSource = db,
      health = health,
      validationTimeout = 1.second,
      supervisorReadings = readings
    )

  unreachableAdmin.test("an unreachable broker is down while a valid database is up"): admin =>
    val health = HealthChecks.create()
    val closed = AtomicBoolean(false)
    probes(admin, dataSource(() => connection(valid = true, closed)), health).probe()
    assert(!health.broker.reachable, health.broker.reason)
    assertNotEquals(health.broker.reason, Some("not probed yet"), "the probe must replace the initial reason")
    assertEquals(health.database.reason, None)
    assert(!health.ready)
    assert(closed.get(), "the probe's connection must go back to the pool")

  unreachableAdmin.test("a connection that does not validate marks the database down and is still closed"): admin =>
    val health = HealthChecks.create()
    val closed = AtomicBoolean(false)
    probes(admin, dataSource(() => connection(valid = false, closed)), health).probe()
    assertEquals(health.database.reason, Some("the connection did not validate"))
    assert(closed.get(), "an invalid connection must still be closed")

  unreachableAdmin.test("a database that refuses the connection is down with the driver's reason"): admin =>
    val health = HealthChecks.create()
    probes(admin, dataSource(() => throw SQLException("connection refused")), health).probe()
    assertEquals(health.database.reason, Some("connection refused"))

  unreachableAdmin.test("a failing supervisor reading neither escapes nor stops the two health readings"): admin =>
    // An exception escaping a scheduled task cancels every later run, freezing readiness at its last answer.
    val health = HealthChecks.create()
    val closed = AtomicBoolean(false)
    val readings = () => throw IllegalStateException("the supervisor could not be read")
    probes(admin, dataSource(() => connection(valid = true, closed)), health, readings).probe()
    assertNotEquals(health.broker.reason, Some("not probed yet"))
    assertEquals(health.database.reason, None)
