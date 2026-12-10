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

package com.worxbend.ferrite.wiring

import com.typesafe.scalalogging.StrictLogging
import com.worxbend.ferrite.search.SearchExecutionContext
import com.worxbend.kernel.Throwables
import com.worxbend.observability.Telemetry
import com.worxbend.observability.TelemetryConfig
import com.worxbend.persistence.Database
import com.worxbend.persistence.DatabaseConfig
import com.worxbend.persistence.repository.EventRepository
import com.worxbend.persistence.repository.OverviewRepository
import com.worxbend.persistence.repository.PostgresEventRepository
import com.worxbend.persistence.repository.PostgresOverviewRepository
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory
import jakarta.inject.Inject
import jakarta.inject.Provider
import jakarta.inject.Singleton
import java.sql.Connection
import java.sql.SQLException
import play.api.Configuration
import play.api.inject.ApplicationLifecycle
import pureconfig.ConfigSource
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** Whether this replica can serve a search right now.
  *
  * An interface with one method rather than a direct dependency on [[Database]] from the controller, so the readiness
  * probe can be driven in a test without a JDBC connection — a health check that can only be tested against a real
  * database is a health check nobody tests.
  */
trait Readiness:

  def check(): Future[Boolean]

/** The connection pools, opened once at boot and closed on shutdown.
  *
  * **ferrite never migrates.** ADR §1 assigns the Flyway migrations to this service's *repository module*, but running
  * them is a deployment step, not something a web replica does on boot: three replicas starting together would race on
  * the schema-history table, and a migration that fails halfway leaves a replica serving traffic against a schema it
  * cannot describe. `modules/persistence` exposes `Migrations` for a deliberate operator-run job; nothing here calls
  * it, and that is the whole of ferrite's relationship with DDL.
  *
  * Opening eagerly is deliberate: `HikariPool.open` keeps Hikari's default `initializationFailTimeout`, so an
  * unreachable database fails at boot rather than on the first user request. A ferrite that starts without a database
  * is a ferrite that reports itself healthy and serves errors.
  *
  * The stop hook is the only shutdown path. Pools hold server-side sessions and a restart loop that leaks them exhausts
  * `max_connections` for every *other* service too.
  */
@Singleton
final class Databases @Inject() (
  configuration: Configuration,
  lifecycle: ApplicationLifecycle,
  telemetry: Telemetry
):

  /** The parsed configuration, or a boot failure naming every field that was wrong.
    *
    * Read through the running application's `Configuration` rather than `ConfigSource.default` so that a test or an
    * integration run can override `database.jdbc-url` with `GuiceApplicationBuilder.configure(...)` and have it
    * honoured — `ConfigSource.default` re-reads the classpath and would silently ignore the override.
    */
  val config: DatabaseConfig =
    DatabaseConfig
      .load(ConfigSource.fromConfig(configuration.underlying))
      .fold(
        failures => throw IllegalStateException(s"ferrite: unusable database configuration: ${failures.prettyPrint()}"),
        identity
      )

  /** Both pools, publishing `hikaricp.connections.*` into the process registry.
    *
    * ferrite is the service where pool saturation is most likely and least visible: every page it serves is a fan-out
    * of four queries onto a pool of eight, so a slow query and a queued connection wait look identical from the outside
    * — `http.server.requests` climbs either way. `hikaricp.connections.pending` and `hikaricp.connections.acquire` are
    * what tell the two apart, and they are the difference between tuning the pool and tuning an index.
    */
  val database: Database = Database.open(config, Some(MicrometerMetricsTrackerFactory(telemetry.registry)))

  private val _ = lifecycle.addStopHook(() => Future.successful(database.close()))

/** Readiness backed by a real connection from the read pool.
  *
  * `Connection.isValid` and not `SELECT 1`: the driver implements it as a protocol-level check with a timeout the pool
  * cannot swallow, and it does not consume a statement slot on a pool whose whole budget is a two-second
  * `statement_timeout`. The check runs on the search dispatcher because checkout blocks — a probe that parks a request
  * thread is a probe that takes the service down while reporting on it. The checkout gives up one second after a search
  * thread picks the probe up, so a saturated pool is "not ready" rather than a three-second wait on one of the eight
  * search threads. Time spent queued for that thread is not covered by the bound.
  */
@Singleton
final class DatabaseReadiness @Inject() (databases: Databases)(using ec: SearchExecutionContext)
    extends Readiness
    with StrictLogging:

  /** Seconds. The checkout itself uses the same bound. `isValid` runs only on a connection already in hand, so a
    * saturated pool cannot stretch the probe out to `connectionTimeout`.
    */
  private val ValidationSeconds: Int = 1

  def check(): Future[Boolean] =
    Future:
      borrow() match
        case None             => false
        case Some(connection) =>
          try connection.isValid(ValidationSeconds)
          finally connection.close()

  /** `None` is any failed checkout — a timeout, or a database that refused the connection — which is "not ready". It is
    * logged at warn because the probe's `false` alone cannot say which. A later `isValid` failure still fails the
    * future, as it did when the connection was already in hand.
    */
  private def borrow(): Option[Connection] =
    try Some(databases.database.read.borrow(1.second))
    catch
      case error: SQLException =>
        logger.warn(s"read pool checkout failed: ${Throwables.describe(error)}")
        None

/** The read-side repository, bound to the search pool and the bounded search dispatcher.
  *
  * Both transactors point at the *read* pool. ferrite is a reader (ADR §1) and `EventRepository.insertAll` is cobalt's
  * half of the interface; wiring the write pool in here would give this service a way to write that nothing needs and
  * that the read pool's `read-only = true` session default exists to prevent. If ferrite ever gains a write path, this
  * line — not a scattered `getConnection` — is where that decision becomes visible.
  */
@Singleton
final class EventRepositoryProvider @Inject() (databases: Databases, ec: SearchExecutionContext)
    extends Provider[EventRepository]:

  private lazy val repository: EventRepository =
    PostgresEventRepository(databases.database.read.transactor, databases.database.read.transactor)(using ec)

  def get(): EventRepository = repository

/** The overview's reader, on the same pool and the same bounded dispatcher.
  *
  * A second provider rather than a second method on the first, because the two repositories read different relations
  * with different cost models: this one only ever touches `events.event_rollup_hourly`. Keeping the split visible in
  * the wiring is what makes "the overview must not scan the fact table" checkable by looking at one file.
  */
@Singleton
final class OverviewRepositoryProvider @Inject() (databases: Databases, ec: SearchExecutionContext)
    extends Provider[OverviewRepository]:

  private lazy val repository: OverviewRepository =
    PostgresOverviewRepository(databases.database.read.transactor)(using ec)

  def get(): OverviewRepository = repository

/** Metrics and traces, started once and closed on shutdown.
  *
  * Traces come from `OTEL_*` via the SDK's autoconfiguration (ADR §7.1), so there is no "tracing enabled" flag here
  * whose two branches could drift; disabling tracing is `OTEL_SDK_DISABLED=true`, which is the same switch every other
  * service in the fleet uses.
  */
@Singleton
final class TelemetryProvider @Inject() (lifecycle: ApplicationLifecycle) extends Provider[Telemetry]:

  /** The `service` tag on every meter and the `service.name` resource attribute on every span. */
  val ServiceName: String = "ferrite"

  private lazy val telemetry: Telemetry =
    val started = Telemetry.start(TelemetryConfig.fromEnv(ServiceName))
    val _ = lifecycle.addStopHook(() => Future.successful(started.close()))
    started

  def get(): Telemetry = telemetry
