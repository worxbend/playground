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

package com.worxbend.persistence

import com.augustnagro.magnum.Transactor
import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import com.zaxxer.hikari.metrics.MetricsTrackerFactory
import java.sql.Connection
import javax.sql.DataSource
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/** A source of a `DataSource`.
  *
  * Structurally identical to `jakarta.inject.Provider[DataSource]` — one method, `get()`, same erasure — so it can be
  * bound in a Guice module with a one-line adapter without anything about this module leaking into the injection
  * container. Neither service binds it that way today; the services pass `HikariPool` directly. It is declared here
  * rather than *being* `jakarta.inject.Provider` because `jakarta.inject-api` is not on this module's classpath, and
  * adding a DI annotation library to an infrastructure library to express "a thing you can ask for a DataSource" would
  * invert the dependency this trait exists to keep pointing inward: cobalt has no Guice at all.
  */
trait DataSourceProvider:

  def get(): DataSource

/** One bounded HikariCP pool, with an explicit shutdown.
  *
  * `AutoCloseable` and not a finaliser or a shutdown hook: a pool holds server-side sessions, and leaking them is how a
  * restart loop exhausts `max_connections` and takes down the *other* services too. The owner — a Guice `@Singleton`'s
  * `stop` hook in ferrite, `CoordinatedShutdown` in cobalt — is responsible for calling [[close]], and making that
  * explicit is the point.
  */
final class HikariPool private (private val pool: HikariDataSource) extends DataSourceProvider, AutoCloseable:

  /** The live checkout path. `DataSource.getConnection` has no timeout argument; this one does. */
  private val checkouts: com.zaxxer.hikari.pool.HikariPool = HikariPool.checkoutsOf(pool)

  def get(): DataSource = pool

  /** Borrows one connection and gives up after `timeout`, independent of the pool's `connectionTimeout`.
    *
    * A readiness probe that called `getConnection` would wait out the pool timeout on a saturated pool and hold a
    * search thread for that whole wait. `SQLException` is the timeout or a closed pool; the caller decides.
    */
  def borrow(timeout: FiniteDuration): Connection = checkouts.getConnection(timeout.toMillis)

  /** Magnum's entry point. Constructed once and shared: a `Transactor` is a value, not a connection. */
  val transactor: Transactor = Transactor(pool)

  /** Idempotent — Hikari's own `close()` is. */
  def close(): Unit = pool.close()

object HikariPool:

  /** Opens the pool eagerly.
    *
    * Hikari's default `initializationFailTimeout` is kept, so an unreachable or misconfigured database fails *here*,
    * during construction, rather than on the first user request. For a service whose entire job is reading and writing
    * this database, a boot that succeeds without a database is a service that reports itself healthy and serves errors.
    *
    * @param metrics
    *   HikariCP's own metrics SPI, which its `hikaricp.connections.*` meters are published through.
    *
    * **Why the SPI type and not a `MeterRegistry`.** Pool saturation is the failure this system is most likely to hit
    * and least likely to see: a request waiting for a connection looks exactly like a slow query, and the two are fixed
    * in opposite directions. So these meters matter. But taking a `MeterRegistry` here would put Micrometer on this
    * module's compile classpath for the sake of one adapter, and `modules/persistence` is used by cobalt, which has no
    * Guice and no Play and should not inherit an observability stack from its data layer either. HikariCP already
    * declares this interface and already ships the Micrometer implementation of it, so the composition root — which
    * knows about both halves anyway — passes one in and this module stays unaware.
    *
    * `None` is a real option and not a degenerate default: `MigrationIT` and the repository suites open pools with no
    * process-wide registry to publish into, and a pool that insisted on one would make them construct telemetry.
    */
  def open(database: DatabaseConfig, pool: PoolConfig, metrics: Option[MetricsTrackerFactory] = None): HikariPool =
    val config = HikariConfig()
    config.setJdbcUrl(database.jdbcUrl)
    config.setUsername(database.username)
    config.setPassword(database.password)
    config.setPoolName(pool.poolName)
    config.setMaximumPoolSize(pool.maximumPoolSize)
    config.setMinimumIdle(pool.minimumIdle)
    config.setConnectionTimeout(pool.connectionTimeout.toMillis)
    config.setIdleTimeout(pool.idleTimeout.toMillis)
    config.setMaxLifetime(pool.maxLifetime.toMillis)
    config.setValidationTimeout(pool.validationTimeout.toMillis)
    config.setReadOnly(pool.readOnly)
    pool.connectionInitSql.foreach(config.setConnectionInitSql)
    // Magnum's `transact` manages transactions itself and `connect` wants each statement to stand alone.
    config.setAutoCommit(true)
    // Must be set on the config, before the DataSource is constructed: HikariCP installs the tracker as the pool
    // starts, and `HikariDataSource#setMetricsTrackerFactory` on an already-started pool throws.
    metrics.foreach(config.setMetricsTrackerFactory)
    // The data source starts its pool in its constructor; a failed reflective lookup after that must not leak it.
    val source = HikariDataSource(config)
    try HikariPool(source)
    catch case error: Throwable => Database.preserving(error)(source.close())

  /** `HikariDataSource.getConnection` cannot take a timeout. The pool object that can is not part of the public type. */
  private def checkoutsOf(source: HikariDataSource): com.zaxxer.hikari.pool.HikariPool =
    def read(name: String): AnyRef =
      val field = classOf[HikariDataSource].getDeclaredField(name)
      field.setAccessible(true)
      field.get(source)
    read("fastPathPool") match
      case live: com.zaxxer.hikari.pool.HikariPool => live
      case _                                       =>
        read("pool") match
          case live: com.zaxxer.hikari.pool.HikariPool => live
          case _ => throw IllegalStateException("HikariCP exposed no timed checkout")

/** The two pools of ADR §5, opened and closed together.
  *
  * They are a pair rather than two independent objects because their failure modes are shared: if the write pool cannot
  * be opened, a service holding only a working read pool is not degraded, it is wrong. Closing is likewise
  * all-or-nothing, and [[close]] closes the second pool even when the first throws — a half-closed pair leaks exactly
  * the sessions the explicit shutdown path exists to reclaim.
  */
final class Database private (val read: HikariPool, val write: HikariPool) extends AutoCloseable:

  def close(): Unit =
    // Close the write pool even when the read pool throws, and keep the read failure: a throwing write.close()
    // used to replace it.
    try read.close()
    catch case error: Throwable => Database.preserving(error)(write.close())
    write.close()

object Database:

  /** Opens both pools, closing the first if the second fails.
    *
    * The same [[com.zaxxer.hikari.metrics.MetricsTrackerFactory]] serves both: HikariCP tags its meters with the pool
    * name, and [[PoolConfig.poolName]] differs between read and write, so one factory produces two distinguishable sets
    * rather than two colliding ones.
    */
  def open(config: DatabaseConfig, metrics: Option[MetricsTrackerFactory] = None): Database =
    val read = HikariPool.open(config, config.read, metrics)
    val write =
      try HikariPool.open(config, config.write, metrics)
      catch case error: Throwable => Database.preserving(error)(read.close())
    Database(read, write)

  /** Runs `cleanup`. A [[scala.util.control.NonFatal]] failure there is attached to `primary`, which still escapes. */
  private[persistence] def preserving(primary: Throwable)(cleanup: => Unit): Nothing =
    try cleanup
    catch case NonFatal(suppressed) => primary.addSuppressed(suppressed)
    throw primary
