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

import javax.sql.DataSource
import org.flywaydb.core.Flyway
import scala.jdk.CollectionConverters.*

/** What a migration run did.
  *
  * Returned rather than logged so the caller can assert on it: ADR §9.3 makes "the applied-version list matches a
  * committed baseline" a CI gate, which is the mechanism that catches a migration edited in place — the single most
  * common way a schema silently diverges between a developer's database and production.
  *
  * `targetVersion` is **the version the schema is at when the run finishes**, which is not what Flyway's
  * `MigrateResult.targetSchemaVersion` holds: Flyway leaves that field `null` whenever nothing was pending, because to
  * Flyway it means "the version this run migrated *towards*". Reported verbatim it makes the field say `None` on every
  * boot after the first — so a replica logs "schema at <none>" against a fully migrated database, and any caller that
  * reads it as "is the schema applied" is right exactly once and wrong forever after. The version after the run is what
  * every caller in this repo actually asks for, so that is what this field means and it is never `None` for a database
  * that has any migration applied.
  */
final case class MigrationReport(
  initialVersion: Option[String],
  targetVersion: Option[String],
  executed: Int,
  applied: Vector[String]
)

/** Programmatic Flyway, callable from a service's startup and from a test.
  *
  * **cobalt runs the migrations on boot** (ADR §1, as amended), before it reads or writes anything: it is the write
  * side, so it is the service that must not start against a schema older than its own inserts. `migrate` is idempotent
  * and Flyway's lock serialises concurrent replicas, so every cobalt replica calling it converges rather than
  * conflicting. ferrite and wolfram never call it.
  *
  * Two configuration choices are load-bearing:
  *
  *   - `validateOnMigrate` stays **on**. It is what turns "someone edited `V1__events.sql` after it shipped" into a
  *     failed startup instead of a database whose schema does not match the file that claims to describe it.
  *   - `cleanDisabled` is **on**. `Flyway.clean()` drops every object in the schema; there is no operational reason
  *     this codebase ever needs it, and leaving it available means a mis-typed command can destroy the event store.
  *
  * The history table deliberately lands in the connection's default schema (`public`) rather than in `events`:
  * `V1__events.sql` is what creates `events`, and a history table living inside the schema its own migrations create
  * makes the first run a chicken-and-egg problem that Flyway papers over with `createSchemas`.
  */
object Migrations:

  /** Migrations ship inside this module's jar, so the schema and the code that queries it version together and there is
    * no separate artefact to forget to deploy.
    */
  private[persistence] val Location: String = "classpath:db/migration"

  /** Applies every pending migration. Idempotent: a second call on an up-to-date database executes nothing and reports
    * `executed = 0`, which is what makes it safe to run on every boot of every replica.
    */
  def migrate(dataSource: DataSource): MigrationReport =
    val result = flyway(dataSource).migrate()
    val initial = Option(result.initialSchemaVersion).filter(_.nonEmpty)
    MigrationReport(
      initialVersion = initial,
      // `targetSchemaVersion` is null when nothing was pending — see [[MigrationReport]]. Falling back to the version
      // the database was already at is what makes this field mean "where the schema ended up" on every run.
      targetVersion = Option(result.targetSchemaVersion).filter(_.nonEmpty).orElse(initial),
      executed = result.migrationsExecuted,
      applied = result.migrations.asScala.toVector.map(_.version)
    )

  /** Checks the applied history against the migrations on the classpath, without applying anything.
    *
    * Throws `FlywayException` on mismatch, the same contract as [[migrate]]'s `validateOnMigrate`. Not an `Either`
    * because a boot-time caller has no response to "the database does not match this build" but refusing to start.
    */
  def validate(dataSource: DataSource): Unit = flyway(dataSource).validate()

  /** The versions this database has applied, oldest first — the baseline a test pins. */
  def appliedVersions(dataSource: DataSource): Vector[String] =
    flyway(dataSource).info.applied.toVector.map(info => info.getVersion.getVersion)

  private def flyway(dataSource: DataSource): Flyway =
    Flyway
      .configure()
      .dataSource(dataSource)
      .locations(Location)
      .validateOnMigrate(true)
      .cleanDisabled(true)
      // Out-of-order application would let a migration merged later slot in behind one already applied, so two
      // databases with the same version list could have had their DDL applied in different orders.
      .outOfOrder(false)
      // No baselining: an existing database with no history table is not a database this build should adopt.
      .baselineOnMigrate(false)
      .load()
