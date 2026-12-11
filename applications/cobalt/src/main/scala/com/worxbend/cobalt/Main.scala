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

import com.typesafe.scalalogging.StrictLogging
import com.worxbend.kernel.Throwables
import com.worxbend.kernel.event.Source
import com.worxbend.observability.Telemetry
import com.worxbend.observability.TelemetryConfig
import com.worxbend.persistence.Database
import com.worxbend.persistence.DatabaseConfig
import com.worxbend.persistence.Migrations
import com.worxbend.persistence.maintenance.PartitionMaintenance
import com.worxbend.persistence.maintenance.RollupRefresh
import com.worxbend.persistence.repository.PostgresCheckpointStore
import com.worxbend.persistence.repository.PostgresEventRepository
import com.zaxxer.hikari.metrics.micrometer.MicrometerMetricsTrackerFactory
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicReference
import org.apache.kafka.clients.admin.Admin
import org.apache.pekko.Done
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.pattern.after
import pureconfig.ConfigSource
import pureconfig.error.ConfigReaderFailures
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Everything cobalt owns, constructed once and torn down in the reverse order.
  *
  * **A composition root and not a container.** The graph is a dozen objects with a construction order that is itself
  * load-bearing — telemetry before anything that meters, migrations before the repository that assumes the schema, the
  * consumer last because it starts doing work the moment it exists. Guice would hide exactly that ordering, and cobalt
  * has no other use for it.
  *
  * **Teardown order is the interesting half, and it is expressed as `CoordinatedShutdown` phases rather than as a
  * `close()` sequence.** A SIGTERM must:
  *
  *   1. unbind the admin listener, so an orchestrator's readiness probe starts failing and traffic stops being routed
  *      here (`PhaseServiceUnbind`);
  *   2. drain the Kafka consumer — finish the in-flight batch, write it, commit it (`PhaseServiceRequestsDone`,
  *      registered by [[EventConsumer]]);
  *   3. only then close the DLQ producer, the admin client, the connection pools and finally telemetry
  *      (`PhaseBeforeActorSystemTerminate`).
  *
  * Closing telemetry first is the common mistake, and it makes the drain — the one part of shutdown that can lose data
  * — the one part with no metrics and no spans.
  */
final class CobaltApp private (adminServer: AdminServer, system: ActorSystem):

  /** The port the admin listener actually bound. */
  def port: Int = adminServer.boundPort

  /** Runs the full `CoordinatedShutdown` sequence and waits for the actor system to stop. Used by tests; production
    * gets here through the JVM shutdown hook Pekko installs.
    */
  def shutdown(): Future[Done] = CoordinatedShutdown(system).run(CoordinatedShutdown.UnknownReason)

object CobaltApp extends StrictLogging:

  /** cobalt's identity on the DLQ. "Which consumer gave up on this record" is the first question asked of a dead
    * letter, and the default in `modules/eventing` deliberately does not answer it.
    */
  val DeadLetterSource: Source =
    Source("urn:worxbend:cobalt").getOrElse(throw IllegalStateException("the cobalt dead-letter source is invalid"))

  /** Wires and starts everything. Blocks only for the things that must succeed before the process claims to be up:
    * opening the pools, running the migrations, and binding the listener.
    */
  def start(config: CobaltConfig, database: DatabaseConfig, telemetry: Telemetry): CobaltApp =
    // Armed as each resource opens. The close task is registered as soon as the actor system exists, so an auth or
    // bind failure still runs it.
    val closePoller = Closer("stopping the probe scheduler")
    val closeMaintenance = Closer("cancelling the maintenance schedule")
    val closeDeadLetterStore = Closer("closing the dead-letter reader")
    val closeDeadLetters = Closer("closing the dead-letter producer")
    val closeAdmin = Closer("closing the Kafka admin client")
    val closePools = Closer("closing the connection pools")
    val closeBlocking = Closer("shutting down the JDBC dispatcher")
    val closeTelemetry = Closer("closing telemetry")
    // Run in this order. The maintenance schedule is cancelled before the pools close, or a tick lands on a closed
    // DataSource during shutdown and logs a failure that is nothing but the shutdown itself. The DLQ reader and
    // producer close after the admin listener has been unbound in PhaseServiceUnbind, so an in-flight replay has
    // already finished or been refused a connection; closing them while a produce is in flight would fail it at the
    // last step. That covers only a replay that finishes within PhaseServiceUnbind's timeout, Pekko's 5 s default
    // (application.conf does not override it): a longer one sees the DLQ store close under it and reports a failed
    // publish. Telemetry closes last, so every close before it is still measured.
    val teardown = Vector(
      closePoller,
      closeMaintenance,
      closeDeadLetterStore,
      closeDeadLetters,
      closeAdmin,
      closePools,
      closeBlocking,
      closeTelemetry
    )
    val openedSystem = AtomicReference[Option[ActorSystem]](None)
    closeTelemetry.arm(telemetry.close())

    def closeOpened(): Unit = teardown.foreach(_.run())

    try
      // Boot fails here, before any pool, migration, partition DDL or group join, not on the first authenticated
      // request: a misconfigured replica crash-loops without ever joining the consumer group or committing an offset.
      // Every way a verifier can be misconfigured — an unknown algorithm, an HMAC algorithm with no secret, an RSA
      // algorithm with an unparseable key — is a sentence naming the field. There is no path through this that starts
      // the listener with the /admin routes open.
      val verifier = JwtVerifier
        .from(config.auth)
        .fold(problem => throw IllegalStateException(s"cobalt auth configuration is unusable: $problem"), identity)

      // `hikaricp.connections.*` on the same registry every other cobalt meter uses. On the write side the reading that
      // matters is `pending`: a consumer whose batch inserts are queueing for a connection has a lag problem the Kafka
      // meters will report and the database meters will explain.
      val pools = Database.open(database, Some(MicrometerMetricsTrackerFactory(telemetry.registry)))
      closePools.arm(pools.close())

      // Migrations run here, before anything reads or writes. cobalt is the write side of this system, so it is the
      // service that must not start against a schema older than its own inserts. `Migrations.migrate` is idempotent, so
      // every replica running it on every boot converges rather than conflicting, and Flyway's own lock serialises them.
      val report = Migrations.migrate(pools.write.get())
      logger.info(s"schema at ${report.targetVersion.getOrElse("<none>")}; ${report.executed} migration(s) applied")

      // Bounded and sized to the write pool (ADR §0, decision 8): more threads than connections only moves the queue
      // into `getConnection`, where the pool's timeout stops being the thing that sheds load.
      val blocking = ExecutionContext.fromExecutorService(
        Executors.newFixedThreadPool(
          database.write.maximumPoolSize,
          Thread.ofPlatform().name("cobalt-jdbc").daemon(true).factory()
        )
      )
      closeBlocking.arm(blocking.shutdown())
      val repository = PostgresEventRepository(pools.read.transactor, pools.write.transactor)(using blocking)

      given system: ActorSystem = ActorSystem("cobalt")
      openedSystem.set(Some(system))
      given ExecutionContext = system.dispatcher
      // Kafka admin calls, drains, DLQ sends that wait on metadata and the bounded closes all park a thread. They run
      // here, not on the default dispatcher that also runs the stream's own stages.
      val blockingIo = system.dispatchers.lookup("pekko.actor.default-blocking-io-dispatcher")
      val shutdown = CoordinatedShutdown(system)
      shutdown.addTask(CoordinatedShutdown.PhaseBeforeActorSystemTerminate, "close-resources"): () =>
        Future {
          closeOpened()
          Done
        }(using blockingIo)

      val health = HealthChecks.create()
      val metrics = ConsumerMetrics(telemetry.registry)
      val admin = Admin.create(adminProperties(config).asJava)
      // Bounded like every other Kafka close in the teardown: the no-argument `close()` waits indefinitely for pending
      // requests, so a dead broker would hold the close-resources phase until Pekko gave up on it and skip telemetry.
      closeAdmin.arm(admin.close(java.time.Duration.ofMillis(config.lag.requestTimeout.toMillis)))
      // Sized to the probe interval: three missed ticks is a poller that has stopped, one is a slow broker.
      val supervisorMetrics = SupervisorMetrics(telemetry.registry, config.lag.refreshInterval * 3)

      // Before the consumer exists, not after. A fresh deployment of this build has whatever partitions
      // `V1__events.sql` created and nothing else, so the first batch through the stream would either fail with
      // "no partition of relation found for row" or land in the default partition — where it is invisible to partition
      // pruning and where its presence then blocks the partition this job is about to try to create.
      val maintenance = MaintenanceJobs.start(
        partitions = PartitionMaintenance(pools.write.get(), config.maintenance.policy),
        rollup = RollupRefresh(pools.write.get()),
        metrics = MaintenanceMetrics(telemetry.registry),
        config = config.maintenance,
        scheduler = system.scheduler
      )(using blocking)
      closeMaintenance.arm(maintenance.close())

      val deadLetters = KafkaDeadLetterPublisher.start(config.consumer, blockingIo)
      closeDeadLetters.arm(deadLetters.close())
      val decoder = RecordDecoder(DeadLetterSource, telemetry.tracing.tracer, Some(metrics))
      val processor = BatchProcessor(
        repository = repository,
        deadLetters = deadLetters,
        metrics = metrics,
        source = DeadLetterSource,
        attempts = config.consumer.writeAttempts,
        backoff = () => after(config.consumer.retryDelay, system.scheduler)(Future.unit),
        // The externalised offsets. `owner` is the container id, so a checkpoint that stops advancing names the
        // replica that owned the partition when it did — the first thing worth knowing after a rebalance.
        checkpoint = Some(
          BatchProcessor.Checkpointed(
            repository,
            BatchProcessor.Checkpointing(
              config.consumer.groupId,
              sys.env.get(TelemetryConfig.InstanceEnv).filter(_.nonEmpty)
            )
          )
        )
      )

      // The consumer behind a supervisor rather than started directly. `EventConsumer.start` is a *factory* the
      // supervisor calls once per start or resume — a drained stream is not restartable, so every resume needs a fresh
      // one, and the supervisor is the thing that knows when. Its futures block on Kafka admin calls and drains, so they
      // run on `blockingIo`.
      val adminOffsets = AdminOffsets(admin, config.lag.requestTimeout)
      val supervisor = ConsumerSupervisor(
        factory = () => EventConsumer.start(config.consumer, config.restart, decoder, processor),
        offsets = adminOffsets,
        checkpoints = PostgresCheckpointStore(pools.read.transactor, pools.write.transactor)(using blocking),
        groupId = config.consumer.groupId,
        topic = config.consumer.topic
      )(using blockingIo)
      val started = Await.result(supervisor.start(), ConsumerSupervisor.DrainTimeout)
      logger.info(s"consumer supervisor: ${started.status.state.name}")

      // The read/replay half of the DLQ, with its own consumer and producer. Built after the write half and closed
      // before it, so a replay can never outlive the publisher whose records it is putting back.
      val deadLetterStore = KafkaDeadLetterStore.start(config.consumer, config.replay)
      closeDeadLetterStore.arm(deadLetterStore.close())
      val deadLetterAdmin = DeadLetterAdmin(
        store = deadLetterStore,
        metrics = ReplayMetrics(telemetry.registry),
        config = config.replay,
        ownTopic = config.consumer.topic
      )

      // The probes go last, because both of the readings they take need something built above them. Nothing here is
      // circular — the admin client the probes are built around is created above and shared — so no reference needs
      // deferring, and a deferred one makes a whole reading easy to forget: a meter registered and never written. If a
      // reading ever does need something constructed later, move the construction, not the reading; and if a reference
      // must be deferred, it has to be an `AtomicReference` and not a captured `var`, because a mutable local captured
      // by a closure compiles to a non-volatile `ObjectRef` field, which the probe thread may never see assigned.
      val supervisorProbe = SupervisorProbe(
        metrics = supervisorMetrics,
        status = () => supervisor.status,
        dlqDepth = () => deadLetterStore.depth().outstanding,
        budget = ConsumerSupervisor.statusBudget(config.lag.requestTimeout)
      )
      val probes = Probes(
        offsets = adminOffsets,
        gauge = ConsumerLagGauge(telemetry.registry, config.consumer.groupId),
        dataSource = pools.read.get(),
        health = health,
        validationTimeout = database.read.validationTimeout,
        supervisorReadings = () => supervisorProbe.tick()
      )
      val poller = Probes.start(probes, config.lag.refreshInterval)
      closePoller.arm(poller.close())

      val auth = AdminAuth(verifier, config.auth)
      val routes = CobaltRoutes(
        AdminHandlers(
          telemetry,
          health,
          deadLetterAdmin,
          SupervisorAdmin(supervisor, ConsumerSupervisor.DrainTimeout, supervisorMetrics)
        ),
        auth
      )
      val adminServer = AdminServer(routes, config.server.host, config.server.port)
      bindAdmin(adminServer, shutdown, blockingIo)
      logger.info(config.auth.summary)
      CobaltApp(adminServer, system)
    catch case NonFatal(error) => abortStart(openedSystem.get(), () => closeOpened(), error)

  /** Binds the admin listener and registers its stop on `shutdown`.
    *
    * The task is registered only after a successful bind: `start` throws before the listener is stored, so a task
    * registered first would stop an executor the catch below already released. The stop runs on `blockingIo` because
    * Undertow's `stop` blocks until its workers exit, and on Pekko's default dispatcher that would hold a thread the
    * consumer drain in the same shutdown needs. That wait has no bound of its own (no
    * `UndertowOptions.SHUTDOWN_TIMEOUT` is set), so only PhaseServiceUnbind's timeout limits it.
    */
  private def bindAdmin(server: AdminServer, shutdown: CoordinatedShutdown, blockingIo: ExecutionContext): Unit =
    try server.start()
    catch
      case NonFatal(error) =>
        quietly("stopping the admin server")(server.stop())
        throw error
    shutdown.addTask(CoordinatedShutdown.PhaseServiceUnbind, "stop-admin-server"): () =>
      Future {
        quietly("stopping the admin server")(server.stop())
        Done
      }(using blockingIo)

  /** Stops the actor system, runs the closes armed so far, then rethrows the boot failure.
    *
    * `pekko.daemonic` defaults to off. A system created before the auth or bind failure would otherwise keep the
    * process alive with the pools and Kafka clients still open. The timeout covers the consumer drain that
    * [[EventConsumer]] registers on the same shutdown.
    *
    * The armed closes run whether or not the shutdown finished: a failure before the close-resources task was
    * registered leaves a shutdown that succeeds having closed nothing. The slots are run-once, so when that task did
    * run, this second pass is a no-op.
    */
  private[cobalt] def abortStart(system: Option[ActorSystem], close: () => Unit, error: Throwable): Nothing =
    system match
      case Some(created) =>
        try
          val _ = Await.result(
            CoordinatedShutdown(created).run(CoordinatedShutdown.UnknownReason),
            ConsumerSupervisor.DrainTimeout * 2
          )
        catch
          case NonFatal(during) =>
            logger.warn(
              s"shutdown after a failed start did not finish: ${Throwables.describe(during)}"
            )
            val _ = created.terminate()
        finally close()
      case None =>
        close()
    throw error

  /** The admin client's settings. Only what it needs: this client exists for lag and reachability, and every extra
    * property is another way for a monitoring path to fail differently from the data path.
    */
  private def adminProperties(config: CobaltConfig): Map[String, AnyRef] =
    Map[String, AnyRef](
      "bootstrap.servers" -> config.consumer.bootstrapServers,
      "client.id" -> s"${config.consumer.groupId}-lag",
      "request.timeout.ms" -> config.lag.requestTimeout.toMillis.toString,
      "default.api.timeout.ms" -> config.lag.requestTimeout.toMillis.toString
    )

  /** One slot in the boot-failure and shutdown teardown: a no-op until the resource it guards has opened, and a no-op
    * again once it has run. An `AtomicReference` rather than a captured `var`, because the arming happens on the boot
    * thread and the close on the shutdown thread, and a captured `var` is a non-volatile `ObjectRef` the latter may
    * never see written.
    *
    * Run-once because two paths reach the same slot: the close-resources shutdown task, and [[abortStart]]'s fallback
    * close when that shutdown does not finish in time. Without the swap a slow failed start would close every resource
    * twice, concurrently, from two threads; with it, whichever path reaches a slot first closes it.
    */
  final private class Closer(label: String):
    private val close = AtomicReference[() => Unit](() => ())

    def arm(action: => Unit): Unit = close.set(() => action)

    def run(): Unit = quietly(label)(close.getAndSet(() => ())())

  private def quietly(what: String)(action: => Unit): Unit =
    try action
    catch case NonFatal(error) => logger.warn(s"$what failed during shutdown", error)

/** The process entry point. */
object Main extends StrictLogging:

  /** The `service` tag on every meter and the `service.name` resource attribute on every span. */
  val ServiceName: String = "cobalt"

  def main(args: Array[String]): Unit =
    val _ = args
    val source = ConfigSource.default
    val config = CobaltConfig.load(source).fold(unusable("cobalt"), identity)
    val database = DatabaseConfig.load(source).fold(unusable("cobalt database"), identity)

    val telemetry = Telemetry.start(ServiceName)
    val app = CobaltApp.start(config, database, telemetry)
    logger.info(s"cobalt started; admin endpoints on port ${app.port}")

  /** Refuses the boot rather than starting with a configuration nobody can read.
    *
    * A consumer that boots with the wrong topic name is the least debuggable failure in this system — it starts
    * cleanly, reports itself live, and receives nothing — so an unreadable configuration must stop the process here and
    * not be papered over with a default.
    */
  private def unusable(what: String): ConfigReaderFailures => Nothing =
    failures => throw IllegalStateException(s"$what configuration is unusable: ${failures.prettyPrint()}")
