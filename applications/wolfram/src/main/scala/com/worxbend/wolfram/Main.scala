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

import com.typesafe.scalalogging.StrictLogging
import com.worxbend.observability.AuthMetrics
import com.worxbend.observability.Telemetry
import io.vertx.core.Vertx
import io.vertx.core.http.HttpServer
import io.vertx.ext.web.Router
import java.util.concurrent.TimeUnit
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.Duration
import scala.concurrent.duration.DurationInt
import scala.util.control.NonFatal
import sttp.tapir.server.tracing.opentelemetry.OpenTelemetryTracing
import sttp.tapir.server.vertx.VertxFutureServerInterpreter
import sttp.tapir.server.vertx.VertxFutureServerOptions

/** The composition root: every dependency is constructed here, once, and passed down.
  *
  * **Explicit and not a framework.** wolfram has no Guice module and no global registry because it has exactly one
  * object graph and that graph is short enough to read in one screen; a container would hide the two things that
  * actually matter about it — the construction order (telemetry before anything that meters, the publisher before the
  * service that uses it) and the *reverse* order in which it must be torn down.
  *
  * **Shutdown order is the interesting part.** Stop the HTTP server first, so no new request can be accepted; then
  * close the publisher, which drains produces still in flight — events that may already be durable on some brokers,
  * whose clients are awaiting the ack or were cut off by the server closing; only then close telemetry, so the spans
  * and metrics describing that drain are still exportable while it happens; Vert.x last, because everything above runs
  * on its threads. Doing telemetry first is the common mistake and it makes the shutdown path the one part of the
  * system with no observability.
  */
final class WolframApp private (
  vertx: Vertx,
  server: HttpServer,
  telemetry: Telemetry,
  publisher: EventPublisher
) extends AutoCloseable
    with StrictLogging:

  /** The port actually bound. Differs from the configured one when the config asks for `0`, which is how a test binds
    * an ephemeral port.
    */
  def port: Int = server.actualPort

  def close(): Unit =
    quietly("closing the HTTP server")(WolframApp.await(server.close()))
    quietly("closing the Kafka publisher")(publisher.close())
    quietly("closing telemetry")(telemetry.close())
    quietly("closing Vert.x")(WolframApp.await(vertx.close()))

  private def quietly(what: String)(action: => Unit): Unit =
    try action
    catch case NonFatal(error) => logger.warn(s"$what failed during shutdown", error)

object WolframApp:

  /** Bound on each Vert.x shutdown step (server close, Vert.x close), so an unresponsive dependency cannot hold a
    * rolling deploy open. The publisher and telemetry carry their own bounds.
    */
  private val ShutdownTimeoutSeconds: Long = 10L

  /** How long to wait for the listener to bind before declaring the boot failed. */
  private val BindTimeout: Duration = 30.seconds

  // Vert.x's own event loop must not run application logic: the Kafka publisher hands blocking work to its own thread,
  // but response encoding and future callbacks still need somewhere to run, and borrowing the loop for them would
  // couple every connection's latency to every other's.
  private given ExecutionContext = ExecutionContext.global

  /** Builds and starts everything, and takes ownership of `telemetry`: the returned app closes it, and so does a failed
    * start.
    *
    * Blocks until the listener is bound: a `main` that returns before the port is open reports success for a process
    * that may be about to exit with "address already in use", and a test that races the bind is a flaky test.
    *
    * A failure closes whatever was already opened, in the same order as [[WolframApp.close]], then rethrows. Vert.x
    * threads are not daemons, so a boot that failed after `Vertx.vertx()` would otherwise leave a JVM that logged the
    * error and never exited.
    */
  def start(config: WolframConfig, telemetry: Telemetry): WolframApp =
    val closeTelemetry = Release("closing telemetry", () => telemetry.close())
    val verifier = releasingOnFailure(closeTelemetry)(verifierFor(config.auth))
    val vertx = releasingOnFailure(closeTelemetry)(Vertx.vertx())
    val closeVertx = Release("closing Vert.x", () => await(vertx.close()))
    val metrics = releasingOnFailure(closeTelemetry, closeVertx)(IngestMetrics(telemetry.registry))
    val publisher =
      releasingOnFailure(closeTelemetry, closeVertx)(
        KafkaEventPublisher.start(config.publisher, metrics, telemetry.tracing)
      )
    val closePublisher = Release("closing the Kafka publisher", () => publisher.close())
    val server =
      releasingOnFailure(closePublisher, closeTelemetry, closeVertx):
        val service = IngestionService(publisher, TimeClamp.from(config.ingest), config.ingest, metrics)
        val api = IngestApi(service, verifier, AuthMetrics(telemetry.registry, telemetry.config.serviceName))
        listen(vertx, config.server, router(vertx, api, telemetry, publisher))
    new WolframApp(vertx, server, telemetry, publisher)

  /** Boot fails here, not on the first authenticated request. Every way a verifier can be misconfigured — an unknown
    * algorithm, an HMAC algorithm with no secret, an unparseable public key — becomes a startup error naming the field,
    * which is the same discipline this service applies to its Kafka and time configuration.
    */
  private def verifierFor(auth: AuthConfig): JwtVerifier =
    JwtVerifier
      .from(auth)
      .fold(problem => throw IllegalStateException(s"wolfram auth configuration is unusable: $problem"), identity)

  private def router(vertx: Vertx, api: IngestApi, telemetry: Telemetry, publisher: EventPublisher): Router =
    // The tracing interceptor is prepended so the SERVER span is open before anything else — including the metrics
    // interceptor — runs, which is what puts `trace_id` in the MDC of every log line the request produces (ADR §7.2).
    val options: VertxFutureServerOptions =
      VertxFutureServerOptions.customiseInterceptors
        .prependInterceptor(OpenTelemetryTracing[Future](telemetry.tracing.openTelemetry))
        .metricsInterceptor(HttpMetrics.interceptor(telemetry.registry))
        .options

    val interpreter = VertxFutureServerInterpreter(options)
    val router = Router.router(vertx)
    // The docs go through the same interpreter as the API, so Swagger UI's "Try it out" is a same-origin request
    // and there is no CORS configuration to get wrong. They are mounted after the API so a future endpoint at
    // /docs would win over the UI rather than being shadowed by it.
    (api.routes ++ ApiDocs.routes).foreach: route =>
      val _ = interpreter.route(route)(router)
    AdminRoutes(telemetry, publisher).mount(router)
    router

  private def listen(vertx: Vertx, server: ServerConfig, router: Router): HttpServer =
    vertx
      .createHttpServer()
      .requestHandler(router)
      .listen(server.port, server.host)
      .toCompletionStage
      .toCompletableFuture
      .get(BindTimeout.toSeconds, TimeUnit.SECONDS)

  /** One step of undoing a partial start, named for the log line a failure of it would otherwise lose. */
  final private case class Release(what: String, action: () => Unit)

  /** Runs `open`; if it throws, runs `releases` in order and rethrows. A failing release is attached to the boot
    * failure as suppressed, so the error that names the cause is the one that propagates.
    */
  private def releasingOnFailure[A](releases: Release*)(open: => A): A =
    try open
    catch
      case NonFatal(error) =>
        releases.foreach: release =>
          try release.action()
          catch
            case NonFatal(during) =>
              error.addSuppressed(IllegalStateException(s"${release.what} failed after a failed start", during))
        throw error

  private def await(future: io.vertx.core.Future[Void]): Unit =
    val _ = future.toCompletionStage.toCompletableFuture.get(ShutdownTimeoutSeconds, TimeUnit.SECONDS)

/** The process entry point. */
object Main extends StrictLogging:

  def main(args: Array[String]): Unit =
    val _ = args
    val config = WolframConfig
      .load()
      .fold(
        failures => throw IllegalStateException(s"wolfram configuration is unusable: ${failures.prettyPrint()}"),
        identity
      )
    val telemetry = Telemetry.start(ServiceName)
    val app = WolframApp.start(config, telemetry)
    logger.info(
      s"wolfram listening on ${config.server.host}:${app.port}, publishing to ${config.publisher.topic}; " +
        s"auth ${if config.auth.enabled then s"${config.auth.algorithm} enabled" else "DISABLED"}, " +
        s"docs at /${ApiDocs.DocsPath}"
    )

    // A shutdown hook rather than signal handling: SIGTERM from an orchestrator is the only way this process is
    // expected to stop, and the hook is the one mechanism that also covers `System.exit` from a failed subsystem.
    Runtime.getRuntime.addShutdownHook(Thread(() => app.close(), "wolfram-shutdown"))

  /** The `service` tag on every meter and the `service.name` resource attribute on every span. */
  private val ServiceName: String = "wolfram"
