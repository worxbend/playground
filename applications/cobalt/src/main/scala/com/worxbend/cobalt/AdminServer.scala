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
import io.undertow.Undertow
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicReference
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The Cask route table: a one-line delegation to [[AdminHandlers]] per route, through one of two doors.
  *
  * **Every route under `/admin` is authenticated and scoped; the three platform routes are not.** Which door a route
  * uses is declared in [[AdminRoutes.Access]] and checked from both ends — see that table for what is open and why, and
  * for the two tests that make it impossible for a new route to be added without an answer.
  *
  * The paths are string literals because Cask's annotations are macros and want a constant; `AdminRoutesSuite` asserts
  * each one against the corresponding constant in `modules/observability` or [[AdminRoutes]], so a divergence between
  * this file and the shared vocabulary fails a test rather than silently giving Prometheus a 404.
  *
  * **Every route that changes anything is a `@cask.post`**, because none of them is safe or repeatable-without-effect —
  * the replay appends records to the topic on each call, and the lifecycle routes move a consumer group. `dryRun`
  * defaults to `true` on the two destructive ones so the *default* POST is the one that publishes and moves nothing.
  * Everything the operation needs arrives as query parameters rather than a JSON body: the request has four scalar
  * fields, a body parser would mean either upickle — on the classpath only because Cask depends on it, and parsing with
  * it would put a second JSON API beside circe — or hand-rolled parsing, and a query string is what someone can
  * actually type into `curl` mid-incident.
  */
final class CobaltRoutes(handlers: AdminHandlers, auth: AdminAuth) extends cask.Routes:

  /** Authorises, then answers. Every route under `/admin` goes through this and none of them can forget to, because the
    * only other way to build a response here is [[CobaltRoutes.respond]] — and `AdminAccessSuite` asserts that every
    * path the router serves has an entry in [[AdminRoutes.Access]] stating which of the two it uses.
    *
    * The refusal is produced before `answer` is evaluated: it is a by-name parameter, so an unauthenticated request
    * never reaches a Kafka admin client, a database or the DLQ consumer. That matters beyond authorisation — it is what
    * stops an unauthenticated caller costing the service a broker round trip per request.
    *
    * It does not run first, though: Cask binds the route's typed query parameters before it calls the method, so a
    * parameter that does not decode, or one the route does not declare, is refused `400` before the guard is reached —
    * authenticated or not. Still no handler runs.
    */
  private def guard(request: cask.Request, scope: AdminScope)(answer: => AdminReply): cask.Response[String] =
    CobaltRoutes.respond(auth.authorise(request.headers, scope).fold(identity, _ => answer))

  @cask.get("/metrics")
  def metrics(): cask.Response[String] = CobaltRoutes.respond(handlers.metrics())

  @cask.get("/health/live")
  def live(): cask.Response[String] = CobaltRoutes.respond(handlers.live())

  @cask.get("/health/ready")
  def ready(): cask.Response[String] = CobaltRoutes.respond(handlers.ready())

  @cask.get("/admin/dlq")
  def dlq(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Read)(handlers.dlq())

  @cask.get("/admin/dlq/records")
  def dlqRecords(
    request: cask.Request,
    limit: Int = ReplayRequest.UnspecifiedLimit,
    reason: String = ""
  ): cask.Response[String] =
    guard(request, AdminScope.Read)(handlers.dlqRecords(limit, reason))

  @cask.post("/admin/dlq:replay")
  def dlqReplay(
    request: cask.Request,
    limit: Int = ReplayRequest.UnspecifiedLimit,
    reason: String = "",
    refs: String = "",
    dryRun: Boolean = true
  ): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.dlqReplay(limit, reason, refs, dryRun))

  // --- the consumer lifecycle ------------------------------------------------------------------------------------
  //
  // The colon in these paths is AIP-136's custom-method form, the same one wolfram uses. Cask matches the whole
  // segment literally, so `/admin/consumer:pause` is one route and cannot collide with a sub-resource.

  @cask.get("/admin/consumer")
  def consumer(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Read)(handlers.consumerStatus())

  @cask.post("/admin/consumer:pause")
  def consumerPause(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerPause())

  @cask.post("/admin/consumer:resume")
  def consumerResume(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerResume())

  @cask.post("/admin/consumer:stop")
  def consumerStop(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerStop())

  @cask.post("/admin/consumer:start")
  def consumerStart(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerStart())

  @cask.post("/admin/consumer:restart")
  def consumerRestart(
    request: cask.Request,
    target: String = SeekTarget.Committed.name,
    offsets: String = "",
    dryRun: Boolean = true
  ): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerRestart(target, offsets, dryRun))

  @cask.post("/admin/consumer:clearCheckpoints")
  def consumerClearCheckpoints(request: cask.Request): cask.Response[String] =
    guard(request, AdminScope.Write)(handlers.consumerClearCheckpoints())

  // --- documentation ---------------------------------------------------------------------------------------------

  @cask.get("/openapi.json")
  def openApiJson(): cask.Response[String] = CobaltRoutes.respond(handlers.openApiJson())

  @cask.get("/openapi.yaml")
  def openApiYaml(): cask.Response[String] = CobaltRoutes.respond(handlers.openApiYaml())

  @cask.get("/docs")
  def docs(): cask.Response[String] = CobaltRoutes.respond(handlers.docs())

  /** Swagger UI's own assets, straight out of the webjar on this service's classpath.
    *
    * `staticResources` resolves against the classpath root, and a webjar lays its files out under
    * `META-INF/resources/webjars/<artifact>/<version>/`. The version is read from the jar rather than written here,
    * because a hard-coded one breaks on the next dependency bump — silently, as a blank page.
    */
  @cask.staticResources("/docs/assets")
  def swaggerAssets(): String = CobaltRoutes.SwaggerResourceRoot

  initialize()

object CobaltRoutes:

  /** The classpath directory the `swagger-ui` webjar unpacked into.
    *
    * Discovered rather than declared: webjars put their version in the path, so the alternative is a constant that has
    * to be edited in lockstep with `project/Dependencies.scala` and whose staleness shows up as a 404 for a CSS file,
    * which nobody notices until they open the page.
    */
  val SwaggerResourceRoot: String =
    val base = "META-INF/resources/webjars/swagger-ui"
    // From the webjar's own Maven metadata, which every webjar ships and which is a real *file* — reading the
    // directory entry instead returns nothing inside a jar, where a directory is not a readable resource. The fallback
    // would 404 every asset, so the suite asserts discovery actually worked rather than trusting it.
    val discovered =
      Option(getClass.getClassLoader.getResourceAsStream("META-INF/maven/org.webjars/swagger-ui/pom.properties"))
        .flatMap: stream =>
          scala.util
            .Using(stream): input =>
              val properties = java.util.Properties()
              properties.load(input)
              Option(properties.getProperty("version"))
            .toOption
            .flatten
        .map(_.trim)
        .filter(_.nonEmpty)
    discovered.fold(base)(version => s"$base/$version")

  def respond(reply: AdminReply): cask.Response[String] =
    cask.Response(
      reply.body,
      statusCode = reply.status,
      headers = Seq("content-type" -> reply.contentType) ++ reply.headers
    )

/** cobalt's HTTP listener: Cask's routing, Undertow's lifecycle, owned explicitly.
  *
  * **Undertow is built here rather than by `cask.main.Main.main`.** Cask's own `main` binds the port, registers a JVM
  * shutdown hook and returns nothing — which costs two things this service needs. First, the bound port is unreachable,
  * so an integration test cannot bind port `0` and then talk to it; it has to guess a free port and race every other
  * suite for it. Second, the listener's shutdown belongs in `CoordinatedShutdown` alongside the consumer drain and the
  * pool close, not in a second, independently-ordered JVM hook that may run before or after them.
  *
  * Cask still does all the routing: [[cask.main.Main.defaultHandler]] is its dispatch trie, and this class only decides
  * where it is bound and when it stops.
  */
final class AdminServer(routes: CobaltRoutes, bindHost: String, bindPort: Int)
    extends cask.main.Main
    with StrictLogging:

  def allRoutes: Seq[cask.main.Routes] = Seq(routes)

  override def host: String = bindHost

  override def port: Int = bindPort

  // Written on the boot thread, read and cleared on the shutdown thread: a plain `var` gives no visibility guarantee.
  private val listener = AtomicReference[Option[Undertow]](None)

  /** Binds and starts. Idempotent only in the sense that a second call is a bug — it would leak the first listener, so
    * it throws rather than quietly rebinding.
    *
    * The early check fails a sequential second call before it binds anything. Two concurrent calls can both pass it, so
    * the listener is adopted with a compare-and-set: the loser stops the server it just started and throws, rather than
    * overwriting the winner's and leaking it.
    */
  def start(): Unit =
    if listener.get().isDefined then throw alreadyStarted()
    cask.main.Main.silenceJboss()
    val server = Undertow.builder.addHttpListener(bindPort, bindHost).setHandler(defaultHandler).build
    try server.start()
    catch
      case NonFatal(error) => Throwables.preserving(error)(server.stop())
    if !listener.compareAndSet(None, Some(server)) then
      server.stop()
      throw alreadyStarted()
    logger.info(s"cobalt admin endpoints listening on $bindHost:$boundPort")

  private def alreadyStarted(): IllegalStateException = IllegalStateException("the admin server is already started")

  /** The port actually bound, which differs from the configured one whenever the configuration asks for `0` — the way a
    * test takes an ephemeral port instead of racing for a fixed one.
    */
  def boundPort: Int =
    listener
      .get()
      .flatMap(_.getListenerInfo.asScala.headOption)
      .map(_.getAddress)
      .collect { case address: InetSocketAddress => address.getPort }
      .getOrElse(bindPort)

  /** Stops accepting, then releases Cask's request executor.
    *
    * Order matters for the same reason it does in wolfram: stopping the listener first means nothing new arrives while
    * the executor drains, and shutting the executor first would fail the requests already in it.
    */
  def stop(): Unit =
    listener.getAndSet(None).foreach(_.stop())
    executionContext.shutdown()
