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

package com.worxbend.observability

import com.typesafe.scalalogging.StrictLogging
import io.micrometer.core.instrument.Clock
import io.micrometer.core.instrument.Meter
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.MeterBinder
import io.micrometer.core.instrument.binder.jvm.ClassLoaderMetrics
import io.micrometer.core.instrument.binder.jvm.JvmCompilationMetrics
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics
import io.micrometer.core.instrument.binder.jvm.JvmHeapPressureMetrics
import io.micrometer.core.instrument.binder.jvm.JvmInfoMetrics
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics
import io.micrometer.core.instrument.binder.system.FileDescriptorMetrics
import io.micrometer.core.instrument.binder.system.ProcessorMetrics
import io.micrometer.core.instrument.binder.system.UptimeMetrics
import io.micrometer.core.instrument.config.MeterFilter
import io.micrometer.core.instrument.distribution.DistributionStatisticConfig
import io.micrometer.java21.instrument.binder.jdk.VirtualThreadMetrics
import io.micrometer.prometheusmetrics.PrometheusConfig
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry
import io.prometheus.metrics.model.registry.PrometheusRegistry
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.FiniteDuration
import scala.util.control.NonFatal

/** The observability composition root: one registry, one tracer, one identity, per process.
  *
  * **Why one registry is the whole point (ADR §7.1).** Frameworks each want to bring their own metrics pipeline. Two
  * pipelines mean two `/metrics` endpoints or two naming conventions, and then one Grafana dashboard stops working
  * across the three services — which is the entire reason `modules/observability` exists. So exactly one
  * `PrometheusRegistry` is constructed here and handed to `PrometheusMeterRegistry`; anything with a native Prometheus
  * collector registers into that same object and appears in the same exposition, with no bridging and no second port.
  *
  * **Why [[scrape]] and not a getter for the registry.** The three services mount metrics on three different HTTP
  * stacks — Play, Vert.x/Tapir, Cask — and none of them should have to know that the exposition comes from Micrometer,
  * let alone which Prometheus client version renders it. A `String` is the entire contract they need. (The registry is
  * still reachable for instrumenting code; it is `scrape` that keeps the *transport* ignorant.)
  *
  * **The version trap this class exists to surface.** `micrometer-registry-prometheus` is compiled against
  * `prometheus-metrics-core` 1.7.0 while the build forces 1.8.0 (ADR §3.5, §3.11). Nothing about that mismatch is
  * visible at compile time: it would appear as a `NoSuchMethodError` on the first scrape, in production, minutes after
  * a green deploy. The unit tests call [[scrape]] for real for exactly this reason — do not replace that with an
  * assertion on the meter list.
  *
  * **`-Werror` trap (ADR §7.4).** `MeterRegistry.Config#commonTags` and `#meterFilter` both return `Config`, so calling
  * them as statements fails under `-Wnonunit-statement`. They are bound with `val _ =` below.
  *
  * Not a singleton and not global: one instance is constructed by each service's `main` and passed down. Micrometer has
  * a static `Metrics.globalRegistry`, and this deliberately does not use it — a global makes the registry impossible to
  * replace per test and turns meter registration order into a hidden coupling between suites.
  */
final class Telemetry private (
  val config: TelemetryConfig,
  private[observability] val prometheusRegistry: PrometheusRegistry,
  val registry: PrometheusMeterRegistry,
  val tracing: Tracing,
  private val binders: List[AutoCloseable]
) extends AutoCloseable
    with StrictLogging:

  /** The Prometheus text exposition. Serve it verbatim with [[Telemetry.ContentType]].
    *
    * No content negotiation: `micrometer-registry-prometheus` 1.17 renders exactly one format, so accepting an `Accept`
    * header here would offer a choice the registry cannot honour. If OpenMetrics is ever needed it is a change in one
    * place — which is the point of the services not touching the registry.
    */
  def scrape(): String = registry.scrape()

  /** Releases the binders that hold JVM resources, then the registry, then the tracer.
    *
    * In that order: `JvmGcMetrics` and `JvmHeapPressureMetrics` register JMX notification listeners and
    * `VirtualThreadMetrics` opens a JFR recording stream, all of which outlive the registry and leak a thread per
    * instance if a test — or a Play application reload — constructs telemetry more than once. Each component's failure
    * is logged and skipped, so one bad close does not strand the rest and still leaves a trace of the leak it may
    * cause.
    */
  def close(): Unit =
    binders.foreach(closeQuietly)
    // MeterRegistry declares `close()` but does not implement AutoCloseable, so it cannot go through closeQuietly.
    closeQuietly(() => registry.close())
    closeQuietly(tracing)

  private def closeQuietly(resource: AutoCloseable): Unit =
    try resource.close()
    catch
      case error: Exception =>
        // Teardown still carries on, but an interrupt belongs to whoever owns this thread, so the flag is restored.
        error match
          case _: InterruptedException => Thread.currentThread().interrupt()
          case _                       => ()
        logger.warn(s"closing ${resource.getClass.getSimpleName} failed; continuing teardown", error)

object Telemetry:

  /** `Content-Type` for [[Telemetry.scrape]]. Defined here so all three services set the identical header — Prometheus
    * falls back to a lenient parse when it is wrong, which hides the mistake until a scraper that is not Prometheus
    * tries to read the endpoint.
    */
  val ContentType: String = "text/plain; version=0.0.4; charset=utf-8"

  /** Cap on distinct values of the `uri` tag on [[Meters.HttpServerRequests]], after which further values are dropped.
    *
    * ADR §7.1 calls unbounded `uri` cardinality the single most likely way to take down Prometheus in this system, and
    * it is right: ferrite serves server-rendered search over millions of events, so one unfiltered permalink path per
    * query would mint a timeseries per query. Route templates keep the normal case bounded; this filter is the backstop
    * for the day someone tags a raw path by accident. Dropping the overflow is preferable to dropping the meter — the
    * first N routes keep working.
    */
  val MaxUriTagValues: Int = 100

  /** Cap on distinct values of the `type` tag, after which further values are dropped.
    *
    * [[Meters.TagKeys.EventType]] is documented as bounded by the event taxonomy, and it is — right up until a producer
    * is deployed that derives its CloudEvents `type` from something per-device or per-firmware-build. That is not a
    * hypothetical: `event.unrecognised` exists specifically to count types this deployment has never seen, so the one
    * meter that reports "a producer is emitting something unexpected" is also the one a misbehaving producer can use to
    * mint unbounded timeseries. The taxonomy has single digits of entries; a cap an order of magnitude above it costs
    * nothing in the healthy case and turns an incident into a flat line.
    */
  val MaxEventTypeTagValues: Int = 50

  /** The meters tagged with [[Meters.TagKeys.EventType]], and therefore the ones [[MaxEventTypeTagValues]] applies to.
    *
    * Listed rather than applied to every meter, because `MeterFilter.maximumAllowableTags` is per meter name and a
    * blanket filter would need a name predicate — which then silently covers meters added later that may have chosen
    * that tag precisely because their value set is closed.
    */
  private val eventTypeTagged: List[String] =
    List(Meters.IngestReceived, Meters.ConsumePersisted, Meters.EventUnrecognised)

  /** A filter that gives one meter family a fixed set of histogram buckets.
    *
    * `MeterFilter#configure` is the only way to attach a distribution config to a meter that is created by a
    * `registry.timer(name, tags)` call — which is how every timer in this system is created, deliberately, so that call
    * sites deal in names and tags and nothing else. Configuring the buckets at the builder instead would mean every
    * service repeating the same ladder, which is the drift [[Meters]] exists to prevent.
    *
    * Built config on the left of `merge` so these boundaries win over the registry defaults, matching how Micrometer's
    * own `MeterFilter.maxExpected` and friends are written. Anything not named in [[Meters.Buckets]] passes through
    * untouched and keeps publishing count/sum/max only — that is the right default for a meter nobody has decided a
    * range for, since a wrong ladder is worse than none.
    */
  private def bucketFilter(name: String, boundaries: Seq[Double]): MeterFilter =
    new MeterFilter:
      override def configure(id: Meter.Id, config: DistributionStatisticConfig): DistributionStatisticConfig =
        if id.getName != name then config
        else
          DistributionStatisticConfig
            .builder()
            .serviceLevelObjectives(boundaries*)
            .build()
            .merge(config)

  /** All bucket filters from [[Meters.Buckets]].
    *
    * Timer boundaries are converted to nanoseconds because that is a `Timer`'s base unit inside Micrometer; the
    * Prometheus exposition then renders them back as seconds. Getting this unit wrong does not fail — it produces a
    * histogram whose every observation lands in `+Inf`, which looks like a working panel reporting nonsense.
    */
  private def bucketFilters(): List[MeterFilter] =
    val timers =
      Meters.Buckets.timers.toList.map: (name, ladder) =>
        bucketFilter(name, ladder.map((boundary: FiniteDuration) => boundary.toNanos.toDouble))
    val summaries =
      Meters.Buckets.summaries.toList.map: (name, ladder) =>
        bucketFilter(name, ladder)
    timers ++ summaries

  /** The tags stamped onto every meter.
    *
    * `service` and `version` only, per ADR §7.1. `instance` is deliberately **not** here: Prometheus attaches its own
    * `instance` label from the scrape target, and a same-named tag in the exposition is renamed to `exported_instance`
    * by default, producing two labels that mean the same thing and a dashboard that has to know which. The replica
    * identity is not lost — it is carried where it is authoritative, as the `service.instance.id` resource attribute on
    * traces (see [[TelemetryConfig.resourceAttributes]]). `commonTagsWithInstance` is module-internal: no service
    * scrapes through a proxy without a per-replica target, which is the only deployment that would need it.
    */
  def commonTags(config: TelemetryConfig): Tags =
    Tags.of(
      Tag.of(Meters.TagKeys.Service, config.serviceName),
      Tag.of(Meters.TagKeys.Version, config.serviceVersion)
    )

  /** [[commonTags]] plus `instance`. See there for why this is opt-in. */
  private[observability] def commonTagsWithInstance(config: TelemetryConfig): Tags =
    commonTags(config).and(Tag.of(Meters.TagKeys.Instance, config.instanceId))

  /** Every binder bound at startup, per ADR §7.1.
    *
    * These are the metrics that answer "is the process itself healthy", and they are bound here rather than by each
    * service so that a JVM-level dashboard panel works for all three. `VirtualThreadMetrics` comes from
    * `micrometer-java21` and is meaningful on JDK 25, where pinning and mount latency are real failure modes for
    * blocking JDBC work.
    */
  private def newBinders(): List[MeterBinder] =
    List(
      JvmMemoryMetrics(),
      JvmGcMetrics(),
      JvmThreadMetrics(),
      JvmHeapPressureMetrics(),
      JvmCompilationMetrics(),
      JvmInfoMetrics(),
      ClassLoaderMetrics(),
      ProcessorMetrics(),
      UptimeMetrics(),
      FileDescriptorMetrics(),
      VirtualThreadMetrics()
    )

  /** Starts telemetry with a traces-only OTel SDK configured from `OTEL_*`. The production entry point. */
  def start(config: TelemetryConfig): Telemetry = start(config, Tracing.autoConfigured(config))

  /** Starts telemetry with a caller-supplied [[Tracing]].
    *
    * Exists so tests can pass an in-memory exporter and so a service can pass [[Tracing.noop]] without this module
    * growing an "enabled" flag whose two branches then drift apart.
    */
  def start(config: TelemetryConfig, tracing: Tracing): Telemetry =
    start(config, tracing, commonTags(config))

  /** Full form, with the common tags chosen explicitly. */
  private[observability] def start(config: TelemetryConfig, tracing: Tracing, tags: Tags): Telemetry =
    start(config, tracing, tags, newBinders())

  /** [[start]] with the binders supplied, so a test can make one fail.
    *
    * Takes ownership of `tracing` on entry. A failure anywhere in startup closes what has been opened so far — the
    * binders, then the registry, then `tracing` — and rethrows with each close failure suppressed onto the original.
    * Without that, a binder that throws during `bindTo` would leave the OTel SDK's export thread and the JMX listeners
    * and JFR stream of the binders already bound running for the life of the JVM, with no handle left to close them.
    */
  private[observability] def start(
    config: TelemetryConfig,
    tracing: Tracing,
    tags: Tags,
    binders: => List[MeterBinder]
  ): Telemetry =
    val opened = ListBuffer[AutoCloseable](tracing)
    try
      val prometheusRegistry = PrometheusRegistry()
      val registry = PrometheusMeterRegistry(PrometheusConfig.DEFAULT, prometheusRegistry, Clock.SYSTEM)
      // MeterRegistry declares `close()` but does not implement AutoCloseable.
      val _ = opened += (() => registry.close())
      installFilters(registry, tags)
      val created = binders
      val closeable = created.collect { case binder: AutoCloseable => binder }
      val _ = opened ++= closeable
      created.foreach(_.bindTo(registry))
      new Telemetry(config, prometheusRegistry, registry, tracing, closeable)
    catch
      case NonFatal(error) =>
        opened.reverseIterator.foreach: resource =>
          try resource.close()
          catch case NonFatal(suppressed) => error.addSuppressed(suppressed)
        throw error

  private def installFilters(registry: PrometheusMeterRegistry, tags: Tags): Unit =
    // Filters are applied to meters as they are registered, so both of these must be installed before any binder runs;
    // a meter created earlier keeps the tags it was born with and no later filter can retrofit them.
    val _ = registry.config.commonTags(tags)
    val _ = registry.config.meterFilter(
      MeterFilter.maximumAllowableTags(
        Meters.HttpServerRequests,
        Meters.TagKeys.Uri,
        MaxUriTagValues,
        MeterFilter.deny()
      )
    )
    eventTypeTagged.foreach: name =>
      val _ = registry.config.meterFilter(
        MeterFilter.maximumAllowableTags(name, Meters.TagKeys.EventType, MaxEventTypeTagValues, MeterFilter.deny())
      )
    // Registered after the cardinality cap so the reading order matches the causal one: the cap decides how many tag
    // combinations exist, and each of those is then multiplied by the bucket count of whichever ladder applies.
    bucketFilters().foreach: filter =>
      val _ = registry.config.meterFilter(filter)

  /** Convenience for a service `main`: identity from the environment, tracing from `OTEL_*`. */
  def start(serviceName: String): Telemetry = start(TelemetryConfig.fromEnv(serviceName))
