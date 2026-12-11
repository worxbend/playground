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

import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Tags
import io.micrometer.core.instrument.binder.MeterBinder
import io.opentelemetry.api.OpenTelemetry
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*

/** The registry, the binders and the exposition.
  *
  * **Every test here calls `scrape()` for real, and that is deliberate (ADR §3.5).**
  * `micrometer-registry-prometheus:1.17.0` is compiled against `prometheus-metrics-core:1.7.0`, and the build forces
  * 1.8.0. If those two ever drift into a genuine binary incompatibility, nothing fails at compile time and nothing
  * fails at startup — the first symptom is a `NoSuchMethodError` thrown by the *first Prometheus scrape*, i.e. in
  * production, seconds after a deploy that all the other tests declared green. Asserting on `registry.getMeters` would
  * pass in exactly that scenario. Rendering the text is the only assertion that exercises the boundary.
  */
final class TelemetrySuite extends munit.FunSuite:

  private val config = TelemetryConfig(serviceName = "ferrite", serviceVersion = "1.2.3", instanceId = "pod-7")

  /** Each test gets its own registry: meter filters are applied at registration time, so a registry shared across tests
    * would make the assertions depend on the order the tests happened to run in.
    */
  private def withTelemetry[A](tags: Tags = Telemetry.commonTags(config))(body: Telemetry => A): A =
    val telemetry = Telemetry.start(config, Tracing.noop, tags)
    try body(telemetry)
    finally telemetry.close()

  private def meterNames(telemetry: Telemetry): List[String] =
    telemetry.registry.getMeters.asScala.map(_.getId.getName).toList

  test("scrape renders a Prometheus exposition rather than throwing at the 1.7.0/1.8.0 boundary"):
    withTelemetry() { telemetry =>
      val exposition = telemetry.scrape()
      assert(exposition.nonEmpty, "the exposition is empty")
      assert(exposition.contains("# HELP"), "no HELP lines — this is not Prometheus text format")
      assert(exposition.contains("# TYPE"), "no TYPE lines — this is not Prometheus text format")
    }

  test("the JVM and system binders are bound and appear in the exposition"):
    withTelemetry() { telemetry =>
      val exposition = telemetry.scrape()
      // One representative meter per binder family, in the Prometheus spelling — that is what a dashboard queries.
      val expected = List(
        "jvm_memory_used_bytes", // JvmMemoryMetrics
        "jvm_threads_live_threads", // JvmThreadMetrics
        "jvm_classes_loaded_classes", // ClassLoaderMetrics
        "jvm_info", // JvmInfoMetrics
        "process_uptime_seconds", // UptimeMetrics
        "system_cpu_count" // ProcessorMetrics
      )
      expected.foreach(meter => assert(exposition.contains(meter), s"missing $meter in the exposition"))
    }

  test("the GC and heap-pressure binders are bound"):
    withTelemetry() { telemetry =>
      val names = meterNames(telemetry)
      assert(names.exists(_.startsWith("jvm.gc")), "JvmGcMetrics did not bind")
      assert(names.contains("jvm.memory.usage.after.gc"), "JvmHeapPressureMetrics did not bind")
    }

  test("the virtual-thread binder is bound (micrometer-java21 on JDK 25)"):
    withTelemetry() { telemetry =>
      // VirtualThreadMetrics publishes from a JFR stream, so its meters may carry no samples during a short test; the
      // registration itself is what proves the micrometer-java21 artifact resolved and bound without error.
      val names = meterNames(telemetry)
      assert(names.exists(_.startsWith("jvm.threads.virtual")), s"no virtual-thread meters among ${names.size} meters")
    }

  test("common tags are applied to every meter"):
    withTelemetry() { telemetry =>
      telemetry.registry.counter(Meters.IngestReceived).increment()
      val exposition = telemetry.scrape()
      assert(exposition.contains("""service="ferrite""""), "the service tag is missing")
      assert(exposition.contains("""version="1.2.3""""), "the version tag is missing")
    }

  test("instance is not a common tag by default — Prometheus supplies it from the scrape target"):
    withTelemetry() { telemetry =>
      assert(!telemetry.scrape().contains("""instance="pod-7""""), "instance leaked into the exposition")
    }

  test("instance can be opted into for deployments with no per-replica scrape target"):
    withTelemetry(Telemetry.commonTagsWithInstance(config)) { telemetry =>
      assert(telemetry.scrape().contains("""instance="pod-7""""))
    }

  test("a domain meter from the shared vocabulary survives the round trip to text"):
    withTelemetry() { telemetry =>
      telemetry.registry
        .counter(
          Meters.IngestReceived,
          Meters.TagKeys.EventType,
          "com.example.reading",
          Meters.TagKeys.Mode,
          Meters.Modes.Binary
        )
        .increment(3)
      val exposition = telemetry.scrape()
      // Micrometer's naming convention turns dots into underscores and appends _total to a counter.
      assert(exposition.contains("ingest_events_received_total"), "the counter did not reach the exposition")
      assert(exposition.contains("""type="com.example.reading""""))
      assert(exposition.contains("""mode="binary""""))
    }

  test("the uri tag is capped, so one timeseries per search permalink cannot happen"):
    withTelemetry() { telemetry =>
      val attempted = Telemetry.MaxUriTagValues + 50
      (1 to attempted).foreach: i =>
        telemetry.registry
          .timer(Meters.HttpServerRequests, Meters.TagKeys.Uri, s"/search/$i")
          .record(1L, TimeUnit.MILLISECONDS)
      val series = telemetry.scrape().linesIterator.count(_.startsWith("http_server_requests_seconds_count{"))
      assert(series > 0, "the http.server.requests family is absent entirely")
      assert(series <= Telemetry.MaxUriTagValues, s"$series uri series survived a cap of ${Telemetry.MaxUriTagValues}")
      assert(series < attempted, "the cardinality cap did not engage")
    }

  test("the type tag is capped on every event-type-tagged counter, so a producer inventing types cannot mint series"):
    withTelemetry() { telemetry =>
      val attempted = Telemetry.MaxEventTypeTagValues + 10
      val tagged = List(Meters.IngestReceived, Meters.ConsumePersisted, Meters.EventUnrecognised)
      tagged.foreach: name =>
        (1 to attempted).foreach: i =>
          telemetry.registry.counter(name, Meters.TagKeys.EventType, s"com.example.invented.$i").increment()
      val exposition = telemetry.scrape()
      tagged.foreach: name =>
        val prefix = s"${name.replace('.', '_')}_total{"
        val series = exposition.linesIterator.count(_.startsWith(prefix))
        assert(series > 0, s"the $name family is absent entirely")
        assert(
          series <= Telemetry.MaxEventTypeTagValues,
          s"$series type series of $name survived a cap of ${Telemetry.MaxEventTypeTagValues}"
        )
    }

  test("the Prometheus registry is shared, so a native collector lands in the same exposition"):
    withTelemetry() { telemetry =>
      // The anti-double-instrumentation property of ADR §7.1: one PrometheusRegistry, therefore one /metrics.
      assertEquals(telemetry.registry.getPrometheusRegistry, telemetry.prometheusRegistry)
    }

  test("two Telemetry instances do not share state — no global registry"):
    withTelemetry() { first =>
      withTelemetry() { second =>
        first.registry.counter("probe.isolation").increment()
        assert(first.scrape().contains("probe_isolation_total"))
        assert(!second.scrape().contains("probe_isolation_total"), "the registry is behaving like a global")
      }
    }

  test("close releases every binder and the tracer in order, past a failing one"):
    val closed = ListBuffer.empty[String]
    val tracing = Tracing(OpenTelemetry.noop(), onClose = () => closed += "tracing": Unit)
    val healthy = new MeterBinder with AutoCloseable:
      override def bindTo(registry: MeterRegistry): Unit = ()
      override def close(): Unit = closed += "healthy": Unit
    val failing = new MeterBinder with AutoCloseable:
      override def bindTo(registry: MeterRegistry): Unit = ()
      override def close(): Unit =
        closed += "failing"
        throw IllegalStateException("close failed")
    val telemetry = Telemetry.start(config, tracing, Telemetry.commonTags(config), List(healthy, failing))
    telemetry.close()
    assertEquals(closed.toList, List("healthy", "failing", "tracing"))

  test("a binder that fails to bind closes the binders, the registry and the tracer before rethrowing"):
    val closed = ListBuffer.empty[String]
    val tracing = Tracing(OpenTelemetry.noop(), onClose = () => closed += "tracing": Unit)
    val healthy = new MeterBinder with AutoCloseable:
      override def bindTo(registry: MeterRegistry): Unit = ()
      override def close(): Unit = closed += "healthy": Unit
    val broken = new MeterBinder:
      override def bindTo(registry: MeterRegistry): Unit = throw IllegalStateException("bind failed")
    val error = intercept[IllegalStateException]:
      Telemetry.start(config, tracing, Telemetry.commonTags(config), List(healthy, broken))
    assertEquals(error.getMessage, "bind failed")
    assertEquals(closed.toList, List("healthy", "tracing"))

  test("the scrape content type is fixed and shared"):
    assertEquals(Telemetry.ContentType, "text/plain; version=0.0.4; charset=utf-8")

  // --- histogram buckets ---------------------------------------------------------------------------------------------
  //
  // These assert on the *rendered text*, not on the DistributionStatisticConfig, for the same reason the rest of this
  // suite does. A timer can be configured with service level objectives and still reach Prometheus as count/sum/max if
  // the registry declines to publish them; the config would assert green either way, and the panel would be blank.

  test("the batch-size summary publishes _bucket series"):
    withTelemetry() { telemetry =>
      telemetry.registry.summary(Meters.ConsumeBatchSize).record(12)
      assert(telemetry.scrape().contains("consume_batch_size_bucket"))
    }

  test("timer boundaries are rendered in seconds — a nanosecond mix-up puts every sample in +Inf"):
    withTelemetry() { telemetry =>
      // 5ms is the first boundary of the HTTP ladder; a sample below it must be counted by that bucket. If the ladder
      // were handed to Micrometer in milliseconds the boundary would render as le="0.005" seconds' worth of
      // nanoseconds, i.e. 5e-12, and this count would be zero.
      telemetry.registry.timer(Meters.HttpServerRequests).record(1L, TimeUnit.MILLISECONDS)
      val exposition = telemetry.scrape()
      val firstBucket = exposition.linesIterator
        .filter(_.startsWith("http_server_requests_seconds_bucket"))
        .find(_.contains("""le="0.005""""))
      assert(firstBucket.isDefined, s"no le=0.005 bucket among:\n$exposition")
      val counted = firstBucket.get.trim.split(' ').last.toDouble
      assertEquals(counted, 1.0d, s"the 1ms sample did not land in the 5ms bucket: ${firstBucket.get}")
    }

  test("every declared ladder registers on the real registry, not just on a SimpleMeterRegistry"):
    // The regression this exists for: `search.results.returned` was given a ladder starting at 0. Micrometer rejects
    // a non-positive service-level objective and throws at *registration* — which happened inside `Future.andThen`,
    // where the exception is swallowed. The meter simply never appeared. Every unit test passed, because they use a
    // SimpleMeterRegistry with no meter filters and therefore never apply the ladder at all.
    //
    // Registering each declared family here, against the Prometheus registry with the filters installed, is the
    // cheapest way to make that class of mistake fail at build time rather than in a dashboard nobody is watching. It
    // also covers the plainer failure: a family that reaches Prometheus without buckets cannot have histogram_quantile
    // written against it.
    withTelemetry() { telemetry =>
      Meters.Buckets.timers.keys.foreach: name =>
        telemetry.registry.timer(name).record(1L, TimeUnit.MILLISECONDS)
      Meters.Buckets.summaries.keys.foreach: name =>
        telemetry.registry.summary(name).record(1.0)
      val exposition = telemetry.scrape()
      (Meters.Buckets.timers.keys ++ Meters.Buckets.summaries.keys).foreach: name =>
        val prometheus = name.replace('.', '_')
        assert(
          exposition.contains(s"${prometheus}_bucket") || exposition.contains(s"${prometheus}_seconds_bucket"),
          s"$name declares a ladder but registered no buckets — is a boundary non-positive?"
        )
    }

  test("every declared ladder boundary is positive, because Micrometer rejects a non-positive one at registration"):
    // Checks the declarations, not the rejection: the name carries the reason so the ladders keep starting above zero
    // after somebody 'tidies' one.
    val boundaries = Meters.Buckets.summaries.values ++ Meters.Buckets.timers.values.map(_.map(_.toNanos.toDouble))
    boundaries.foreach: ladder =>
      assert(ladder.forall(_ > 0), s"a ladder contains a non-positive boundary: $ladder")

  test("a timer with no declared ladder is left alone"):
    withTelemetry() { telemetry =>
      telemetry.registry.timer("probe.unladdered").record(1L, TimeUnit.MILLISECONDS)
      val exposition = telemetry.scrape()
      assert(exposition.contains("probe_unladdered_seconds_count"), "the timer is missing entirely")
      assert(
        !exposition.contains("probe_unladdered_seconds_bucket"),
        "buckets were applied to a meter nobody chose a range for"
      )
    }

  test("bucket count per timeseries is bounded by the declared ladder"):
    withTelemetry() { telemetry =>
      telemetry.registry.timer(Meters.HttpServerRequests).record(7L, TimeUnit.MILLISECONDS)
      val buckets = telemetry.scrape().linesIterator.count(_.startsWith("http_server_requests_seconds_bucket"))
      // The declared boundaries plus the implicit +Inf, and nothing generated on top of them.
      assertEquals(buckets, Meters.Buckets.HttpServerRequests.size + 1)
    }
