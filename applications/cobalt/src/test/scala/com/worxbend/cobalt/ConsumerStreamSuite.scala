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

import com.worxbend.observability.Tracing
import com.worxbend.persistence.repository.NewEvent
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import org.apache.kafka.common.Metric
import org.apache.kafka.common.MetricName
import org.apache.pekko.Done
import org.apache.pekko.NotUsed
import org.apache.pekko.actor.ActorSystem
import org.apache.pekko.actor.CoordinatedShutdown
import org.apache.pekko.kafka.ConsumerMessage.Committable
import org.apache.pekko.kafka.ConsumerMessage.CommittableMessage
import org.apache.pekko.kafka.scaladsl.Consumer
import org.apache.pekko.stream.RestartSettings
import org.apache.pekko.stream.scaladsl.Flow
import org.apache.pekko.stream.scaladsl.Keep
import org.apache.pekko.stream.scaladsl.Sink
import org.apache.pekko.stream.scaladsl.Source
import org.apache.pekko.stream.testkit.scaladsl.TestSink
import org.apache.pekko.stream.testkit.scaladsl.TestSource
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.Promise
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters.*

/** The graph, driven from memory: no broker, no database, no Docker.
  *
  * Everything asserted here is a *topology* property, and topology properties are exactly the ones that survive review
  * unnoticed. In particular "the committer is downstream of the write" is one line of code and one production incident,
  * so it is asserted directly, on an ordered journal, rather than inferred from the shape of the source file.
  */
final class ConsumerStreamSuite extends munit.FunSuite, TelemetryFixture:

  given system: ActorSystem = ActorSystem("cobalt-stream-suite")
  given ExecutionContext = system.dispatcher

  override def afterAll(): Unit =
    val _ = Await.result(system.terminate(), 30.seconds)

  private val Timeout = 10.seconds

  private def idOf(event: NewEvent): String = event.raw.hcursor.get[String]("id").getOrElse("?")

  /** The committer seam, instrumented.
    *
    * Production passes `Committer.flow`; a test passes this, which appends to the same journal the write path writes
    * to. `ConsumerMessage.CommittableOffset` is sealed, so the offset cannot be a recording double — instrumenting the
    * *flow* instead is both possible and a better test, because the flow is the production seam whose position in the
    * graph is the property under test.
    */
  private def committer(journal: ConcurrentLinkedQueue[String]): Flow[Committable, Done, NotUsed] =
    Flow[Committable].map: committable =>
      val _ = journal.add(s"commit:${Fixtures.offsetOf(committable)}")
      Done

  private def message(id: String, offset: Long): CommittableMessage[String, Array[Byte]] =
    Fixtures.committableMessage(Fixtures.record(Fixtures.envelope(id), offset = offset), Fixtures.offsetFor(0, offset))

  private def malformed(offset: Long): CommittableMessage[String, Array[Byte]] =
    Fixtures.committableMessage(Fixtures.malformedRecord(offset = offset), Fixtures.offsetFor(0, offset))

  private def graph(
    processor: BatchProcessor,
    batchSize: Int,
    journal: ConcurrentLinkedQueue[String]
  ): Flow[CommittableMessage[String, Array[Byte]], Done, NotUsed] =
    ConsumerStream.processing(
      decode = RecordDecoder(Fixtures.source, Tracing.noop.tracer).decode,
      processor = processor,
      batchSize = batchSize,
      batchWindow = 100.millis,
      committer = committer(journal)
    )

  private def processor(
    repository: Fixtures.RecordingRepository,
    deadLetters: Fixtures.RecordingDeadLetters,
    telemetry: com.worxbend.observability.Telemetry
  ): BatchProcessor =
    BatchProcessor(
      repository,
      deadLetters,
      ConsumerMetrics(telemetry.registry),
      Fixtures.source,
      attempts = 1,
      backoff = () => Future.unit
    )

  withTelemetry.test("records are grouped into batches no larger than the configured size"): telemetry =>
    val journal = ConcurrentLinkedQueue[String]()
    val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
    val messages = (0 until 5).map(i => message(s"e$i", i.toLong)).toVector
    val done = Source(messages)
      .via(graph(processor(repository, Fixtures.RecordingDeadLetters(), telemetry), batchSize = 2, journal))
      .runWith(Sink.seq)
    val _ = Await.result(done, Timeout)
    // The *cap* and the order, not the exact grouping. `groupedWithin` also closes a batch when its 100 ms window
    // elapses, so on a loaded CI box the same five records legitimately arrive as (2,2,1) or as (1,2,1,1) — and a
    // test that pinned the shape would fail for a reason that has nothing to do with what it is checking.
    assert(repository.batches.forall(_.sizeIs <= 2), s"a batch exceeded the cap: ${repository.batches.map(_.size)}")
    assertEquals(repository.batches.flatMap(_.map(idOf)), Vector("e0", "e1", "e2", "e3", "e4"))

  withTelemetry.test("an offset is never committed before the batch it belongs to is durable"): telemetry =>
    val journal = ConcurrentLinkedQueue[String]()
    val repository = Fixtures.RecordingRepository: events =>
      val _ = journal.add(s"write:${events.map(idOf).mkString(",")}")
      Future.successful(events.size.toLong)
    val messages = (0 until 4).map(i => message(s"e$i", i.toLong)).toVector
    val done = Source(messages)
      .via(graph(processor(repository, Fixtures.RecordingDeadLetters(), telemetry), batchSize = 2, journal))
      .runWith(Sink.seq)
    val _ = Await.result(done, Timeout)

    // The invariant itself, stated as an invariant: for every commit, the write that made that offset durable
    // appears earlier in the journal. Asserting the whole journal against one expected interleaving instead would
    // couple this — the property that stops at-least-once from silently becoming at-most-once — to how
    // `groupedWithin` happened to slice four records on the day it ran.
    val entries = journal.asScala.toVector
    val commits = entries.zipWithIndex.collect { case (entry, at) if entry.startsWith("commit:") => (entry, at) }
    assertEquals(
      commits.map(_._1),
      Vector("commit:0", "commit:1", "commit:2", "commit:3"),
      "commits are out of order"
    )
    commits.foreach: (entry, at) =>
      val id = s"e${entry.stripPrefix("commit:")}"
      val durable = entries
        .take(at)
        .filter(_.startsWith("write:"))
        .exists(_.stripPrefix("write:").split(',').contains(id))
      assert(durable, s"$entry was journalled before any write carrying $id:\n${entries.mkString("\n")}")

  withTelemetry.test("a malformed record goes to the DLQ and its offset is still committed"): telemetry =>
    val journal = ConcurrentLinkedQueue[String]()
    val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
    val deadLetters = Fixtures.RecordingDeadLetters()
    val messages = Vector(message("e0", 0L), malformed(1L), message("e2", 2L))
    val done = Source(messages)
      .via(graph(processor(repository, deadLetters, telemetry), batchSize = 10, journal))
      .runWith(Sink.seq)
    val _ = Await.result(done, Timeout)
    assertEquals(deadLetters.published.map(_.origin.offset), Vector(1L))
    assertEquals(journal.asScala.toVector.filter(_.startsWith("commit:")), Vector("commit:0", "commit:1", "commit:2"))
    assertEquals(repository.batches.flatMap(_.map(idOf)), Vector("e0", "e2"))

  withTelemetry.test("a failing write fails the stream with the offsets uncommitted"): telemetry =>
    val journal = ConcurrentLinkedQueue[String]()
    val repository = Fixtures.RecordingRepository(_ => Future.failed(java.sql.SQLException("down", "08006")))
    val (source, sink) = TestSource[CommittableMessage[String, Array[Byte]]]()
      .via(graph(processor(repository, Fixtures.RecordingDeadLetters(), telemetry), batchSize = 1, journal))
      .toMat(TestSink[Done]())(Keep.both)
      .run()
    sink.request(1)
    source.sendNext(message("e0", 0L))
    sink.expectError() match
      case error: java.sql.SQLException =>
        assertEquals((error.getMessage, error.getSQLState), ("down", "08006"), "the write's own failure, unwrapped")
      case other => fail(s"the stream must fail with the write's SQLException, got $other")
    assertEquals(journal.asScala.toVector, Vector.empty, "nothing may be committed when the write failed")

  test("the restart source re-captures the consumer control on every attempt"):
    val attempts = AtomicInteger(0)
    val controls = Vector(FakeControl("first"), FakeControl("second"))
    val captured = AtomicReference[Consumer.Control](Consumer.NoopControl)
    val attempt = () =>
      val n = attempts.getAndIncrement()
      val inner = if n == 0 then Source.failed[Done](RuntimeException("broker restarted")) else Source.single(Done)
      inner.mapMaterializedValue(_ => controls(math.min(n, controls.size - 1)))

    val settings = RestartSettings(10.millis, 50.millis, 0.0d).withMaxRestarts(3, 1.minute)
    val done = ConsumerStream.restarting(settings, captured)(attempt).runWith(Sink.seq)
    val emitted = Await.result(done, Timeout)

    assertEquals(emitted, Seq(Done), "the second attempt must produce the element the first one failed to")
    assertEquals(attempts.get(), 2)
    assertEquals(
      captured.get(),
      controls(1),
      "a stale control would be drained instead of the live consumer"
    )

  test("a drain that lands during a restart backoff stops the next attempt"):
    val attempts = AtomicInteger(0)
    val draining = AtomicBoolean(false)
    val second = StoppableControl()
    val captured = AtomicReference[Consumer.Control](Consumer.NoopControl)
    val attempt = () =>
      if attempts.getAndIncrement() == 0 then
        Source.failed[Done](RuntimeException("broker restarted")).mapMaterializedValue(_ => FakeControl("first"))
      else
        // Factory runs after the first attempt failed and before the second materialises: the backoff window.
        draining.set(true)
        Source.future(second.stopped.future).mapMaterializedValue(_ => second)

    val settings = RestartSettings(10.millis, 50.millis, 0.0d).withMaxRestarts(3, 1.minute)
    val done = ConsumerStream.restarting(settings, captured, draining)(attempt).runWith(Sink.ignore)
    val _ = Await.result(done, Timeout)

    assert(second.stopped.isCompleted, "the attempt that materialised after the drain kept consuming")
    assertEquals(attempts.get(), 2)

  test("a drain that lands during a restart backoff shuts down the attempt that materialised after it"):
    val attempts = AtomicInteger(0)
    val draining = AtomicBoolean(false)
    val late = StoppableControl()
    val control = AtomicReference[Consumer.Control](Consumer.NoopControl)
    val completion = Promise[Done]()
    val consumer = EventConsumer(control, draining, completion.future)
    val drained = Promise[Done]()
    val attempt = () =>
      if attempts.getAndIncrement() == 0 then
        Source.failed[Done](RuntimeException("broker restarted")).mapMaterializedValue(_ => FakeControl("first"))
      else
        // The backoff window: the dead attempt's control is still current when the drain reads it.
        drained.completeWith(consumer.drain())
        Source.future(late.stopped.future).mapMaterializedValue(_ => late)

    val settings = RestartSettings(10.millis, 50.millis, 0.0d).withMaxRestarts(3, 1.minute)
    val _ =
      completion.completeWith(ConsumerStream.restarting(settings, control, draining)(attempt).runWith(Sink.ignore))
    val _ = Await.result(drained.future, Timeout)

    assertEquals(late.shutdowns.get(), 1, "the late attempt was stopped but its client was never shut down")

  test("restart settings carry the ADR's bounds through unchanged"):
    val settings = ConsumerStream.restartSettings(RestartConfig(1.second, 30.seconds, 0.2d, 50, 10.minutes))
    assertEquals(settings.minBackoff, 1.second)
    assertEquals(settings.maxBackoff, 30.seconds)
    assertEquals(settings.maxRestarts, 50)
    assertEquals(settings.maxRestartsWithin, 10.minutes)

  test("a failed start runs the armed closes and terminates the actor system"):
    val created = ActorSystem("cobalt-abort-start")
    val fromTask = AtomicBoolean(false)
    val fromFallback = AtomicBoolean(false)
    val _ =
      CoordinatedShutdown(created).addTask(CoordinatedShutdown.PhaseBeforeActorSystemTerminate, "close-resources"):
        () =>
          Future:
            val _ = fromTask.set(true)
            Done
    val error = IllegalStateException("cobalt auth configuration is unusable: test")
    val thrown = intercept[IllegalStateException]:
      CobaltApp.abortStart(Some(created), () => fromFallback.set(true), error)
    assertEquals(thrown.getMessage, error.getMessage)
    assert(fromTask.get())
    // The fallback runs even after a clean shutdown; in production its slots are run-once, so it closes nothing twice.
    assert(fromFallback.get())
    assert(created.whenTerminated.isCompleted)

  test("a failed start before the actor system exists still runs the armed closes"):
    val closed = AtomicBoolean(false)
    val error = IllegalStateException("pools opened, system did not")
    val thrown = intercept[IllegalStateException]:
      CobaltApp.abortStart(None, () => closed.set(true), error)
    assertEquals(thrown.getMessage, error.getMessage)
    assert(closed.get())

  /** A `Consumer.Control` that does nothing but be identifiable. Nothing calls it; the test asserts *which one* the
    * restart wrapper captured.
    */
  final case class FakeControl(name: String) extends Consumer.Control:
    def stop(): Future[Done] = Future.successful(Done)
    def shutdown(): Future[Done] = Future.successful(Done)
    def isShutdown: Future[Done] = Future.successful(Done)
    def metrics: Future[Map[MetricName, Metric]] = Future.successful(Map.empty)

  /** A `Consumer.Control` whose source runs until `stop` is called, as a live Kafka source does. */
  final class StoppableControl extends Consumer.Control:
    val stopped: Promise[Done] = Promise()
    val shutdowns: AtomicInteger = AtomicInteger(0)
    def stop(): Future[Done] =
      val _ = stopped.trySuccess(Done)
      stopped.future
    def shutdown(): Future[Done] =
      val _ = shutdowns.incrementAndGet()
      stop()
    def isShutdown: Future[Done] = stopped.future
    def metrics: Future[Map[MetricName, Metric]] = Future.successful(Map.empty)
