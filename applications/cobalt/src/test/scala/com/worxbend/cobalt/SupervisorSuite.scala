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

import com.worxbend.kernel.event.Topics
import java.time.ZoneOffset
import java.util.concurrent.TimeoutException
import munit.FunSuite
import org.apache.kafka.common.TopicPartition
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt

/** The lifecycle state machine and the operator input that drives it.
  *
  * Driven against a handle that needs no broker, which is the only way these transitions get covered at all: the
  * interesting ones are *failure* and *repeated commands*, and neither is reachable through a real Kafka consumer in a
  * fast test. `DlqReplayIT` and `AdminServerIT` cover the wiring against a real broker; this covers the decisions.
  */
final class SupervisorSuite extends FunSuite, TelemetryFixture:

  // --- operator input: the seek grammar ---------------------------------------------------------------------------

  test("a seek coordinate parses into its three parts"):
    assertEquals(SeekOffset.parse("events.v1/3/912"), Right(SeekOffset("events.v1", 3, 912L)))

  test("every malformed coordinate is reported, not just the first"):
    // An operator pasting eight coordinates during an incident should be told about all eight mistakes at once.
    // Failing on the first turns one round trip into eight.
    val problem = SeekOffset.parseAll("good/1/2, bad, worse/x/3, also/4/nope").swap.getOrElse(fail("expected errors"))
    assert(problem.contains("bad"), problem)
    assert(problem.contains("worse/x/3"), problem)
    assert(problem.contains("also/4/nope"), problem)

  test("a negative partition or offset is refused"):
    assertEquals(SeekOffset.parse("t/-1/0"), Left("partition -1 is negative in 't/-1/0'"))
    assertEquals(SeekOffset.parse("t/0/-5"), Left("offset -5 is negative in 't/0/-5'"))

  test("each malformed part of a coordinate is named in the refusal"):
    assertEquals(SeekOffset.parse("/1/2"), Left("'/1/2' has an empty topic"))
    assertEquals(SeekOffset.parse("t/x/2"), Left("'x' is not a partition number in 't/x/2'"))
    assertEquals(SeekOffset.parse("t/1/y"), Left("'y' is not an offset in 't/1/y'"))

  test("offsets sent with a target that ignores them are refused, and blank ones are not offsets"):
    // An operator who pasted coordinates and chose the wrong target must not get a success that seeks elsewhere.
    assertEquals(
      RestartRequest.of(SeekTarget.Latest, "t/0/1", Fixtures.Topic),
      Left("offsets were supplied but target is 'latest'; use target=explicit or drop them")
    )
    assertEquals(RestartRequest.of(SeekTarget.Latest, "   ", Fixtures.Topic).map(_.explicit), Right(Vector.empty))

  test("an empty list is a refusal, not an empty seek"):
    // Silently seeking nothing would report success for a restart that moved no offsets, which is the one outcome an
    // operator issuing an explicit seek must not be told.
    assertEquals(SeekOffset.parseAll("   "), Left("no offsets given; expected 'topic/partition/offset,…'"))

  test("whitespace around entries is tolerated, because this is pasted by hand"):
    assertEquals(
      SeekOffset.parseAll(" a/0/1 , b/1/2 "),
      Right(Vector(SeekOffset("a", 0, 1L), SeekOffset("b", 1, 2L)))
    )

  // --- the state vocabulary ---------------------------------------------------------------------------------------

  test("every state names whether it is consuming, and only the consuming ones say so"):
    // Stopped and failed are both outside this set and stay distinct states, because only one of them is somebody's
    // fault: a supervisor that reported a crashed stream as `stopped` would look exactly like one an operator had
    // paused on purpose, and lag would grow while the dashboard said everything was fine.
    assertEquals(RunState.values.filter(_.consuming).toSet, Set(RunState.Starting, RunState.Running))

  test("target names round-trip through their wire form"):
    SeekTarget.values.foreach(target => assertEquals(SeekTarget.parse(target.name), Some(target)))

  test("parsing is case-insensitive and trims, because these arrive as query parameters"):
    assertEquals(SeekTarget.parse("  EARLIEST "), Some(SeekTarget.Earliest))

  test("an unknown name is None rather than a default"):
    // Defaulting an unrecognised target to `committed` would turn a typo into a silently different operation.
    assertEquals(SeekTarget.parse("yesterday"), None)

  // --- what the wire looks like -----------------------------------------------------------------------------------

  test("status renders state first and lag as null when it is unknown"):
    val status = ConsumerStatus(
      state = RunState.Paused,
      since = java.time.Instant.parse("2026-08-01T00:00:00Z"),
      generation = 2,
      groupId = "g",
      topic = "t",
      lastError = None,
      restarts = 1,
      positions = List(PartitionPosition("t", 0, Some(10L), Some(12L), None, None)),
      totalLag = None
    )
    val json = io.circe.Encoder[ConsumerStatus].apply(status)
    assertEquals(json.hcursor.get[String]("state").toOption, Some("paused"))
    assertEquals(json.hcursor.get[Boolean]("consuming").toOption, Some(false))
    // Unknown lag must be null and never zero: a partition with no committed offset has *unknown* lag, and reporting
    // zero is how a stalled group looks healthy.
    assert(json.hcursor.downField("totalLag").focus.exists(_.isNull))
    val position = json.hcursor.downField("positions").downArray
    assertEquals(position.get[Long]("committed").toOption, Some(10L))
    assertEquals(position.get[Long]("stored").toOption, Some(12L))
    assert(position.downField("lag").focus.exists(_.isNull))

  test("a lifecycle result reports the state on both sides of the command"):
    // "pause" on an already-paused consumer and "pause" on a running one are both successes, and an operator who
    // issued the command twice because the first response was slow needs to know which one happened.
    val status = ConsumerStatus(
      RunState.Paused,
      java.time.Instant.EPOCH,
      1,
      "g",
      "t",
      None,
      0,
      Nil,
      None
    )
    val json =
      io.circe.Encoder[LifecycleResult].apply(LifecycleResult(LifecycleCommand.Pause, RunState.Running, status, true))
    assertEquals(json.hcursor.get[String]("from").toOption, Some("running"))
    assertEquals(json.hcursor.get[Boolean]("changed").toOption, Some(true))
    assertEquals(json.hcursor.downField("status").get[String]("state").toOption, Some("paused"))

  test("the stored position appears beside the committed one, which is the whole diagnostic"):
    // A disagreement between the two means one of the commits did not happen, and which one tells an operator
    // whether events will be replayed or were lost. Two endpoints would make that comparison an exercise.
    val position = PartitionPosition(
      "t",
      0,
      committed = Some(100L),
      stored = Some(140L),
      endOffset = Some(200L),
      lag = Some(100L)
    )
    val json = io.circe.Encoder[PartitionPosition].apply(position)
    assertEquals(json.hcursor.get[Long]("committed").toOption, Some(100L))
    assertEquals(json.hcursor.get[Long]("stored").toOption, Some(140L))
    assertEquals(json.hcursor.get[Long]("lag").toOption, Some(100L))

  test("lag is defined only where the committed and end offsets are both known"):
    // A missing committed offset is unknown lag, not the whole log; a total over no known lag is null, not zero.
    val snapshot = ConsumerSupervisor.Snapshot.initial(java.time.Clock.fixed(java.time.Instant.EPOCH, ZoneOffset.UTC))
    val known = TopicPartition("t", 0)
    val uncommitted = TopicPartition("t", 1)
    val storedOnly = TopicPartition("t", 2)
    val status = ConsumerSupervisor.assemble(
      snapshot,
      "g",
      "t",
      kafka = Map(
        known -> ConsumerSupervisor.BrokerPosition(Some(90L), Some(100L)),
        uncommitted -> ConsumerSupervisor.BrokerPosition(None, Some(50L))
      ),
      stored = Map(storedOnly -> 7L)
    )
    assertEquals(status.positions.map(p => p.partition -> p.lag), List(0 -> Some(10L), 1 -> None, 2 -> None))
    assertEquals(status.positions.last.stored, Some(7L))
    assertEquals(status.totalLag, Some(10L))
    val unknown = ConsumerSupervisor.assemble(
      snapshot,
      "g",
      "t",
      Map(uncommitted -> ConsumerSupervisor.BrokerPosition(None, Some(50L))),
      Map.empty
    )
    assertEquals(unknown.totalLag, None)

  // --- the lifecycle, driven against a scripted handle --------------------------------------------------------

  /** Inline, so every transition and every completion callback runs on the test's own thread and the assertions need no
    * polling. The supervisor performs its transition synchronously inside the lock before it returns a future, so
    * `state` is safe to read the moment a command returns.
    */
  private given ExecutionContext = ExecutionContext.parasitic

  private def statusOf(supervisor: ConsumerSupervisor): ConsumerStatus = Await.result(supervisor.status, 10.seconds)

  private def requestOf(target: SeekTarget, offsets: String, supervisor: ConsumerSupervisor): RestartRequest =
    RestartRequest.of(target, offsets, supervisor.topic).fold(problem => fail(problem), identity)

  test("a stream abandoned by a drain that did not finish cannot fail the consumer that replaced it"):
    // The sequence: `pause` drains, the drain does not finish cleanly, so the supervisor logs it, clears the handle
    // and reports `paused` while the old stream is still alive. `resume` materialises generation 2. The abandoned
    // stream finally dies and its callback is still armed — and without a guard it stamps `failed` and a restart over
    // a consumer that is committing normally. /admin/consumer and consume_running then report an outage that only
    // another restart can clear, while lag is shrinking.
    val abandoned = Fixtures.ScriptedHandle(() => Future.failed(TimeoutException("the drain did not finish")))
    val live = Fixtures.ScriptedHandle()
    Fixtures.withSupervisor(Fixtures.factoryOf(abandoned, live)): supervisor =>
      val _ = supervisor.start()
      val _ = supervisor.pause()
      assertEquals(abandoned.shutdownCount, 1, "a drain that does not finish must still close the Kafka client")
      assertEquals(live.shutdownCount, 0)
      assertEquals(supervisor.state, RunState.Paused)
      val _ = supervisor.resume()
      assertEquals(supervisor.state, RunState.Running)

      abandoned.die(RuntimeException("the abandoned stream finally died"))

      val status = statusOf(supervisor)
      assertEquals(status.state, RunState.Running, "a superseded generation must not be able to fail the live one")
      assertEquals(status.generation, 2)
      assertEquals(status.restarts, 0)
      assertEquals(status.lastError, None)

  test("the live stream's own failure is still a failure"):
    // The guard must be a guard and not a mute button. When the restart policy gives up on the stream the supervisor
    // is actually running, `failed` with the cause is the honest state and the entire reason the callback exists.
    val handle = Fixtures.ScriptedHandle()
    Fixtures.withSupervisor(Fixtures.factoryOf(handle)): supervisor =>
      val _ = supervisor.start()

      handle.die(IllegalStateException("the broker went away for good"))

      val status = statusOf(supervisor)
      assertEquals(status.state, RunState.Failed)
      assertEquals(status.restarts, 1)
      assert(status.lastError.exists(_.contains("the broker went away for good")), status.lastError)

  test("a stream that fails before its start returns is failed, not running"):
    // Under a parasitic context the callback on an already-failed completion runs during `materialise`. Setting
    // `Running` after arming it overwrote that `Failed`, and the consumer reported running over a dead stream.
    val handle = Fixtures.ScriptedHandle()
    handle.die(IllegalStateException("the stream died at once"))
    Fixtures.withSupervisor(Fixtures.factoryOf(handle)): supervisor =>
      val _ = supervisor.start()

      val status = statusOf(supervisor)
      assertEquals(status.state, RunState.Failed)
      assert(!status.state.consuming)
      assert(status.lastError.exists(_.contains("the stream died at once")), status.lastError)

  test("an explicit seek naming a topic this consumer does not own is refused before anything stops"):
    // Kafka alters offsets for any topic that exists, so without this the operator gets 200 and "committed": true
    // while the group's offsets for its own topic are untouched — the consumer resumes exactly where it was, onto the
    // poison record the seek was meant to skip, and the pipeline wedges again while the seek is believed to have
    // worked. `ReplaySkip.ForeignTopic` is the same check on the DLQ's side.
    Fixtures.withSupervisor(Fixtures.factoryOf(Fixtures.ScriptedHandle())): supervisor =>
      val _ = supervisor.start()

      // `RestartRequest.of` is the only way to build what `restart` takes, so no caller can bypass the check.
      val refused = RestartRequest.of(SeekTarget.Explicit, s"${Topics.CloudEventsDlq}/0/5000", supervisor.topic)

      assert(refused.swap.exists(_.contains(ReplaySkip.ForeignTopic.tag)), refused)
      assert(refused.swap.exists(_.contains(Topics.CloudEventsDlq)), refused)
      assertEquals(supervisor.state, RunState.Running, "a coordinate this consumer does not own must not cost a drain")

  test("the status budget contains the calls it wraps, and still fits inside a poller tick"):
    // Two properties, and the defect was that they cannot both be satisfied by the same arithmetic if the reads run
    // one after the other. The budget must exceed what `status` can take, or the probe's await expires every tick
    // under a slow broker and the supervisor gauges freeze — a paused consumer looking exactly like a crashed one on
    // the dashboard, precisely when somebody is watching. And it must not exceed the interval between ticks, or a slow
    // tick overlaps the next. Summing a 10s checkpoint read onto 3x5s of broker calls gave 25s against a 20s
    // interval; running the two concurrently makes the honest number the larger, not the total.
    // The shipped `lag` block, so a change to either default is checked here rather than against a stale literal.
    val lag = CobaltConfig
      .load()
      .fold(failures => fail(s"the shipped configuration does not parse: ${failures.prettyPrint()}"), _.lag)
    val budget = ConsumerSupervisor.statusBudget(lag.requestTimeout)

    assert(budget >= lag.requestTimeout * 3, s"a budget that cannot contain three sequential admin calls: $budget")
    assert(budget >= ConsumerSupervisor.StoreTimeout, s"a budget that cannot contain the checkpoint read: $budget")
    assert(budget < lag.refreshInterval, s"a tick that can outlast the gap to the next tick: $budget")

  withTelemetry.test("a dry run refuses the coordinate the commit would refuse"): telemetry =>
    // `dryRun` defaults to true so an operator checks before a seek costs a rebalance. That is worth nothing if the
    // check approves what the real call rejects: the guard used to live only in `resolve`, which a dry run never
    // reaches — it previews from the status it already holds — so `dryRun=true` echoed a foreign coordinate under
    // `wouldSeek` and the operator learned the answer only from the call that was supposed to be safe. Worse than a
    // missing preview, because it teaches them to skip the preview.
    Fixtures.withIdleSupervisor: supervisor =>
      val admin = SupervisorAdmin(supervisor, 5.seconds, SupervisorMetrics(telemetry.registry))
      val foreign = s"${Topics.CloudEventsDlq}/0/5000"

      val previewed = admin.restart(SeekTarget.Explicit.name, foreign, dryRun = true)
      val committed = admin.restart(SeekTarget.Explicit.name, foreign, dryRun = false)

      // Both refuse, both name the same rule, and neither reports a position it would move to.
      assertEquals(previewed.status, committed.status, "a preview that disagrees with the commit is the whole defect")
      assert(previewed.body.contains(ReplaySkip.ForeignTopic.tag), previewed.body)
      assert(committed.body.contains(ReplaySkip.ForeignTopic.tag), committed.body)
      assert(!previewed.body.contains("wouldSeek"), previewed.body)

      // And the consumer's own topic still gets a preview, so the guard refuses only what it is for.
      val own = admin.restart(SeekTarget.Explicit.name, s"${Fixtures.Topic}/0/7", dryRun = true)
      assert(!own.body.contains(ReplaySkip.ForeignTopic.tag), own.body)

  test("an explicit seek on the consumer's own topic still reaches the broker"):
    // The other half of the guard: it must refuse the foreign coordinate and only the foreign coordinate. Here the
    // resolution succeeds, the consumer is drained, and the failure that comes back is the unreachable broker's.
    Fixtures.withSupervisor(Fixtures.factoryOf(Fixtures.ScriptedHandle())): supervisor =>
      val _ = supervisor.start()

      val own = requestOf(SeekTarget.Explicit, s"${Fixtures.Topic}/0/7", supervisor)
      val attempted = Await.result(supervisor.restart(own), 10.seconds)

      assert(attempted.swap.exists(_.startsWith("could not move offsets")), attempted)
      assert(!supervisor.state.consuming, "the seek got as far as draining, which is what makes an alter take effect")

  test("a consumer start that throws leaves the supervisor failed, and a later resume starts it"):
    // `Starting` counts as consuming. Left behind by a throwing start, it made `start` and `resume` answer "already
    // running" over a consumer with no stream, and `consume_running` agreed — until a restart cleared it.
    val handle = Fixtures.ScriptedHandle()
    val attempts = Iterator[() => ConsumerHandle](() => throw IllegalStateException("no broker yet"), () => handle)
    Fixtures.withSupervisor(() => attempts.next()()): supervisor =>
      val _ = intercept[IllegalStateException](supervisor.start())

      val failed = statusOf(supervisor)
      assertEquals(failed.state, RunState.Failed)
      assert(failed.lastError.exists(_.contains("no broker yet")), failed.lastError)
      val resumed = Await.result(supervisor.resume(), 10.seconds)
      assert(resumed.changed, resumed)
      assertEquals(supervisor.state, RunState.Running)

  test("a restart whose consumer does not start says so, not that the seek failed"):
    // `committed` moves nothing, so the only step that can fail is the start — and blaming the offsets would send an
    // operator to retry a seek that already succeeded.
    Fixtures.withSupervisor(Fixtures.factoryOf(Fixtures.ScriptedHandle())): supervisor =>
      val _ = supervisor.start()

      val attempted = Await.result(supervisor.restart(requestOf(SeekTarget.Committed, "", supervisor)), 10.seconds)

      assert(attempted.swap.exists(_.startsWith("the consumer did not start")), attempted)
      assertEquals(supervisor.state, RunState.Failed)
