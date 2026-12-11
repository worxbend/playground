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

import com.typesafe.scalalogging.Logger
import com.typesafe.scalalogging.StrictLogging
import com.worxbend.kernel.Throwables
import com.worxbend.persistence.repository.Checkpoint
import com.worxbend.persistence.repository.CheckpointReader
import java.time.Clock
import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import org.apache.kafka.common.TopicPartition
import org.apache.pekko.Done
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.duration.DurationInt
import scala.concurrent.duration.FiniteDuration
import scala.util.Failure
import scala.util.Success
import scala.util.control.NonFatal

/** The consumer's lifecycle and observable state, behind one object.
  *
  * ## Why a supervisor at all
  *
  * A consumer that is a stream started once at boot and drained once at shutdown can only be stopped by stopping the
  * process. That is a poor answer to every real incident: a poison partition that needs skipping, a database under
  * maintenance, a backfill that must not be consumed while it runs, a group whose offsets are wrong. All four end in
  * `docker compose restart` plus a `kafka-consumer-groups.sh` invocation nobody has memorised, on a container that has
  * to be given a shell.
  *
  * ## The state machine, and what "pause" actually does
  *
  * **Pause tears the stream down; it does not idle it.** Pekko Connectors' `Consumer.Control` has no pause — it can
  * stop the fetcher, drain, or shut down, and nothing in between. Two implementations were available:
  *
  *   - hold the stream open and stop demand downstream, which stops *committing* but leaves the group's session alive
  *     and its partitions assigned. The broker keeps them assigned, so no other replica can take over, and
  *     `max.poll.interval.ms` eventually expires and forces the rebalance anyway — after a delay, unpredictably.
  *   - drain and stop, which commits everything in flight, leaves the group cleanly, and lets the partitions move to
  *     another replica immediately.
  *
  * The second is what an operator means by "pause this consumer", so that is what it does. `resume` materialises a
  * fresh stream, which rejoins the group and continues from the committed offsets. The cost is that a pause/resume
  * cycle is a rebalance; the benefit is that a paused replica is genuinely out of the way.
  *
  * ## Why one mutex and not an actor
  *
  * Every transition here is a slow, blocking, at-most-one-at-a-time operation: drain the stream, wait for the group to
  * leave, alter offsets, materialise a new stream. An actor would serialise them and add a mailbox, a protocol and a
  * set of ask timeouts to reason about. A single lock over an [[AtomicReference]] serialises them too, in eleven lines,
  * and the resulting code says plainly that a transition holds the consumer for its duration — which is the property
  * that matters and the one an ask-timeout would obscure.
  *
  * ## What this does not do
  *
  * It does not restart the stream on failure — [[ConsumerStream.restarting]] still owns that, with backoff. The
  * supervisor observes the outcome so it can report `failed` with the cause once the restart policy gives up. Two
  * restart mechanisms would fight.
  *
  * ## Which `ExecutionContext`
  *
  * The given one must tolerate blocking: [[status]] waits on Kafka admin round trips, and [[restart]] holds a thread
  * through a drain and its shutdown fallback, up to [[ConsumerSupervisor.DrainTimeout]] each. On a shared dispatcher
  * that starves every task queued behind it — the rule ferrite's `SearchExecutionContext` enforces for JDBC. Production
  * passes Pekko's `default-blocking-io-dispatcher`.
  */
final class ConsumerSupervisor(
  factory: ConsumerFactory,
  offsets: AdminOffsets,
  checkpoints: CheckpointReader,
  groupId: String,
  val topic: String,
  clock: Clock = Clock.systemUTC()
)(using ExecutionContext)
    extends StrictLogging:

  private val current = AtomicReference[ConsumerSupervisor.Snapshot](ConsumerSupervisor.Snapshot.initial(clock))

  /** The transition lock. Only lifecycle commands take it; [[status]] never does, so an operator can always ask what is
    * happening *while* a slow drain is happening — which is exactly when they want to.
    */
  private val transition = Object()

  /** The lifecycle state alone, without touching Kafka.
    *
    * Separate from [[status]] because the health probe calls it on a timer and an admin round trip per liveness check
    * would make the probe fail whenever the broker is slow — turning a broker hiccup into a container restart.
    */
  def state: RunState = current.get().state

  /** The full picture: lifecycle state plus committed, stored and end offsets per partition.
    *
    * Every Kafka and database call here is best-effort. An admin timeout must not make this endpoint fail: the state
    * machine's own answer is always available and is the more important half, so a broker that cannot be reached yields
    * `null` positions and a state, not a 500. This is the endpoint somebody hits *because* something is wrong.
    */
  def status: Future[ConsumerStatus] =
    val snapshot = current.get()
    val stored = checkpoints
      .load(groupId)
      .map(ConsumerSupervisor.byPartition)
      .recover { case NonFatal(error) =>
        logger.warn(s"checkpoint read failed: ${Throwables.describe(error)}")
        Map.empty
      }

    // Started here, not inside `stored.map`: the checkpoint table and the broker are different systems and neither
    // answer feeds the other, so both reads start before either is awaited. The worst case is the larger of the two,
    // not their sum, which keeps `statusBudget` inside the poller's own interval.
    val reading = Future(ConsumerSupervisor.quietly(logger, "kafka offsets")(readPositions()).getOrElse(Map.empty))

    for
      storedOffsets <- stored
      kafka <- reading
    yield ConsumerSupervisor.assemble(snapshot, groupId, topic, kafka, storedOffsets)

  /** Starts the stream if it is not already running. Idempotent. */
  def start(): Future[LifecycleResult] = command(LifecycleCommand.Start):
    if current.get().state.consuming then false
    else
      materialise()
      true

  /** Drains and stops. Idempotent; a second call on a stopped consumer changes nothing and says so. */
  def stop(): Future[LifecycleResult] = command(LifecycleCommand.Stop):
    if !current.get().state.consuming then false
    else
      drain(RunState.Stopped)
      true

  /** Drains and stops, marking the state `paused` rather than `stopped`.
    *
    * The distinction is *intent*, and it is worth a state of its own: an alert on "not consuming" should fire for
    * `stopped` and stay quiet for `paused`, because one of them is somebody deliberately holding the pipeline while
    * they work on the database.
    */
  def pause(): Future[LifecycleResult] = command(LifecycleCommand.Pause):
    val state = current.get().state
    if state == RunState.Paused then false
    else
      if state.consuming then drain(RunState.Paused) else transitionTo(RunState.Paused)
      true

  /** Materialises a fresh stream that rejoins the group from its committed offsets; a no-op if already consuming. */
  def resume(): Future[LifecycleResult] = command(LifecycleCommand.Resume):
    if current.get().state.consuming then false
    else
      materialise()
      true

  /** Stops, optionally moves the group's offsets, and starts again.
    *
    * **The stop is not optional and the order is not negotiable.** Kafka refuses `alterConsumerGroupOffsets` while the
    * group has live members, and it is right to: an offset moved under a running consumer is overwritten by that
    * consumer's next commit, so the call would appear to succeed and change nothing. Draining first is what makes the
    * seek take effect.
    *
    * Returns the offsets it actually set, so an operator sees what `earliest` or `stored` resolved to rather than
    * having to ask afterwards.
    */
  def restart(request: RestartRequest): Future[Either[String, RestartOutcome]] =
    Future:
      transition.synchronized:
        val from = current.get().state
        resolve(request) match
          case Left(problem) => Left(problem)
          case Right(seek)   => restartAt(request, seek, from)

  /** Drains if consuming, moves the offsets, and starts again. Must be called under the transition lock. */
  private def restartAt(
    request: RestartRequest,
    seek: Map[TopicPartition, Long],
    from: RunState
  ): Either[String, RestartOutcome] =
    if from.consuming then drain(RunState.Stopped)
    moveOffsets(seek).flatMap: _ =>
      try
        materialise()
        logger.info(s"restarted at ${request.target.name}: ${seek.size} partition(s) moved")
        Right(RestartOutcome(
          request.target,
          seek.toList.map((p, o) => SeekOffset(p.topic, p.partition, o)).sortBy(s => (s.topic, s.partition)),
          from
        ))
      catch
        // `materialise` has already recorded the failed start; this only names it for the operator, apart
        // from a failed seek, because any seek asked for has already taken effect.
        case NonFatal(error) => Left(s"the consumer did not start: ${Throwables.describe(error)}")

  /** Alters the group's offsets, or records why it could not. Called under the transition lock, after the drain.
    *
    * A failure leaves the consumer `Failed`, not started against offsets nobody chose. An operator can retry; a silent
    * start cannot be undone.
    */
  private def moveOffsets(seek: Map[TopicPartition, Long]): Either[String, Unit] =
    try Right(offsets.alterOffsets(groupId, seek))
    catch
      case NonFatal(error) =>
        recordFailure("could not move offsets", error)
        Left(s"could not move offsets: ${Throwables.describe(error)}")

  /** Resolves a [[RestartRequest]] into concrete offsets, or explains why it cannot.
    *
    * `Committed` resolves to nothing at all, deliberately: "restart where you were" means *do not touch the offsets*,
    * and an alter call that rewrote them to the values just read would be a no-op with a race in it. `Explicit` needs
    * no checks here: [[RestartRequest.of]] has already refused an empty or foreign coordinate list.
    */
  private def resolve(request: RestartRequest): Either[String, Map[TopicPartition, Long]] =
    try
      request.target match
        case SeekTarget.Committed => Right(Map.empty)
        case SeekTarget.Earliest  => Right(offsets.logStarts(offsets.partitionsOf(topic)))
        case SeekTarget.Latest    => Right(offsets.logEnds(offsets.partitionsOf(topic)))
        case SeekTarget.Explicit  =>
          Right(request.explicit.map(spec => TopicPartition(spec.topic, spec.partition) -> spec.offset).toMap)
        case SeekTarget.Stored =>
          // Blocking on the admin path only. The alternative — threading a Future through a synchronized transition —
          // would make the lock's scope a promise chain, which is how a lock stops meaning what it says.
          val rows = Await.result(checkpoints.load(groupId), ConsumerSupervisor.StoreTimeout)
          if rows.isEmpty then Left(s"no stored checkpoints for group '$groupId'; nothing to seek to")
          else Right(ConsumerSupervisor.byPartition(rows))
    catch
      case NonFatal(error) => Left(s"could not resolve ${request.target}: ${Option(error.getMessage).getOrElse("")}")

  /** Forgets the externalised checkpoints. Does not touch Kafka's own offsets — see the admin route's description. */
  def clearCheckpoints(): Future[Int] = checkpoints.clear(groupId)

  // --- internals ---------------------------------------------------------------------------------------------------

  /** Runs a transition under the lock and reports the state on both sides of it.
    *
    * The transition runs on the caller's thread, before the returned `Future` exists: a caller's await bounds only the
    * status read. The transition itself is bounded by [[ConsumerSupervisor.DrainTimeout]] twice plus the wait for the
    * lock.
    */
  private def command(name: LifecycleCommand)(act: => Boolean): Future[LifecycleResult] =
    val (from, changed) = transition.synchronized:
      val before = current.get().state
      (before, act)
    status.map(after => LifecycleResult(name, from, after, changed))

  private def materialise(): Unit =
    transitionTo(RunState.Starting)
    // A start that throws must not leave `Starting` behind: that state counts as consuming, so `start` and `resume`
    // would report "already running" over a consumer with no stream at all.
    val handle =
      try factory.start()
      catch
        case NonFatal(error) =>
          recordFailure("the consumer did not start", error)
          throw error
    // Handle and `Running` land in one update, before the callback is armed. Setting `Running` afterwards let a stream
    // that had already failed — its callback run at once — be overwritten and reported running forever.
    val started = current.updateAndGet: s =>
      s.copy(state = RunState.Running, since = clock.instant(), handle = Some(handle), generation = s.generation + 1)
    logTransition(started)
    // The stream is watched, not awaited. `restarting` retries on failure with backoff, so this callback fires only
    // once that policy is exhausted — which is exactly the moment `failed` becomes the honest state.
    handle.completion.onComplete:
      case Success(_) =>
        // Normal completion means a drain, and `drain` has already set the state it intended. Overwriting it here
        // would turn every deliberate pause into a `stopped` a moment later.
        ()
      case Failure(error) => onStreamFailed(handle, started.generation, error)

  private def drain(into: RunState): Unit =
    transitionTo(RunState.Stopping)
    current.get().handle.foreach: handle =>
      try Await.result(handle.drain(), ConsumerSupervisor.DrainTimeout)
      catch
        case NonFatal(error) =>
          // drainAndShutdown closes the KafkaConsumer only after the stream finishes. A lock-stuck insert never
          // finishes, so the client stays open and a resume starts a second one. shutdown() closes it first.
          logger.warn(s"the consumer did not drain cleanly: ${Throwables.describe(error)}")
          try Await.result(handle.shutdown(), ConsumerSupervisor.DrainTimeout)
          catch
            case NonFatal(shutdownError) =>
              logger.warn(
                s"the consumer did not shut down after a failed drain: ${Throwables.describe(shutdownError)}"
              )
    current.updateAndGet(_.copy(handle = None))
    transitionTo(into)

  private def transitionTo(state: RunState): Unit =
    logTransition(current.updateAndGet(s => s.copy(state = state, since = clock.instant())))

  private def logTransition(snapshot: ConsumerSupervisor.Snapshot): Unit =
    logger.info(s"consumer is ${snapshot.state.name} (generation ${snapshot.generation})")

  /** Records a seek or start that failed before any stream ran, leaving the consumer `Failed` with the cause.
    *
    * Unconditional, unlike [[onStreamFailed]], because there is no handle to be stale: it runs under the transition
    * lock, on the state that lock's holder just set. `what` names the step for the log line.
    */
  private def recordFailure(what: String, error: Throwable): Unit =
    val message = Throwables.describe(error)
    logger.error(s"$what: $message", error)
    val _ = current.updateAndGet(markFailed(message))

  /** Records a stream failure **only if that stream is still the one the supervisor is running.**
    *
    * A handle outlives the supervisor's interest in it. [[drain]] gives up after [[ConsumerSupervisor.DrainTimeout]],
    * logs, clears the handle and reports the consumer paused or stopped *while the old stream is still alive*; a later
    * `resume` materialises the next generation. When the abandoned stream finally dies, its completion callback is
    * still armed — and stamping `failed` from it marks a consumer that is committing normally as dead, on
    * `/admin/consumer` and on `consume_running` alike, with another restart the only way out.
    *
    * The guard is the handle in the snapshot and not the generation number, because a generation survives being
    * abandoned: `drain` clears the handle without bumping it. "Still in the snapshot" is exactly "still the live
    * stream", for both the superseded case and the given-up-on-and-never-resumed one. The generation is carried only so
    * the log line can name which stream this was.
    *
    * This is the only mutation of `current` that does not hold the transition lock, which is what makes it the only one
    * that can arrive on behalf of a stream the supervisor has moved on from. Every other transition runs inside
    * [[transition]] and therefore acts on the state it just read.
    *
    * **One window is left open, knowingly.** Between [[drain]]'s `Await` returning and its `handle = None`, the handle
    * still matches, so a failure landing there is applied and then half-overwritten: `transitionTo(into)` sets the
    * state the drain intended but leaves `lastError` set and `restarts` incremented. Closing it would mean taking the
    * transition lock in a completion callback — a deadlock against the drain that holds it — or additionally requiring
    * `state.consuming`, which would swallow a genuine failure arriving during a pause. A stale `lastError` beside a
    * correct state is the smaller wrong answer. If someone later makes `drain` bump the generation, handle identity and
    * the generation number become equivalent and the paragraph above needs rewriting.
    */
  private def onStreamFailed(handle: ConsumerHandle, generation: Int, error: Throwable): Unit =
    val message = Throwables.describe(error)
    val previous = current.getAndUpdate(s => if s.handle.exists(_ eq handle) then markFailed(message)(s) else s)
    if previous.handle.exists(_ eq handle) then logger.error(s"the consumer stream failed: $message", error)
    else
      logger.warn(
        s"generation $generation failed after the supervisor stopped watching it; the live consumer is " +
          s"${previous.state.name} (generation ${previous.generation}) and is left as it is: $message"
      )

  private def markFailed(message: String)(snapshot: ConsumerSupervisor.Snapshot): ConsumerSupervisor.Snapshot =
    snapshot.copy(
      state = RunState.Failed,
      since = clock.instant(),
      lastError = Some(message),
      restarts = snapshot.restarts + 1
    )

  /** Committed and end offsets in one pass, per partition. */
  private def readPositions(): Map[TopicPartition, ConsumerSupervisor.BrokerPosition] =
    val committed = offsets.committed(groupId)
    val partitions = offsets.partitionsOf(topic) ++ committed.keySet
    val ends = offsets.logEnds(partitions)
    partitions.iterator.map(p => p -> ConsumerSupervisor.BrokerPosition(committed.get(p), ends.get(p))).toMap

/** What a restart did. */
final case class RestartOutcome(target: SeekTarget, offsets: List[SeekOffset], from: RunState)

/** A running stream, as the supervisor sees it. One method to stop it, one future to watch.
  *
  * An interface and not [[EventConsumer]] directly, so the supervisor's state machine can be tested against a handle
  * that needs no broker — which is the only way the pause/resume/failure transitions get covered at all.
  */
trait ConsumerHandle:
  def drain(): Future[Done]

  /** Closes the Kafka client when [[drain]] does not finish. A finished drain has already closed it. */
  def shutdown(): Future[Done]
  def completion: Future[Done]

/** Makes a fresh stream. Called once per `start` or `resume`; a stream is not restartable once drained. */
trait ConsumerFactory:
  def start(): ConsumerHandle

object ConsumerSupervisor:

  /** Stored checkpoints keyed the way the broker keys positions, so the two can be compared and seeked to. */
  private def byPartition(rows: Seq[Checkpoint]): Map[TopicPartition, Long] =
    rows.map(row => TopicPartition(row.topic, row.partition) -> row.nextOffset).toMap

  /** How long a drain may take before the supervisor gives up waiting and reports the consumer stopped anyway.
    *
    * `ConsumerConfig.drainTimeout` is not a bound on the drain: it is the connector's stop-timeout, a delay every drain
    * pays after the stream completes and before the KafkaConsumer closes. This backstop must cover the in-flight batch
    * plus that delay; it fires only for a drain that hangs entirely.
    */
  val DrainTimeout: FiniteDuration = 60.seconds

  /** The bound on the blocking checkpoint read on the seek path; [[statusBudget]] borrows it for the same query. */
  val StoreTimeout: FiniteDuration = 10.seconds

  /** How many admin round trips one [[ConsumerSupervisor.status]] makes, sequentially.
    *
    * `readPositions` asks for committed offsets, then the topic's partitions, then their log ends, each bounded by the
    * `AdminOffsets` request timeout. Three, and sequential, because the third needs both of the first two — the log
    * ends wanted are for the union of the topic's partitions and the ones the group has committed. The count lives
    * beside the calls so that adding a fourth is a change to this line too; a count kept in another file goes wrong
    * silently.
    */
  private val StatusRoundTrips: Int = 3

  /** The longest one [[ConsumerSupervisor.status]] can honestly take, for a caller that has to await it.
    *
    * **A budget has to be able to contain the calls it wraps.** `lag.requestTimeout` bounds a *single* admin call,
    * while `status` makes [[StatusRoundTrips]] of them one after another. A budget of one call's bound expires on every
    * tick under a slow broker before the call it wraps can return, and `consume.running` and
    * `consume.checkpoint.divergence` freeze: a paused consumer becomes indistinguishable from a crashed one exactly
    * while somebody is looking at the dashboard.
    *
    * **`max` and not `+`, because the two reads run concurrently.** The checkpoint query and the broker round trips ask
    * different systems and neither answer feeds the other, so [[ConsumerSupervisor.status]] starts both and awaits
    * both. Summing them would price a wait that does not happen, and would push this budget past the lag poller's own
    * interval, giving a slow tick time to overlap the next one.
    *
    * [[StoreTimeout]] is the allowance for the checkpoint read: the bound the *seek* path puts on the same query,
    * borrowed here because the database offers no other number.
    */
  def statusBudget(requestTimeout: FiniteDuration)
    : FiniteDuration = (requestTimeout * StatusRoundTrips).max(StoreTimeout)

  /** One partition's broker-side offsets. Either can be absent: a group that never committed, or an admin read that
    * timed out for that partition. Named so `committed` and `end` cannot be swapped silently at the destructuring site.
    */
  final private[cobalt] case class BrokerPosition(committed: Option[Long], end: Option[Long])

  private[cobalt] object BrokerPosition:
    val Unknown: BrokerPosition = BrokerPosition(None, None)

  /** The supervisor's whole mutable state, as one immutable value behind one reference.
    *
    * One `AtomicReference` to a case class rather than five references: a reader of [[ConsumerSupervisor.status]] gets
    * a *consistent* view, where five separate atomics would let it observe `state = running` alongside the previous
    * generation's error.
    */
  final private[cobalt] case class Snapshot(
    state: RunState,
    since: Instant,
    generation: Int,
    restarts: Int,
    lastError: Option[String],
    handle: Option[ConsumerHandle]
  )

  private[cobalt] object Snapshot:
    def initial(clock: Clock): Snapshot = Snapshot(RunState.Stopped, clock.instant(), 0, 0, None, None)

  /** Merges the lifecycle snapshot with the broker's and the checkpoint table's offsets, per partition.
    *
    * Pure and kept out of [[ConsumerSupervisor.status]]'s I/O fan-out, so the lag rules are testable without fakes.
    */
  private[cobalt] def assemble(
    snapshot: Snapshot,
    groupId: String,
    topic: String,
    kafka: Map[TopicPartition, BrokerPosition],
    stored: Map[TopicPartition, Long]
  ): ConsumerStatus =
    val partitions = (kafka.keySet ++ stored.keySet).toList.sortBy(p => (p.topic, p.partition))
    val positions = partitions.map: partition =>
      val BrokerPosition(committed, end) = kafka.getOrElse(partition, BrokerPosition.Unknown)
      PartitionPosition(
        topic = partition.topic,
        partition = partition.partition,
        committed = committed,
        stored = stored.get(partition),
        endOffset = end,
        // Lag needs both numbers. A partition with an end offset and no committed offset has *unknown* lag, not the
        // whole log's worth — reporting the latter is how an idle group looks like an emergency.
        lag =
          for
            c <- committed
            e <- end
          yield ConsumerLag.lag(c, e)
      )
    ConsumerStatus(
      state = snapshot.state,
      since = snapshot.since,
      generation = snapshot.generation,
      groupId = groupId,
      topic = topic,
      lastError = snapshot.lastError,
      restarts = snapshot.restarts,
      positions = positions,
      totalLag = Option.when(positions.exists(_.lag.isDefined))(positions.flatMap(_.lag).sum)
    )

  /** Runs a best-effort call, logging rather than propagating.
    *
    * Used for every Kafka round trip on the status path. The state machine's answer is always available and is the more
    * important half; an admin timeout must degrade the response, not fail it.
    */
  private def quietly[A](logger: Logger, what: String)(act: => A): Option[A] =
    try Some(act)
    catch
      case NonFatal(error) =>
        logger.warn(s"$what unavailable: ${Throwables.describe(error)}")
        None
