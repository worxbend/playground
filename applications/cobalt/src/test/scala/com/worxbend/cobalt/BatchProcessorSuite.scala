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

import com.worxbend.observability.Meters
import com.worxbend.observability.Telemetry
import com.worxbend.observability.Tracing
import com.worxbend.persistence.repository.NewEvent
import java.sql.SQLException
import org.apache.kafka.clients.consumer.ConsumerRecord
import scala.concurrent.ExecutionContext
import scala.concurrent.Future

/** The batch path: what is written, what is dead-lettered, and — the interesting one — what is *not* dead-lettered.
  *
  * The poison-isolation tests are the reason this class exists. Bisecting a failed batch is only safe if the failure is
  * one the database will deterministically repeat; getting that wrong turns a five-second outage into a DLQ full of
  * perfectly good events, and it does so silently.
  */
final class BatchProcessorSuite extends munit.FunSuite:

  given ExecutionContext = ExecutionContext.global

  private val offsets = java.util.concurrent.atomic.AtomicLong(0L)

  private val decoder = RecordDecoder(Fixtures.source, Tracing.noop.tracer)

  private def decodedAt(record: ConsumerRecord[String, Array[Byte]], partition: Int, offset: Long): DecodedRecord =
    decoder.decode(Fixtures.committableMessage(record, Fixtures.offsetFor(partition, offset)))

  private def decoded(record: ConsumerRecord[String, Array[Byte]]): DecodedRecord =
    decodedAt(record, 0, offsets.getAndIncrement())

  private def good(id: String): DecodedRecord = decoded(Fixtures.record(Fixtures.envelope(id)))

  /** A record whose committable offset is the record's own, so a checkpoint assertion means something. */
  private def at(id: String, partition: Int, offset: Long): DecodedRecord =
    decodedAt(Fixtures.record(Fixtures.envelope(id), partition, offset), partition, offset)

  private def poisonAt(partition: Int, offset: Long): DecodedRecord =
    decodedAt(Fixtures.malformedRecord(partition, offset), partition, offset)

  private def processor(
    repository: Fixtures.RecordingRepository,
    deadLetters: Fixtures.RecordingDeadLetters,
    metrics: ConsumerMetrics,
    attempts: Int = 3
  ): BatchProcessor =
    BatchProcessor(repository, deadLetters, metrics, Fixtures.source, attempts, () => Future.unit)

  /** The same processor, externalising its offsets — which is how cobalt actually runs it. */
  private def checkpointing(
    repository: Fixtures.RecordingRepository,
    deadLetters: Fixtures.RecordingDeadLetters,
    metrics: ConsumerMetrics,
    attempts: Int = 3
  ): BatchProcessor =
    BatchProcessor(
      repository,
      deadLetters,
      metrics,
      Fixtures.source,
      attempts,
      () => Future.unit,
      checkpoint =
        Some(BatchProcessor.Checkpointed(repository, BatchProcessor.Checkpointing(Fixtures.GroupId, Some("replica-1"))))
    )

  private def idOf(event: NewEvent): String = event.raw.hcursor.get[String]("id").getOrElse("?")

  /** Telemetry that outlives the `Future` under test.
    *
    * A `try`/`finally` around a body that *returns* a `Future` closes the registry before the assertions inside it ever
    * run, so the meters read back empty and the test passes or fails for reasons unrelated to the code. Closing in
    * `transform` is the only correct shape here.
    */
  private def withTelemetry[A](body: Telemetry => Future[A]): Future[A] =
    val telemetry = Fixtures.telemetry()
    body(telemetry).transform: result =>
      telemetry.close()
      result

  test("a clean batch is written once and every offset comes back"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      val deadLetters = Fixtures.RecordingDeadLetters()
      val batch = Vector(good("a"), good("b"), good("c"))
      processor(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(committables.size, 3)
          assertEquals(repository.calls.get(), 1)
          assertEquals(repository.batches.head.map(idOf), Vector("a", "b", "c"))
          assertEquals(deadLetters.published, Vector.empty)
          val persisted = telemetry.registry
            .find(Meters.ConsumePersisted)
            .tag(Meters.TagKeys.EventType, Fixtures.envelope("a").eventType)
            .counter()
          assertEquals(Option(persisted).map(_.count()), Some(3.0d))

  test("a malformed record is dead-lettered and its offset is still returned"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      val deadLetters = Fixtures.RecordingDeadLetters()
      val batch = Vector(good("a"), decoded(Fixtures.malformedRecord(offset = 9L)))
      processor(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(committables.size, 2, "the poison record's offset must move so the stream does not wedge")
          assertEquals(deadLetters.published.map(_.origin.offset), Vector(9L))
          assertEquals(repository.batches.head.map(idOf), Vector("a"), "the poison record must not reach the database")

  test("duplicates are counted as the shortfall between the batch size and the rows written"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(_ => Future.successful(1L))
      val metrics = ConsumerMetrics(telemetry.registry)
      processor(repository, Fixtures.RecordingDeadLetters(), metrics)
        .process(Vector(good("a"), good("b"), good("c")))
        .map: _ =>
          val duplicate = telemetry.registry.find(Meters.ConsumeDuplicate).counter()
          assertEquals(Option(duplicate).map(_.count()), Some(2.0d))

  test("an empty batch touches nothing"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(_ => Future.successful(0L))
      processor(repository, Fixtures.RecordingDeadLetters(), ConsumerMetrics(telemetry.registry))
        .process(Vector.empty)
        .map: committables =>
          assertEquals(committables, Vector.empty)
          assertEquals(repository.calls.get(), 0)

  test("a transient failure is retried whole rather than bisected"):
    withTelemetry: telemetry =>
      val firstAttempt = java.util.concurrent.atomic.AtomicBoolean(true)
      val repository = Fixtures.RecordingRepository: events =>
        if firstAttempt.getAndSet(false) then Future.failed(SQLException("connection reset", "08006"))
        else Future.successful(events.size.toLong)
      val deadLetters = Fixtures.RecordingDeadLetters()
      processor(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(Vector(good("a"), good("b")))
        .map: _ =>
          assertEquals(repository.calls.get(), 2, "the second attempt must be the whole batch, not a half")
          assertEquals(repository.batches.map(_.size), Vector(2, 2))
          assertEquals(deadLetters.published, Vector.empty, "a transient failure must never dead-letter anything")

  test("a database that stays unreachable fails the batch instead of emptying it into the DLQ"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(_ => Future.failed(SQLException("no route to host", "08001")))
      val deadLetters = Fixtures.RecordingDeadLetters()
      processor(repository, deadLetters, ConsumerMetrics(telemetry.registry), attempts = 2)
        .process(Vector(good("a"), good("b"), good("c")))
        .failed
        .map:
          case _: SQLException =>
            // The whole batch once per attempt in the budget, then the left half of one bisection with its own budget.
            // A transient failure on a singleton fails the stream there; the right half is never tried.
            assertEquals(repository.batches.map(_.size), Vector(3, 3, 1, 1))
            assertEquals(deadLetters.published, Vector.empty, "an outage must not be mistaken for poison")
          case other => fail(s"expected the database's own SQLException, got $other")

  test("one unpersistable record is isolated by bisection and the rest of the batch still lands"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository: events =>
        if events.exists(event => idOf(event) == "bad") then
          Future.failed(SQLException("no partition of relation found for row", "23514"))
        else Future.successful(events.size.toLong)
      val deadLetters = Fixtures.RecordingDeadLetters()
      val batch = Vector(good("a"), good("bad"), good("c"), good("d"))
      processor(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(committables.size, 4, "every offset moves: three written, one dead-lettered")
          assertEquals(deadLetters.published.size, 1)
          assertEquals(deadLetters.published.head.reason, "unconvertible")
          val landed = repository.batches.filter(batch => !batch.exists(event => idOf(event) == "bad"))
          assertEquals(landed.flatMap(_.map(idOf)).toSet, Set("a", "c", "d"))
          val poison = telemetry.registry
            .find(Meters.ConsumePoison)
            .tag(Meters.TagKeys.Reason, Meters.Reasons.Unpersistable)
            .counter()
          assertEquals(Option(poison).map(_.count()), Some(1.0d))

  test("a DLQ that refuses the record leaves the offset uncommitted"):
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      processor(repository, Fixtures.RecordingDeadLetters(fail = true), ConsumerMetrics(telemetry.registry))
        .process(Vector(decoded(Fixtures.malformedRecord())))
        .failed
        .map: error =>
          assertEquals(error.getMessage, "the DLQ is unavailable")
          val clue = "a record that reached neither the DLQ nor the table must not move the stored position"
          assertEquals(repository.calls.get(), 0, clue)
          assertEquals(repository.batches, Vector.empty, clue)
          assertEquals(repository.checkpoints, Vector.empty, clue)

  // --- the checkpoint and the Kafka commit must describe the same position ------------------------------------------
  //
  // Every test below asserts one invariant: whatever offsets `process` hands to the committer, the externalised
  // checkpoint says the same thing. Break it and `consume.checkpoint.divergence` — the gauge whose documented healthy
  // value is zero — reports a permanent gap, and `POST /admin/consumer:restart?target=stored` rewinds the group onto
  // records it has already dead-lettered.

  test("a batch of nothing but poison still checkpoints past it"):
    // The whole poll dead-lettered, so there is no insert to hang the offsets off — and that is exactly the batch
    // whose position must still be recorded, because a `target=stored` restart otherwise re-consumes and
    // re-dead-letters every one of these records, forever.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      val deadLetters = Fixtures.RecordingDeadLetters()
      val batch = Vector(poisonAt(0, 7L), poisonAt(0, 8L))
      checkpointing(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(deadLetters.published.size, 2)
          assertEquals(repository.stored, Fixtures.committedPositions(committables))
          assertEquals(repository.stored, Map((Fixtures.Topic, 0) -> 9L))

  test("a poison record at the top of a batch does not hold the checkpoint below it"):
    // `max` over the writable records alone stops at the last one that happened to decode. The offsets in between
    // are committed to Kafka regardless, so the stored position is left permanently behind the real one.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      val batch = Vector(at("a", 0, 0L), at("b", 0, 1L), poisonAt(0, 2L))
      checkpointing(repository, Fixtures.RecordingDeadLetters(), ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(repository.stored, Fixtures.committedPositions(committables))
          assertEquals(repository.stored, Map((Fixtures.Topic, 0) -> 3L))

  test("a partition whose entire slice was poison still gets a checkpoint row"):
    // Grouping the writable records by partition cannot invent a partition none of them came from, so the partition
    // that produced only dead letters disappears from the checkpoint altogether — and never reappears until a
    // decodable record happens to arrive on it.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      val batch = Vector(at("a", 0, 4L), poisonAt(1, 11L), poisonAt(1, 12L))
      checkpointing(repository, Fixtures.RecordingDeadLetters(), ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(repository.stored, Fixtures.committedPositions(committables))
          assertEquals(repository.stored, Map((Fixtures.Topic, 0) -> 5L, (Fixtures.Topic, 1) -> 13L))

  test("bisection still ends at the batch's high-water mark"):
    // The isolation path writes each half separately, so the last durable write of a bisected batch has to carry the
    // whole batch's position — including the offsets of the record it just dead-lettered and of the poison at the top.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository: events =>
        if events.exists(event => idOf(event) == "bad") then Future.failed(SQLException("check violation", "23514"))
        else Future.successful(events.size.toLong)
      val deadLetters = Fixtures.RecordingDeadLetters()
      val batch = Vector(at("a", 0, 0L), at("bad", 0, 1L), at("c", 0, 2L), poisonAt(0, 3L))
      checkpointing(repository, deadLetters, ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(committables.size, 4)
          assertEquals(deadLetters.published.size, 2, "one undecodable, one the database refused")
          assertEquals(repository.stored, Fixtures.committedPositions(committables))
          assertEquals(repository.stored, Map((Fixtures.Topic, 0) -> 4L))

  test("an unpersistable record at the very top of a batch still moves the stored position"):
    // The singleton dead-letter path returns without writing anything at all, so a batch that ends on a record the
    // database refuses leaves the checkpoint one short — and the next `target=stored` restart lands straight back on
    // the record that cannot be stored.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository: events =>
        if events.exists(event => idOf(event) == "bad") then Future.failed(SQLException("bad json", "22P02"))
        else Future.successful(events.size.toLong)
      val batch = Vector(at("bad", 0, 5L))
      checkpointing(repository, Fixtures.RecordingDeadLetters(), ConsumerMetrics(telemetry.registry))
        .process(batch)
        .map: committables =>
          assertEquals(repository.stored, Fixtures.committedPositions(committables))
          assertEquals(repository.stored, Map((Fixtures.Topic, 0) -> 6L))

  test("a processor with no checkpoint store still writes nothing for an all-poison batch"):
    // The suites that have no checkpoint store must not gain a round trip: with nothing to externalise, a batch that
    // produced no rows has no reason to touch the database at all.
    withTelemetry: telemetry =>
      val repository = Fixtures.RecordingRepository(events => Future.successful(events.size.toLong))
      processor(repository, Fixtures.RecordingDeadLetters(), ConsumerMetrics(telemetry.registry))
        .process(Vector(poisonAt(0, 1L)))
        .map: _ =>
          assertEquals(repository.calls.get(), 0)
          assertEquals(repository.checkpoints, Vector.empty)

  test("SQLSTATE classes 22 and 23 are data errors; connection and resource classes are not"):
    assert(BatchProcessor.isDataError(SQLException("bad timestamp", "22007")))
    assert(BatchProcessor.isDataError(SQLException("check violation", "23514")))
    assert(!BatchProcessor.isDataError(SQLException("connection failure", "08006")))
    assert(!BatchProcessor.isDataError(SQLException("out of memory", "53200")))
    assert(!BatchProcessor.isDataError(SQLException("syntax error", "42601")), "a build defect must page, not drain")
    assert(!BatchProcessor.isDataError(RuntimeException("nothing to do with SQL")))

  test("a data error wrapped several layers deep is still recognised"):
    val wrapped = RuntimeException("magnum", IllegalStateException("hikari", SQLException("bad json", "22P02")))
    assert(BatchProcessor.isDataError(wrapped))

  test("a self-referential cause chain terminates instead of hanging"):
    val looping = SQLException("no state at all")
    looping.setNextException(looping)
    assert(!BatchProcessor.isDataError(looping))

  // --- what a batch checkpoints -------------------------------------------------------------------------------

  private def accounted(coordinates: (Int, Long)*): BatchProcessor.Accounted =
    BatchProcessor.Accounted.of(coordinates.toVector.map { case (partition, offset) =>
      Fixtures.pendingWrite("e", partition, offset).record
    })

  test("a batch checkpoints the highest offset per partition, plus one"):
    // Plus one is Kafka's commit convention — the offset of the *next* record. Storing the last processed offset
    // reads identically and is off by one at every seek.
    val commit = BatchProcessor.Checkpointing("g", Some("replica-1")).commit(accounted(0 -> 4L, 0 -> 9L, 3 -> 2L))
    assertEquals(commit.groupId, "g")
    assertEquals(commit.owner, Some("replica-1"))
    val byPartition = commit.positions.map(p => p.partition -> p.nextOffset).toMap
    assertEquals(byPartition, Map(0 -> 10L, 3 -> 3L))

  test("the highest offset wins, not the last one in the batch"):
    // `groupedWithin` assembles a batch across partitions and does not order it by offset within one, so taking the
    // final element would checkpoint whichever record happened to arrive last — and rewind the position if that
    // record was an earlier offset.
    val commit = BatchProcessor.Checkpointing("g", None).commit(accounted(0 -> 9L, 0 -> 4L))
    assertEquals(commit.positions.map(_.nextOffset), Vector(10L))

  test("records counts the batch's own contribution, which the store then accumulates"):
    val commit = BatchProcessor.Checkpointing("g", None).commit(accounted(0 -> 1L, 0 -> 2L))
    assertEquals(commit.positions.map(_.records), Vector(2L))

  test("bisecting a batch keeps its offset and counts each record once"):
    // Both halves of a bisection write the same partition, and the store ADDS `records` on conflict, so the second
    // write cannot carry the whole batch's count — it would add the first half's records a second time, compounding
    // at every level of the recursion. It also cannot carry only its own half's offsets: the right half need not
    // hold the highest one, and the store's `WHERE EXCLUDED.next_offset > …` guard would then leave the stored
    // position short of what was committed to Kafka, which is the shortfall `isolate` exists to close.
    val whole = accounted(0 -> 1L, 0 -> 2L, 0 -> 3L, 0 -> 4L)
    val leftRecords = Vector(1L, 2L).map(offset => Fixtures.pendingWrite("e", 0, offset).record)

    val left = BatchProcessor.Accounted.of(leftRecords)
    val right = whole.less(leftRecords)

    // The batch's own position survives on the write that lands last...
    assertEquals(right.positions.map(_.nextOffset), Vector(5L))
    // ...and the two writes sum to the batch, not to the batch plus its left half.
    assertEquals(left.positions.map(_.records).sum + right.positions.map(_.records).sum, 4L)

  test("subtracting more than a partition contributed floors at zero rather than failing the write"):
    // `records` is `CHECK (records >= 0)`. A drifted diagnostic must not roll back the transaction that carries the
    // offset — that would trade a wrong number for a stalled consumer.
    val whole = accounted(0 -> 1L)
    val overspent = whole.less(Vector(1L, 2L, 3L).map(offset => Fixtures.pendingWrite("e", 0, offset).record))
    assertEquals(overspent.positions.map(_.records), Vector(0L))
    // A partition the earlier write never touched is untouched here too.
    val twoPartitions = accounted(0 -> 1L, 1 -> 1L)
    val onlyZeroSpent = twoPartitions.less(Vector(Fixtures.pendingWrite("e", 0, 1L).record))
    assertEquals(onlyZeroSpent.positions.map(p => p.partition -> p.records).toMap, Map(0 -> 0L, 1 -> 1L))
