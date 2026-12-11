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
import com.worxbend.eventing.KafkaCodecs
import com.worxbend.eventing.RecordOrigin
import com.worxbend.kernel.Throwables
import java.time.Duration as JavaDuration
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.Producer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** Offsets for one DLQ partition. */
final case class DlqPartitionDepth(partition: Int, earliest: Long, latest: Long):

  /** Records between the earliest retained offset and the log end. */
  def records: Long = math.max(0L, latest - earliest)

/** How much is on the DLQ right now.
  *
  * **An upper bound, and named as one.** `latest - earliest` counts offsets, not distinct dead letters: the DLQ is
  * keyed on origin coordinates so a compacted topic can hold fewer live records than its offset range suggests, and a
  * transactional marker occupies an offset without being a record at all. Reporting it as exact would be the more
  * comfortable lie; what an operator needs from this number is "is the DLQ empty, a handful, or a flood", and an upper
  * bound answers all three without pretending to a precision the log cannot give.
  */
final case class DlqDepth(topic: String, partitions: Vector[DlqPartitionDepth]):

  def outstanding: Long = partitions.map(_.records).sum

/** Read and write access to the DLQ topic, as the two operations an operator needs and nothing else.
  *
  * A trait because [[DeadLetterAdmin]]'s decisions — bounding, refusal, the dry-run split, the meters — are worth
  * testing without a broker, and because the Kafka implementation is two locked clients that a unit test would learn
  * nothing from.
  */
trait DeadLetterStore:

  /** The DLQ topic this store reads and replays from. */
  def topic: String

  /** Offsets per partition. Two admin-style round trips; no records are fetched. */
  def depth(): DlqDepth

  /** The most recent dead letters, newest first, at most `limit` of them. */
  def recent(limit: Int): Vector[DlqRecord]

  /** Publishes one record and blocks until the broker acknowledges it. Throws if it does not. */
  def publish(record: ProducerRecord[String, Array[Byte]]): Unit

  def close(): Unit

/** The real one: one `KafkaConsumer` and one `KafkaProducer`, each behind its own lock.
  *
  * **Two locks, because the clients share nothing.** `KafkaConsumer` is not thread-safe and Undertow hands every
  * request to a different worker thread, so the consumer lock is mandatory. The producer lock serialises individual
  * produces. Neither stops two replays from interleaving record by record: each lock is held for one call, not one
  * replay, so a concurrent replay can republish the same refs, which is safe only because the insert is idempotent.
  * Separate locks keep [[depth]] off the send path only: it still shares the consumer lock with [[recent]] (the Cask
  * listing and replay planning), so one probe reading can wait behind an in-flight listing (its drain's `pollTimeout`
  * plus its own metadata read and lookups) before spending `pollSlice` plus two `lookupTimeout`s itself.
  *
  * **`assign`, never `subscribe`.** This consumer joins no group: it seeks to explicit offsets and reads a bounded
  * range. Subscribing would give it group membership, a rebalance it can trigger by being slow, and — worst — committed
  * offsets that could be confused with the real consumer's. Reading the DLQ must not be able to move anything.
  *
  * **Its own producer, not the dead-letter publisher's.** Sharing one would tie two lifetimes together for the sake of
  * one TCP connection, and the failure mode of getting that wrong (a replay against a producer the shutdown sequence
  * has already closed) is silent. Each owner closes what it opened.
  *
  * `brokerTimeout` bounds both closes and the acknowledgement wait of each replay produce. It does not bound the
  * produce as a whole: see [[publish]].
  */
final class KafkaDeadLetterStore(
  consumer: Consumer[String, Array[Byte]],
  producer: Producer[String, Array[Byte]],
  val topic: String,
  pollTimeout: FiniteDuration,
  brokerTimeout: JavaDuration
) extends DeadLetterStore
    with StrictLogging:
  import KafkaDeadLetterStore.offsetOf

  private val consumerLock: Object = Object()
  private val producerLock: Object = Object()

  /** How long one `poll` may block. Short relative to [[pollTimeout]], which bounds the whole read, so a partition that
    * has nothing left to give costs a fraction of the budget rather than all of it.
    */
  private val pollSlice: JavaDuration = JavaDuration.ofMillis(math.min(500L, pollTimeout.toMillis).max(1L))

  /** How long one offset lookup may block. Without it the client falls back to `default.api.timeout.ms` (60 s), and
    * [[depth]] runs on the single `cobalt-probe` thread via [[SupervisorProbe]], so a dead broker would stall every
    * other probe for a minute per call. It caps each lookup, not the probe: the consumer lock can add a listing's wait
    * first (see the class Scaladoc). A timeout surfaces as the same Kafka exception any other failure does.
    */
  private val lookupTimeout: JavaDuration = JavaDuration.ofMillis(pollTimeout.toMillis)

  def depth(): DlqDepth = consumerLock.synchronized:
    val partitions = assignable()
    if partitions.isEmpty then DlqDepth(topic, Vector.empty)
    else
      val earliest = consumer.beginningOffsets(partitions.asJava, lookupTimeout).asScala
      val latest = consumer.endOffsets(partitions.asJava, lookupTimeout).asScala
      DlqDepth(
        topic,
        partitions.toVector
          .sortBy(_.partition)
          .map: partition =>
            DlqPartitionDepth(
              partition.partition,
              offsetOf(earliest, partition),
              offsetOf(latest, partition)
            )
      )

  /** Reads the tail of every partition and returns the newest `limit` across all of them.
    *
    * **Bounded three ways, because an unbounded listing endpoint on a topic is a way to OOM the service that is
    * supposed to be telling you it is unhealthy.** The seek is `max(earliest, latest - limit)` per partition, so at
    * most `limit × partitions` records are fetched however large the topic is; the loop stops at the log end it
    * computed before it started, so a producer writing concurrently cannot extend the read; and the whole thing gives
    * up after [[pollTimeout]] with whatever it has, because a listing that hangs is worse than a listing that is short.
    *
    * Reading `limit` from *each* partition and then taking `limit` overall is deliberate over-reading: with three DLQ
    * partitions there is no way to know which holds the newest records without looking, and the alternative —
    * `limit / partitions` from each — silently returns the wrong set whenever the dead letters are skewed to one
    * partition, which is the normal case when one device is producing all of them.
    */
  def recent(limit: Int): Vector[DlqRecord] = consumerLock.synchronized:
    val partitions = assignable()
    if partitions.isEmpty || limit <= 0 then Vector.empty
    else
      consumer.assign(partitions.asJava)
      try
        val earliest = consumer.beginningOffsets(partitions.asJava, lookupTimeout).asScala
        val latest = consumer.endOffsets(partitions.asJava, lookupTimeout).asScala
        val starts = partitions.iterator.map { partition =>
          partition -> math.max(offsetOf(earliest, partition), offsetOf(latest, partition) - limit)
        }.toMap
        val expected = starts.iterator.map((partition, start) => offsetOf(latest, partition) - start).sum
        starts.foreach((partition, start) => consumer.seek(partition, start))
        drain(expected).sortBy(recencyKey)(using Ordering[(Long, Int, Long)].reverse).take(limit).map(read)
      finally consumer.assign(Set.empty[TopicPartition].asJava)

  /** One produce, acknowledged before the call returns.
    *
    * **Sequential by construction, for the same reason [[BatchProcessor]]'s dead-letter writes are.** Firing a fan-out
    * of produces at a broker that may itself be why these records died is how a poison batch becomes an outage; and a
    * replay whose records are acknowledged one at a time is a replay whose partial failure has a known boundary, which
    * is what makes "published 37 of 50, stopped at ref X" a statement rather than a guess. The boundary is exact when
    * the broker refuses the record; after a timeout the stopping ref may still land later, which is harmless because
    * the `(source, id)` insert is idempotent.
    *
    * **Two waits, both under the producer lock.** `send` itself blocks for metadata and accumulator room for up to the
    * producer's `max.block.ms` (client default 60 s; `KafkaCodecs.producerDefaults` does not set it, so only a consumer
    * property override changes it); `brokerTimeout` then bounds the acknowledgement. Lowering that cap would change
    * replay timing, so the bound is stated here rather than tightened.
    */
  def publish(record: ProducerRecord[String, Array[Byte]]): Unit = producerLock.synchronized:
    val _ = producer.send(record).get(brokerTimeout.toMillis, TimeUnit.MILLISECONDS)

  def close(): Unit =
    consumerLock.synchronized:
      try consumer.close(brokerTimeout)
      catch
        case NonFatal(error) => logger.warn("closing the DLQ reader failed", error)
    // No producerLock: KafkaProducer is thread-safe, and waiting behind a send stuck on a dead broker would push the
    // close-resources phase past its budget. The stuck send then fails, which replay reports as a failed publish.
    try producer.close(brokerTimeout)
    catch case NonFatal(error) => logger.warn("closing the DLQ replay producer failed", error)

  /** The partitions of the DLQ topic, or empty if the topic does not exist.
    *
    * Empty rather than an exception: a DLQ topic that has never been created is a deployment fact an operator should
    * read off the response (`"partitions": []`), not a 500 that looks like the admin surface is broken.
    */
  private def assignable(): Set[TopicPartition] =
    Option(consumer.partitionsFor(topic, pollSlice)).toVector.flatMap(_.asScala).map { info =>
      TopicPartition(topic, info.partition)
    }.toSet

  /** Polls until `expected` records have been collected, the budget runs out, or the log stops giving.
    *
    * The empty-poll cut-off is not belt-and-braces: `expected` is derived from the offset range, and under compaction
    * or retention some of those offsets no longer hold a record, so the count is reachable only on a topic that has
    * neither. Without it, every listing on a compacted DLQ would burn the full timeout.
    */
  private def drain(expected: Long): Vector[ConsumerRecord[String, Array[Byte]]] =
    val deadline = System.nanoTime() + pollTimeout.toNanos
    val collected = Vector.newBuilder[ConsumerRecord[String, Array[Byte]]]
    var seen = 0L
    var idle = 0
    while seen < expected && idle < KafkaDeadLetterStore.IdlePolls && System.nanoTime() < deadline do
      val batch = consumer.poll(pollSlice)
      if batch.isEmpty then idle += 1
      else
        idle = 0
        collected ++= batch.asScala
        seen += batch.count()
    collected.result()

  /** Sorts raw records so only the `limit` kept are decoded, not `limit × partitions`. A missing timestamp sorts as
    * oldest; `(partition, offset)` is unique, so the order is total and the kept set does not depend on poll order.
    */
  private def recencyKey(record: ConsumerRecord[String, Array[Byte]]): (Long, Int, Long) =
    (if record.timestamp >= 0L then record.timestamp else -1L, record.partition, record.offset)

  private def read(record: ConsumerRecord[String, Array[Byte]]): DlqRecord =
    val origin = RecordOrigin.of(record)
    DlqRecord(
      partition = origin.partition,
      offset = origin.offset,
      timestamp = origin.timestamp,
      key = origin.key,
      entry = DeadLetterReplay.readDeadLetter(record.headers, Option(record.value))
    )

object KafkaDeadLetterStore:

  /** A partition's offset from a broker lookup; `0` when the broker left it out of the answer. */
  private def offsetOf(offsets: collection.Map[TopicPartition, java.lang.Long], partition: TopicPartition): Long =
    offsets.get(partition).fold(0L)(_.longValue)

  /** Consecutive empty polls that end a read. Three, so one slow fetch does not truncate a listing. */
  private val IdlePolls: Int = 3

  /** Builds the production store.
    *
    * The consumer settings are the ones that make this client incapable of affecting the pipeline it is inspecting: no
    * `group.id`, so it has no group and no committed offsets; `enable.auto.commit=false` for the same reason twice
    * over; and `auto.offset.reset=none`, because every read seeks explicitly and a reset would mean this client had
    * silently started somewhere other than where it was told to.
    *
    * `max.poll.records` is pinned to the configured ceiling so one poll can never return more records than the whole
    * request is allowed to touch.
    */
  def start(consumer: ConsumerConfig, replay: ReplayConfig): KafkaDeadLetterStore =
    val common = consumer.properties ++ Map("bootstrap.servers" -> consumer.bootstrapServers)
    val reader = KafkaConsumer[String, Array[Byte]](
      (common ++ Map(
        "client.id" -> s"${consumer.groupId}-dlq-reader",
        "enable.auto.commit" -> "false",
        "auto.offset.reset" -> "none",
        "max.poll.records" -> replay.maxRecords.toString
      )).view.mapValues(value => value: AnyRef).toMap.asJava,
      StringDeserializer(),
      ByteArrayDeserializer()
    )
    val brokerTimeout = JavaDuration.ofMillis(consumer.drainTimeout.toMillis)
    // A producer that fails to construct must not strand the reader: nothing else holds a reference to close it.
    val writer =
      try
        KafkaProducer[String, Array[Byte]](
          KafkaCodecs.producerConfig(common ++ Map("client.id" -> s"${consumer.groupId}-dlq-replay")),
          StringSerializer(),
          ByteArraySerializer()
        )
      catch
        case error: Throwable => Throwables.preserving(error)(reader.close(brokerTimeout))
    KafkaDeadLetterStore(reader, writer, consumer.dlqTopic, replay.pollTimeout, brokerTimeout)
