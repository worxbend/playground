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

import scala.concurrent.duration.*

/** The shared metric vocabulary (ADR §7.1).
  *
  * Every meter name and tag key the three services have in common lives here as a constant, for one reason: a Grafana
  * dashboard is written against strings, and a string typed twice is a string that eventually differs. If wolfram
  * counts `ingest.events.received` and cobalt counts `ingest.event.received`, nothing fails — the panel just goes flat
  * for one service, which is the failure mode that takes longest to notice.
  *
  * Names follow Micrometer's dot-delimited convention, **not** Prometheus's underscores: the registry's naming
  * convention performs that translation at scrape time, and hard-coding the Prometheus spelling here would break the
  * day a second registry is added.
  *
  * Cardinality is the standing hazard. Tag *keys* are listed here; the values a caller may attach are constrained
  * either by an enumeration below or by a Micrometer filter in [[Telemetry]]. Anything derived from user input — a URI
  * path, an event id, a device serial — is not a tag.
  */
object Meters:

  /** Tag keys. Shared, because a panel that groups by `reason` in one service and `cause` in another cannot be one
    * panel.
    */
  object TagKeys:
    /** Deployment unit. Applied as a common tag by [[Telemetry]]; never set per-meter. */
    val Service: String = "service"

    /** Build version. Applied as a common tag by [[Telemetry]]. */
    val Version: String = "version"

    /** Replica. See [[Telemetry.commonTags]] for why this is not applied by default. */
    val Instance: String = "instance"

    /** CloudEvents `type`. Bounded by the event taxonomy, so safe; still capped in [[Telemetry]] against a misbehaving
      * producer inventing types.
      */
    val EventType: String = "type"

    /** CloudEvents Kafka content mode — see [[Modes]]. Two values, ever. */
    val Mode: String = "mode"

    /** Why something was rejected, dropped or failed — see [[Reasons]]. Must come from a closed set: this is the tag
      * most likely to be filled with an exception message, which is unbounded.
      */
    val Reason: String = "reason"

    /** Kafka topic. */
    val Topic: String = "topic"

    /** Kafka partition, as a decimal string. Bounded by the partition count. */
    val Partition: String = "partition"

    /** Kafka consumer group. */
    val Group: String = "group"

    /** The *shape* of a search query (which filter families it uses), not the query itself — see
      * [[Meters.SearchQueryDuration]].
      */
    val Shape: String = "shape"

    /** OTel's semantic-convention name for a matched route template. No meter carries it: [[HttpServerMetrics]] puts
      * the template on [[Uri]], the tag Micrometer's own `http.server.requests` uses, so dashboards join on one label.
      */
    private[observability] val Route: String = "http.route"

    /** Micrometer's own tag on `http.server.requests`. Named by the framework, repeated here so the cardinality cap in
      * [[Telemetry]] and the services' interceptors agree on the spelling.
      */
    val Uri: String = "uri"

    /** Success/failure of an operation — see [[Outcomes]]. */
    val Outcome: String = "outcome"

    /** Which scheduled maintenance job — see [[Jobs]]. A closed set of two, so one timer family covers both without
      * either one hiding the other's failures behind the other's volume.
      */
    val Job: String = "job"

    /** Which lifecycle command an operator issued — see [[Commands]]. A closed set of six. */
    val Command: String = "command"

    /** Which direction a producer's clock is wrong in — see [[Skews]]. Two values, ever.
      *
      * A *signed* skew cannot be a distribution summary: Micrometer's summaries reject negatives, and folding the sign
      * away would make a fleet that is uniformly ten seconds fast look identical to one where half the devices are fast
      * and half are slow. Those need different responses, so the sign is a tag and the magnitude is the value.
      */
    val Direction: String = "direction"

    /** The same tag key as [[Reason]], kept as its own name for call sites tagging an auth decision: values come from
      * [[AuthReasons]] rather than [[Reasons]].
      */
    val AuthReason: String = Reason

    /** HTTP request method on `http.server.requests`. Micrometer's spelling, so every service's timer joins. */
    val Method: String = "method"

    /** HTTP response status code on `http.server.requests`, as a decimal string. Micrometer's spelling. */
    val Status: String = "status"

    /** Whether a search was a first page or a continuation — see [[Pages]]. Two values, ever. */
    val Page: String = "page"

  /** Closed value set for [[TagKeys.Mode]]: the CloudEvents Kafka content modes. */
  object Modes:
    val Binary: String = "binary"
    val Structured: String = "structured"

  /** Closed value set for [[TagKeys.Outcome]]. Never the exception class name.
    *
    * Three values are emitted: [[Success]], [[Failure]] and [[Skipped]]. [[Duplicate]] is defined but never written;
    * [[Outcome.Duplicate]] says why.
    *
    * [[Skipped]] is the one that needs justifying. A replica that loses the race for a maintenance job's advisory lock
    * neither succeeded nor failed: folding it into `success` makes "every replica is doing the work" indistinguishable
    * from "one replica is doing the work", and folding it into `failure` pages somebody every cycle for the system
    * behaving exactly as designed. With N replicas the healthy steady state is one `success` and N-1 `skipped` per
    * tick, and that ratio is itself the signal that the locking works.
    */
  object Outcomes:
    val Success: String = Outcome.Success.tag
    val Failure: String = Outcome.Failure.tag
    val Duplicate: String = Outcome.Duplicate.tag
    val Skipped: String = Outcome.Skipped.tag

  /** [[Outcomes]] as a type. A metric method that tags an outcome takes this, so a free-text string — an exception's
    * class name, a request field — cannot reach the label. [[Outcomes]] keeps the `String` spellings for code that
    * reads a meter back by its tag.
    */
  enum Outcome(val tag: String):
    case Success extends Outcome("success")
    case Failure extends Outcome("failure")

    /** Defined but never written: a duplicate is not an outcome of a write — duplicates are counted on
      * `consume.records.duplicate`.
      */
    case Duplicate extends Outcome("duplicate")
    case Skipped extends Outcome("skipped")

  /** Closed value set for [[TagKeys.Outcome]] on `http.server.requests` only: Micrometer's status-class buckets.
    *
    * Distinct from [[Outcomes]] because Micrometer's own HTTP instrumentation already defines these strings, and a
    * dashboard written for it should work unchanged. Owned here so wolfram and ferrite cannot drift: a 400 is
    * `CLIENT_ERROR` on every service.
    */
  object HttpOutcomes:
    val Informational: String = "INFORMATIONAL"
    val Success: String = "SUCCESS"
    val Redirection: String = "REDIRECTION"
    val ClientError: String = "CLIENT_ERROR"
    val ServerError: String = "SERVER_ERROR"
    val Unknown: String = "UNKNOWN"

    /** The bucket for an HTTP status code. Anything outside 100-599 is [[Unknown]]. */
    def of(status: Int): String =
      status / 100 match
        case 1 => Informational
        case 2 => Success
        case 3 => Redirection
        case 4 => ClientError
        case 5 => ServerError
        case _ => Unknown

  /** Closed value set for [[TagKeys.Page]]. */
  object Pages:
    val First: String = "first"
    val Continuation: String = "continuation"

  /** Closed value set for [[TagKeys.Command]] — the consumer supervisor's verbs. */
  object Commands:
    val Start: String = "start"
    val Stop: String = "stop"
    val Pause: String = "pause"
    val Resume: String = "resume"
    val Restart: String = "restart"
    val ClearCheckpoints: String = "clear-checkpoints"

  /** Closed value set for [[TagKeys.Direction]]. */
  object Skews:
    /** The producer's clock is ahead of this service's. */
    val Future: String = "future"

    /** Behind — the ordinary case, since it also covers ingest lag and buffered offline devices. */
    val Past: String = "past"

  /** Closed value set for [[TagKeys.AuthReason]].
    *
    * **Why a credential was refused is a security signal, and a status code hides it.** Without this tag, a service
    * under a token-guessing attempt and a service with one misconfigured client look identical from outside: both show
    * 401s in `http.server.requests` and nothing else. The distinction is entirely in *which check* failed —
    * `bad-signature` at volume is an attack, `expired` at volume is a client that has stopped refreshing, and
    * `scope-missing` at volume is a deployment that granted the wrong role.
    *
    * Every value is a category, never the exception message: a malformed token is attacker-controlled input and putting
    * it in a label is how a Prometheus instance is taken down by a loop of random garbage.
    */
  object AuthReasons:
    /** No `Authorization` header at all. Usually a client that has not been configured yet. */
    val Absent: String = "absent"

    /** Present but not a bearer token, not three segments, or not decodable. */
    val Malformed: String = "malformed"

    /** Well-formed and the signature did not verify. **At volume this is an attack.** */
    val BadSignature: String = "bad-signature"

    /** `exp` is in the past. At volume, a client that has stopped refreshing. */
    val Expired: String = "expired"

    /** `nbf` is in the future — usually clock skew at the issuer. */
    val NotYetValid: String = "not-yet-valid"

    /** `iss` or `aud` did not match what this deployment accepts. A token for a different system. */
    val WrongAudience: String = "wrong-audience"

    /** Verified, but carrying no scope this operation accepts. A permissions problem, not a credential one. */
    val ScopeMissing: String = "scope-missing"

    /** Accepted. Counted so the *rate* of failures is expressible as a fraction rather than as an absolute. */
    val Accepted: String = "accepted"

    /** Admitted without a check because verification is switched off. Non-zero here in production is an alert. */
    val Disabled: String = "disabled"

  /** Closed value set for [[TagKeys.Job]]. */
  object Jobs:
    val Partitions: String = Job.Partitions.tag
    val Rollup: String = Job.Rollup.tag

  /** [[Jobs]] as a type, for the same reason as [[Outcome]]: the maintenance timer's entry points take this, so only
    * one of the two jobs can reach the label. [[Jobs]] keeps the `String` spellings for code that reads a meter back.
    */
  enum Job(val tag: String):
    /** Rolling monthly partition creation and retention. */
    case Partitions extends Job("partition-maintenance")

    /** `REFRESH MATERIALIZED VIEW CONCURRENTLY` on the hourly rollup. */
    case Rollup extends Job("rollup-refresh")

  /** Closed value set for [[TagKeys.Reason]].
    *
    * The rule this encodes: a rejection reason is a *category the operator can act on*, not a diagnostic. The
    * diagnostic belongs on the log line (via [[LogContext.kv]]), where cardinality costs nothing.
    *
    * Not the whole vocabulary of `consume.records.poison`: a decode failure is tagged with
    * `com.worxbend.eventing.DecodeFailure`'s own closed set, and only a database refusal adds [[Unpersistable]].
    */
  object Reasons:
    /** The bytes were not valid CloudEvents JSON / the binary headers were incomplete. */
    val Malformed: String = "malformed"

    /** Structurally valid CloudEvents, but a required attribute was missing or ill-typed. */
    val InvalidAttributes: String = "invalid-attributes"

    /** Valid envelope, but `data` did not match the schema the `type` implies — the stage-two decode failure of ADR
      * §4.2.
      */
    val InvalidPayload: String = "invalid-payload"

    /** A `type` no consumer in this deployment recognises. Expected and benign in a rolling deploy; a persistent
      * non-zero rate means a producer shipped before its consumer.
      */
    val UnknownType: String = "unknown-type"

    /** wolfram refused the request for size: an event over the per-event byte ceiling, or a batch over its element
      * ceiling.
      */
    val TooLarge: String = "too-large"

    /** The event could not be made durable. On `consume.records.poison`, cobalt dead-lettered a decoded record the
      * database refused with a data error. On `ingest.events.rejected`, wolfram's broker did not acknowledge the event,
      * or wolfram shed load in front of it.
      */
    val Unpersistable: String = "unpersistable"

  // --- wolfram: ingestion ------------------------------------------------------------------------------------------

  /** Counter. Accepted CloudEvents, tagged [[TagKeys.EventType]] and [[TagKeys.Mode]]. Incremented *after* validation,
    * so `received - rejected` is not the arrival rate; that is intentional — arrival rate is `http.server.requests`.
    */
  val IngestReceived: String = "ingest.events.received"

  /** Counter. Rejected CloudEvents, tagged [[TagKeys.Reason]]. */
  val IngestRejected: String = "ingest.events.rejected"

  /** Timer. Broker acknowledgement latency for a produce, tagged [[TagKeys.Topic]] and [[TagKeys.Outcome]].
    *
    * A timer and not a counter because the p99 is the signal: a rising median here is broker pressure, while a rising
    * p99 with a flat median is one slow partition leader.
    */
  val KafkaProduceLatency: String = "kafka.produce.latency"

  // --- cobalt: consumption -----------------------------------------------------------------------------------------

  /** Distribution summary. Records per poll. Small batches under load mean the consumer is starved, not saturated — a
    * distinction `consume.records.persisted` alone cannot make.
    */
  val ConsumeBatchSize: String = "consume.batch.size"

  /** Counter. Records in a successful batch insert, tagged [[TagKeys.EventType]] — duplicates included, because the
    * idempotent insert reports one number per batch, not per record (see `com.worxbend.cobalt.ConsumerMetrics`).
    */
  val ConsumePersisted: String = "consume.records.persisted"

  /** Counter. Untagged. Records the idempotent upsert recognised as already stored — a subset of `persisted`, so
    * `persisted - duplicate` approximates new rows.
    *
    * Non-zero is *normal* — the pipeline is at-least-once — so this is a rate to watch for spikes, never an error
    * count. A separate series so a redelivery storm is visible instead of hiding inside `persisted`.
    */
  val ConsumeDuplicate: String = "consume.records.duplicate"

  /** Timer. Wall-clock latency of one batch insert, tagged [[TagKeys.Outcome]].
    *
    * A timer for the same reason [[KafkaProduceLatency]] is one: a rising median is database pressure, a rising p99
    * over a flat median is one oversized payload or one hot partition.
    */
  val ConsumeBatchLatency: String = "consume.batch.latency"

  /** Counter. Records routed to the DLQ, tagged [[TagKeys.Reason]]. Any sustained non-zero rate is a page. */
  val ConsumePoison: String = "consume.records.poison"

  /** Gauge (Micrometer `MultiGauge`), tagged [[TagKeys.Group]], [[TagKeys.Topic]] and [[TagKeys.Partition]].
    *
    * Fed from an `AdminClient` comparing committed offsets against `listOffsets(LATEST)` — **not** from the consumer's
    * own `records-lag-max` (ADR §7.1). The client metric only covers partitions currently being fetched, so it reads
    * zero during a rebalance and disappears entirely when the consumer is down: precisely the two moments lag matters.
    */
  val ConsumerLag: String = "consume.group.lag"

  // --- cobalt: dead-letter replay ----------------------------------------------------------------------------------

  /** Counter. Replay *operations* an operator asked for, tagged [[TagKeys.Outcome]].
    *
    * **The audit trail, expressed as a metric.** Every increment here is a human deciding to put records back into the
    * pipeline, which is the one thing in this system that happens because somebody typed a command rather than because
    * an event arrived. Correlating its timestamps with `consume.records.poison` is how "the replay fixed it" is told
    * apart from "the replay re-poisoned the topic", and neither reading is available from the records counter alone —
    * one operation replaying 200 records and 200 operations replaying one each are the same number there and very
    * different situations.
    *
    * [[Outcomes.Skipped]] means a *dry run*: the plan was computed and nothing was published. Kept distinct from
    * `success` because "an operator is looking" and "an operator has acted" must not share a series; a spike of dry
    * runs during an incident is healthy, a spike of commits is the thing to ask about.
    */
  val DlqReplayOperations: String = "dlq.replay.operations"

  /** Counter. Individual dead letters a replay touched, tagged [[TagKeys.Outcome]].
    *
    * [[Outcomes.Success]] is published to the source topic, [[Outcomes.Failure]] is a produce the broker refused, and
    * [[Outcomes.Skipped]] is a record the plan declined — replay budget exhausted, an unreadable DLQ record, or an
    * origin topic this consumer does not own.
    *
    * **Not tagged by skip reason, deliberately.** The reasons are a closed set and would be safe as a tag, but the
    * number that matters operationally is "did the replay do what I asked", and a `skipped` count next to the `success`
    * count answers it. The per-record reason is in the response body and on the log line, where it is being read by the
    * person who ran the command and cardinality costs nothing.
    */
  val DlqReplayRecords: String = "dlq.replay.records"

  // --- shared: the event taxonomy ---------------------------------------------------------------------------------

  /** Counter. An envelope that decoded structurally but did not refine: a `type` with no registered refinement, or a
    * registered type whose payload did not decode. Tagged [[TagKeys.EventType]] and [[TagKeys.Reason]]. Emitted by
    * wolfram at ingest; it is named for the event taxonomy rather than under `ingest.` because what it measures is a
    * property of the event, not of the request that carried it.
    */
  val EventUnrecognised: String = "event.unrecognised"

  // --- ferrite: search ---------------------------------------------------------------------------------------------

  /** Timer. End-to-end search latency, tagged [[TagKeys.Shape]].
    *
    * Tagged by query *shape* (which filter families were present) and never by the filter values: shape is bounded by
    * the grammar, values are user input. Shape is also the only grouping that makes the timer actionable — "queries
    * with a free-text term and a time range are slow" is a fixable statement.
    */
  val SearchQueryDuration: String = "search.query.duration"

  /** Counter. A facet query's candidate set hit the candidate cap, so its counts are lower bounds. Rising means the cap
    * is now hiding information users need, which is a product signal, not an error.
    */
  val SearchFacetsCapped: String = "search.facets.capped"

  // --- shared: storage ---------------------------------------------------------------------------------------------

  /** Gauge. Rows in the default partition of `events.cloud_event`.
    *
    * **Must stay 0** (ADR §7.1). Anything else means the partition-maintenance job stopped creating future partitions
    * and rows are landing in the catch-all, where they are invisible to partition pruning and expensive to move back
    * out. Alert on `> 0`, not on a rate.
    */
  val PartitionDefaultRows: String = "partition.default.rows"

  // --- shared: scheduled database maintenance ----------------------------------------------------------------------

  /** Timer. One scheduled maintenance run, tagged [[TagKeys.Job]] and [[TagKeys.Outcome]].
    *
    * **The meter that makes a silently dead job visible.** Partition creation and rollup refresh share the property
    * that failing produces no error anywhere a user or an alert can see it: the partition job stops creating months and
    * nothing happens until a month boundary, at which point ingest fails completely; the refresh job stops running and
    * dashboards keep serving numbers that are merely old. Both failure modes are invisible in logs unless somebody is
    * reading them. A timer with an `outcome` tag makes three different alerts expressible on one meter family — "the
    * failure rate is non-zero", "no run of any outcome in the last N intervals" (the job thread is dead, and a counter
    * that stops incrementing is the only trace it leaves), and "the p99 duration is approaching the interval", which is
    * ADR §12.4's tripwire for retiring the materialized view in favour of incremental merge tables.
    *
    * A timer rather than a counter plus a gauge because Micrometer's timer already exposes the count, so a run that is
    * timed is a run that is counted, and there is no way to record one without the other.
    */
  val MaintenanceDuration: String = "maintenance.job.duration"

  /** Counter. Monthly partitions created, cumulative. Its *rate* is the interesting reading and it should be a step
    * function of roughly one per month; a flat zero for longer than that means the job is running and achieving
    * nothing, which [[MaintenanceDuration]] alone cannot distinguish from a healthy no-op.
    */
  val MaintenancePartitionsCreated: String = "maintenance.partitions.created"

  /** Counter. Partitions detached by the retention policy. Detached, never dropped — see
    * `com.worxbend.persistence.maintenance.PartitionMaintenance` for why that asymmetry is deliberate — so this counts
    * tables that still exist and still hold their rows.
    */
  val MaintenancePartitionsDetached: String = "maintenance.partitions.detached"

  /** Gauge. Consecutive months from the current one that already have a partition — ADR §5's "months of headroom".
    *
    * The leading indicator that [[PartitionDefaultRows]] is the lagging one for: headroom decaying towards zero is a
    * job that has stopped working, and it is visible weeks before the first row lands in the catch-all. Alert below
    * two, not below one — one means the fix has to happen this month.
    */
  val MaintenancePartitionHeadroom: String = "maintenance.partitions.headroom"

  /** Gauge. Months whose partition cannot be created because the `DEFAULT` partition already holds rows for them.
    *
    * Non-zero means a *manual* remedy is required and the job has said so in its logs with the exact statements to run:
    * PostgreSQL refuses an overlapping partition while matching rows sit in `DEFAULT`, and moving them is an
    * exclusive-lock operation no unattended job should take on an operator's behalf.
    */
  val MaintenancePartitionsBlocked: String = "maintenance.partitions.blocked"

  // --- shared: authentication ---------------------------------------------------------------------------------

  /** Counter. Every credential decision, tagged [[TagKeys.AuthReason]] and [[TagKeys.Outcome]].
    *
    * Emitted by wolfram's ingestion API today. It lives here rather than under a service prefix so that any service
    * that verifies credentials joins the same series and one panel answers "is anything being refused, anywhere";
    * cobalt's admin API verifies tokens but does not count the decisions (docs/operations.md §4).
    *
    * **Accepted decisions are counted too.** A failure count alone cannot distinguish "forty refusals out of forty
    * requests" from "forty out of four hundred thousand", and only one of those is an incident.
    */
  val AuthDecisions: String = "auth.decisions"

  // --- wolfram: the shape of what producers send ----------------------------------------------------------------

  /** Distribution summary. Accepted request body size in bytes, tagged [[TagKeys.Mode]].
    *
    * The number that decides whether `max-event-bytes` is set anywhere near reality. A p99 pressed against the ceiling
    * means producers are being refused; a p99 at a hundredth of it means the ceiling is protecting nothing and the
    * broker's own limit is the real constraint.
    *
    * Single-event requests only: `events:batchCreate` elements are counted by [[IngestBatchEvents]], not sized here.
    */
  val IngestPayloadBytes: String = "ingest.payload.bytes"

  /** Distribution summary. Elements per `events:batchCreate` document.
    *
    * Distinct from [[IngestPayloadBytes]] because a batch of one large event and a batch of two hundred small ones are
    * the same bytes and completely different work — the second is two hundred sequential produces.
    */
  val IngestBatchEvents: String = "ingest.batch.events"

  /** Distribution summary. How far a producer's `time` is from this service's clock, in seconds, tagged
    * [[TagKeys.Direction]].
    *
    * **This is the leading indicator for the partition-maintenance failure**, and it is the only one available before
    * rows start landing in the DEFAULT partition. `occurred_at` decides which monthly partition a row goes to, so a
    * fleet drifting toward the time clamp's boundary is a fleet about to be rejected wholesale — and the rejection
    * arrives as `ingest.events.rejected{reason=invalid-attributes}` with no hint that a clock is the cause. Watching
    * the p99 of this instead gives weeks of warning.
    *
    * Single-event requests only: a producer that only uses `events:batchCreate` is invisible here.
    */
  val IngestTimeSkew: String = "ingest.time.skew"

  // --- cobalt: the consumer's own state -------------------------------------------------------------------------

  /** Gauge. 1 when the consumer is consuming, 0 otherwise.
    *
    * **The metric that makes a deliberate pause distinguishable from an outage.** Lag rising with this at 1 is a
    * consumer that cannot keep up; lag rising with it at 0 is somebody's maintenance window. Alerting on lag alone
    * cannot tell them apart, which is how a planned pause pages the on-call.
    */
  val ConsumeRunning: String = "consume.running"

  /** Counter. Lifecycle commands, tagged [[TagKeys.Command]] and [[TagKeys.Outcome]].
    *
    * The audit trail for an API that can stop ingestion and move offsets. cobalt's admin surface is not timed, so no
    * `http.server.requests` series records that a POST happened; this records *which* verb and whether it changed
    * anything — and an unexpected non-zero rate here is the first sign that something automated is driving the
    * pipeline.
    */
  val ConsumeLifecycle: String = "consume.lifecycle.commands"

  /** Gauge. The largest gap, across partitions, between Kafka's committed offset and the externalised checkpoint.
    *
    * **Zero is the only healthy value and it is the whole reason `events.consumer_checkpoint` exists.** The two are
    * written in one transaction, so a persistent non-zero gap means one of the two commits is failing: checkpoint ahead
    * of Kafka is events that will be replayed, Kafka ahead of checkpoint is events whose durability nobody can prove.
    * Both are silent everywhere else.
    */
  val ConsumeCheckpointDivergence: String = "consume.checkpoint.divergence"

  /** Timer. Decoding one record from Kafka bytes to a domain envelope.
    *
    * Separate from [[ConsumeBatchLatency]] so a slow consumer can be attributed. Decode is CPU on the stream's thread;
    * the batch write is a blocking round trip on a pool. When throughput drops, exactly one of them moved.
    */
  val ConsumeDecodeDuration: String = "consume.decode.duration"

  /** Gauge. Dead letters outstanding on the DLQ topic, as an upper bound.
    *
    * An **upper bound** and labelled as one: it is computed from partition offsets, and the DLQ is compacted by key, so
    * some of those offsets may be superseded. `consume.records.poison` gives the rate; this gives the backlog, which is
    * what says whether a fix worked.
    */
  val DlqDepth: String = "dlq.depth"

  // --- ferrite: what the UI is actually doing --------------------------------------------------------------------

  /** Distribution summary. Rows returned by one search, tagged [[TagKeys.Shape]].
    *
    * Reads against [[SearchQueryDuration]]: a slow query returning three rows and a slow query returning a full page
    * are different problems, and duration alone cannot separate them.
    */
  val SearchResults: String = "search.results.returned"

  /** Counter. Searches, split into first pages and continuations, tagged [[TagKeys.Page]].
    *
    * **Deliberately not a page *depth*.** The obvious metric is "how many pages deep did the reader go", and this
    * service cannot measure it: the cursor is an opaque keyset token carrying a sort key, not an ordinal, so the only
    * thing knowable from a request is whether a cursor was presented. Emitting a depth derived from that would report
    * every continuation as page two, which is a number that looks precise and is false — and a false number on a
    * dashboard is worse than an absent one.
    *
    * What this does measure is still the product signal worth having: the ratio of continuations to first pages is how
    * often the first page fails to answer the question, which is a thing to fix in the default sort or the facets
    * rather than in the query. Keyset pagination is cheap at any depth, so there is no cost reading here.
    */
  val SearchPages: String = "search.pages"

  /** Gauge. Live-tail connections currently open.
    *
    * Each one is a repeating query against a read pool of eight, so this is a direct read on how much of the pool the
    * tail is holding. The cap that bounds it is in ferrite's configuration; this is what says how close to it the
    * service is running.
    */
  val TailConnections: String = "tail.connections"

  /** Counter. Rows pushed to live-tail clients. The tail's own throughput, independent of ingest. */
  val TailEvents: String = "tail.events.delivered"

  /** Gauge. Age of the hourly rollup in seconds — how stale the overview page's numbers are.
    *
    * The overview reads a materialized view refreshed on cobalt's schedule. If that job stops, the page keeps serving
    * numbers that are merely old, with no error anywhere: `maintenance.job.duration` says the job stopped running, and
    * this says what that costs the reader.
    */
  val RollupStaleness: String = "rollup.staleness"

  // --- shared: HTTP ------------------------------------------------------------------------------------------------

  /** Micrometer's HTTP server timer name.
    *
    * The enforceable rule of ADR §7.1: exactly one component times each request and it is always Micrometer, so this
    * family has identical names and tags across Play and Vert.x/Tapir, and one dashboard works everywhere. cobalt's
    * Cask admin surface is not timed by anything, so the family has no cobalt series (docs/operations.md §4). Never
    * introduce a framework-native equivalent (`request_total`, `http_requests_total`, …) alongside it.
    */
  val HttpServerRequests: String = "http.server.requests"

  /** Prometheus scrape endpoint, mounted identically by all three services so one scrape config covers the fleet. */
  val MetricsPath: String = "/metrics"

  /** Liveness/readiness endpoint. */
  val HealthPath: String = "/health"

  /** Endpoints excluded from [[HttpServerRequests]].
    *
    * Scrapes and health probes are the highest-frequency requests a service serves and are not user traffic; leaving
    * them in inflates request rate, drags down latency percentiles, and gives the scrape endpoint a timeseries
    * describing itself.
    */
  val UninstrumentedPaths: Set[String] = Set(MetricsPath, HealthPath)

  // --- shared: latency distributions -------------------------------------------------------------------------------

  /** The bucket boundaries every timer and distribution summary in this system publishes.
    *
    * **Why this exists at all.** A Micrometer `Timer` with no distribution configuration reaches Prometheus as three
    * series — `_count`, `_sum` and `_max` — and nothing else. `_sum / _count` is a mean, which for latency is the one
    * statistic that reliably lies: it is dominated by the fast majority and moves barely at all when the slow tail
    * doubles. `_max` is the opposite failure, a single unsmoothed sample. Neither can answer "what does the 99th
    * percentile user see", and `histogram_quantile` cannot be asked without `_bucket` series to ask it of. Until these
    * ladders were installed, every percentile panel in the Grafana dashboard was unwritable.
    *
    * **Why explicit ladders and not `publishPercentileHistogram`.** Micrometer's automatic percentile histogram emits a
    * generated ladder — on the order of 70 buckets for a timer left unbounded — and the count varies with the
    * configured min/max. Bucket count multiplies by every tag combination on the meter, and the resulting cardinality
    * is then a property of a library default rather than of a decision anyone made. A hand-written ladder is a fixed,
    * auditable number: the entries below plus the implicit `+Inf`.
    *
    * **Why not client-side percentiles (`publishPercentiles`).** Those arrive as pre-aggregated `quantile` labels which
    * cannot be summed across replicas — averaging p99s is meaningless — and this system scrapes per replica. Buckets
    * aggregate correctly, which is the whole reason Prometheus prefers them.
    *
    * **Choosing boundaries.** Each ladder brackets the range where a decision changes: dense where the meter normally
    * sits, so the median and p99 land in different buckets, and extended past the point where the operator would act,
    * so a pathological tail is still visible rather than collapsed into `+Inf`. Boundaries are approximate by nature —
    * `histogram_quantile` interpolates within a bucket — so the goal is bracketing, not precision.
    */
  object Buckets:

    /** [[HttpServerRequests]], for wolfram and ferrite — the services that emit it.
      *
      * The widest range here, because it covers a Vert.x endpoint that should answer in single-digit milliseconds and a
      * server-rendered search page that legitimately takes a second. 5ms is below anything worth distinguishing; 10s is
      * past every client timeout in the stack.
      *
      * This is also the ladder that costs the most: it multiplies whatever `uri` cardinality survives
      * [[Telemetry.MaxUriTagValues]], times the distinct status codes. With the handful of route templates the two
      * services actually serve that is a few hundred series each — the cap exists so that stays true after a mistake.
      */
    val HttpServerRequests: Seq[FiniteDuration] =
      Seq(
        5.millis,
        10.millis,
        25.millis,
        50.millis,
        100.millis,
        250.millis,
        500.millis,
        1.second,
        2500.millis,
        5.seconds,
        10.seconds
      )

    /** [[SearchQueryDuration]]. Starts at 10ms — a search that fast was served entirely from cache or matched nothing —
      * and shares the HTTP ladder's ceiling, since a search is what makes an HTTP request slow.
      */
    val SearchQueryDuration: Seq[FiniteDuration] =
      Seq(
        10.millis,
        25.millis,
        50.millis,
        100.millis,
        250.millis,
        500.millis,
        1.second,
        2500.millis,
        5.seconds,
        10.seconds
      )

    /** [[KafkaProduceLatency]]. An order of magnitude faster than HTTP: an in-datacentre `acks=all` produce is a
      * single-digit millisecond operation, so the interesting resolution is at the bottom. The 2.5s ceiling is
      * `delivery.timeout.ms` territory — past it the produce is failing, not slow.
      */
    val KafkaProduceLatency: Seq[FiniteDuration] =
      Seq(
        1.milli,
        2500.micros,
        5.millis,
        10.millis,
        25.millis,
        50.millis,
        100.millis,
        250.millis,
        500.millis,
        1.second,
        2500.millis
      )

    /** [[ConsumeBatchLatency]]. A batch insert of up to a few hundred rows; the 5s ceiling is where the batch is
      * blocking the consumer long enough to threaten `max.poll.interval.ms` and provoke a rebalance.
      */
    val ConsumeBatchLatency: Seq[FiniteDuration] =
      Seq(
        5.millis,
        10.millis,
        25.millis,
        50.millis,
        100.millis,
        250.millis,
        500.millis,
        1.second,
        2500.millis,
        5.seconds
      )

    /** [[MaintenanceDuration]]. Seconds to minutes, not milliseconds: creating a partition is instant, while
      * `REFRESH MATERIALIZED VIEW CONCURRENTLY` scales with the table. The top boundaries are the ones that matter —
      * ADR §12.4 retires the materialized view when the refresh p99 approaches the refresh interval, and that tripwire
      * is only expressible because 5m and 15m are boundaries here.
      */
    val MaintenanceDuration: Seq[FiniteDuration] =
      Seq(100.millis, 500.millis, 1.second, 5.seconds, 15.seconds, 30.seconds, 1.minute, 5.minutes, 15.minutes)

    /** [[ConsumeDecodeDuration]]. Microseconds to low milliseconds: this is CPU over bytes already in memory, and
      * anything above the top boundary means a payload large enough to be its own problem.
      */
    val ConsumeDecodeDuration: Seq[FiniteDuration] =
      Seq(50.micros, 100.micros, 250.micros, 500.micros, 1.milli, 2500.micros, 5.millis, 10.millis, 50.millis)

    /** [[IngestPayloadBytes]] — bytes, not durations. Dense below 64 KiB, where almost every IoT event sits, and
      * extending to 1 MiB because that is `max-event-bytes` and the bucket next to a limit is the interesting one.
      */
    val IngestPayloadBytes: Seq[Double] =
      Seq(256, 1024, 4096, 16384, 65536, 262144, 524288, 1048576)

    /** [[IngestBatchEvents]] — elements per batch document, up to `max-batch-events`. */
    val IngestBatchEvents: Seq[Double] = Seq(1, 2, 5, 10, 25, 50, 100, 256)

    /** [[IngestTimeSkew]] — seconds of clock error, on a log-ish ladder from one second to the 90-day clamp.
      *
      * The top boundaries are the point: the time clamp rejects at 24 h future and 90 d past, so the buckets either
      * side of those are what turn "producers are drifting" into "producers are about to be refused".
      */
    val IngestTimeSkew: Seq[Double] =
      Seq(1, 5, 30, 300, 3600, 86400, 604800, 2592000, 7776000)

    /** [[SearchResults]] — rows per search, bounded by the page limit.
      *
      * **Starts at 1 and not at 0.** Micrometer rejects a non-positive service-level objective, and a summary whose
      * ladder contains 0 throws at *registration* — inside `Future.andThen`, which swallows it. The result was a meter
      * that never appeared, on a code path every test said was running: the unit suite used a `SimpleMeterRegistry`
      * with no filters and passed, and the Prometheus registry silently registered nothing. The empty case is not lost
      * — a search returning no rows records 0, which the `le="1"` bucket counts.
      */
    val SearchResults: Seq[Double] = Seq(1, 5, 10, 25, 50, 100, 250)

    /** [[ConsumeBatchSize]] — a distribution summary, so these are record counts, not durations.
      *
      * Deliberately dense at the low end. The reading this meter exists for is "the consumer is starved, not
      * saturated", which is a *shift* from large batches to batches of one or two; a ladder that started at 50 would
      * show that as a flat line at the bottom bucket.
      */
    val ConsumeBatchSize: Seq[Double] = Seq(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000)

    /** Every timer family and its ladder. [[Telemetry]] installs one `MeterFilter` per entry.
      *
      * A map rather than a filter written per meter so that adding a timer to [[Meters]] and forgetting to give it
      * buckets is visible as an absence from one list, rather than as a panel nobody can write six months later.
      */
    val timers: Map[String, Seq[FiniteDuration]] =
      Map(
        Meters.HttpServerRequests -> HttpServerRequests,
        Meters.SearchQueryDuration -> SearchQueryDuration,
        Meters.KafkaProduceLatency -> KafkaProduceLatency,
        Meters.ConsumeBatchLatency -> ConsumeBatchLatency,
        Meters.MaintenanceDuration -> MaintenanceDuration,
        Meters.ConsumeDecodeDuration -> ConsumeDecodeDuration
      )

    /** Every distribution summary family and its ladder. */
    val summaries: Map[String, Seq[Double]] =
      Map(
        Meters.ConsumeBatchSize -> ConsumeBatchSize,
        Meters.IngestPayloadBytes -> IngestPayloadBytes,
        Meters.IngestBatchEvents -> IngestBatchEvents,
        Meters.IngestTimeSkew -> IngestTimeSkew,
        Meters.SearchResults -> SearchResults
      )
