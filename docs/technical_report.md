# WikiPulse - Technical Report

## 1. Overview

WikiPulse is a real-time pipeline that ingests Wikipedia edit events from
Wikimedia EventStreams, processes them in flight, stores them in MongoDB,
and exposes near-real-time analytics. The brief asked for a modular system
that separates ingestion, messaging, processing, and storage; this
implementation follows that boundary literally - each concern lives in its
own Python package so it can be deployed, scaled, and replaced
independently.

## 2. Design decisions

**Producer is intentionally dumb.** The ingestion script does only what it
must do: open the SSE stream, parse JSON, attach a few message attributes,
and publish. All cleaning, deduplication, and enrichment happens
*downstream*. This keeps the producer fast (no DB round-trips on the
hot path), cheap to run, and trivial to fan-out: any number of producer
replicas can publish to the same Pub/Sub topic without coordination.

**Messaging is pluggable.** The `src/messaging` package defines `Publisher`
and `Subscriber` protocols and ships two implementations: Google Cloud
Pub/Sub (the brief's preferred option) and a local file-backed queue for
development without cloud credentials. The rest of the codebase only depends
on the protocol, so the choice is a one-line config change
(`MESSAGING_BACKEND=pubsub|local`).

**Deduplication on write, not on read.** Each transformed document is
keyed by `event_key`, derived from Wikimedia's `meta.id` UUID with
fallbacks to `(wiki, id)` and finally a content hash. A unique index on
`event_key` plus `bulk_write(ordered=False)` with `$setOnInsert` means
duplicates - whether from at-least-once delivery, retries, or producer
restarts - become harmless duplicate-key errors that we count and ignore.
This is much cheaper than maintaining a Redis set or running a
`distinct` aggregation at query time.

**Document-per-event schema.** The brief's analytics workloads (top pages,
top users, edits-per-minute, bot ratio) are all aggregations over many
events filtered by time, title, or user. A grouped/bucketed schema (e.g.
one document per page-per-day) would make the trending queries cheap but
would force read-modify-write on the hot path, kill schema flexibility, and
complicate exactly-once semantics. Storing each event as its own document
keeps writes idempotent and lets `$group` do the work at read time, which
MongoDB does well when the right indexes exist.

**Indexes are designed around the queries.** Every query in
`src/analytics/queries.py` is matched by a compound index whose left-most
field equals the most-selective predicate:
- `event_time` desc -> recent-window scans
- `(title, event_time)` -> per-page history & top-pages aggregation
- `(user, event_time)` -> per-user activity
- `(is_bot, event_time)` -> bot vs. human filter
- `(wiki, event_time)` -> per-language drill-down

**Bot filter is configurable, not hard-coded.** Some teams want bot edits
included for monitoring (anti-vandalism bots are useful signals); others
want them dropped before storage to save cost. `DROP_BOT_EDITS=true|false`
controls this without code changes. Even when stored, the `is_bot` flag is
computed once and indexed, so any query can filter cheaply.

## 3. Trade-offs

| Decision | What we gave up | What we gained |
|---|---|---|
| Pub/Sub instead of Kafka | One more cloud bill; vendor lock-in | Zero ops, retained messages, easy IAM |
| Document-per-event | Larger storage footprint, more index entries | Idempotent writes, schema flexibility |
| Dedup on write (unique index) | Bulk-write errors must be parsed for dup-key codes | No external dedup store, exactly-once at rest |
| Sync upserts in consumer | Slightly higher per-message latency than fire-and-forget | At-least-once -> effectively exactly-once via idempotency |
| Single-process consumer | Throughput ceiling per replica | Trivial to scale horizontally - just add replicas, Pub/Sub fans out |

## 4. Challenges encountered

**Stream reliability.** Wikimedia's EventStreams endpoint occasionally drops
the connection, and `requests` plus naive iteration will hang forever on
silent disconnects. The producer wraps the stream in `tenacity` retries with
exponential backoff and uses an explicit connect timeout while leaving the
read timeout open (long-poll). On disconnect it sleeps 5 s and reconnects.

**Bot detection isn't binary.** Wikimedia sets `bot=true` for accounts in
the bot user group, but many tool-assisted accounts have names ending in
"bot" without the flag, and some legitimate users have "bot" in their name
(rare). The `is_bot` helper trusts the upstream flag and falls back to a
suffix heuristic; the choice is documented and easy to swap.

**Time semantics.** Each event arrives with both `timestamp` (unix seconds)
and `meta.dt` (ISO-8601). The transformer prefers `timestamp` (more
machine-friendly) and falls back to `meta.dt`, dropping events that have
neither - those can't participate in any time-window query and storing them
would be misleading.

## 5. Scalability

Three knobs cover an order of magnitude of growth each:

1. **Horizontal producer scale.** Multiple producer replicas can run
   independently because Pub/Sub doesn't care who publishes. They will
   produce some duplicates (each is a full subscriber to EventStreams),
   which the dedup index absorbs.

2. **Horizontal consumer scale.** Pub/Sub will fan out the same
   subscription across as many consumer replicas as we run. Flow control
   (`max_messages=200` per replica) prevents any single replica from
   getting overwhelmed; raising replica count linearly raises throughput
   until the MongoDB write path saturates.

3. **Storage scale.** The collection is a natural candidate for sharding on
   `event_time` if volume justifies it, with the existing indexes serving
   per-shard queries. Time-based partitioning also enables cold storage:
   roll older shards onto cheaper disks or off to BigQuery via change
   streams.

Latency is dominated by Pub/Sub publish + subscribe round-trip
(typically 50-150 ms) plus a single Mongo upsert (low double-digit ms).
End-to-end "edit happens -> edit visible in Mongo" is comfortably
sub-second under normal load, which is what the analytics layer needs to
power "as it unfolds" dashboards.
