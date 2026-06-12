# WikiPulse — Technical Report

## 1. Overview

WikiPulse turns Wikipedia's live edit feed into a structured, queryable
stream of events. Edits flow in from Wikimedia EventStreams, get pushed
through Google Cloud Pub/Sub, are cleaned up by a Python consumer, and
land in MongoDB where the analytics layer can run aggregations against
them. The whole thing is deliberately broken into small pieces — each
component has one job and can be replaced without touching the others.

This report covers the choices I made while building it, the trade-offs
those choices implied, the things that surprised me along the way, and
how I'd scale it up if the volume grew.

## 2. Design decisions

### The producer is intentionally simple

The ingestion script doesn't try to be clever. It opens an SSE
connection to Wikimedia, validates that each event is parseable JSON
with the expected shape, attaches a few helpful Pub/Sub attributes, and
publishes. That's it. No database calls, no transformations, no business
logic.

This was a deliberate choice. The producer is the part of the system
most exposed to network weirdness, and the more it does per message,
the more places it can fail or fall behind. Keeping it boring also
means I can spin up multiple replicas without worrying about
coordination — they'll all publish to the same Pub/Sub topic, and the
deduplication index downstream cleans up any overlap.

### Messaging is pluggable

The codebase doesn't really know what messaging system it's talking to.
There's a `Publisher` and a `Subscriber` protocol, and two
implementations behind them: a Google Cloud Pub/Sub adapter (the
production path) and a file-backed local queue (a fallback for
development without GCP credentials). Switching between them is a
single environment variable.

The protocol abstraction took maybe an hour to design and has paid for
itself many times over. It made local development trivial, made the
unit tests possible without mocking GCP, and would make swapping to
Kafka or Redpanda later a matter of writing one file.

### Deduplication happens at write time

Every transformed document carries an `event_key` — usually Wikimedia's
own `meta.id` UUID, with fallbacks to `(wiki, id)` and finally a
content hash if the upstream metadata is missing. There's a unique
index on `event_key` in MongoDB, and the writer uses
`bulk_write(ordered=False)` with `$setOnInsert`. If a duplicate arrives,
MongoDB rejects it with a duplicate-key error, and the writer counts it
and moves on.

The alternative would be running a `distinct` aggregation at query
time, or maintaining a Redis set of seen IDs. Both are more complex and
both add a network hop on the hot path. The unique-index approach
costs us a tiny bit of bookkeeping and gives us exactly-once semantics
on the data that actually matters: what's stored.

### One document per event

Every edit becomes its own document in the `edits` collection. I
considered a bucketed schema (one document per page-per-day, with edit
counts inside) because some of the analytics queries would be cheaper
to answer that way. I decided against it for three reasons.

First, bucketing forces read-modify-write on the hot path, which makes
exactly-once semantics much harder. Second, it locks the storage layer
into one access pattern; if the analytics team wants to ask a different
question tomorrow, the schema doesn't help. Third, MongoDB is
genuinely good at running `$group` over indexed collections, so the
"queries are too slow" worry mostly didn't materialise.

### Indexes follow the queries

I designed the index list backwards — starting from the actual
aggregation pipelines and working out what each one needed. The result:

- `event_time` (descending) covers any "recent N minutes" filter
- `(title, event_time)` covers per-page history and the trending-pages
  aggregation
- `(user, event_time)` covers per-user activity
- `(is_bot, event_time)` covers the human-only and bot-only filters
- `(wiki, event_time)` covers per-language drill-downs
- `event_key` (unique) is the dedup index, not used by any query

Every aggregation in `src/analytics/queries.py` is served by one of
these without a collection scan.

### Bot filtering is configurable

`DROP_BOT_EDITS` controls whether the consumer stores or drops bot
events. Some teams want the bot data — anti-vandalism reverts are
useful early signals. Others want it dropped to save storage. Making
this a config flag instead of a hard rule means neither team has to
fork the code. And because `is_bot` is computed once and indexed, even
the "store everything" mode can answer "humans only" cheaply.

## 3. Trade-offs

| What I chose | What it cost | What it bought |
|---|---|---|
| Pub/Sub instead of Kafka | A cloud bill, some vendor lock-in | Zero ops, week-long retention, easy IAM |
| Document-per-event | More storage, more index entries | Idempotent writes, schema flexibility |
| Dedup via unique index | Have to handle duplicate-key errors in bulk writes | No external dedup store |
| Synchronous Mongo upsert in the consumer | A few extra ms per message | At-least-once × idempotency = effectively exactly-once |
| Single-process consumer | Throughput ceiling per replica | Pub/Sub fan-out makes scale-out a one-liner |

## 4. Challenges

### The stream drops connections

Wikimedia's EventStreams endpoint is well-engineered but not infallible.
Connections drop for the usual reasons — network blips, edge-server
restarts, the occasional rolling deploy on their side. A naive
implementation that just calls `requests.get()` and iterates will hang
silently the moment the connection dies, with no error and no recovery.

The fix was twofold. First, wrap the connect call in `tenacity` retries
with exponential backoff, capped at 30 seconds and 8 attempts. Second,
set a connect timeout but no read timeout — SSE is supposed to be a
long-poll, and if you set a read timeout, `requests` will raise
`ReadTimeout` every time the stream is quiet for a moment, which kills
the producer for no good reason.

### Bot detection is fuzzy

Wikimedia exposes a `bot` flag, and most of the time it's correct.
But there's a long tail: tool-assisted edits from accounts that aren't
in the bot user group, anti-vandalism scripts, accounts whose names
end in "bot" but never bothered to register as bots. I went with a
two-step rule: trust the upstream flag if it's true, and otherwise
fall back to checking whether the username ends in "bot"
(case-insensitive).

This is a heuristic and it will miscategorise edge cases. The trade-off
is that it's transparent, easy to review, and easy to swap if the
analytics team wants something more sophisticated.

### Two timestamps, only one needed

Each event arrives with both `timestamp` (unix seconds) and `meta.dt`
(ISO-8601 string). They almost always agree, but one or the other can
be missing in malformed events. The transformer prefers `timestamp`
because it's cheaper to parse, falls back to `meta.dt`, and drops the
event if both are absent. An event without a timestamp can't
participate in any time-window query, which is the whole point of the
system, so storing it would be misleading.

## 5. Scalability

There are three independent knobs, each good for at least an order of
magnitude.

**Producer replicas.** Multiple producers can run in parallel without
any coordination. Each one is a full SSE subscriber, so they will
produce some duplicates — but the unique-key index absorbs those at
write time. In practice you'd run two producers in different regions
for redundancy long before you need them for throughput.

**Consumer replicas.** Pub/Sub will fan out a single subscription
across as many consumer instances as you run, and the flow-control
setting (200 in-flight messages per replica) prevents any one of them
from getting buried. Adding replicas raises throughput linearly until
the MongoDB write path saturates — which on a single Mongo instance
happens at low thousands of writes per second.

**Storage.** When the write path saturates, the natural next step is
sharding on `event_time`. Time-based sharding keeps the existing
indexes useful per-shard and opens up a clean cold-storage strategy:
ship older shards off to cheaper storage, or stream them to BigQuery
through Mongo's change streams.

End-to-end latency under normal load is sub-second. Pub/Sub publish
plus pull is typically 50–150 ms, and the Mongo upsert is in the low
tens of ms. That's well inside the budget for an "as it unfolds"
analytics dashboard, which is what this pipeline is built to power.
