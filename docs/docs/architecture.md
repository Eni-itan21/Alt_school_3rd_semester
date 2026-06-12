# WikiPulse Architecture

## End-to-end data flow

```mermaid
flowchart LR
    A["Wikimedia EventStreams<br/>(SSE: stream.wikimedia.org/v2/stream/recentchange)"]
    B["Ingestion Producer<br/>(src/ingestion/producer.py)"]
    C[("Google Cloud Pub/Sub<br/>topic: wiki_project<br/>subscription: wiki_pulse_sub")]
    D["Stream Processing Consumer<br/>(src/processing/consumer.py)"]
    E["Transformer<br/>(clean / dedup / enrich)"]
    F["Bot Filter<br/>(optional)"]
    G[("MongoDB<br/>db: wikipulse, coll: edits")]
    H["Analytics Layer<br/>(src/analytics/queries.py)"]
    I["Dashboards / API / Alerts"]

    A -->|"continuous JSON events"| B
    B -->|"validated raw payload + attributes"| C
    C -->|"pull subscription"| D
    D --> E
    E --> F
    F -->|"bulk upsert (event_key)"| G
    G --> H
    H --> I

    classDef external fill:#dbeafe,stroke:#1d4ed8,color:#1e3a8a;
    classDef storage fill:#dcfce7,stroke:#16a34a,color:#14532d;
    classDef compute fill:#fef3c7,stroke:#d97706,color:#78350f;
    class A,I external;
    class C,G storage;
    class B,D,E,F,H compute;
```

## How the pieces fit together

The pipeline reads a live feed of Wikipedia edits, hands them off to a
cloud queue, processes them in Python, and stores the result in MongoDB
where the analytics layer can ask interesting questions about them. Each
component does one job, which keeps the moving parts simple to reason
about and easy to scale independently.

### A. Ingestion — pulling events from Wikimedia

This is a long-running Python script that holds open a connection to
Wikimedia's public event stream. The connection uses Server-Sent Events
(SSE), which is essentially a "the server keeps talking to me forever"
HTTP pattern. As edits happen anywhere on Wikipedia, the script receives
them as JSON one by one.

I deliberately kept the producer thin. It only does two real jobs: make
sure the message is valid JSON with an `id` and `wiki` field, and push it
into Pub/Sub. Anything more sophisticated (cleaning, deduplication, etc.)
happens later. That decision matters because it means the producer can't
really fall behind — there is barely any work for it to do per message.

One nice touch: each message gets a few attributes attached on the way
out (`wiki`, `type`, `bot`). These ride alongside the payload, so anyone
subscribing later can filter without having to parse the JSON body.

Because the Wikimedia stream occasionally drops connections (network
blips, rolling deployments on their side), the script wraps the connect
call in `tenacity` retries with exponential backoff. If the stream
disconnects, it just reconnects and keeps going.

### B. Messaging — Google Cloud Pub/Sub

Pub/Sub sits between the producer and the consumer as a buffer. The two
sides never talk to each other directly, which means I can restart
either one without losing data. If the consumer goes down for a deploy
or crashes, Pub/Sub holds the messages for up to a week until something
comes back to read them.

I use a pull subscription (`wiki_pulse_sub`) with flow-control set to
200 in-flight messages at a time. That gives me backpressure for free:
if the consumer is slow, Pub/Sub stops shoving more work at it.

A file-backed queue is also wired up as a fallback (`MESSAGING_BACKEND=local`)
so anyone evaluating the project can run it end-to-end without needing
GCP credentials. The rest of the code only depends on a small Publisher /
Subscriber interface, so swapping backends is a config change.

### C. Stream processing — the consumer

The consumer is the busiest part of the pipeline. It pulls events from
Pub/Sub, runs each one through a pure-function `transform()`, and writes
the result into MongoDB.

The transformer is where the messy real-world data gets tidied up. It:

- coerces field types (timestamps to `datetime`, ints stay ints)
- drops events that aren't actually edits (logs, page-moves, etc.)
- adds derived fields like `length.delta` (how much the article grew or
  shrank) and `event_time` (a single canonical timestamp)
- builds an `event_key` we can use to deduplicate, falling back through
  `meta.id` → `(wiki, id)` → content hash so no event slips through
  without one
- flags bots based on Wikimedia's `bot` flag, plus a heuristic that
  catches usernames ending in "bot"

Because `transform()` is a pure function (no I/O, no global state), it's
easy to test in isolation, which is where most of the unit-test coverage
lives.

If the writer hits a transient MongoDB error, the consumer nacks the
message and Pub/Sub redelivers it later. That's the at-least-once
guarantee. Combined with the idempotent upsert in the next layer, it
turns into effectively exactly-once.

### D. Storage — MongoDB

Every event becomes one document. I picked document-per-event over a
grouped/bucketed schema because the queries the analytics layer wants to
run (top pages in the last 5 minutes, most active users, edits per
minute) all want to filter and group ad-hoc. A bucketed schema would
make those queries cheaper at the cost of locking us into one access
pattern.

Deduplication happens at write time, not read time. There's a unique
index on `event_key`, and the writer uses `bulk_write` with
`$setOnInsert`. Duplicates show up as duplicate-key errors, which the
writer counts and ignores. No Redis, no separate dedup table, no
distributed locking — just one index doing the work.

The other indexes are designed around the queries:

- `event_time` desc → "what happened in the last 5 minutes"
- `(title, event_time)` → "show me the history of this page"
- `(user, event_time)` → "what has this user been doing"
- `(is_bot, event_time)` → "humans only" or "bots only"
- `(wiki, event_time)` → "drill into one language"

### E. Analytics — answering the business questions

The aggregation pipelines in `src/analytics/queries.py` are the actual
business value of the system. Five of them ship in this repo:

1. **Top edited pages in the last N minutes** — the trending-articles
   panel. Filters bots out by default.
2. **Top active users** — humans and bots side by side, since both are
   useful signals.
3. **Bot vs human ratio** — what share of edit volume is automated.
4. **Edits per minute** — a time series for spotting spikes and lulls.
5. **Page activity spike detector** — pages that crossed an edit-count
   threshold inside a short window. This is the closest the system gets
   to a real-time "breaking news" signal.

These would feed into a dashboard, an alerting system, or a public API.
The pipeline doesn't ship any of those — that's a problem for the team
that wants to consume the data — but everything they need is sitting in
MongoDB, ready to query.
