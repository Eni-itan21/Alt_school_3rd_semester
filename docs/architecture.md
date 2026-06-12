# WikiPulse Architecture

## End-to-end data flow

```mermaid
flowchart LR
    A["Wikimedia EventStreams<br/>(SSE: stream.wikimedia.org/v2/stream/recentchange)"]
    B["Ingestion Producer<br/>(src/ingestion/producer.py)"]
    C[("Google Cloud Pub/Sub<br/>topic: wikipulse-edits")]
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

## Components in plain English

**A. Ingestion (Producer).** A long-running Python process opens an HTTP
Server-Sent-Events connection to `stream.wikimedia.org/v2/stream/recentchange`
and forwards every event to the messaging layer. It does the bare minimum of
validation (parses JSON, checks for the `id`/`wiki` fields) and attaches a few
useful Pub/Sub message attributes (`wiki`, `type`, `bot`) so downstream
filters can subscribe selectively without touching the payload. It uses
`tenacity` for exponential-backoff reconnects so a flaky network or a
Wikimedia rolling restart doesn't kill the pipeline.

**B. Messaging (Pub/Sub).** Google Cloud Pub/Sub gives us a durable, fan-out
buffer between producer and consumer. The two are completely decoupled - the
consumer can be down for a deploy and Pub/Sub will retain messages for up to
a week. A pull subscription with flow-control caps the in-flight count at
200 messages so we get backpressure for free. A simulated, file-backed queue
is included as an alternative backend so the pipeline can be demonstrated
end-to-end without GCP credentials (controlled by `MESSAGING_BACKEND`).

**C. Stream processing (Consumer).** A single-process consumer pulls events,
runs them through the pure-function `transform()` (schema standardisation,
type coercion, derived fields like `length.delta` and `event_time`, and a
stable `event_key` for deduplication), optionally drops bot edits, and writes
to MongoDB. The handler returns ack/nack so transient failures retry
automatically.

**D. Storage (MongoDB).** Every event is one document. The collection has a
unique index on `event_key`, so the consumer's bulk upserts collapse
duplicate deliveries to no-ops - that's our deduplication strategy. Compound
indexes on `(title, event_time)`, `(user, event_time)`, and `(is_bot,
event_time)` keep the analytics queries on indexes regardless of the access
pattern.

**E. Analytics.** Aggregation pipelines in `src/analytics/queries.py`
implement the metrics the brief calls out: trending pages, most-active
users, bot-vs-human ratio, edits-per-minute time series, and a "page
activity spike" detector that surfaces likely breaking-news signals.
