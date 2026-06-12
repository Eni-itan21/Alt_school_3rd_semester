# WikiPulse

Real-time intelligence from global Wikipedia edits. WikiPulse streams the
[Wikimedia EventStreams firehose](https://stream.wikimedia.org/v2/stream/recentchange)
into Google Cloud Pub/Sub, processes the events with a Python consumer,
stores them in MongoDB, and exposes near-real-time analytics.

```
Wikimedia EventStreams  --(SSE)-->  Producer  --(publish)-->  Pub/Sub
                                                                 |
                                                            (pull subs)
                                                                 v
   Analytics  <-- aggregations --  MongoDB  <-- bulk upsert --  Consumer
```

See [docs/architecture.md](docs/architecture.md) for the full diagram and
[docs/technical_report.md](docs/technical_report.md) for design rationale.

## Repo layout

```
wikipulse/
├── docs/                        Architecture + technical report
├── scripts/
│   ├── setup_pubsub.py          Create the Pub/Sub topic + subscription
│   ├── setup_mongo.py           Create the collection + indexes
│   └── run_analytics.py         Run aggregation queries against the DB
├── src/
│   ├── config.py                Loads .env into a typed Config
│   ├── ingestion/producer.py    SSE -> messaging publisher
│   ├── messaging/               Pluggable backends (pubsub | local queue)
│   ├── processing/
│   │   ├── transformer.py       Pure-function event -> document mapping
│   │   ├── mongo_writer.py      Buffered, idempotent upserts
│   │   └── consumer.py          Subscriber that drives transformer + writer
│   ├── analytics/queries.py     Aggregation pipelines
│   └── utils/logging_config.py  Shared logger setup
├── tests/test_transformer.py
├── docker-compose.yml           Starts a local MongoDB
├── requirements.txt
├── .env.example
└── README.md
```

## Prerequisites

- Python 3.10+
- MongoDB 6+ (local install, or `docker compose up -d mongo`)
- For Pub/Sub mode: a GCP project, the Pub/Sub API enabled, and a service
  account JSON with `roles/pubsub.publisher` and `roles/pubsub.subscriber`.

## Setup

```bash
# 1. clone, then
python -m venv .venv && source .venv/bin/activate    # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 2. copy the env template and fill in values
cp .env.example .env
$EDITOR .env

# 3. start Mongo (docker is easiest)
docker compose up -d mongo

# 4. create indexes
python -m scripts.setup_mongo
```

If you're using Pub/Sub:

```bash
# 5a. create topic + subscription (idempotent)
python -m scripts.setup_pubsub
```

If you want to run **without** GCP credentials, set
`MESSAGING_BACKEND=local` in `.env` and skip step 5a.

## Run the pipeline

Open three terminals.

```bash
# Terminal 1 - Producer (Wikimedia -> messaging)
python -m src.ingestion.producer

# Terminal 2 - Consumer (messaging -> MongoDB)
python -m src.processing.consumer

# Terminal 3 - Analytics (after a minute or two of warm-up)
python -m scripts.run_analytics
```

You'll see the producer logging throughput every 30 s, the consumer
logging bulk-write counts, and the analytics script printing JSON results
for each query.

## Analytics

Five aggregation pipelines ship in `src/analytics/queries.py`:

| Query | What it answers |
|---|---|
| `top_pages_in_window` | Which articles are getting the most human edits in the last N minutes? |
| `top_users_in_window` | Who is editing the most right now (humans + bots)? |
| `bot_vs_human_ratio` | What share of recent edit volume is bot-driven? |
| `edits_per_minute` | Per-minute time series for spike detection. |
| `page_activity_spike` | Pages with >= K edits in N minutes - the "breaking news" signal. |

Run them all with `python -m scripts.run_analytics`, or one at a time:

```bash
python -m scripts.run_analytics top_pages_in_window
python -m scripts.run_analytics bot_vs_human_ratio edits_per_minute
```

## Configuration

Every knob lives in `.env` (see `.env.example`). Highlights:

- `MESSAGING_BACKEND` - `pubsub` or `local`
- `DROP_BOT_EDITS` - drop bot edits before storage when `true`
- `CONSUMER_FLOW_CONTROL` - max in-flight messages per consumer replica

## Tests

```bash
python -m pytest -q
```

The transformer is the only piece with hard correctness requirements
(deduplication keying, time parsing, schema mapping), and it's pure - so
that's where the unit tests focus.

## Scaling

- **Producer**: run multiple replicas; duplicates are absorbed by the
  unique `event_key` index.
- **Consumer**: run multiple replicas of the same subscription; Pub/Sub
  fans out automatically.
- **MongoDB**: shard on `event_time` when single-replica writes saturate.

## License

MIT.
