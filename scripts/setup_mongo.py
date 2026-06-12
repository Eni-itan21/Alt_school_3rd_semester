from __future__ import annotations

import sys

from pymongo import ASCENDING, DESCENDING, MongoClient

from src.config import load_config
from src.utils.logging_config import setup_logging

log = setup_logging("wikipulse.setup_mongo")


def ensure_indexes(uri: str, db_name: str, collection_name: str) -> None:
    client = MongoClient(uri)
    coll = client[db_name][collection_name]

    # 1. Unique key on event_key gives us idempotent upserts and dedup-on-write.
    coll.create_index("event_key", unique=True, name="uniq_event_key")

    # 2. Time-based queries (top pages in last 5 minutes, edits per minute).
    #    Descending matches our typical "recent first" access pattern.
    coll.create_index([("event_time", DESCENDING)], name="ix_event_time")

    # 3. Title-based queries (top edited pages, drill-down by title).
    #    Compound (title, event_time) lets a single index serve both filtering
    #    by page and ordering chronologically.
    coll.create_index(
        [("title", ASCENDING), ("event_time", DESCENDING)],
        name="ix_title_event_time",
    )

    # 4. User activity queries (most active editors, per-user history).
    coll.create_index(
        [("user", ASCENDING), ("event_time", DESCENDING)],
        name="ix_user_event_time",
    )

    # 5. Bot/human filter is used in nearly every aggregation - cheap to index.
    coll.create_index([("is_bot", ASCENDING), ("event_time", DESCENDING)], name="ix_bot_time")

    # 6. Per-wiki segmentation (e.g. "trending pages on enwiki").
    coll.create_index([("wiki", ASCENDING), ("event_time", DESCENDING)], name="ix_wiki_time")

    log.info("Indexes ensured on %s.%s", db_name, collection_name)
    for ix in coll.list_indexes():
        log.info("  - %s", ix["name"])

    client.close()


def main() -> int:
    cfg = load_config()
    ensure_indexes(cfg.mongo_uri, cfg.mongo_db, cfg.mongo_collection)
    return 0


if __name__ == "__main__":
    sys.exit(main())
