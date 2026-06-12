
from __future__ import annotations

import json
import sys
from datetime import datetime

from pymongo import MongoClient

from src.analytics.queries import QUERIES
from src.config import load_config
from src.utils.logging_config import setup_logging

log = setup_logging("wikipulse.analytics")


def _serialize(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Not JSON-serializable: {type(obj)}")


def run_one(coll, name: str) -> None:
    if name not in QUERIES:
        log.error("Unknown query '%s'. Available: %s", name, ", ".join(QUERIES))
        return
    pipeline = QUERIES[name]()
    log.info("---- %s ----", name)
    results = list(coll.aggregate(pipeline))
    print(json.dumps(results, indent=2, default=_serialize))
    print()


def main(argv: list[str]) -> int:
    cfg = load_config()
    client = MongoClient(cfg.mongo_uri)
    coll = client[cfg.mongo_db][cfg.mongo_collection]

    names = argv[1:] or list(QUERIES.keys())
    for name in names:
        run_one(coll, name)

    client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
