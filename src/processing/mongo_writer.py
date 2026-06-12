from __future__ import annotations

import threading
from typing import Iterable

from pymongo import MongoClient, UpdateOne
from pymongo.errors import BulkWriteError, PyMongoError

from src.utils.logging_config import setup_logging

log = setup_logging(__name__)


class MongoWriter:
    def __init__(
        self,
        uri: str,
        db_name: str,
        collection_name: str,
        flush_threshold: int = 100,
    ) -> None:
        self._client = MongoClient(uri)
        self._collection = self._client[db_name][collection_name]
        self._buffer: list[UpdateOne] = []
        self._flush_threshold = flush_threshold
        self._lock = threading.Lock()

    def write(self, document: dict) -> None:
        op = UpdateOne(
            {"event_key": document["event_key"]},
            {"$setOnInsert": document},
            upsert=True,
        )
        with self._lock:
            self._buffer.append(op)
            if len(self._buffer) >= self._flush_threshold:
                self._flush_locked()

    def write_many(self, documents: Iterable[dict]) -> None:
        for doc in documents:
            self.write(doc)

    def flush(self) -> None:
        with self._lock:
            self._flush_locked()

    def _flush_locked(self) -> None:
        if not self._buffer:
            return
        ops, self._buffer = self._buffer, []
        try:
            result = self._collection.bulk_write(ops, ordered=False)
            log.info(
                "Mongo bulk_write upserts=%d matched=%d",
                result.upserted_count,
                result.matched_count,
            )
        except BulkWriteError as exc:
            
            n_dup = sum(
                1 for err in exc.details.get("writeErrors", []) if err.get("code") == 11000
            )
            other = exc.details.get("writeErrors", [])
            other = [e for e in other if e.get("code") != 11000]
            log.info("Mongo bulk_write: %d duplicates absorbed", n_dup)
            if other:
                log.error("Non-duplicate bulk write errors: %s", other)
        except PyMongoError:
            log.exception("MongoDB bulk_write failed; dropping batch")

    def close(self) -> None:
        self.flush()
        self._client.close()
