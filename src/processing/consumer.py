
from __future__ import annotations

import json
import signal
import sys
import threading
import time

from src.config import Config, load_config
from src.messaging import build_subscriber
from src.processing.mongo_writer import MongoWriter
from src.processing.transformer import transform
from src.utils.logging_config import setup_logging

log = setup_logging("wikipulse.consumer")

STATS_INTERVAL_SEC = 30


class _Counters:
    def __init__(self) -> None:
        self.total = 0
        self.transformed = 0
        self.dropped_bot = 0
        self.invalid = 0
        self.lock = threading.Lock()

    def incr(self, name: str) -> None:
        with self.lock:
            setattr(self, name, getattr(self, name) + 1)

    def snapshot_and_reset(self) -> dict[str, int]:
        with self.lock:
            snap = {
                "total": self.total,
                "transformed": self.transformed,
                "dropped_bot": self.dropped_bot,
                "invalid": self.invalid,
            }
            self.total = self.transformed = self.dropped_bot = self.invalid = 0
            return snap


def _make_handler(writer: MongoWriter, drop_bots: bool, counters: _Counters):
    def handler(payload: bytes, _attributes: dict[str, str]) -> bool:
        counters.incr("total")
        try:
            event = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            counters.incr("invalid")
            return True  
        document = transform(event)
        if document is None:
            counters.incr("invalid")
            return True

        if drop_bots and document["is_bot"]:
            counters.incr("dropped_bot")
            return True

        try:
            writer.write(document)
        except Exception:
            log.exception("Failed to enqueue Mongo write; nacking")
            return False
        counters.incr("transformed")
        return True

    return handler


def _stats_loop(counters: _Counters, stop_event: threading.Event, writer: MongoWriter) -> None:
    while not stop_event.wait(STATS_INTERVAL_SEC):
        writer.flush()
        snap = counters.snapshot_and_reset()
        log.info(
            "Throughput last %ds: total=%d transformed=%d bot_dropped=%d invalid=%d",
            STATS_INTERVAL_SEC,
            snap["total"],
            snap["transformed"],
            snap["dropped_bot"],
            snap["invalid"],
        )


def run(cfg: Config) -> None:
    log.info(
        "Consumer starting backend=%s mongo_db=%s collection=%s drop_bots=%s",
        cfg.messaging_backend,
        cfg.mongo_db,
        cfg.mongo_collection,
        cfg.drop_bot_edits,
    )

    writer = MongoWriter(cfg.mongo_uri, cfg.mongo_db, cfg.mongo_collection)
    subscriber = build_subscriber(cfg)
    counters = _Counters()

    stop_event = threading.Event()
    stats_thread = threading.Thread(
        target=_stats_loop, args=(counters, stop_event, writer), daemon=True
    )
    stats_thread.start()

    def _shutdown(*_args) -> None:
        log.info("Shutdown signal received")
        stop_event.set()
        try:
            subscriber.close()
        except Exception:  # pragma: no cover
            log.exception("Error while closing subscriber")

    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    handler = _make_handler(writer, cfg.drop_bot_edits, counters)
    try:
        subscriber.listen(handler)
    finally:
        log.info("Flushing Mongo writer")
        writer.close()
        # Give the stats thread a moment to finish so logs line up
        time.sleep(0.2)


def main() -> int:
    cfg = load_config()
    try:
        run(cfg)
    except Exception:
        log.exception("Consumer crashed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
