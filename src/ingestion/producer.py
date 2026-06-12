"""Connects to the Wikimedia EventStreams SSE endpoint and forwards every
recentchange event to the configured messaging backend.

Run with:
    python -m src.ingestion.producer

The producer is intentionally thin: it does just enough work to validate the
event is parseable JSON, then publishes the raw payload. All cleaning,
deduping, and enrichment lives downstream in the consumer, which keeps the
producer fast and simple.
"""
from __future__ import annotations

import json
import signal
import sys
import time
from typing import Iterator

import requests
import sseclient
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from src.config import Config, load_config
from src.messaging import Publisher, build_publisher
from src.utils.logging_config import setup_logging

log = setup_logging("wikipulse.producer")

# How often to log a throughput summary (in seconds)
STATS_INTERVAL_SEC = 30


class _Shutdown:
    def __init__(self) -> None:
        self.requested = False

    def request(self, *_args) -> None:
        log.info("Shutdown signal received")
        self.requested = True


@retry(
    retry=retry_if_exception_type((requests.exceptions.RequestException,)),
    wait=wait_exponential(multiplier=1, min=1, max=30),
    stop=stop_after_attempt(8),
    reraise=True,
)
def _open_stream(url: str) -> Iterator[sseclient.Event]:
    """Open the SSE stream with exponential backoff on transient errors."""
    log.info("Opening Wikimedia stream: %s", url)
    response = requests.get(
        url,
        stream=True,
        headers={"Accept": "text/event-stream", "User-Agent": "WikiPulse/1.0"},
        timeout=(10, None),  # connect timeout 10s, no read timeout (long-poll)
    )
    response.raise_for_status()
    return sseclient.SSEClient(response).events()


def _publish_event(publisher: Publisher, raw: str) -> bool:
    """Validate-parse and publish. Returns True if published."""
    try:
        event = json.loads(raw)
    except ValueError:
        log.warning("Dropping non-JSON event")
        return False

    # Light schema check - we only forward events that look like a recentchange.
    if not isinstance(event, dict) or "id" not in event or "wiki" not in event:
        log.debug("Skipping event missing required fields")
        return False

    attributes = {
        "wiki": str(event.get("wiki", "")),
        "type": str(event.get("type", "")),
        "bot": "true" if event.get("bot") else "false",
    }
    publisher.publish(raw.encode("utf-8"), attributes=attributes)
    return True


def run(cfg: Config) -> None:
    publisher = build_publisher(cfg)
    shutdown = _Shutdown()
    signal.signal(signal.SIGINT, shutdown.request)
    signal.signal(signal.SIGTERM, shutdown.request)

    published = 0
    skipped = 0
    last_stats = time.time()

    log.info(
        "Producer started backend=%s topic_or_path=%s",
        cfg.messaging_backend,
        cfg.pubsub_topic_id if cfg.messaging_backend == "pubsub" else cfg.local_queue_path,
    )

    try:
        while not shutdown.requested:
            try:
                events = _open_stream(cfg.stream_url)
                for event in events:
                    if shutdown.requested:
                        break
                    if not event.data:
                        continue
                    if _publish_event(publisher, event.data):
                        published += 1
                    else:
                        skipped += 1

                    now = time.time()
                    if now - last_stats >= STATS_INTERVAL_SEC:
                        log.info(
                            "Throughput last %ds: published=%d skipped=%d",
                            STATS_INTERVAL_SEC,
                            published,
                            skipped,
                        )
                        published = 0
                        skipped = 0
                        last_stats = now
            except requests.exceptions.RequestException as exc:
                # Stream dropped - reconnect after a short pause.
                log.warning("Stream interrupted (%s); reconnecting in 5s", exc)
                time.sleep(5)
    finally:
        log.info("Flushing publisher and exiting")
        publisher.flush()
        publisher.close()


def main() -> int:
    cfg = load_config()
    try:
        run(cfg)
    except Exception:
        log.exception("Producer crashed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
