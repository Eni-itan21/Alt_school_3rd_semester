"""File-backed simulated queue for running the pipeline without GCP credentials.

Messages are appended as JSON lines to a single file. The consumer tails the
file (a la `tail -F`), so producer and consumer can run side by side. Not
suitable for production - it has no fan-out, no acks, and no retention
policy - but it is enough to demo the architecture end-to-end.
"""
from __future__ import annotations

import base64
import json
import os
import time
import uuid
from pathlib import Path
from typing import Callable

from src.utils.logging_config import setup_logging

log = setup_logging(__name__)


class LocalQueuePublisher:
    def __init__(self, path: str) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.touch(exist_ok=True)

    def publish(self, payload: bytes, attributes: dict[str, str] | None = None) -> str:
        envelope = {
            "id": uuid.uuid4().hex,
            "ts": time.time(),
            "attributes": attributes or {},
            "data_b64": base64.b64encode(payload).decode("ascii"),
        }
        with self._path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(envelope) + "\n")
        return envelope["id"]

    def flush(self) -> None:
        # File writes are flushed per-line above; nothing to do.
        return None

    def close(self) -> None:
        return None


class LocalQueueSubscriber:
    """Tails the queue file, decoding each line into bytes + attributes."""

    def __init__(self, path: str, poll_interval: float = 0.5) -> None:
        self._path = Path(path)
        self._poll_interval = poll_interval
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._path.touch(exist_ok=True)

    def listen(self, handler: Callable[[bytes, dict[str, str]], bool]) -> None:
        log.info("Tailing local queue at %s", self._path)
        with self._path.open("r", encoding="utf-8") as fh:
            # Start at end of file so we don't reprocess history on restart
            fh.seek(0, os.SEEK_END)
            while True:
                line = fh.readline()
                if not line:
                    time.sleep(self._poll_interval)
                    continue
                try:
                    envelope = json.loads(line)
                    payload = base64.b64decode(envelope["data_b64"])
                    attributes = envelope.get("attributes", {})
                except (ValueError, KeyError) as exc:
                    log.warning("Skipping malformed queue line: %s", exc)
                    continue
                try:
                    handler(payload, attributes)
                except Exception:  # pragma: no cover - defensive
                    log.exception("Handler raised on local queue message")

    def close(self) -> None:
        return None
