
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

RELEVANT_TYPES = {"edit", "new"}


def _safe_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _epoch_to_iso(epoch_seconds: Any) -> datetime | None:
    seconds = _safe_int(epoch_seconds)
    if seconds is None:
        return None
    try:
        return datetime.fromtimestamp(seconds, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _parse_meta_dt(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def derive_event_key(event: dict[str, Any]) -> str:
   
    meta_id = (event.get("meta") or {}).get("id")
    if meta_id:
        return f"meta:{meta_id}"
    if event.get("id") is not None and event.get("wiki"):
        return f"wiki:{event['wiki']}:{event['id']}"
    canonical = json.dumps(event, sort_keys=True, default=str).encode("utf-8")
    return "hash:" + hashlib.sha1(canonical).hexdigest()


def is_bot(event: dict[str, Any]) -> bool:
   
    if event.get("bot") is True:
        return True
    user = event.get("user")
    if isinstance(user, str) and user.lower().endswith("bot"):
        return True
    return False


def transform(event: dict[str, Any]) -> dict[str, Any] | None:
    
    if not isinstance(event, dict):
        return None

    event_type = event.get("type")
    if event_type not in RELEVANT_TYPES:
        return None

    meta = event.get("meta") or {}
    length = event.get("length") or {}
    revision = event.get("revision") or {}

    event_time = _epoch_to_iso(event.get("timestamp")) or _parse_meta_dt(meta.get("dt"))
    if event_time is None:
       
        return None

    title = event.get("title")
    if not isinstance(title, str) or not title.strip():
        return None

    old_len = _safe_int(length.get("old")) or 0
    new_len = _safe_int(length.get("new")) or 0

    document = {
        "event_key": derive_event_key(event),
        "event_id": event.get("id"),
        "type": event_type,
        "wiki": event.get("wiki"),
        "domain": meta.get("domain"),
        "title": title,
        "namespace": _safe_int(event.get("namespace")),
        "user": event.get("user"),
        "is_bot": is_bot(event),
        "minor": bool(event.get("minor", False)),
        "comment": event.get("comment"),
        "length": {
            "old": old_len,
            "new": new_len,
            "delta": new_len - old_len,
        },
        "revision": {
            "old": _safe_int(revision.get("old")),
            "new": _safe_int(revision.get("new")),
        },
        "server_url": event.get("server_url"),
        "page_url": meta.get("uri"),
        "event_time": event_time,
        "ingested_at": datetime.now(timezone.utc),
    }
    return document
