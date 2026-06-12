from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


def _get(name: str, default: str | None = None, *, required: bool = False) -> str:
    value = os.getenv(name, default)
    if required and not value:
        raise RuntimeError(f"Missing required env var: {name}")
    return value or ""


def _get_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True)
class Config:
    stream_url: str

  
    messaging_backend: str 

    gcp_project_id: str
    pubsub_topic_id: str
    pubsub_subscription_id: str

    
    local_queue_path: str

    mongo_uri: str
    mongo_db: str
    mongo_collection: str

    drop_bot_edits: bool
    consumer_flow_control: int


def load_config() -> Config:
    return Config(
        stream_url=_get(
            "WIKIMEDIA_STREAM_URL",
            "https://stream.wikimedia.org/v2/stream/recentchange",
        ),
        messaging_backend=_get("MESSAGING_BACKEND", "pubsub").lower(),
        gcp_project_id=_get("GCP_PROJECT_ID", ""),
        pubsub_topic_id=_get("PUBSUB_TOPIC_ID", "wikipulse-edits"),
        pubsub_subscription_id=_get("PUBSUB_SUBSCRIPTION_ID", "wikipulse-edits-sub"),
        local_queue_path=_get("LOCAL_QUEUE_PATH", "./.local_queue/events.jsonl"),
        mongo_uri=_get("MONGO_URI", "mongodb://localhost:27017"),
        mongo_db=_get("MONGO_DB", "wikipulse"),
        mongo_collection=_get("MONGO_COLLECTION", "edits"),
        drop_bot_edits=_get_bool("DROP_BOT_EDITS", False),
        consumer_flow_control=int(_get("CONSUMER_FLOW_CONTROL", "200")),
    )
