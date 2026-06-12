"""Factory functions that pick the right backend based on config."""
from __future__ import annotations

from src.config import Config

from .base import Publisher, Subscriber


def build_publisher(cfg: Config) -> Publisher:
    if cfg.messaging_backend == "pubsub":
        from .pubsub import PubSubPublisher

        return PubSubPublisher(cfg.gcp_project_id, cfg.pubsub_topic_id)
    if cfg.messaging_backend == "local":
        from .local_queue import LocalQueuePublisher

        return LocalQueuePublisher(cfg.local_queue_path)
    raise ValueError(f"Unknown MESSAGING_BACKEND: {cfg.messaging_backend}")


def build_subscriber(cfg: Config) -> Subscriber:
    if cfg.messaging_backend == "pubsub":
        from .pubsub import PubSubSubscriber

        return PubSubSubscriber(
            cfg.gcp_project_id,
            cfg.pubsub_subscription_id,
            flow_control_max_messages=cfg.consumer_flow_control,
        )
    if cfg.messaging_backend == "local":
        from .local_queue import LocalQueueSubscriber

        return LocalQueueSubscriber(cfg.local_queue_path)
    raise ValueError(f"Unknown MESSAGING_BACKEND: {cfg.messaging_backend}")
