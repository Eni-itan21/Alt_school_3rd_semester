from __future__ import annotations

import sys

from google.api_core import exceptions as gcp_exceptions
from google.cloud import pubsub_v1

from src.config import load_config
from src.utils.logging_config import setup_logging

log = setup_logging("wikipulse.setup_pubsub")


def main() -> int:
    cfg = load_config()
    if cfg.messaging_backend != "pubsub":
        log.warning("MESSAGING_BACKEND=%s; nothing to do.", cfg.messaging_backend)
        return 0
    if not cfg.gcp_project_id:
        log.error("GCP_PROJECT_ID is not set")
        return 2

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()

    topic_path = publisher.topic_path(cfg.gcp_project_id, cfg.pubsub_topic_id)
    sub_path = subscriber.subscription_path(cfg.gcp_project_id, cfg.pubsub_subscription_id)

    try:
        publisher.create_topic(request={"name": topic_path})
        log.info("Created topic %s", topic_path)
    except gcp_exceptions.AlreadyExists:
        log.info("Topic already exists: %s", topic_path)

    try:
        subscriber.create_subscription(
            request={
                "name": sub_path,
                "topic": topic_path,
                "ack_deadline_seconds": 60,
                "message_retention_duration": {"seconds": 7 * 24 * 60 * 60},
            }
        )
        log.info("Created subscription %s", sub_path)
    except gcp_exceptions.AlreadyExists:
        log.info("Subscription already exists: %s", sub_path)

    subscriber.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
