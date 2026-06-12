"""Google Cloud Pub/Sub Publisher and Subscriber adapters."""
from __future__ import annotations

from concurrent.futures import TimeoutError as FuturesTimeoutError
from typing import Callable

from google.api_core import exceptions as gcp_exceptions
from google.cloud import pubsub_v1

from src.utils.logging_config import setup_logging

log = setup_logging(__name__)


class PubSubPublisher:
    def __init__(self, project_id: str, topic_id: str) -> None:
        if not project_id:
            raise RuntimeError("GCP_PROJECT_ID is required for Pub/Sub")
        self._client = pubsub_v1.PublisherClient()
        self._topic_path = self._client.topic_path(project_id, topic_id)
        self._futures: list = []

    def publish(self, payload: bytes, attributes: dict[str, str] | None = None) -> str:
        attrs = attributes or {}
        future = self._client.publish(self._topic_path, data=payload, **attrs)
        self._futures.append(future)
        # Drain finished futures occasionally to avoid unbounded growth
        if len(self._futures) > 1000:
            self._drain(timeout=30)
        return f"pubsub:{self._topic_path}"

    def _drain(self, timeout: float | None = None) -> None:
        for fut in self._futures:
            try:
                fut.result(timeout=timeout)
            except FuturesTimeoutError:
                log.warning("Pub/Sub publish future timed out; will be retried by client")
            except gcp_exceptions.GoogleAPICallError as exc:
                log.error("Pub/Sub publish failed: %s", exc)
        self._futures.clear()

    def flush(self) -> None:
        self._drain(timeout=60)

    def close(self) -> None:
        self.flush()


class PubSubSubscriber:
    def __init__(
        self,
        project_id: str,
        subscription_id: str,
        flow_control_max_messages: int = 200,
    ) -> None:
        if not project_id:
            raise RuntimeError("GCP_PROJECT_ID is required for Pub/Sub")
        self._client = pubsub_v1.SubscriberClient()
        self._sub_path = self._client.subscription_path(project_id, subscription_id)
        self._flow_control = pubsub_v1.types.FlowControl(
            max_messages=flow_control_max_messages
        )
        self._streaming_future = None

    def listen(self, handler: Callable[[bytes, dict[str, str]], bool]) -> None:
        def _on_message(message: pubsub_v1.subscriber.message.Message) -> None:
            try:
                ok = handler(message.data, dict(message.attributes))
            except Exception:  # pragma: no cover - defensive
                log.exception("Handler raised; nacking message")
                message.nack()
                return
            if ok:
                message.ack()
            else:
                message.nack()

        log.info("Subscribing to %s", self._sub_path)
        self._streaming_future = self._client.subscribe(
            self._sub_path,
            callback=_on_message,
            flow_control=self._flow_control,
        )
        try:
            self._streaming_future.result()
        except KeyboardInterrupt:
            log.info("KeyboardInterrupt - shutting down subscriber")
            self._streaming_future.cancel()
            self._streaming_future.result()

    def close(self) -> None:
        if self._streaming_future is not None:
            self._streaming_future.cancel()
        self._client.close()
