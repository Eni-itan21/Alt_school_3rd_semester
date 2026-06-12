"""Common interfaces so the rest of the pipeline doesn't care which broker is in use."""
from __future__ import annotations

from typing import Callable, Protocol


class Publisher(Protocol):
    def publish(self, payload: bytes, attributes: dict[str, str] | None = None) -> str:
        """Publish a single message and return a broker-specific message id."""

    def flush(self) -> None:
        """Block until all in-flight messages have been acknowledged by the broker."""

    def close(self) -> None:  # pragma: no cover - cleanup hook
        ...


# A handler returns True if the message was processed successfully (and should be acked).
MessageHandler = Callable[[bytes, dict[str, str]], bool]


class Subscriber(Protocol):
    def listen(self, handler: MessageHandler) -> None:
        """Block forever, dispatching every received message to handler."""

    def close(self) -> None:  # pragma: no cover - cleanup hook
        ...
