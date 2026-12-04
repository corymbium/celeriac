import json
import logging
import re
from typing import Protocol

from celeriac.events.models import CeleriacEvent

logger = logging.getLogger(__name__)


class EventHandler(Protocol):
    """Interface for Celeriac event handlers."""

    async def handle(self, event: CeleriacEvent) -> None:
        ...


class LoggingEventHandler:
    """Log Celeriac events."""

    def __init__(self, ignored_event_types: set[str] | None = None) -> None:
        self.ignored_event_types = ignored_event_types or set()

    async def handle(self, event: CeleriacEvent) -> None:
        if event.type in self.ignored_event_types:
            return

        logger.info(
            "Celery event: type=%s task=%s task_id=%s worker=%s fields=%s",
            event.type,
            event.task_name,
            event.task_id,
            event.worker,
            event.fields,
        )


class NATSClient(Protocol):
    """Minimal interface required by the NATS event handler."""

    async def publish(self, subject: str, payload: bytes) -> None: ...


class NatsEventHandler:
    """Publish Celeriac events to NATS."""

    def __init__(self, client: NATSClient) -> None:
        self.client = client

    async def handle(self, event: CeleriacEvent) -> None:
        event_type = re.sub(r"[^a-zA-Z0-9_-]", "_", event.type)
        subject = f"celeriac.events.{event_type.replace('-', '.')}"

        payload = json.dumps(
            event.to_dict(),
            separators=(",", ":"),
        ).encode()

        await self.client.publish(subject, payload)
