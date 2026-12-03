from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class CeleriacEvent:
    """Normalized Celery event."""

    type: str
    task_id: str | None = None
    task_name: str | None = None
    worker: str | None = None
    timestamp: float | None = None
    fields: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_celery(cls, event: dict[str, Any]) -> CeleriacEvent:
        """Create a Celeriac event from a Celery event."""

        # Explicit allowlist: don't forward task arguments,
        # results, exceptions or tracebacks by default.
        allowed_fields = {
            "retries",
            "runtime",
            "queue",
            "pid",
            "root_id",
            "parent_id",
            "exchange",
            "routing_key",
            "requeue",
        }

        return cls(
            type=event.get("type", "unknown"),
            task_id=event.get("uuid"),
            task_name=event.get("name"),
            worker=event.get("hostname"),
            timestamp=event.get("timestamp"),
            fields={
                key: event[key]
                for key in allowed_fields
                if key in event
            },
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize the event."""
        return asdict(self)

