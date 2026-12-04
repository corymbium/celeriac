from dataclasses import FrozenInstanceError

import pytest

from celeriac.events.models import CeleriacEvent


def test_create_event_with_defaults() -> None:
    event = CeleriacEvent(type="task-succeeded")

    assert event.type == "task-succeeded"
    assert event.task_id is None
    assert event.task_name is None
    assert event.worker is None
    assert event.timestamp is None
    assert event.fields == {}


def test_create_event_with_all_fields() -> None:
    fields = {"retries": 2, "runtime": 1.5}

    event = CeleriacEvent(
        type="task-succeeded",
        task_id="task-123",
        task_name="my_task",
        worker="worker-1",
        timestamp=1234567890.5,
        fields=fields,
    )

    assert event.type == "task-succeeded"
    assert event.task_id == "task-123"
    assert event.task_name == "my_task"
    assert event.worker == "worker-1"
    assert event.timestamp == 1234567890.5
    assert event.fields == fields


def test_from_celery_maps_event_fields() -> None:
    celery_event = {
        "type": "task-succeeded",
        "uuid": "task-123",
        "name": "my_task",
        "hostname": "worker-1",
        "timestamp": 1234567890.5,
    }

    event = CeleriacEvent.from_celery(celery_event)

    assert event.type == "task-succeeded"
    assert event.task_id == "task-123"
    assert event.task_name == "my_task"
    assert event.worker == "worker-1"
    assert event.timestamp == 1234567890.5


def test_from_celery_uses_unknown_type_when_missing() -> None:
    event = CeleriacEvent.from_celery({})

    assert event.type == "unknown"


def test_from_celery_preserves_allowed_fields() -> None:
    allowed_fields = {
        "retries": 2,
        "runtime": 1.5,
        "queue": "celeriac",
        "pid": 1234,
        "root_id": "root-123",
        "parent_id": "parent-123",
        "exchange": "celeriac-exchange",
        "routing_key": "celeriac.tasks",
        "requeue": False,
    }

    event = CeleriacEvent.from_celery(
        {
            "type": "task-succeeded",
            **allowed_fields,
        }
    )

    assert event.fields == allowed_fields


def test_from_celery_excludes_unapproved_fields() -> None:
    celery_event = {
        "type": "task-failed",
        "uuid": "task-123",
        "args": ("secret",),
        "kwargs": {"password": "secret"},
        "result": "sensitive result",
        "exception": "RuntimeError",
        "traceback": "sensitive traceback",
        "custom_field": "not allowed",
    }

    event = CeleriacEvent.from_celery(celery_event)

    assert event.fields == {}
    assert "args" not in event.to_dict()
    assert "kwargs" not in event.to_dict()
    assert "result" not in event.to_dict()
    assert "exception" not in event.to_dict()
    assert "traceback" not in event.to_dict()


def test_from_celery_ignores_missing_optional_fields() -> None:
    event = CeleriacEvent.from_celery(
        {
            "type": "task-received",
            "retries": 0,
            "queue": "default",
        }
    )

    assert event.fields == {
        "retries": 0,
        "queue": "default",
    }


def test_to_dict_serializes_event() -> None:
    event = CeleriacEvent(
        type="task-succeeded",
        task_id="task-123",
        task_name="my_task",
        worker="worker-1",
        timestamp=1234567890.5,
        fields={"runtime": 1.5, "retries": 0},
    )

    assert event.to_dict() == {
        "type": "task-succeeded",
        "task_id": "task-123",
        "task_name": "my_task",
        "worker": "worker-1",
        "timestamp": 1234567890.5,
        "fields": {
            "runtime": 1.5,
            "retries": 0,
        },
    }


def test_to_dict_returns_independent_fields_dict() -> None:
    event = CeleriacEvent(
        type="task-succeeded",
        fields={"runtime": 1.5},
    )

    result = event.to_dict()
    result["fields"]["runtime"] = 99

    assert event.fields["runtime"] == 1.5


def test_event_is_frozen() -> None:
    event = CeleriacEvent(type="task-succeeded")

    with pytest.raises(FrozenInstanceError):
        event.type = "task-failed"  # type: ignore[misc]


def test_event_instances_have_independent_default_fields() -> None:
    first = CeleriacEvent(type="task-succeeded")
    second = CeleriacEvent(type="task-failed")

    assert first.fields is not second.fields

