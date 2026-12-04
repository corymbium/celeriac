import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from celeriac.agent import Agent
from celeriac.events.handlers import LoggingEventHandler, NatsEventHandler


@pytest.fixture
def settings() -> SimpleNamespace:
    return SimpleNamespace(
        nats=None,
        webhooks_dir=None,
        webhooks_env_prefix="CELERIAC_WEBHOOKS_ENV__",
        webhooks_env_file=None,
        heartbeat_log_interval=0,
        ignored_log_event_types=set(),
        event_queue_size=1000,
        handler_queue_size=1000,
    )


@pytest.fixture
def agent(settings: SimpleNamespace) -> Agent:
    with patch("celeriac.agent.load_celery_app", return_value=MagicMock()):
        return Agent(settings=settings, app_path="tests.celery_app:app")


class FakeListener:
    def __init__(self, celery_app, callback) -> None:
        self.celery_app = celery_app
        self.callback = callback
        self.started = asyncio.Event()
        self.stopped = asyncio.Event()

    async def run(self) -> None:
        self.started.set()
        await self.stopped.wait()

    def stop(self) -> None:
        self.stopped.set()


class FakeSemaphore:
    def __init__(self, acquired: bool = True) -> None:
        self.acquired = acquired
        self.releases = 0

    def acquire(self, blocking: bool = True) -> bool:
        assert blocking is False
        return self.acquired

    def release(self) -> None:
        self.releases += 1


class QueueFullOnce(asyncio.Queue):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.fail_next = True

    def put_nowait(self, item) -> None:
        if self.fail_next:
            self.fail_next = False
            raise asyncio.QueueFull
        super().put_nowait(item)


async def fake_dispatcher(
    queue: asyncio.Queue,
    handlers: list,
    queue_slots,
    queue_size: int,
) -> None:
    while True:
        event = await queue.get()
        try:
            if event is None:
                return
            queue_slots.release()
        finally:
            queue.task_done()


async def start_agent(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
    semaphore: FakeSemaphore | None = None,
    dispatcher=fake_dispatcher,
) -> tuple[asyncio.Task, FakeListener, FakeSemaphore]:
    semaphore = semaphore or FakeSemaphore()
    listener_holder: list[FakeListener] = []
    listener_created = asyncio.Event()

    def create_listener(celery_app, callback):
        listener = FakeListener(celery_app, callback)
        listener_holder.append(listener)
        listener_created.set()
        return listener

    monkeypatch.setattr("celeriac.agent.CeleryEventListener", create_listener)
    monkeypatch.setattr("celeriac.agent.dispatch_events", dispatcher)
    monkeypatch.setattr("celeriac.agent.list_celery_tasks", lambda _: [])
    monkeypatch.setattr("celeriac.agent.BoundedSemaphore", lambda _: semaphore)

    task = asyncio.create_task(agent.run())
    await asyncio.wait_for(listener_created.wait(), timeout=1)
    listener = listener_holder[0]
    await asyncio.wait_for(listener.started.wait(), timeout=1)
    return task, listener, semaphore


async def cancel_agent(task: asyncio.Task) -> None:
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


# ---------------------------------------------------------------------------
# Initialization and factory
# ---------------------------------------------------------------------------


def test_init(settings: SimpleNamespace) -> None:
    celery_app = MagicMock()
    with patch("celeriac.agent.load_celery_app", return_value=celery_app) as load:
        instance = Agent(settings, "tests.celery_app:app", name="worker-1")

    load.assert_called_once_with("tests.celery_app:app")
    assert instance.settings is settings
    assert instance.name == "worker-1"
    assert instance.celery_app is celery_app
    assert instance.nats_client is None
    assert instance.webhook_client is None


def test_init_default_name(settings: SimpleNamespace) -> None:
    with patch("celeriac.agent.load_celery_app"):
        instance = Agent(settings, "tests.celery_app:app")
    assert instance.name == "celeriac"


@pytest.mark.asyncio
async def test_create_without_nats() -> None:
    config = SimpleNamespace(nats=None)
    with (
        patch("celeriac.agent.Settings", return_value=config),
        patch("celeriac.agent.load_celery_app"),
        patch("celeriac.integrations.nats.create_nats_client") as create_client,
    ):
        instance = await Agent.create("tests.celery_app:app", name="worker-1")

    create_client.assert_not_called()
    assert instance.settings is config
    assert instance.name == "worker-1"
    assert instance.nats_client is None


@pytest.mark.asyncio
async def test_create_with_nats() -> None:
    config = SimpleNamespace(nats=MagicMock())
    client = AsyncMock()
    with (
        patch("celeriac.agent.Settings", return_value=config),
        patch("celeriac.agent.load_celery_app"),
        patch(
            "celeriac.integrations.nats.create_nats_client",
            new_callable=AsyncMock,
            return_value=client,
        ) as create_client,
    ):
        instance = await Agent.create("tests.celery_app:app")

    create_client.assert_awaited_once_with(config.nats)
    assert instance.nats_client is client


@pytest.mark.asyncio
async def test_create_propagates_nats_connection_error() -> None:
    config = SimpleNamespace(nats=MagicMock())
    with (
        patch("celeriac.agent.Settings", return_value=config),
        patch("celeriac.agent.load_celery_app"),
        patch(
            "celeriac.integrations.nats.create_nats_client",
            new_callable=AsyncMock,
            side_effect=ConnectionError("NATS unavailable"),
        ),
        pytest.raises(ConnectionError, match="NATS unavailable"),
    ):
        await Agent.create("tests.celery_app:app")


# ---------------------------------------------------------------------------
# Webhook handler setup
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("directory_kind", ["none", "missing", "empty"])
def test_create_webhook_handlers_without_definitions(
    agent: Agent,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    directory_kind: str,
) -> None:
    if directory_kind == "none":
        agent.settings.webhooks_dir = None
    elif directory_kind == "missing":
        agent.settings.webhooks_dir = tmp_path / "missing"
    else:
        agent.settings.webhooks_dir = tmp_path

    with caplog.at_level(logging.DEBUG):
        assert agent._create_webhook_handlers() == []

    assert agent.webhook_client is None
    if directory_kind == "empty":
        assert "No webhook definitions found" in caplog.text
    else:
        assert "does not exist" in caplog.text


def test_create_webhook_handlers_ignores_non_yaml_files(
    agent: Agent,
    tmp_path: Path,
) -> None:
    agent.settings.webhooks_dir = tmp_path
    (tmp_path / "README.md").touch()
    (tmp_path / "config.json").touch()

    assert agent._create_webhook_handlers() == []
    assert agent.webhook_client is None


def test_create_webhook_handlers_missing_dependencies(
    agent: Agent,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent.settings.webhooks_dir = tmp_path
    (tmp_path / "webhook.yaml").touch()
    original_import = __import__

    def mock_import(name, *args, **kwargs):
        if name == "celeriac.integrations.webhooks":
            raise ImportError("webhook dependencies unavailable")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr("builtins.__import__", mock_import)
    with pytest.raises(RuntimeError, match=r"celeriac\[webhooks\]"):
        agent._create_webhook_handlers()


def test_create_webhook_handlers_without_loaded_definitions(
    agent: Agent,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("httpx")
    from celeriac.integrations import webhooks

    agent.settings.webhooks_dir = tmp_path
    (tmp_path / "webhook.yaml").touch()
    monkeypatch.setattr(webhooks, "load_webhook_definitions", lambda _: [])

    with patch("httpx.AsyncClient") as client_factory:
        assert agent._create_webhook_handlers() == []

    client_factory.assert_not_called()
    assert agent.webhook_client is None


def test_create_webhook_handlers_registers_definitions(
    agent: Agent,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pytest.importorskip("httpx")
    from celeriac.integrations import webhooks

    agent.settings.webhooks_dir = tmp_path
    agent.settings.webhooks_env_file = tmp_path / ".env"
    (tmp_path / "first.yaml").touch()
    (tmp_path / "second.yml").touch()

    definitions = [
        SimpleNamespace(name="first", events=["task.started"]),
        SimpleNamespace(name="second", events=[]),
    ]
    environment = {"TOKEN": "secret"}
    renderer = MagicMock()
    client = MagicMock()
    load_definitions = MagicMock(return_value=definitions)
    monkeypatch.setattr(
        webhooks,
        "load_webhook_definitions",
        load_definitions,
    )
    monkeypatch.setattr(webhooks, "load_environment", MagicMock(return_value=environment))
    monkeypatch.setattr(
        webhooks, "WebhookTemplateRenderer", MagicMock(return_value=renderer)
    )
    handler_factory = MagicMock(side_effect=["handler-1", "handler-2"])
    monkeypatch.setattr(webhooks, "WebhookEventHandler", handler_factory)

    with (
        patch("httpx.AsyncClient", return_value=client) as client_factory,
        caplog.at_level(logging.INFO),
    ):
        handlers = agent._create_webhook_handlers()

    assert handlers == ["handler-1", "handler-2"]
    assert agent.webhook_client is client
    load_definitions.assert_called_once_with(tmp_path)
    webhooks.load_environment.assert_called_once_with(
        agent.settings.webhooks_env_prefix,
        agent.settings.webhooks_env_file,
    )
    webhooks.WebhookTemplateRenderer.assert_called_once_with(
        env_prefix=agent.settings.webhooks_env_prefix
    )
    assert renderer.validate.call_count == 2
    renderer.validate.assert_any_call(definitions[0], environment)
    renderer.validate.assert_any_call(definitions[1], environment)
    client_factory.assert_called_once_with(timeout=10.0, follow_redirects=False)
    assert handler_factory.call_count == 2
    assert "Registered webhook: first" in caplog.text
    assert "Registered webhook: second" in caplog.text
    assert "Registered 2 webhook handlers" in caplog.text
    handler_factory.assert_any_call(
        definition=definitions[0],
        client=client,
        environment=environment,
        renderer=renderer,
    )


def test_create_webhook_handlers_rejects_invalid_definition(
    agent: Agent,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pytest.importorskip("httpx")
    from celeriac.integrations import webhooks

    agent.settings.webhooks_dir = tmp_path
    (tmp_path / "webhook.yaml").touch()
    definition = SimpleNamespace(name="invalid-webhook", events=["task.started"])
    environment = {"TOKEN": "secret"}
    renderer = MagicMock()
    renderer.validate.side_effect = ValueError("Unknown template variable")
    monkeypatch.setattr(webhooks, "load_webhook_definitions", lambda _: [definition])
    monkeypatch.setattr(webhooks, "load_environment", lambda *_: environment)
    monkeypatch.setattr(
        webhooks, "WebhookTemplateRenderer", MagicMock(return_value=renderer)
    )

    with (
        patch("httpx.AsyncClient") as client_factory,
        caplog.at_level(logging.ERROR),
        pytest.raises(
            ValueError, match="Invalid webhook configuration 'invalid-webhook'"
        ) as exc_info,
    ):
        agent._create_webhook_handlers()

    assert isinstance(exc_info.value.__cause__, ValueError)
    assert "Unknown template variable" in str(exc_info.value)
    renderer.validate.assert_called_once_with(definition, environment)
    client_factory.assert_not_called()
    assert agent.webhook_client is None
    assert "Invalid webhook configuration 'invalid-webhook'" in caplog.text


# ---------------------------------------------------------------------------
# Resource cleanup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_close_resources_without_clients(agent: Agent) -> None:
    await agent._close_resources()
    assert agent.webhook_client is None
    assert agent.nats_client is None


@pytest.mark.asyncio
async def test_close_resources_with_clients(agent: Agent) -> None:
    webhook_client = AsyncMock()
    nats_client = AsyncMock()
    agent.webhook_client = webhook_client
    agent.nats_client = nats_client

    await agent._close_resources()

    webhook_client.aclose.assert_awaited_once()
    nats_client.close.assert_awaited_once()
    assert agent.webhook_client is None
    assert agent.nats_client is None


@pytest.mark.asyncio
async def test_close_resources_closes_nats_when_webhook_close_fails(
    agent: Agent,
) -> None:
    webhook_client = AsyncMock()
    webhook_client.aclose.side_effect = RuntimeError("HTTP close failed")
    nats_client = AsyncMock()
    agent.webhook_client = webhook_client
    agent.nats_client = nats_client

    with pytest.raises(RuntimeError, match="HTTP close failed"):
        await agent._close_resources()

    webhook_client.aclose.assert_awaited_once()
    nats_client.close.assert_awaited_once()
    assert agent.webhook_client is webhook_client
    assert agent.nats_client is None


@pytest.mark.asyncio
async def test_close_resources_propagates_nats_close_error(agent: Agent) -> None:
    webhook_client = AsyncMock()
    nats_client = AsyncMock()
    nats_client.close.side_effect = RuntimeError("NATS close failed")
    agent.webhook_client = webhook_client
    agent.nats_client = nats_client

    with pytest.raises(RuntimeError, match="NATS close failed"):
        await agent._close_resources()

    assert agent.webhook_client is None
    assert agent.nats_client is nats_client


# ---------------------------------------------------------------------------
# Dispatcher shutdown
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_dispatcher_drains_queued_events(agent: Agent) -> None:
    queue = asyncio.Queue()
    received = []

    async def dispatcher() -> None:
        while True:
            event = await queue.get()
            try:
                received.append(event)
                if event is None:
                    return
            finally:
                queue.task_done()

    queue.put_nowait("first")
    queue.put_nowait("second")
    task = asyncio.create_task(dispatcher())

    await agent._stop_dispatcher(queue, task)

    assert received == ["first", "second", None]
    assert task.done()


@pytest.mark.asyncio
async def test_stop_dispatcher_waits_for_space_to_enqueue_sentinel(
    agent: Agent,
) -> None:
    queue = asyncio.Queue(maxsize=1)
    queue.put_nowait("existing")

    async def dispatcher() -> None:
        event = await queue.get()
        queue.task_done()
        assert event == "existing"
        assert await queue.get() is None
        queue.task_done()

    task = asyncio.create_task(dispatcher())
    await agent._stop_dispatcher(queue, task)

    assert task.done()
    assert queue.empty()


@pytest.mark.asyncio
async def test_stop_dispatcher_when_already_finished(agent: Agent) -> None:
    queue = asyncio.Queue()

    async def dispatcher() -> None:
        return

    task = asyncio.create_task(dispatcher())
    await task
    await agent._stop_dispatcher(queue, task)

    assert queue.empty()


@pytest.mark.asyncio
async def test_stop_dispatcher_logs_already_failed_task(
    agent: Agent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    queue = asyncio.Queue()

    async def dispatcher() -> None:
        raise RuntimeError("dispatcher failed")

    task = asyncio.create_task(dispatcher())
    with pytest.raises(RuntimeError, match="dispatcher failed"):
        await task

    with caplog.at_level(logging.ERROR):
        await agent._stop_dispatcher(queue, task)

    assert "Event dispatcher had already stopped" in caplog.text
    assert "dispatcher failed" in caplog.text


@pytest.mark.asyncio
async def test_stop_dispatcher_logs_failure_after_sentinel_is_queued(
    agent: Agent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    queue = asyncio.Queue()
    dispatcher_started = asyncio.Event()
    allow_failure = asyncio.Event()

    async def dispatcher() -> None:
        dispatcher_started.set()
        await allow_failure.wait()
        raise RuntimeError("dispatcher failed during shutdown")

    task = asyncio.create_task(dispatcher())
    await dispatcher_started.wait()
    stop_task = asyncio.create_task(agent._stop_dispatcher(queue, task))
    # The queue is empty, so the sentinel can be queued immediately. The
    # dispatcher is still running until the test releases it.
    await asyncio.sleep(0)
    allow_failure.set()

    with caplog.at_level(logging.ERROR):
        await stop_task

    assert task.done()
    assert "Event dispatcher stopped during shutdown" in caplog.text
    assert "dispatcher failed during shutdown" in caplog.text


@pytest.mark.asyncio
async def test_stop_dispatcher_cancels_pending_sentinel_when_task_finishes(
    agent: Agent,
    caplog: pytest.LogCaptureFixture,
) -> None:
    queue = asyncio.Queue(maxsize=1)
    queue.put_nowait("keeps-queue-full")
    dispatcher_started = asyncio.Event()
    fail_dispatcher = asyncio.Event()

    async def dispatcher() -> None:
        dispatcher_started.set()
        await fail_dispatcher.wait()
        raise RuntimeError("dispatcher failed")

    task = asyncio.create_task(dispatcher())
    await dispatcher_started.wait()
    stop_task = asyncio.create_task(agent._stop_dispatcher(queue, task))
    await asyncio.sleep(0)  # Let the sentinel put block on the full queue.
    fail_dispatcher.set()

    with caplog.at_level(logging.ERROR):
        await stop_task

    assert task.done()
    assert "Event dispatcher stopped during shutdown" in caplog.text
    assert "dispatcher failed" in caplog.text
    assert queue.qsize() == 1


# ---------------------------------------------------------------------------
# Event enqueueing from the listener thread
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_enqueue_event_and_release_slot_after_dispatch(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    received = asyncio.Event()
    seen = []

    async def capturing_dispatcher(queue, handlers, queue_slots, queue_size):
        event = await queue.get()
        try:
            seen.append(event)
            queue_slots.release()
            received.set()
        finally:
            queue.task_done()
        # Wait for shutdown sentinel.
        await fake_dispatcher(queue, handlers, queue_slots, queue_size)

    task, listener, semaphore = await start_agent(
        agent, monkeypatch, dispatcher=capturing_dispatcher
    )
    event = MagicMock(type="task.started")

    try:
        listener.callback(event)
        await asyncio.wait_for(received.wait(), timeout=1)
        assert seen == [event]
        assert semaphore.releases == 1
    finally:
        await cancel_agent(task)


@pytest.mark.asyncio
async def test_enqueue_event_drops_when_capacity_is_exhausted(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    task, listener, semaphore = await start_agent(
        agent, monkeypatch, FakeSemaphore(acquired=False)
    )
    event = MagicMock(type="task.started")

    try:
        with caplog.at_level(logging.WARNING):
            listener.callback(event)
        assert "Event queue full; dropping event task.started" in caplog.text
        assert semaphore.releases == 0
    finally:
        await cancel_agent(task)


@pytest.mark.asyncio
async def test_enqueue_event_releases_slot_if_async_queue_is_full(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("celeriac.agent.asyncio.Queue", QueueFullOnce)
    task, listener, semaphore = await start_agent(agent, monkeypatch)
    event = MagicMock(type="task.started")

    try:
        listener.callback(event)
        await asyncio.sleep(0)  # Run the scheduled put_event callback.
        assert semaphore.releases == 1
    finally:
        await cancel_agent(task)


@pytest.mark.asyncio
async def test_enqueue_event_releases_slot_if_loop_is_closed(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    task, listener, semaphore = await start_agent(agent, monkeypatch)
    event = MagicMock(type="task.started")
    loop = asyncio.get_running_loop()

    try:
        with patch.object(
            loop,
            "call_soon_threadsafe",
            side_effect=RuntimeError("Event loop is closed"),
        ):
            listener.callback(event)
        assert semaphore.releases == 1
    finally:
        await cancel_agent(task)


# ---------------------------------------------------------------------------
# Agent lifecycle
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_starts_and_stops(agent: Agent, monkeypatch: pytest.MonkeyPatch) -> None:
    task, listener, _ = await start_agent(agent, monkeypatch)
    await cancel_agent(task)
    assert listener.stopped.is_set()


@pytest.mark.asyncio
async def test_run_cancellation_closes_optional_clients(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    webhook_client = AsyncMock()
    nats_client = AsyncMock()
    agent.webhook_client = webhook_client
    agent.nats_client = nats_client

    task, _, _ = await start_agent(agent, monkeypatch)
    await cancel_agent(task)

    webhook_client.aclose.assert_awaited_once()
    nats_client.close.assert_awaited_once()
    assert agent.webhook_client is None
    assert agent.nats_client is None


@pytest.mark.asyncio
async def test_run_cleans_up_if_webhook_setup_fails(agent: Agent) -> None:
    webhook_client = AsyncMock()
    nats_client = AsyncMock()
    agent.webhook_client = webhook_client
    agent.nats_client = nats_client

    with (
        patch.object(
            agent,
            "_create_webhook_handlers",
            side_effect=RuntimeError("webhook setup failed"),
        ),
        pytest.raises(RuntimeError, match="webhook setup failed"),
    ):
        await agent.run()

    webhook_client.aclose.assert_awaited_once()
    nats_client.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_run_cleans_up_if_task_discovery_fails(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "celeriac.agent.list_celery_tasks",
        MagicMock(side_effect=RuntimeError("task discovery failed")),
    )

    with pytest.raises(RuntimeError, match="task discovery failed"):
        await agent.run()


@pytest.mark.asyncio
async def test_run_raises_if_listener_stops_normally(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class StoppedListener:
        def __init__(self, celery_app, callback) -> None:
            pass

        async def run(self) -> None:
            return

        def stop(self) -> None:
            pass

    monkeypatch.setattr("celeriac.agent.CeleryEventListener", StoppedListener)
    monkeypatch.setattr("celeriac.agent.dispatch_events", fake_dispatcher)
    monkeypatch.setattr("celeriac.agent.list_celery_tasks", lambda _: [])

    with pytest.raises(
        RuntimeError, match="Celery event listener stopped unexpectedly"
    ):
        await agent.run()


@pytest.mark.asyncio
async def test_run_propagates_listener_failure_and_logs_cleanup(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    class FailingListener:
        def __init__(self, celery_app, callback) -> None:
            pass

        async def run(self) -> None:
            raise RuntimeError("listener failed")

        def stop(self) -> None:
            pass

    monkeypatch.setattr("celeriac.agent.CeleryEventListener", FailingListener)
    monkeypatch.setattr("celeriac.agent.dispatch_events", fake_dispatcher)
    monkeypatch.setattr("celeriac.agent.list_celery_tasks", lambda _: [])

    with caplog.at_level(logging.DEBUG):
        with pytest.raises(RuntimeError, match="listener failed"):
            await agent.run()

    assert "Celery listener stopped with: listener failed" in caplog.text


@pytest.mark.asyncio
async def test_run_raises_if_dispatcher_stops_normally(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def stopped_dispatcher(queue, handlers, queue_slots, queue_size):
        return

    monkeypatch.setattr(
        "celeriac.agent.CeleryEventListener",
        lambda app, callback: FakeListener(app, callback),
    )
    monkeypatch.setattr("celeriac.agent.dispatch_events", stopped_dispatcher)
    monkeypatch.setattr("celeriac.agent.list_celery_tasks", lambda _: [])

    with pytest.raises(RuntimeError, match="Event dispatcher stopped unexpectedly"):
        await agent.run()


@pytest.mark.asyncio
async def test_run_propagates_dispatcher_failure(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def failing_dispatcher(queue, handlers, queue_slots, queue_size):
        raise RuntimeError("dispatcher failed")

    monkeypatch.setattr(
        "celeriac.agent.CeleryEventListener",
        lambda app, callback: FakeListener(app, callback),
    )
    monkeypatch.setattr("celeriac.agent.dispatch_events", failing_dispatcher)
    monkeypatch.setattr("celeriac.agent.list_celery_tasks", lambda _: [])

    with caplog.at_level(logging.ERROR):
        with pytest.raises(RuntimeError, match="dispatcher failed"):
            await agent.run()

    assert "Event dispatcher had already stopped" in caplog.text


@pytest.mark.asyncio
async def test_run_logs_heartbeat(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    agent.settings.heartbeat_log_interval = 0.005
    task, _, _ = await start_agent(agent, monkeypatch)

    try:
        with caplog.at_level(logging.DEBUG):
            await asyncio.sleep(0.02)
    finally:
        await cancel_agent(task)

    assert "Celeriac agent 'celeriac' is running" in caplog.text


@pytest.mark.asyncio
async def test_run_passes_queue_sizes_and_registers_handlers(
    agent: Agent,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    agent.settings.event_queue_size = 7
    agent.settings.handler_queue_size = 11
    nats_client = AsyncMock()
    agent.nats_client = nats_client
    captured = {}
    ready = asyncio.Event()

    async def capturing_dispatcher(queue, handlers, queue_slots, queue_size):
        captured["queue_maxsize"] = queue.maxsize
        captured["handler_queue_size"] = queue_size
        captured["handlers"] = handlers
        ready.set()
        await fake_dispatcher(queue, handlers, queue_slots, queue_size)

    task, _, _ = await start_agent(
        agent, monkeypatch, dispatcher=capturing_dispatcher
    )

    try:
        await asyncio.wait_for(ready.wait(), timeout=1)
        assert captured["queue_maxsize"] == 7
        assert captured["handler_queue_size"] == 11
        assert isinstance(captured["handlers"][0], LoggingEventHandler)
        assert any(isinstance(item, NatsEventHandler) for item in captured["handlers"])
        assert captured["handlers"][1].client is nats_client
    finally:
        await cancel_agent(task)
