from __future__ import annotations

import asyncio
import logging
from threading import BoundedSemaphore
from typing import TYPE_CHECKING

from celery import Celery

from celeriac.config import Settings
from celeriac.events.dispatcher import dispatch_events
from celeriac.events.handlers import (
    EventHandler,
    LoggingEventHandler,
    NatsEventHandler,
)
from celeriac.events.listeners import CeleryEventListener
from celeriac.events.models import CeleriacEvent
from celeriac.integrations.celery import list_celery_tasks, load_celery_app

if TYPE_CHECKING:
    import httpx
    from nats.client import Client as NATSClient

logger = logging.getLogger(__name__)


class Agent:
    def __init__(
        self,
        settings: Settings,
        app_path: str,
        name: str = "celeriac",
    ) -> None:
        self.settings = settings
        self.name = name
        self.celery_app: Celery = load_celery_app(app_path)
        self.nats_client: NATSClient | None = None
        self.webhook_client: httpx.AsyncClient | None = None

    @classmethod
    async def create(
        cls,
        app_path: str,
        name: str = "celeriac",
    ) -> Agent:
        settings = Settings()
        instance = cls(settings=settings, app_path=app_path, name=name)

        if settings.nats is not None:
            from celeriac.integrations.nats import create_nats_client

            instance.nats_client = await create_nats_client(settings.nats)

        return instance

    def _create_webhook_handlers(self) -> list[EventHandler]:
        """Load configured webhooks and create their shared HTTP client."""
        directory = self.settings.webhooks_dir
        if directory is None or not directory.is_dir():
            logger.debug("Webhook directory %r does not exist", directory)
            return []

        paths = sorted((*directory.glob("*.yaml"), *directory.glob("*.yml")))
        if not paths:
            logger.debug("No webhook definitions found in %r", directory)
            return []

        try:
            import httpx

            from celeriac.integrations.webhooks import (
                WebhookEventHandler,
                WebhookTemplateRenderer,
                load_environment,
                load_webhook_definitions,
            )
        except ImportError as exc:
            raise RuntimeError(
                "Webhook definitions were found, but webhook dependencies "
                "are not installed. Install Celeriac with: "
                "pip install 'celeriac[webhooks]'"
            ) from exc

        definitions = load_webhook_definitions(directory)
        if not definitions:
            return []

        environment = load_environment(
            self.settings.webhooks_env_prefix,
            self.settings.webhooks_env_file,
        )
        renderer = WebhookTemplateRenderer(
            env_prefix=self.settings.webhooks_env_prefix,
        )
        
        for definition in definitions:
            try:
                renderer.validate(definition, environment)
            except Exception as exc:
                logger.error(
                    "Invalid webhook configuration %r: %s",
                    definition.name,
                    exc,
                )
                raise ValueError(
                    f"Invalid webhook configuration {definition.name!r}: {exc}"
                ) from exc
        
        self.webhook_client = httpx.AsyncClient(
            timeout=10.0,
            follow_redirects=False,
        )

        handlers: list[EventHandler] = [
            WebhookEventHandler(
                definition=definition,
                client=self.webhook_client,
                environment=environment,
                renderer=renderer,
            )
            for definition in definitions
        ]

        for definition in definitions:
            logger.info(
                "Registered webhook: %s (events=%s)",
                definition.name,
                definition.events or "all",
            )

        logger.info("Registered %d webhook handlers", len(handlers))
        return handlers

    async def _close_resources(self) -> None:
        """Close optional clients even if closing another client fails."""
        try:
            if self.webhook_client is not None:
                await self.webhook_client.aclose()
                self.webhook_client = None
        finally:
            if self.nats_client is not None:
                await self.nats_client.close()
                self.nats_client = None

    async def _stop_dispatcher(
        self,
        queue: asyncio.Queue[CeleriacEvent | None],
        dispatcher_task: asyncio.Task[None],
    ) -> None:
        """Drain accepted events and stop workers without hanging on failure."""
        if dispatcher_task.done():
            result = await asyncio.gather(dispatcher_task, return_exceptions=True)
            if isinstance(result[0], BaseException):
                logger.error("Event dispatcher had already stopped: %s", result[0])
            return

        sentinel_task = asyncio.create_task(queue.put(None))
        done, _ = await asyncio.wait(
            {sentinel_task, dispatcher_task},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if dispatcher_task in done:
            sentinel_task.cancel()
            await asyncio.gather(sentinel_task, return_exceptions=True)
        else:
            await sentinel_task

        result = await asyncio.gather(dispatcher_task, return_exceptions=True)
        if isinstance(result[0], BaseException):
            logger.error("Event dispatcher stopped during shutdown: %s", result[0])

    async def run(self) -> None:
        logger.info("Celeriac agent %r started", self.name)

        listener: CeleryEventListener | None = None
        listener_task: asyncio.Task[None] | None = None
        dispatcher_task: asyncio.Task[None] | None = None
        queue = asyncio.Queue[CeleriacEvent | None](
            maxsize=self.settings.event_queue_size
        )

        try:
            handlers: list[EventHandler] = [
                LoggingEventHandler(self.settings.ignored_log_event_types)
            ]
            if self.nats_client is not None:
                handlers.append(NatsEventHandler(self.nats_client))
            handlers.extend(self._create_webhook_handlers())

            queue_slots = BoundedSemaphore(self.settings.event_queue_size)
            loop = asyncio.get_running_loop()

            def enqueue_event(event: CeleriacEvent) -> None:
                # Reserve capacity before scheduling onto the asyncio loop.
                if not queue_slots.acquire(blocking=False):
                    logger.warning("Event queue full; dropping event %s", event.type)
                    return

                def put_event() -> None:
                    try:
                        queue.put_nowait(event)
                    except asyncio.QueueFull:
                        queue_slots.release()
                        logger.warning(
                            "Event queue full; dropping event %s", event.type
                        )

                try:
                    loop.call_soon_threadsafe(put_event)
                except RuntimeError:
                    queue_slots.release()

            listener = CeleryEventListener(self.celery_app, enqueue_event)

            dispatcher_task = asyncio.create_task(
                dispatch_events(
                    queue,
                    handlers,
                    queue_slots,
                    self.settings.handler_queue_size,
                ),
                name="celeriac-event-dispatcher",
            )
            listener_task = asyncio.create_task(
                listener.run(),
                name="celeriac-event-listener",
            )

            tasks = list_celery_tasks(self.celery_app)
            logger.info("Discovered %d Celery tasks", len(tasks))
            logger.debug("Registered tasks: %s", tasks)

            interval = self.settings.heartbeat_log_interval
            while True:
                done, _ = await asyncio.wait(
                    {listener_task, dispatcher_task},
                    timeout=interval or None,
                    return_when=asyncio.FIRST_COMPLETED,
                )

                if dispatcher_task in done:
                    await dispatcher_task
                    raise RuntimeError("Event dispatcher stopped unexpectedly")

                if listener_task in done:
                    await listener_task
                    raise RuntimeError("Celery event listener stopped unexpectedly")

                if interval:
                    logger.debug("Celeriac agent %r is running", self.name)

        except asyncio.CancelledError:
            logger.info("Celeriac agent %r received shutdown signal", self.name)
            raise
        finally:
            if listener is not None:
                listener.stop()

            if listener_task is not None:
                # The listener owns a thread; wait for it before closing the loop
                # or sending the dispatcher sentinel.
                result = await asyncio.gather(
                    listener_task,
                    return_exceptions=True,
                )
                if isinstance(result[0], BaseException):
                    logger.debug("Celery listener stopped with: %s", result[0])

            if dispatcher_task is not None:
                await self._stop_dispatcher(queue, dispatcher_task)

            await self._close_resources()

        logger.info("Celeriac agent %r finished", self.name)
