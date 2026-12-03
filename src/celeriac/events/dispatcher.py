import asyncio
import logging
from threading import BoundedSemaphore

from celeriac.events.handlers import EventHandler
from celeriac.events.models import CeleriacEvent

logger = logging.getLogger(__name__)

EventQueue = asyncio.Queue[CeleriacEvent | None]
DEFAULT_HANDLER_QUEUE_SIZE = 1000


async def _run_handler(
    handler: EventHandler,
    queue: EventQueue,
) -> None:
    """Process events for one handler until its stop sentinel arrives."""
    while True:
        event = await queue.get()
        try:
            if event is None:
                return

            try:
                await handler.handle(event)
            except Exception:
                logger.exception(
                    "Handler %r failed processing event %s",
                    handler,
                    event.type,
                )
        finally:
            queue.task_done()


async def dispatch_events(
    queue: EventQueue,
    handlers: list[EventHandler],
    queue_slots: BoundedSemaphore,
    queue_size: int = DEFAULT_HANDLER_QUEUE_SIZE,
) -> None:
    """Fan out events to independent, bounded handler queues."""
    handler_queues: list[tuple[EventHandler, EventQueue, int]] = []

    for handler in handlers:
        concurrency = getattr(handler, "max_concurrency", 1)
        if not isinstance(concurrency, int) or isinstance(concurrency, bool) or concurrency < 1:
            raise ValueError(
                f"Invalid concurrency for handler {handler!r}: {concurrency}"
            )

        handler_queues.append((handler, asyncio.Queue(maxsize=queue_size), concurrency))

    async with asyncio.TaskGroup() as group:
        for handler, handler_queue, concurrency in handler_queues:
            for index in range(concurrency):
                group.create_task(
                    _run_handler(handler, handler_queue),
                    name=f"celeriac-handler-{type(handler).__name__}-{index}",
                )

        while True:
            event = await queue.get()
            try:
                if event is None:
                    break

                # Release the thread-to-asyncio handoff reservation.
                queue_slots.release()

                for handler, handler_queue, _ in handler_queues:
                    try:
                        handler_queue.put_nowait(event)
                    except asyncio.QueueFull:
                        logger.warning(
                            "Handler queue full (capacity=%d); dropping event %s for %r",
                            queue_size,
                            event.type,
                            handler,
                        )
            finally:
                queue.task_done()

        # All accepted input events have been fanned out. Let each worker finish
        # its queue before placing one sentinel per worker.
        for _, handler_queue, concurrency in handler_queues:
            for _ in range(concurrency):
                await handler_queue.put(None)
