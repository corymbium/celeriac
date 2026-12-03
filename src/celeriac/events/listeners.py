import asyncio
import logging
from collections.abc import Callable
from threading import Event, Lock
from typing import Any

from celery import Celery
from celery.events import EventReceiver

from celeriac.events.models import CeleriacEvent

logger = logging.getLogger(__name__)

EventCallback = Callable[[CeleriacEvent], None]


class CeleryEventListener:
    """Receive Celery events in a dedicated blocking thread."""

    def __init__(
        self,
        celery_app: Celery,
        callback: EventCallback,
    ) -> None:
        self.celery_app = celery_app
        self.callback = callback
        self._stop_requested = Event()
        self._receiver: EventReceiver | None = None
        self._lock = Lock()

    def _handle_event(self, event: dict[str, Any]) -> None:
        """Normalize and forward a raw Celery event."""
        self.callback(CeleriacEvent.from_celery(event))

    def _capture(self) -> None:
        """Run the blocking receiver until shutdown is requested."""
        with self.celery_app.connection() as connection:
            receiver = self.celery_app.events.Receiver(
                connection,
                handlers={"*": self._handle_event},
            )

            with self._lock:
                self._receiver = receiver
                if self._stop_requested.is_set():
                    receiver.should_stop = True

            try:
                logger.info("Starting Celery event listener")
                while not self._stop_requested.is_set():
                    try:
                        # Keep timeout=None to avoid periodically ending and recreating
                        # the consumer context. Kombu checks receiver.should_stop between
                        # drain attempts using its internal safety interval.
                        receiver.capture(
                            limit=None,
                            timeout=None,
                            wakeup=False,
                        )
                    except TimeoutError:
                        continue
            finally:
                with self._lock:
                    self._receiver = None
                logger.info("Celery event listener stopped")


    def stop(self) -> None:
        """Request shutdown of the event receiver."""
        self._stop_requested.set()
        with self._lock:
            if self._receiver is not None:
                self._receiver.should_stop = True

    async def run(self) -> None:
        """Run the blocking receiver without blocking the asyncio event loop."""
        receiver_task = asyncio.create_task(asyncio.to_thread(self._capture))

        try:
            await asyncio.shield(receiver_task)
        except asyncio.CancelledError:
            self.stop()
            try:
                await asyncio.shield(receiver_task)
            except Exception:
                logger.exception("Error while stopping Celery event listener")
            raise
        finally:
            self.stop()
