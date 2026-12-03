import logging
from typing import Any
from urllib.parse import urlsplit

import httpx

from celeriac.events.models import CeleriacEvent
from celeriac.integrations.webhooks.models import WebhookDefinition
from celeriac.integrations.webhooks.renderer import WebhookTemplateRenderer

logger = logging.getLogger(__name__)

def _validate_webhook_url(url: str) -> None:
    """Validate URL."""
    parsed = urlsplit(url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Webhook URL must be an absolute HTTP(S) URL")

    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Webhook URL must not contain embedded credentials")


class WebhookEventHandler:
    """Deliver normalized events to one configured HTTP endpoint."""

    def __init__(
        self,
        definition: WebhookDefinition,
        client: httpx.AsyncClient,
        environment: dict[str, str],
        renderer: WebhookTemplateRenderer,
    ) -> None:
        self.definition = definition
        self.client = client
        self.environment = environment
        self.renderer = renderer

        # Compile static configuration templates once, not for every event.
        self.renderer.compile(self.definition.vars)
        self.renderer.compile(self.definition.request.model_dump())

    @property
    def max_concurrency(self) -> int:
        return self.definition.max_concurrency

    async def handle(self, event: CeleriacEvent) -> None:
        if self.definition.events and event.type not in self.definition.events:
            return

        variables = self.renderer.render(
            self.definition.vars,
            {"env": self.environment},
        )
        context: dict[str, Any] = {
            "env": self.environment,
            "vars": variables,
            "event": event.to_dict(),
        }
        request = self.renderer.render(
            self.definition.request.model_dump(),
            context,
        )

        _validate_webhook_url(request["url"])

        try:
            response = await self.client.request(
                method=request["method"],
                url=request["url"],
                headers=request["headers"],
                json=request["payload"],
                timeout=self.definition.timeout,
                follow_redirects=False,
            )
            response.raise_for_status()
        except httpx.TimeoutException as exc:
            logger.warning(
                "Webhook timeout: name=%s event=%s error=%s",
                self.definition.name,
                event.type,
                exc,
            )
        except httpx.HTTPStatusError as exc:
            logger.warning(
                "Webhook failed: name=%s event=%s status_code=%d",
                self.definition.name,
                event.type,
                exc.response.status_code,
            )
        except httpx.RequestError as exc:
            logger.warning(
                "Webhook unreachable: name=%s event=%s error=%s",
                self.definition.name,
                event.type,
                exc,
            )
