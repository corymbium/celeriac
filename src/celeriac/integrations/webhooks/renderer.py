from collections import defaultdict
from typing import Any

from jinja2 import StrictUndefined, Template
from jinja2.sandbox import SandboxedEnvironment

from celeriac.integrations.webhooks.models import WebhookDefinition


class WebhookEnvironmentError(ValueError):
    """A required webhook environment variable is missing."""


class WebhookEnvironment(dict[str, str]):
    """Environment mapping with descriptive missing-variable errors."""

    def __init__(
        self,
        values: dict[str, str],
        prefix: str,
    ) -> None:
        super().__init__(values)
        self.prefix = prefix

    def __getitem__(self, key: str) -> str:
        try:
            return super().__getitem__(key)
        except KeyError:
            raise WebhookEnvironmentError(
                f"{self.prefix}{key} not found; ensure it is passed"
            ) from None


class WebhookTemplateRenderer:
    """Compile and render webhook configuration templates."""

    def __init__(self, env_prefix: str = "CELERIAC_WEBHOOKS_ENV__") -> None:
        self.env_prefix = env_prefix
        self.environment = SandboxedEnvironment(
            undefined=StrictUndefined,
            autoescape=False,
        )
        self._templates: dict[str, Template] = {}

    def compile(self, value: Any) -> None:
        """Precompile all template strings in a configuration value."""
        if isinstance(value, dict):
            for item in value.values():
                self.compile(item)
        elif isinstance(value, list):
            for item in value:
                self.compile(item)
        elif isinstance(value, str):
            self._get_template(value)

    def _get_template(self, source: str) -> Template:
        template = self._templates.get(source)
        if template is None:
            template = self.environment.from_string(source)
            self._templates[source] = template
        return template

    def render(self, value: Any, context: dict[str, Any]) -> Any:
        if isinstance(value, dict):
            return {
                key: self.render(item, context)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [self.render(item, context) for item in value]
        if isinstance(value, str):
            return self._get_template(value).render(context)
        return value

    def validate(
        self,
        definition: WebhookDefinition,
        environment: dict[str, str],
    ) -> None:
        """Validate all webhook templates before event processing."""

        env = WebhookEnvironment(environment, self.env_prefix)

        # Validate variables, which are independent of event data.
        variables = self.render(
            definition.vars,
            {"env": env},
        )

        # Supply representative event data so event-dependent templates
        # can also be evaluated without waiting for a real Celery event.
        event = {
            "type": "task-succeeded",
            "task_id": "validation-task-id",
            "task_name": "validation.task",
            "worker": "validation-worker",
            "timestamp": 0.0,
            "fields": defaultdict(lambda: "validation-placeholder"),
        }

        context = {
            "env": env,
            "vars": variables,
            "event": event,
        }

        self.render(definition.request.model_dump(), context)

