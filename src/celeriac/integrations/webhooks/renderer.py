from typing import Any

from jinja2 import StrictUndefined, Template
from jinja2.sandbox import SandboxedEnvironment


class WebhookTemplateRenderer:
    """Compile and render webhook configuration templates."""

    def __init__(self) -> None:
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
