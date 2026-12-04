import os
from pathlib import Path

import yaml
from dotenv import dotenv_values
from pydantic import ValidationError

from celeriac.integrations.webhooks.models import WebhookDefinition


def load_environment(
    webhooks_env_prefix: str,
    webhooks_env_file: Path | None = None,
) -> dict[str, str]:
    """Load environment variables available to webhook templates."""

    values: dict[str, str] = {}

    if webhooks_env_file is not None and webhooks_env_file.is_file():
        values.update({
            key: value
            for key, value in dotenv_values(webhooks_env_file).items()
            if value is not None
        })

    # Actual process environment takes precedence over the env file.
    values.update(os.environ)

    return {
        key.removeprefix(webhooks_env_prefix): value
        for key, value in values.items()
        if key.startswith(webhooks_env_prefix)
    }


def load_webhook_definitions(directory: Path) -> list[WebhookDefinition]:
    """Load and validate YAML webhook definitions from a directory."""
    if not directory.is_dir():
        raise FileNotFoundError(f"Webhook directory does not exist: {directory}")

    definitions: list[WebhookDefinition] = []
    names: set[str] = set()
    paths = sorted((*directory.glob("*.yaml"), *directory.glob("*.yml")))

    for path in paths:
        try:
            data = yaml.safe_load(path.read_text(encoding="utf-8"))
            definition = WebhookDefinition.model_validate(data)
        except (OSError, yaml.YAMLError, ValidationError, TypeError) as exc:
            raise ValueError(
                f"Failed to load webhook definition {path}: {exc}"
            ) from exc

        if definition.name in names:
            raise ValueError(f"Duplicate webhook definition name: {definition.name}")

        names.add(definition.name)
        definitions.append(definition)

    return definitions
