
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class WebhookRequest(BaseModel):
    """HTTP request configuration."""

    model_config = ConfigDict(extra="forbid")

    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"] = "POST"
    url: str
    headers: dict[str, str] = Field(default_factory=dict)
    payload: Any | None = None


class WebhookDefinition(BaseModel):
    """User-defined webhook integration."""

    model_config = ConfigDict(extra="forbid")

    name: str
    events: list[str] = Field(default_factory=list)
    vars: dict[str, str] = Field(default_factory=dict)
    request: WebhookRequest
    timeout: float = Field(default=10.0, gt=0)
    max_concurrency: int = Field(default=5, ge=1)

