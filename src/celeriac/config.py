from pathlib import Path
from typing import Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    SecretStr,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict


class NATSSettings(BaseModel):
    """NATS connection settings."""

    model_config = ConfigDict(extra="forbid")

    url: str | None = None
    credentials_file: Path | None = None
    token: SecretStr | None = None
    username: str | None = None
    password: SecretStr | None = None

    @model_validator(mode="after")
    def validate_authentication(self) -> Self:
        if (self.username is None) != (self.password is None):
            raise ValueError(
                "NATS username and password must be configured together"
            )

        auth_methods = (
            self.credentials_file is not None,
            self.token is not None,
            self.username is not None,
        )

        if sum(auth_methods) > 1:
            raise ValueError(
                "Configure only one NATS authentication method: "
                "credentials file, token, or username/password"
            )

        return self


class Settings(BaseSettings):
    """Celeriac application settings."""

    model_config = SettingsConfigDict(
        env_prefix="CELERIAC_",
        env_nested_delimiter="__",
        env_file=".env",
        extra="ignore",
    )

    heartbeat_log_interval: NonNegativeInt = 0
    ignored_log_event_types: set[str] = Field(
        default_factory=lambda: {"worker-heartbeat"}
    )

    event_queue_size: int = Field(default=1000, gt=0)
    handler_queue_size: int = Field(default=1000, gt=0)

    webhooks_dir: Path | None = None
    webhooks_env_prefix: str = "CELERIAC_WEBHOOKS_ENV__"
    webhooks_env_file: Path | None = Path(".env")

    nats: NATSSettings | None = None

