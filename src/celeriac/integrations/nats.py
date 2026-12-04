from pathlib import Path
from typing import TYPE_CHECKING

from celeriac.config import NATSSettings

if TYPE_CHECKING:
    from nats.client import Client as NATSClient


async def create_nats_client(settings: NATSSettings) -> NATSClient:
    """Create and connect an authenticated NATS client."""
    from nats.client import connect

    if settings.url is None:
        raise ValueError("NATS URL must be configured")

    if settings.credentials_file is not None:
        return await connect(
            settings.url,
            jwt=Path(settings.credentials_file),
        )

    if settings.token is not None:
        return await connect(
            settings.url,
            token=settings.token.get_secret_value(),
        )

    if settings.username is not None and settings.password is not None:
        return await connect(
            settings.url,
            user=settings.username,
            password=settings.password.get_secret_value(),
        )

    return await connect(settings.url)

