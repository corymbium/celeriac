from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from celeriac.config import NATSSettings
from celeriac.integrations.nats import create_nats_client


@pytest.fixture
def mock_connect(monkeypatch):
    connect = AsyncMock()
    monkeypatch.setattr("nats.client.connect", connect)
    return connect


class TestCreateNATSClient:
    @pytest.mark.asyncio
    async def test_credentials_file_authentication(self, mock_connect):
        settings = NATSSettings(
            url="nats://example.com:4222",
            credentials_file=Path("/etc/nats/credentials.creds"),
        )

        client = await create_nats_client(settings)

        assert client is mock_connect.return_value
        mock_connect.assert_awaited_once_with(
            "nats://example.com:4222",
            jwt=Path("/etc/nats/credentials.creds"),
        )

    @pytest.mark.asyncio
    async def test_token_authentication(self, mock_connect):
        settings = NATSSettings(
            url="nats://example.com:4222",
            token="secret-token",
        )

        client = await create_nats_client(settings)

        assert client is mock_connect.return_value
        mock_connect.assert_awaited_once_with(
            "nats://example.com:4222",
            token="secret-token",
        )

    @pytest.mark.asyncio
    async def test_username_password_authentication(self, mock_connect):
        settings = NATSSettings(
            url="nats://example.com:4222",
            username="celeriac",
            password="secret",
        )

        client = await create_nats_client(settings)

        assert client is mock_connect.return_value
        mock_connect.assert_awaited_once_with(
            "nats://example.com:4222",
            user="celeriac",
            password="secret",
        )

    @pytest.mark.asyncio
    async def test_without_authentication(self, mock_connect):
        settings = NATSSettings(
            url="nats://example.com:4222",
        )

        client = await create_nats_client(settings)

        assert client is mock_connect.return_value
        mock_connect.assert_awaited_once_with(
            "nats://example.com:4222",
        )

    @pytest.mark.asyncio
    async def test_missing_url_raises_error(self, mock_connect):
        settings = NATSSettings()

        with pytest.raises(
            ValueError,
            match="NATS URL must be configured",
        ):
            await create_nats_client(settings)

        mock_connect.assert_not_awaited()

