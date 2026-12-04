from pathlib import Path

import pytest
from pydantic import ValidationError

from celeriac.config import NATSSettings, Settings


class TestNATSSettings:
    def test_defaults(self):
        settings = NATSSettings()

        assert settings.url is None
        assert settings.credentials_file is None
        assert settings.token is None
        assert settings.username is None
        assert settings.password is None

    def test_custom_url(self):
        settings = NATSSettings(url="nats://example.com:4222")

        assert settings.url == "nats://example.com:4222"

    def test_credentials_file(self):
        path = Path("/etc/nats/credentials.creds")

        settings = NATSSettings(credentials_file=path)

        assert settings.credentials_file == path

    def test_token_authentication(self):
        settings = NATSSettings(token="secret-token")

        assert settings.token is not None
        assert settings.token.get_secret_value() == "secret-token"

    def test_username_password_authentication(self):
        settings = NATSSettings(
            username="celeriac",
            password="secret",
        )

        assert settings.username == "celeriac"
        assert settings.password is not None
        assert settings.password.get_secret_value() == "secret"

    @pytest.mark.parametrize(
        ("username", "password"),
        [
            ("celeriac", None),
            (None, "secret"),
        ],
    )
    def test_username_password_must_be_configured_together(
        self,
        username,
        password,
    ):
        with pytest.raises(
            ValidationError,
            match="must be configured together",
        ):
            NATSSettings(username=username, password=password)

    @pytest.mark.parametrize(
        "authentication",
        [
            {
                "credentials_file": Path("/etc/nats/credentials.creds"),
                "token": "secret",
            },
            {
                "credentials_file": Path("/etc/nats/credentials.creds"),
                "username": "celeriac",
                "password": "secret",
            },
            {
                "token": "secret",
                "username": "celeriac",
                "password": "password",
            },
        ],
    )
    def test_only_one_authentication_method_allowed(self, authentication):
        with pytest.raises(
            ValidationError,
            match="only one NATS authentication method",
        ):
            NATSSettings(**authentication)

    def test_unknown_fields_are_rejected(self):
        with pytest.raises(ValidationError):
            NATSSettings(unknown_option="value")


class TestSettings:
    def test_defaults(self):
        settings = Settings(_env_file=None)

        assert settings.heartbeat_log_interval == 0
        assert settings.ignored_log_event_types == {"worker-heartbeat"}
        assert settings.event_queue_size == 1000
        assert settings.webhooks_dir is None
        assert settings.webhooks_env_prefix == "CELERIAC_WEBHOOKS_ENV__"
        assert settings.webhooks_env_file == Path(".env")
        assert settings.nats is None

    def test_custom_values(self):
        settings = Settings(
            heartbeat_log_interval=30,
            ignored_log_event_types={"worker-heartbeat", "task-received"},
            event_queue_size=500,
            webhooks_dir=Path("/etc/celeriac/webhooks"),
            webhooks_env_prefix="MY_APP_WEBHOOKS_",
            webhooks_env_file=Path("/etc/celeriac/webhooks.env"),
            _env_file=None,
        )

        assert settings.heartbeat_log_interval == 30
        assert settings.ignored_log_event_types == {
            "worker-heartbeat",
            "task-received",
        }
        assert settings.event_queue_size == 500
        assert settings.webhooks_dir == Path("/etc/celeriac/webhooks")
        assert settings.webhooks_env_prefix == "MY_APP_WEBHOOKS_"
        assert settings.webhooks_env_file == Path(
            "/etc/celeriac/webhooks.env"
        )

    @pytest.mark.parametrize("value", [-1, "-1"])
    def test_negative_heartbeat_log_interval_rejected(self, value):
        with pytest.raises(ValidationError):
            Settings(
                heartbeat_log_interval=value,
                _env_file=None,
            )

    def test_unknown_fields_are_ignored(self):
        settings = Settings(
            unknown_option="value",
            _env_file=None,
        )

        assert not hasattr(settings, "unknown_option")

    def test_environment_variables(self, monkeypatch):
        monkeypatch.setenv("CELERIAC_HEARTBEAT_LOG_INTERVAL", "60")
        monkeypatch.setenv(
            "CELERIAC_WEBHOOKS_DIR",
            "/etc/celeriac/webhooks",
        )
        monkeypatch.setenv(
            "CELERIAC_WEBHOOKS_ENV_PREFIX",
            "CUSTOM_WEBHOOKS_",
        )
        monkeypatch.setenv(
            "CELERIAC_IGNORED_LOG_EVENT_TYPES",
            '["worker-heartbeat", "task-received"]',
        )

        settings = Settings(_env_file=None)

        assert settings.heartbeat_log_interval == 60
        assert settings.webhooks_dir == Path("/etc/celeriac/webhooks")
        assert settings.webhooks_env_prefix == "CUSTOM_WEBHOOKS_"
        assert settings.ignored_log_event_types == {
            "worker-heartbeat",
            "task-received",
        }

    def test_nested_nats_environment_variables(self, monkeypatch):
        monkeypatch.setenv(
            "CELERIAC_NATS__URL",
            "nats://example.com:4222",
        )
        monkeypatch.setenv(
            "CELERIAC_NATS__TOKEN",
            "secret-token",
        )

        settings = Settings(_env_file=None)

        assert settings.nats is not None
        assert settings.nats.url == "nats://example.com:4222"
        assert settings.nats.token is not None
        assert settings.nats.token.get_secret_value() == "secret-token"

    def test_nested_nats_credentials_file_environment_variable(
        self,
        monkeypatch,
    ):
        monkeypatch.setenv(
            "CELERIAC_NATS__CREDENTIALS_FILE",
            "/etc/nats/credentials.creds",
        )

        settings = Settings(_env_file=None)

        assert settings.nats is not None
        assert settings.nats.credentials_file == Path(
            "/etc/nats/credentials.creds"
        )

