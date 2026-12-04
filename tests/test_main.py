import logging
from unittest.mock import AsyncMock, patch

import pytest
from typer.testing import CliRunner

from celeriac.main import app

runner = CliRunner()


def invoke_agent(*args: str):
    """Invoke the agent command with a required Celery app path."""
    return runner.invoke(app, ["--app", "tests.celery_app:app", "agent", *args])


def test_main_help() -> None:
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0
    assert "--app" in result.output
    assert "agent" in result.output


def test_agent_help() -> None:
    result = runner.invoke(
        app,
        ["--app", "tests.celery_app:app", "agent", "--help"],
    )

    assert result.exit_code == 0
    assert "--name" in result.output
    assert "--loglevel" in result.output


def test_app_option_is_required() -> None:
    result = runner.invoke(app, ["agent"])

    assert result.exit_code != 0
    assert "app" in result.output.lower()


@pytest.mark.parametrize(
    ("log_level", "expected_level"),
    [
        ("DEBUG", logging.DEBUG),
        ("INFO", logging.INFO),
        ("WARNING", logging.WARNING),
        ("ERROR", logging.ERROR),
        ("CRITICAL", logging.CRITICAL),
        ("debug", logging.DEBUG),
        ("info", logging.INFO),
    ],
)
def test_agent_valid_log_level(
    log_level: str,
    expected_level: int,
) -> None:
    instance = AsyncMock()

    with (
        patch("celeriac.main.Agent.create", new_callable=AsyncMock) as create,
        patch("celeriac.main.logging.basicConfig") as basic_config,
    ):
        create.return_value = instance

        result = invoke_agent("--loglevel", log_level)

    assert result.exit_code == 0
    basic_config.assert_called_once_with(
        level=expected_level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    create.assert_awaited_once_with(
        app_path="tests.celery_app:app",
        name="celeriac",
    )
    instance.run.assert_awaited_once()


@pytest.mark.parametrize(
    "log_level",
    ["INVALID", "TRACE", "123", ""],
)
def test_agent_invalid_log_level(log_level: str) -> None:
    with patch("celeriac.main.Agent.create", new_callable=AsyncMock) as create:
        result = invoke_agent("--loglevel", log_level)

    assert result.exit_code != 0
    assert "Invalid log level" in result.output
    create.assert_not_awaited()


def test_agent_custom_name() -> None:
    instance = AsyncMock()

    with (
        patch("celeriac.main.Agent.create", new_callable=AsyncMock) as create,
        patch("celeriac.main.logging.basicConfig"),
    ):
        create.return_value = instance

        result = invoke_agent("--name", "worker-1")

    assert result.exit_code == 0
    create.assert_awaited_once_with(
        app_path="tests.celery_app:app",
        name="worker-1",
    )
    instance.run.assert_awaited_once()


@pytest.mark.parametrize(
    "exception",
    [
        ModuleNotFoundError("module not found"),
        ImportError("import failed"),
        AttributeError("attribute not found"),
    ],
)
def test_agent_application_loading_error(exception: Exception) -> None:
    with (
        patch(
            "celeriac.main.Agent.create",
            new_callable=AsyncMock,
            side_effect=exception,
        ),
        patch("celeriac.main.logging.basicConfig"),
    ):
        result = invoke_agent()

    assert result.exit_code == 1
    assert "Could not load Celery application" in result.output
    assert "tests.celery_app:app" in result.output
    assert str(exception) in result.output


def test_agent_run_error_propagates() -> None:
    instance = AsyncMock()
    instance.run.side_effect = RuntimeError("agent failed")

    with (
        patch(
            "celeriac.main.Agent.create",
            new_callable=AsyncMock,
            return_value=instance,
        ),
        patch("celeriac.main.logging.basicConfig"),
    ):
        result = invoke_agent()

    assert result.exit_code != 0
    assert isinstance(result.exception, RuntimeError)
    assert str(result.exception) == "agent failed"

