import asyncio
import logging
from dataclasses import dataclass
from typing import Annotated, cast

import typer

from celeriac.agent import Agent

logger = logging.getLogger(__name__)

app = typer.Typer(no_args_is_help=True)

@dataclass(frozen=True, slots=True)
class CLIContext:
    app_path: str


@app.callback()
def main(
    ctx: typer.Context,
    app_path: Annotated[
        str,
        typer.Option(
            "--app",
            "-A",
            help="Celery application (module:attribute).",
        ),
    ],
) -> None:
    """Celeriac task orchestration agent."""

    ctx.obj = CLIContext(app_path=app_path)


@app.command()
def agent(
    ctx: typer.Context,
    name: Annotated[
        str,
        typer.Option(help="Agent instance name."),
    ] = "celeriac",
    log_level: Annotated[
        str,
        typer.Option(
            "--loglevel",
            "-l",
            help="Logging level.",
            case_sensitive=False,
        ),
    ] = "INFO",
) -> None:
    """Start a Celeriac agent."""

    numeric_level = getattr(logging, log_level.upper(), None)

    if not isinstance(numeric_level, int):
        raise typer.BadParameter(
            f"Invalid log level: {log_level}. "
            "Choose DEBUG, INFO, WARNING, ERROR, or CRITICAL."
        )

    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    async def run() -> None:
        cli_context = cast(CLIContext, ctx.obj)
        try:
            instance = await Agent.create(
                app_path=cli_context.app_path,
                name=name,
            )
        except (ModuleNotFoundError, ImportError, AttributeError) as exc:
            typer.echo(
                f"Error: Could not load Celery application "
                f"'{cli_context.app_path}': {exc}",
                err=True,
            )
            raise typer.Exit(1) from None
    
        await instance.run()

    asyncio.run(run())


if __name__ == "__main__":  # pragma: no cover
    app()

