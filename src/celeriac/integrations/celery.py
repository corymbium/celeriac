import logging

from celery import Celery
from celery.app.utils import find_app

logger = logging.getLogger(__name__)


def load_celery_app(app_path: str) -> Celery:
    """Load a Celery application from a module reference."""
    app = find_app(app_path)

    if not isinstance(app, Celery):
        raise TypeError(
            f"Expected a Celery application, got {type(app).__name__}"
        )

    logger.info("Celery application %r loaded", app.main)

    return app


def list_celery_tasks(app: Celery) -> list[str]:
    """Return registered application task names."""
    app.loader.import_default_modules()
    app.finalize()

    return sorted(
        name
        for name in app.tasks
        if not name.startswith("celery.")
    )

