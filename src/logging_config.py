import contextvars
import logging
import logging.config
import uuid

from contextlib import contextmanager
from pathlib import Path

from config.settings import PROJECT_ROOT

LOG_DIR = PROJECT_ROOT / "logs"
LOG_FILE = LOG_DIR / "pipeline.log"

run_id_var = contextvars.ContextVar("run_id", default="system")


class RunIdFilter(logging.Filter):
    def filter(self, record):
        record.run_id = run_id_var.get()
        return True


@contextmanager
def pipeline_run_context():
    run_id = uuid.uuid4().hex[:12]
    token = run_id_var.set(run_id)

    try:
        logging.getLogger(__name__).info(
            "Pipeline execution context initialized"
        )
        yield run_id
    finally:
        run_id_var.reset(token)


def configure_logging():
    """Configure consistent console and rotating file logs."""

    LOG_DIR.mkdir(parents=True, exist_ok=True)

    logging.config.dictConfig({
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "standard": {
                "format": (
                    "%(asctime)s | %(levelname)s | "
                    "run_id=%(run_id)s | %(name)s | %(message)s"
                ),
            },
        },
        "handlers": {
            "console": {
                "class": "logging.StreamHandler",
                "level": "INFO",
                "formatter": "standard",
                "filters":["run_id"],
            },
            "file": {
                "class": "logging.handlers.RotatingFileHandler",
                "level": "INFO",
                "formatter": "standard",
                "filename": str(LOG_FILE),
                "maxBytes": 5 * 1024 * 1024,
                "backupCount": 3,
                "encoding": "utf-8",
                "filters":["run_id"],
            },
        },
        "filters": {
            "run_id": {
                "()": RunIdFilter,
            },
        },
        "root": {
            "level": "INFO",
            "handlers": ["console", "file"],
        },
    })
