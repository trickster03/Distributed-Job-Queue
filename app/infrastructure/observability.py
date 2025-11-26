import logging
import sys
from contextvars import ContextVar
from typing import Any, MutableMapping

from pythonjsonlogger import jsonlogger

from app.config import settings

trace_id_var: ContextVar[str | None] = ContextVar("trace_id", default=None)
user_id_var: ContextVar[str | None] = ContextVar("user_id", default=None)


class ContextLogger(logging.LoggerAdapter):

    def process(
        self, msg: str, kwargs: MutableMapping[str, Any]
    ) -> tuple[str, MutableMapping[str, Any]]:
        extra = kwargs.get("extra", {})
        if isinstance(extra, dict):
            extra["trace_id"] = trace_id_var.get()
            extra["user_id"] = user_id_var.get()
            kwargs["extra"] = extra
        return msg, kwargs


def setup_logging() -> None:
    logger = logging.getLogger()
    logger.setLevel(getattr(logging, settings.log_level))
    logger.handlers.clear()

    json_handler = logging.StreamHandler(sys.stdout)
    formatter = jsonlogger.JsonFormatter(
        "%(asctime)s %(name)s %(levelname)s %(message)s %(trace_id)s %(user_id)s"
    )
    json_handler.setFormatter(formatter)
    logger.addHandler(json_handler)


def get_logger(name: str) -> ContextLogger:
    return ContextLogger(logging.getLogger(name), {})
