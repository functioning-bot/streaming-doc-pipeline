import logging
from typing import Optional

from pythonjsonlogger import jsonlogger


def setup_logging(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger("processor")
    logger.setLevel(level.upper())
    handler = logging.StreamHandler()
    formatter = jsonlogger.JsonFormatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    handler.setFormatter(formatter)
    logger.handlers = [handler]
    logger.propagate = False
    return logger


def log_with_context(
    logger: logging.Logger,
    message: str,
    *,
    level: int = logging.INFO,
    extra: Optional[dict] = None,
) -> None:
    if extra is None:
        extra = {}
    logger.log(level, message, extra=extra)
