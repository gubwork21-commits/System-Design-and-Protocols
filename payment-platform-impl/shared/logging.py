"""Structured JSON logging for every service.

Every log line is emitted as a single JSON object with ``timestamp``, ``level``,
``logger``, ``event``, and any structured ``key=value`` fields passed via ``emit``.
This gives us parseable, filterable logs for the worker, saga, outbox, and API.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import datetime, timezone
from typing import Any, Dict

from shared.config import get_settings


class JsonFormatter(logging.Formatter):
    """Format a LogRecord as a single JSON object."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "event": record.getMessage(),
        }
        fields = getattr(record, "fields", None) or {}
        for key, value in fields.items():
            payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(name: str) -> logging.Logger:
    """Return a configured JSON logger for ``name``."""
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(JsonFormatter())
        logger.addHandler(handler)
        logger.setLevel(getattr(logging, get_settings().LOG_LEVEL.upper(), logging.INFO))
        logger.propagate = False
    return logger


def emit(logger: logging.Logger, event: str, level: str = "info", **fields: Any) -> None:
    """Emit a structured log line with ``event`` and arbitrary ``key=value`` fields."""
    logger.log(getattr(logging, level.upper(), logging.INFO), event, extra={"fields": fields})
