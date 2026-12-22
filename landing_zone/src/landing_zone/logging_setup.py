"""Structured JSON logging. Secrets and file payloads are never written."""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any

from landing_zone.sanitizer import sanitize_sensitive_data

_RESERVED = {
    "name",
    "msg",
    "args",
    "levelname",
    "levelno",
    "pathname",
    "filename",
    "module",
    "exc_info",
    "exc_text",
    "stack_info",
    "lineno",
    "funcName",
    "created",
    "msecs",
    "relativeCreated",
    "thread",
    "threadName",
    "processName",
    "process",
    "message",
    "taskName",
}


class JsonFormatter(logging.Formatter):
    """Emit one JSON object per log record with the landing-zone observability fields."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "event": getattr(record, "event", record.getMessage()),
            "source": getattr(record, "source", None),
            "destination": getattr(record, "destination", None),
            "size_bytes": getattr(record, "size_bytes", None),
            "sha256": getattr(record, "sha256", None),
            "duration_ms": getattr(record, "duration_ms", None),
            "status": getattr(record, "status", None),
            "error": getattr(record, "error", None),
            "logger": record.name,
        }
        for key, value in record.__dict__.items():
            if key in _RESERVED or key in payload or key.startswith("_"):
                continue
            payload[key] = value
        if record.exc_info:
            payload["error"] = payload["error"] or self.formatException(record.exc_info)
        return json.dumps(sanitize_sensitive_data(payload), default=str, ensure_ascii=True)


def configure_logging(level: str = "INFO") -> logging.Logger:
    """Configure the package logger for JSON output on stderr."""

    logger = logging.getLogger("landing_zone")
    logger.handlers.clear()
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonFormatter())
    logger.addHandler(handler)
    logger.setLevel(level.upper())
    logger.propagate = False
    return logger


def log_event(logger: logging.Logger, level: int, event: str, **fields: Any) -> None:
    """Log a structured event. Persisted fields are sanitized; request credentials are not."""

    extra = {"event": event, **sanitize_sensitive_data(fields)}
    logger.log(level, event, extra=extra)
