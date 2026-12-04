"""Structured JSON logging with a run_id carried through context.

Every log line is one JSON object so CloudWatch / Datadog / Databricks log delivery can index
fields such as run_id, source, rows and duration_ms without regex parsing.
"""

from __future__ import annotations

import contextvars
import json
import logging
import os
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any

_run_id: contextvars.ContextVar[str | None] = contextvars.ContextVar("run_id", default=None)


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if run_id := _run_id.get():
            payload["run_id"] = run_id
        fields = getattr(record, "fields", None)
        if fields:
            payload.update(fields)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str | None = None) -> None:
    root = logging.getLogger()
    if any(getattr(h, "_mobility", False) for h in root.handlers):
        return
    handler = logging.StreamHandler(sys.stdout)
    handler._mobility = True  # type: ignore[attr-defined]
    if os.environ.get("MOBILITY_LOG_FORMAT", "json") == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
    root.addHandler(handler)
    root.setLevel(level or os.environ.get("MOBILITY_LOG_LEVEL", "INFO"))
    # py4j is extremely chatty at INFO
    logging.getLogger("py4j").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def kv(**fields: Any) -> dict[str, Any]:
    """Attach structured fields: logger.info("loaded", extra=kv(rows=10))."""
    return {"fields": fields}


def new_run_id(prefix: str = "run") -> str:
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    return f"{prefix}_{stamp}_{uuid.uuid4().hex[:8]}"


@contextmanager
def run_context(run_id: str) -> Iterator[str]:
    token = _run_id.set(run_id)
    try:
        yield run_id
    finally:
        _run_id.reset(token)


def current_run_id() -> str | None:
    return _run_id.get()


@contextmanager
def timed(logger: logging.Logger, step: str, **fields: Any) -> Iterator[dict[str, Any]]:
    """Log start/finish of a step with duration. Yields a dict the caller can enrich."""
    stats: dict[str, Any] = {}
    start = time.perf_counter()
    logger.info(f"{step} started", extra=kv(step=step, **fields))
    try:
        yield stats
    except Exception:
        duration = round((time.perf_counter() - start) * 1000)
        logger.exception(
            f"{step} failed", extra=kv(step=step, status="failed", duration_ms=duration, **fields)
        )
        raise
    duration = round((time.perf_counter() - start) * 1000)
    logger.info(
        f"{step} finished",
        extra=kv(step=step, status="success", duration_ms=duration, **fields, **stats),
    )
