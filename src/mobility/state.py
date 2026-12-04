"""Watermark store for incremental ingestion.

A watermark is the *exclusive* upper bound of data already landed for a source. It is
stored as a small JSON object in the lake itself (``_state/<source>.json``) so the state
lives next to the data and survives Airflow worker restarts. Single-writer semantics are
guaranteed by the DAG (max_active_runs=1), so no locking is needed.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from mobility.storage import Storage


class WatermarkStore:
    def __init__(self, storage: Storage, prefix: str = "_state"):
        self.storage = storage
        self.prefix = prefix.strip("/")

    def _key(self, source: str) -> str:
        return f"{self.prefix}/{source}.json"

    def get(self, source: str, default: str | None = None) -> str | None:
        key = self._key(source)
        if not self.storage.exists(key):
            return default
        return json.loads(self.storage.read_text(key))["watermark"]

    def set(self, source: str, watermark: str, **meta: Any) -> None:
        payload = {
            "source": source,
            "watermark": watermark,
            "updated_at": datetime.now(UTC).isoformat(),
            **meta,
        }
        self.storage.write_text(self._key(source), json.dumps(payload, indent=2, default=str))
