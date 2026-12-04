"""Minimal OpenLineage emitter for the Python ingestion jobs.

Spark (openlineage-spark listener), dbt (openlineage-dbt) and Airflow (openlineage provider)
emit lineage natively. This module covers the one hop they cannot see: public API / HTTP
source -> raw zone of the lake, so the lineage graph in Marquez starts at the true origin.

Lineage must never break the pipeline: transport failures are logged and swallowed.
"""

from __future__ import annotations

import json
import os
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests

from mobility.logging_utils import get_logger, kv

log = get_logger(__name__)

PRODUCER = "https://github.com/nyc-mobility-lakehouse/mobility-ingestion"
RUN_EVENT_SCHEMA = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/definitions/RunEvent"
OUTPUT_STATS_SCHEMA = (
    "https://openlineage.io/spec/facets/1-0-2/OutputStatisticsOutputDatasetFacet.json"
    "#/$defs/OutputStatisticsOutputDatasetFacet"
)


def dataset(namespace: str, name: str) -> dict[str, Any]:
    return {"namespace": namespace, "name": name}


def build_event(
    event_type: str,
    job_namespace: str,
    job_name: str,
    run_id: str,
    inputs: list[dict[str, Any]],
    outputs: list[dict[str, Any]],
    output_stats: dict[str, int] | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    outs = [dict(o) for o in outputs]
    if output_stats and outs:
        outs[0]["outputFacets"] = {
            "outputStatistics": {
                "_producer": PRODUCER,
                "_schemaURL": OUTPUT_STATS_SCHEMA,
                **output_stats,
            }
        }
    run: dict[str, Any] = {"runId": run_id}
    if error:
        run["facets"] = {
            "errorMessage": {
                "_producer": PRODUCER,
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-1/ErrorMessageRunFacet.json",
                "message": error[:2000],
                "programmingLanguage": "python",
            }
        }
    return {
        "eventType": event_type,
        "eventTime": datetime.now(UTC).isoformat(),
        "producer": PRODUCER,
        "schemaURL": RUN_EVENT_SCHEMA,
        "run": run,
        "job": {"namespace": job_namespace, "name": job_name},
        "inputs": inputs,
        "outputs": outs,
    }


class LineageEmitter:
    """Sends events to $OPENLINEAGE_URL (Marquez) or appends to $OPENLINEAGE_FILE."""

    def __init__(self, url: str | None = None, file_path: str | None = None,
                 namespace: str | None = None, session: requests.Session | None = None):
        self.url = url if url is not None else os.environ.get("OPENLINEAGE_URL")
        self.file_path = file_path if file_path is not None else os.environ.get("OPENLINEAGE_FILE")
        self.namespace = namespace or os.environ.get("OPENLINEAGE_NAMESPACE", "nyc-mobility")
        self.session = session or requests.Session()

    @property
    def enabled(self) -> bool:
        return bool(self.url or self.file_path)

    def emit(self, event: dict[str, Any]) -> None:
        if not self.enabled:
            return
        try:
            if self.url:
                self.session.post(f"{self.url.rstrip('/')}/api/v1/lineage", json=event,
                                  timeout=5).raise_for_status()
            if self.file_path:
                Path(self.file_path).parent.mkdir(parents=True, exist_ok=True)
                with open(self.file_path, "a") as fh:
                    fh.write(json.dumps(event) + "\n")
        except Exception as exc:  # noqa: BLE001 - lineage is best-effort by design
            log.warning("Failed to emit lineage event", extra=kv(error=str(exc)))

    @contextmanager
    def track(self, job_name: str, inputs: list[dict[str, Any]], outputs: list[dict[str, Any]]
              ) -> Iterator[dict[str, int]]:
        """Emit START, then COMPLETE (with output stats the caller fills in) or FAIL."""
        run_id = str(uuid.uuid4())
        stats: dict[str, int] = {}
        self.emit(build_event("START", self.namespace, job_name, run_id, inputs, outputs))
        try:
            yield stats
        except Exception as exc:
            self.emit(build_event("FAIL", self.namespace, job_name, run_id, inputs, outputs,
                                  error=repr(exc)))
            raise
        self.emit(build_event("COMPLETE", self.namespace, job_name, run_id, inputs, outputs,
                              output_stats=stats or None))
