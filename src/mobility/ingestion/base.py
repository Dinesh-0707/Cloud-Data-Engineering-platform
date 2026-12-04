"""Shared ingestion plumbing: run context, results and run manifests."""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from mobility.config import Config, load_config
from mobility.http_client import HttpClient
from mobility.lineage import LineageEmitter
from mobility.logging_utils import new_run_id
from mobility.state import WatermarkStore
from mobility.storage import Storage, get_storage


@dataclass
class IngestContext:
    config: Config
    storage: Storage
    state: WatermarkStore
    http: HttpClient
    lineage: LineageEmitter
    run_id: str
    now: datetime

    @classmethod
    def from_env(cls, run_id: str | None = None, now: datetime | None = None) -> IngestContext:
        config = load_config()
        storage = get_storage(config.lake_root)
        headers = {}
        if token := os.environ.get("SOCRATA_APP_TOKEN"):
            headers["X-App-Token"] = token  # raises Socrata's anonymous rate limit
        return cls(
            config=config,
            storage=storage,
            state=WatermarkStore(storage),
            http=HttpClient(headers=headers),
            lineage=LineageEmitter(),
            run_id=run_id or new_run_id("ingest"),
            now=now or datetime.now(UTC).replace(tzinfo=None),
        )


@dataclass
class IngestResult:
    source: str
    run_id: str
    status: str  # "loaded" | "up_to_date"
    window_start: str | None = None
    window_end: str | None = None
    records: int = 0
    bytes: int = 0
    files: list[str] = field(default_factory=list)
    started_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())
    finished_at: str | None = None

    @property
    def has_new_data(self) -> bool:
        return self.status == "loaded" and self.records > 0

    def to_dict(self) -> dict:
        return asdict(self)


def safe_path_part(value: str) -> str:
    """Make a value safe as a file name for Hadoop/Spark paths and S3 keys.

    Airflow run IDs look like 'scheduled__2026-12-04T06:00:00+00:00': Hadoop parses the
    ':' as a URI scheme and Spark fails to list the directory. The original value is kept
    inside the manifest; only the file name is sanitised.
    """
    return re.sub(r"[^A-Za-z0-9._-]", "_", value)


def write_manifest(storage: Storage, result: IngestResult) -> str:
    """Persist a run manifest. These feed ops.ingestion_runs, the pipeline-health table."""
    result.finished_at = datetime.now(UTC).isoformat()
    key = f"_ops/manifests/{result.source}/{safe_path_part(result.run_id)}.json"
    storage.write_text(key, json.dumps(result.to_dict(), default=str))
    return key
