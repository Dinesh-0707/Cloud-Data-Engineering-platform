"""Incremental ingestion of MTA Subway Hourly Ridership from the Socrata SODA API.

Pattern:
  * read the watermark (exclusive upper bound already landed)
  * compute the next bounded window [watermark, watermark + max_days) capped by publication lag
  * page through the API ordered by (timestamp, :id) so pagination is stable
  * write each page as JSON Lines under a path derived from the window, so a retry of the
    same window overwrites the same files (idempotent landing)
  * advance the watermark only after every page is written
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, timedelta
from typing import Any

from mobility.http_client import HttpClient
from mobility.ingestion.base import IngestContext, IngestResult, write_manifest
from mobility.lineage import dataset
from mobility.logging_utils import get_logger, kv, timed

SOURCE = "mta_ridership"
SOCRATA_TS = "%Y-%m-%dT%H:%M:%S.000"

log = get_logger(__name__)


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "")).replace(tzinfo=None)


def compute_window(watermark: datetime, now: datetime, max_days: int, lag_hours: int
                   ) -> tuple[datetime, datetime] | None:
    upper = (now - timedelta(hours=lag_hours)).replace(minute=0, second=0, microsecond=0)
    end = min(watermark + timedelta(days=max_days), upper)
    return (watermark, end) if end > watermark else None


def fetch_pages(http: HttpClient, url: str, params: dict[str, Any], page_size: int
                ) -> Iterator[list[dict[str, Any]]]:
    offset = 0
    while True:
        rows = http.get_json(url, params={**params, "$limit": page_size, "$offset": offset})
        if not rows:
            return
        yield rows
        if len(rows) < page_size:
            return
        offset += page_size


def ingest(ctx: IngestContext) -> IngestResult:
    cfg = ctx.config.source(SOURCE)
    watermark = parse_ts(ctx.state.get(SOURCE) or cfg["initial_watermark"])
    window = compute_window(watermark, ctx.now, int(cfg["max_days_per_run"]),
                            int(cfg["lag_hours"]))
    if window is None:
        log.info("MTA ridership up to date", extra=kv(source=SOURCE, watermark=str(watermark)))
        result = IngestResult(SOURCE, ctx.run_id, "up_to_date")
        write_manifest(ctx.storage, result)
        return result

    start, end = window
    url = f"{cfg['base_url']}/{cfg['dataset_id']}.json"
    ts = cfg["timestamp_field"]
    params = {
        "$where": f"{ts} >= '{start.strftime(SOCRATA_TS)}' AND {ts} < '{end.strftime(SOCRATA_TS)}'",
        "$order": f"{ts}, :id",
    }
    prefix = f"raw/{SOURCE}/{start:%Y%m%dT%H%M}_{end:%Y%m%dT%H%M}"
    result = IngestResult(SOURCE, ctx.run_id, "loaded", start.isoformat(), end.isoformat())

    with (
        timed(log, "ingest_mta_ridership", source=SOURCE, window_start=str(start),
              window_end=str(end)) as stats,
        ctx.lineage.track(
            "ingest.mta_ridership",
            inputs=[dataset("https://data.ny.gov", f"resource/{cfg['dataset_id']}")],
            outputs=[dataset(ctx.storage.uri(), f"raw/{SOURCE}")],
        ) as lineage_stats,
    ):
        for page_no, rows in enumerate(fetch_pages(ctx.http, url, params, int(cfg["page_size"]))):
            key = f"{prefix}/part-{page_no:05d}.jsonl"
            body = "\n".join(json.dumps(r, separators=(",", ":")) for r in rows) + "\n"
            ctx.storage.write_text(key, body)
            result.records += len(rows)
            result.bytes += len(body)
            result.files.append(key)
        stats.update(records=result.records, files=len(result.files))
        lineage_stats.update(rowCount=result.records, size=result.bytes)

    ctx.state.set(SOURCE, end.isoformat(), records=result.records, run_id=ctx.run_id)
    write_manifest(ctx.storage, result)
    return result
