"""Incremental ingestion of hourly NYC weather from the Open-Meteo archive API.

The raw API response is stored untouched (raw zone = source format); the hourly arrays
are exploded into rows later, in the PySpark silver job.
"""

from __future__ import annotations

import json
from datetime import date, timedelta

from mobility.ingestion.base import IngestContext, IngestResult, write_manifest
from mobility.lineage import dataset
from mobility.logging_utils import get_logger, kv, timed

SOURCE = "weather"

log = get_logger(__name__)


class WeatherPayloadError(ValueError):
    pass


def compute_window(watermark: date, today: date, max_days: int, lag_days: int
                   ) -> tuple[date, date] | None:
    """Inclusive [start, end] day window."""
    end = min(watermark + timedelta(days=max_days - 1), today - timedelta(days=lag_days))
    return (watermark, end) if end >= watermark else None


def validate_payload(payload: dict, variables: list[str]) -> int:
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict) or "time" not in hourly:
        raise WeatherPayloadError(f"Open-Meteo response missing hourly.time: {str(payload)[:300]}")
    n = len(hourly["time"])
    for var in variables:
        if len(hourly.get(var, [])) != n:
            raise WeatherPayloadError(f"hourly.{var} length does not match hourly.time ({n})")
    return n


def ingest(ctx: IngestContext) -> IngestResult:
    cfg = ctx.config.source(SOURCE)
    watermark = date.fromisoformat(ctx.state.get(SOURCE) or cfg["initial_watermark"])
    window = compute_window(watermark, ctx.now.date(), int(cfg["max_days_per_run"]),
                            int(cfg["lag_days"]))
    if window is None:
        log.info("Weather up to date", extra=kv(source=SOURCE, watermark=str(watermark)))
        result = IngestResult(SOURCE, ctx.run_id, "up_to_date")
        write_manifest(ctx.storage, result)
        return result

    start, end = window
    variables = list(cfg["hourly"])
    params = {
        "latitude": cfg["latitude"],
        "longitude": cfg["longitude"],
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "hourly": ",".join(variables),
        "timezone": cfg["timezone"],
    }
    key = f"raw/{SOURCE}/{start:%Y%m%d}_{end:%Y%m%d}/open_meteo.json"
    result = IngestResult(SOURCE, ctx.run_id, "loaded", start.isoformat(), end.isoformat())

    with (
        timed(log, "ingest_weather", source=SOURCE, window_start=str(start),
              window_end=str(end)) as stats,
        ctx.lineage.track(
            "ingest.weather",
            inputs=[dataset("https://archive-api.open-meteo.com", "v1/archive")],
            outputs=[dataset(ctx.storage.uri(), f"raw/{SOURCE}")],
        ) as lineage_stats,
    ):
        payload = ctx.http.get_json(cfg["base_url"], params=params)
        result.records = validate_payload(payload, variables)
        body = json.dumps(payload)
        ctx.storage.write_text(key, body)
        result.bytes = len(body)
        result.files.append(key)
        stats.update(records=result.records)
        lineage_stats.update(rowCount=result.records, size=result.bytes)

    ctx.state.set(SOURCE, (end + timedelta(days=1)).isoformat(), records=result.records,
                  run_id=ctx.run_id)
    write_manifest(ctx.storage, result)
    return result
