import json
from datetime import date, datetime
from pathlib import Path

import pytest

from mobility.ingestion import mta_ridership, tlc_batch, weather
from tests.conftest import FakeResponse


# ---------------------------------------------------------------- MTA (API, paginated)
def test_mta_window_respects_lag_and_max_days():
    wm = datetime(2024, 1, 1)
    assert mta_ridership.compute_window(wm, datetime(2024, 3, 1), 7, 24) == (
        wm, datetime(2024, 1, 8))
    # capped by publication lag, truncated to the hour
    assert mta_ridership.compute_window(wm, datetime(2024, 1, 3, 10, 30), 7, 24) == (
        wm, datetime(2024, 1, 2, 10))
    assert mta_ridership.compute_window(wm, datetime(2024, 1, 1, 12), 7, 24) is None


def test_mta_ingest_paginates_writes_and_advances_watermark(make_ctx, monkeypatch, tmp_path):
    lineage_file = str(tmp_path / "lineage.jsonl")
    pages = {0: [{"id": i} for i in range(3)], 3: [{"id": i} for i in range(3, 5)]}

    def handler(method, url, params):
        assert url.endswith("/wujg-7c2s.json")
        assert "transit_timestamp >= '2024-01-01T00:00:00.000'" in params["$where"]
        assert params["$order"] == "transit_timestamp, :id"
        return pages.get(params["$offset"], [])

    ctx = make_ctx(handler, now=datetime(2024, 6, 1), lineage_file=lineage_file)
    monkeypatch.setitem(ctx.config.data["sources"]["mta_ridership"], "page_size", 3)

    result = mta_ridership.ingest(ctx)

    assert result.status == "loaded" and result.records == 5 and len(result.files) == 2
    assert result.files[0] == "raw/mta_ridership/20240101T0000_20240108T0000/part-00000.jsonl"
    lines = ctx.storage.read_text(result.files[1]).strip().splitlines()
    assert [json.loads(line)["id"] for line in lines] == [3, 4]
    assert ctx.state.get("mta_ridership") == "2024-01-08T00:00:00"
    assert ctx.storage.exists("_ops/manifests/mta_ridership/test_run.json")

    events = [json.loads(line) for line in Path(lineage_file).read_text().splitlines()]
    assert [e["eventType"] for e in events] == ["START", "COMPLETE"]
    stats = events[1]["outputs"][0]["outputFacets"]["outputStatistics"]
    assert stats["rowCount"] == 5


def test_mta_failure_does_not_advance_watermark(make_ctx, tmp_path):
    lineage_file = str(tmp_path / "lineage.jsonl")

    def handler(method, url, params):
        raise RuntimeError("API down")

    ctx = make_ctx(handler, now=datetime(2024, 6, 1), lineage_file=lineage_file)
    with pytest.raises(RuntimeError):
        mta_ridership.ingest(ctx)
    assert ctx.state.get("mta_ridership") is None
    events = [json.loads(x) for x in Path(lineage_file).read_text().splitlines()]
    assert [e["eventType"] for e in events] == ["START", "FAIL"]


def test_mta_up_to_date_is_noop(make_ctx):
    ctx = make_ctx(lambda *a: pytest.fail("no API call expected"), now=datetime(2024, 1, 1))
    assert mta_ridership.ingest(ctx).status == "up_to_date"


# ---------------------------------------------------------------- weather (API)
def _weather_payload(n):
    hourly = {"time": [f"2024-01-01T{h % 24:02d}:00" for h in range(n)]}
    for v in ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m", "weather_code"]:
        hourly[v] = [0.0] * n
    return {"latitude": 40.7, "longitude": -74.0, "hourly": hourly}


def test_weather_window():
    assert weather.compute_window(date(2024, 1, 1), date(2024, 6, 1), 31, 6) == (
        date(2024, 1, 1), date(2024, 1, 31))
    assert weather.compute_window(date(2024, 5, 30), date(2024, 6, 1), 31, 6) is None


def test_weather_ingest(make_ctx):
    def handler(method, url, params):
        assert params["start_date"] == "2024-01-01" and params["end_date"] == "2024-01-31"
        assert params["timezone"] == "America/New_York"
        return _weather_payload(744)

    ctx = make_ctx(handler, now=datetime(2024, 6, 1))
    result = weather.ingest(ctx)
    assert result.records == 744
    assert ctx.state.get("weather") == "2024-02-01"
    assert ctx.storage.exists("raw/weather/20240101_20240131/open_meteo.json")


def test_weather_rejects_malformed_payload(make_ctx):
    bad = _weather_payload(10)
    bad["hourly"]["precipitation"] = [0.0] * 9
    ctx = make_ctx(lambda *a: bad, now=datetime(2024, 6, 1))
    with pytest.raises(weather.WeatherPayloadError):
        weather.ingest(ctx)
    assert ctx.state.get("weather") is None


# ---------------------------------------------------------------- TLC (batch files)
def test_next_month():
    assert tlc_batch.next_month("2024-01") == "2024-02"
    assert tlc_batch.next_month("2024-12") == "2025-01"


def test_check_parquet_rejects_non_parquet():
    assert b"".join(tlc_batch.check_parquet([b"PAR1abc", b"def"])) == b"PAR1abcdef"
    with pytest.raises(tlc_batch.InvalidFileError):
        list(tlc_batch.check_parquet([b"<html>"]))
    with pytest.raises(tlc_batch.InvalidFileError):
        list(tlc_batch.check_parquet([]))


def test_tlc_loads_published_months_and_stops_at_unpublished(make_ctx):
    published = {"2024-01", "2024-02"}

    def handler(method, url, kwargs):
        if url.endswith(".csv"):
            return FakeResponse(content=b"LocationID,Borough,Zone,service_zone\n")
        month = url.rsplit("_", 1)[-1].removesuffix(".parquet")
        if method == "HEAD":
            return month in published
        return FakeResponse(chunks=[b"PAR1", b"x" * 10])

    ctx = make_ctx(handler, now=datetime(2024, 6, 15))
    ctx.config.data["sources"]["tlc_trips"]["max_months_per_run"] = 5
    result = tlc_batch.ingest(ctx)

    assert result.status == "loaded"
    assert ctx.state.get("tlc_trips") == "2024-03"
    assert ctx.storage.exists("raw/tlc_trips/yellow/2024/yellow_tripdata_2024-02.parquet")
    assert ctx.storage.exists("raw/reference/taxi_zones/taxi_zone_lookup.csv")
    assert result.bytes == 2 * 14

    # Second run: March still unpublished -> nothing new
    again = tlc_batch.ingest(ctx)
    assert again.status == "up_to_date" and ctx.state.get("tlc_trips") == "2024-03"


def test_manifest_file_name_is_path_safe_for_airflow_run_ids(tmp_path):
    """Regression: Airflow run IDs contain ':' which Hadoop reads as a URI scheme."""
    from mobility.ingestion.base import IngestResult, write_manifest
    from mobility.storage import LocalStorage

    storage = LocalStorage(tmp_path)
    run_id = "scheduled__2026-12-04T06:00:00+00:00"
    key = write_manifest(storage, IngestResult("weather", run_id, "loaded"))
    assert key == "_ops/manifests/weather/scheduled__2026-12-04T06_00_00_00_00.json"
    assert json.loads(storage.read_text(key))["run_id"] == run_id  # original id preserved
