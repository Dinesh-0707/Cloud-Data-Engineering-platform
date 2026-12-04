"""Batch ingestion of NYC TLC monthly trip record files (Parquet, ~50-60 MB / 3M rows each).

TLC publishes each month with a lag of roughly two months, so every run probes (HEAD) the
next expected month and loads it only once every configured service has published. Files
are streamed straight into the lake (multipart upload on S3) and never held in memory.
The watermark advances month by month, so a failure keeps the progress already made.
"""

from __future__ import annotations

from collections.abc import Iterable, Iterator

from mobility.ingestion.base import IngestContext, IngestResult, write_manifest
from mobility.lineage import dataset
from mobility.logging_utils import get_logger, kv, timed

SOURCE = "tlc_trips"
CHUNK = 8 * 1024 * 1024
PARQUET_MAGIC = b"PAR1"

log = get_logger(__name__)


class InvalidFileError(ValueError):
    pass


def next_month(ym: str) -> str:
    year, month = map(int, ym.split("-"))
    year, month = (year + 1, 1) if month == 12 else (year, month + 1)
    return f"{year:04d}-{month:02d}"


def raw_key(service: str, ym: str) -> str:
    return f"raw/{SOURCE}/{service}/{ym[:4]}/{service}_tripdata_{ym}.parquet"


def check_parquet(chunks: Iterable[bytes]) -> Iterator[bytes]:
    """Pass chunks through, failing fast if the stream does not start with Parquet magic."""
    first = True
    for chunk in chunks:
        if not chunk:
            continue
        if first:
            if not chunk.startswith(PARQUET_MAGIC):
                raise InvalidFileError("Downloaded object is not a Parquet file")
            first = False
        yield chunk
    if first:
        raise InvalidFileError("Downloaded object is empty")


def ingest_zone_lookup(ctx: IngestContext) -> str:
    cfg = ctx.config.source(SOURCE)
    key = "raw/reference/taxi_zones/taxi_zone_lookup.csv"
    resp = ctx.http.request("GET", cfg["zone_lookup_url"])
    ctx.storage.write_bytes(key, resp.content)
    return key


def ingest(ctx: IngestContext) -> IngestResult:
    cfg = ctx.config.source(SOURCE)
    services: list[str] = list(cfg["services"])
    month = ctx.state.get(SOURCE) or cfg["initial_watermark"]
    current_month = f"{ctx.now:%Y-%m}"
    result = IngestResult(SOURCE, ctx.run_id, "up_to_date", window_start=month)

    result.files.append(ingest_zone_lookup(ctx))

    for _ in range(int(cfg["max_months_per_run"])):
        if month >= current_month:
            break
        urls = {svc: f"{cfg['base_url']}/{svc}_tripdata_{month}.parquet" for svc in services}
        if not all(ctx.http.exists(u) for u in urls.values()):
            log.info("TLC month not yet published", extra=kv(source=SOURCE, month=month))
            break

        with timed(log, "ingest_tlc_month", source=SOURCE, month=month) as stats:
            for svc, url in urls.items():
                key = raw_key(svc, month)
                with (
                    ctx.lineage.track(
                        f"ingest.tlc_trips.{svc}",
                        inputs=[dataset("https://d37ci6vzurychx.cloudfront.net",
                                        f"trip-data/{svc}_tripdata")],
                        outputs=[dataset(ctx.storage.uri(), f"raw/{SOURCE}/{svc}")],
                    ) as lineage_stats,
                    ctx.http.stream(url) as resp,
                ):
                    size = ctx.storage.upload_stream(
                        key, check_parquet(resp.iter_content(chunk_size=CHUNK))
                    )
                    lineage_stats.update(size=size)
                result.files.append(key)
                result.bytes += size
                stats[f"{svc}_bytes"] = size

        # Row counts for Parquet are cheap to get later (bronze); here we count files.
        result.records += len(services)
        result.status = "loaded"
        month = next_month(month)
        ctx.state.set(SOURCE, month, run_id=ctx.run_id)

    result.window_end = month
    write_manifest(ctx.storage, result)
    return result
