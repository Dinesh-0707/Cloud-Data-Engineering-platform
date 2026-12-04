"""Operational tables (ops schema) and Delta table maintenance."""

from __future__ import annotations

from pyspark.sql import SparkSession

from mobility.config import Config
from mobility.logging_utils import get_logger, timed
from mobility.spark.session import ensure_schemas, table_name

log = get_logger(__name__)

OPS_DDL = {
    "ingestion_runs": """
        source STRING, run_id STRING, status STRING, window_start STRING, window_end STRING,
        records BIGINT, bytes BIGINT, files ARRAY<STRING>, started_at STRING,
        finished_at STRING, _ingested_at TIMESTAMP""",
    "dq_results": """
        dataset STRING, batch_id BIGINT, run_id STRING, rule STRING, severity STRING,
        expression STRING, failed_rows BIGINT, total_rows BIGINT, checked_at TIMESTAMP""",
    "cost_daily": """
        usage_date DATE, platform STRING, service STRING, cost_usd DOUBLE,
        usage_quantity DOUBLE, _loaded_at TIMESTAMP""",
}

# Table -> Z-ORDER columns. Gold tables are maintained by dbt post-hooks.
MAINTAINED_TABLES = {
    ("bronze", "mta_ridership"): [],
    ("bronze", "tlc_trips"): [],
    ("silver", "subway_ridership_hourly"): ["station_complex_id"],
    ("silver", "taxi_trips"): ["pu_location_id"],
    ("silver", "weather_hourly"): [],
}


def bootstrap(spark: SparkSession, config: Config) -> None:
    """Idempotent: create schemas and ops tables the dbt sources depend on."""
    ensure_schemas(spark, config)
    for name, cols in OPS_DDL.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {table_name(config, 'ops', name)} ({cols}) "
                  "USING DELTA")


def maintain(spark: SparkSession, config: Config, retain_hours: int = 168) -> None:
    """Compact small files (OPTIMIZE / Z-ORDER) and remove unreferenced files (VACUUM).

    Streaming micro-batches create many small files; compaction keeps scans (and the
    Power BI DirectQuery path) fast, and VACUUM keeps S3 storage costs bounded.
    """
    for (layer, name), zorder in MAINTAINED_TABLES.items():
        target = table_name(config, layer, name)
        if not spark.catalog.tableExists(target):
            continue
        with timed(log, "maintain_table", table=target):
            zorder_sql = f" ZORDER BY ({', '.join(zorder)})" if zorder else ""
            spark.sql(f"OPTIMIZE {target}{zorder_sql}")
            spark.sql(f"VACUUM {target} RETAIN {retain_hours} HOURS")
