"""Bronze layer: raw files -> append-only Delta tables, processed incrementally.

Each source is read as a file stream with ``trigger(availableNow=True)``: the job picks up
only files it has not seen (tracked in the checkpoint), processes them, and stops. That
gives batch-style scheduling from Airflow with exactly-once, incremental semantics.
On Databricks the same code uses Auto Loader (cloudFiles), which scales file discovery
with S3 notifications and rescues unexpected columns instead of dropping them.

Bronze adds lineage/audit columns but never changes source values.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from mobility.config import Config
from mobility.logging_utils import get_logger, timed
from mobility.spark import schemas
from mobility.spark.session import is_databricks, lake_path, table_name

log = get_logger(__name__)


def with_audit_columns(df: DataFrame, source: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source", F.lit(source))
    )


def read_files_stream(spark: SparkSession, config: Config, source: str, fmt: str, glob: str,
                      schema: StructType, options: dict[str, str] | None = None) -> DataFrame:
    options = options or {}
    if is_databricks():
        reader = (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", fmt)
            .option("cloudFiles.schemaLocation", lake_path(config, "_schemas", "bronze", source))
            .option("cloudFiles.schemaEvolutionMode", "rescue")
        )
    else:
        reader = spark.readStream.format(fmt).option("maxFilesPerTrigger", "50")
    for k, v in options.items():
        reader = reader.option(k, v)
    return reader.schema(schema).load(lake_path(config, glob))


def write_stream_to_table(df: DataFrame, config: Config, target: str, checkpoint_name: str
                          ) -> int:
    query = (
        df.writeStream.format("delta")
        .option("checkpointLocation", lake_path(config, "_checkpoints", checkpoint_name))
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    return sum(int(p.get("numInputRows", 0)) for p in query.recentProgress)


def bronze_mta_ridership(spark: SparkSession, config: Config) -> int:
    df = read_files_stream(spark, config, "mta_ridership", "json", "raw/mta_ridership/*/*.jsonl",
                           schemas.MTA_RIDERSHIP_RAW)
    return write_stream_to_table(with_audit_columns(df, "mta_ridership"), config,
                                 table_name(config, "bronze", "mta_ridership"),
                                 "bronze/mta_ridership")


def bronze_weather(spark: SparkSession, config: Config) -> int:
    df = read_files_stream(spark, config, "weather", "json", "raw/weather/*/*.json",
                           schemas.WEATHER_RAW, {"multiLine": "true"})
    return write_stream_to_table(with_audit_columns(df, "weather"), config,
                                 table_name(config, "bronze", "weather"), "bronze/weather")


def bronze_tlc_trips(spark: SparkSession, config: Config) -> int:
    df = read_files_stream(spark, config, "tlc_trips", "parquet", "raw/tlc_trips/*/*/*.parquet",
                           schemas.TLC_TRIPS_RAW)
    df = with_audit_columns(df, "tlc_trips").withColumn(
        "_service", F.regexp_extract(F.col("_source_file"), r"/(\w+)_tripdata_", 1)
    )
    return write_stream_to_table(df, config, table_name(config, "bronze", "tlc_trips"),
                                 "bronze/tlc_trips")


def bronze_taxi_zones(spark: SparkSession, config: Config) -> int:
    """Small reference file: full refresh on every run."""
    df = (
        spark.read.option("header", "true")
        .schema(schemas.TAXI_ZONES_RAW)
        .csv(lake_path(config, "raw/reference/taxi_zones/taxi_zone_lookup.csv"))
    )
    df = with_audit_columns(df, "taxi_zones")
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(table_name(config, "bronze", "taxi_zones")))
    return df.count()


def bronze_manifests(spark: SparkSession, config: Config) -> int:
    df = read_files_stream(spark, config, "manifests", "json", "_ops/manifests/*/*.json",
                           schemas.INGESTION_MANIFEST)
    df = df.withColumn("_ingested_at", F.current_timestamp())
    return write_stream_to_table(df, config, table_name(config, "ops", "ingestion_runs"),
                                 "ops/ingestion_runs")


BRONZE_JOBS = {
    "mta_ridership": bronze_mta_ridership,
    "weather": bronze_weather,
    "tlc_trips": bronze_tlc_trips,
    "taxi_zones": bronze_taxi_zones,
    "manifests": bronze_manifests,
}


def run_bronze(spark: SparkSession, config: Config, source: str = "all") -> dict[str, int]:
    targets = list(BRONZE_JOBS) if source == "all" else [source]
    counts: dict[str, int] = {}
    for name in targets:
        with timed(log, f"bronze_{name}", layer="bronze", source=name) as stats:
            counts[name] = BRONZE_JOBS[name](spark, config)
            stats["rows"] = counts[name]
    return counts
