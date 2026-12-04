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
from mobility.logging_utils import get_logger, kv, timed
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


def conform_to_schema(df: DataFrame, schema: StructType) -> DataFrame:
    """Select `schema`'s columns from `df` (case-insensitive), casting each to the target type
    and filling columns the file does not have with NULL."""
    by_lower = {c.lower(): c for c in df.columns}
    return df.select(*[
        (F.col(by_lower[f.name.lower()]) if f.name.lower() in by_lower else F.lit(None))
        .cast(f.dataType).alias(f.name)
        for f in schema.fields
    ])


def list_files(spark: SparkSession, glob: str) -> list[str]:
    """Glob through Hadoop's FileSystem API, so it works for s3:// and local paths alike."""
    jvm = spark.sparkContext._jvm
    path = jvm.org.apache.hadoop.fs.Path(glob)
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    statuses = fs.globStatus(path) or []
    return sorted(str(s.getPath()) for s in statuses)


def bronze_tlc_trips(spark: SparkSession, config: Config) -> int:
    """TLC Parquet types drift between eras (2023: int64/double; 2024: int32/int64; 2009-10:
    different columns), so a single fixed streaming schema cannot read them all. Files
    arrive monthly, so instead each *new* file is read with its own schema, conformed to the
    canonical bronze schema and appended. Files already in bronze (by `_source_file` name)
    are skipped: still incremental, and resumable file by file after a failure."""
    target = table_name(config, "bronze", "tlc_trips")
    files = list_files(spark, lake_path(config, "raw/tlc_trips/*/*/*.parquet"))
    loaded: set[str] = set()
    if spark.catalog.tableExists(target):
        loaded = {r[0].rsplit("/", 1)[-1]
                  for r in spark.table(target).select("_source_file").distinct().collect()}
    rows = 0
    for path in files:
        if path.rsplit("/", 1)[-1] in loaded:
            continue
        raw = spark.read.parquet(path)
        mtime = raw.select(F.max("_metadata.file_modification_time")).first()[0]
        df = (
            conform_to_schema(raw, schemas.TLC_TRIPS_RAW)
            .withColumn("_source_file", F.lit(path))
            .withColumn("_file_modified_at", F.lit(mtime).cast("timestamp"))
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source", F.lit("tlc_trips"))
            .withColumn("_service", F.regexp_extract(F.lit(path), r"/(\w+)_tripdata_", 1))
        )
        df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)
        n = spark.table(target).filter(F.col("_source_file") == path).count()
        log.info("Loaded TLC file into bronze", extra=kv(file=path, rows=n))
        rows += n
    return rows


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
