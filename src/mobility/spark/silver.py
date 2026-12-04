"""Silver layer: typed, cleansed, de-duplicated, conformed tables.

Incremental processing: each job streams *new* rows from its bronze Delta table
(availableNow) and handles every micro-batch with ``foreachBatch``:

    transform -> quality rules -> quarantine bad rows -> enforce threshold
              -> dedupe on natural key -> MERGE into silver -> log DQ results

MERGE makes the layer idempotent: replaying a raw file (an ingestion retry, or a backfill)
updates rows instead of duplicating them.

Timestamps: MTA, TLC and Open-Meteo (requested in America/New_York) all publish NYC
local wall-clock time. With the session timezone set to UTC they are stored unshifted,
so all three sources join on the same local hour.
"""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from mobility.config import Config
from mobility.logging_utils import current_run_id, get_logger, kv, timed
from mobility.quality.report import enforce
from mobility.quality.rules import SUBWAY_RULES, TAXI_RULES, WEATHER_RULES, Rule
from mobility.quality.spark_checks import DQ_RESULTS_SCHEMA, apply_rules
from mobility.spark.schemas import WEATHER_VARIABLES
from mobility.spark.session import lake_path, table_name

log = get_logger(__name__)


# --------------------------------------------------------------------------- transforms
# Pure DataFrame -> DataFrame functions: unit-testable with a local SparkSession.

def transform_subway(df: DataFrame) -> DataFrame:
    def to_long(c: str):
        return F.round(F.col(c).cast("double")).cast("long")

    return (
        df.select(
            F.to_timestamp("transit_timestamp").alias("transit_hour"),
            F.trim("transit_mode").alias("transit_mode"),
            F.trim("station_complex_id").alias("station_complex_id"),
            F.trim("station_complex").alias("station_complex"),
            F.initcap(F.lower(F.trim("borough"))).alias("borough"),
            F.lower(F.trim("payment_method")).alias("payment_method"),
            F.trim("fare_class_category").alias("fare_class_category"),
            to_long("ridership").alias("ridership"),
            to_long("transfers").alias("transfers"),
            F.col("latitude").cast("double").alias("latitude"),
            F.col("longitude").cast("double").alias("longitude"),
            "_source_file",
            "_ingested_at",
        )
        .withColumn("transit_date", F.to_date("transit_hour"))
        .withColumn("transit_month", F.date_format("transit_hour", "yyyy-MM"))
    )


def transform_taxi(df: DataFrame) -> DataFrame:
    pickup = F.col("tpep_pickup_datetime").cast("timestamp")
    dropoff = F.col("tpep_dropoff_datetime").cast("timestamp")
    money = ["fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
             "improvement_surcharge", "congestion_surcharge", "cbd_congestion_fee",
             "total_amount"]
    out = df.select(
        F.col("_service").alias("service"),
        F.col("VendorID").cast("int").alias("vendor_id"),
        pickup.alias("pickup_at"),
        dropoff.alias("dropoff_at"),
        F.col("passenger_count").cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance_mi"),
        F.col("RatecodeID").cast("int").alias("rate_code_id"),
        F.col("store_and_fwd_flag"),
        F.col("PULocationID").cast("int").alias("pu_location_id"),
        F.col("DOLocationID").cast("int").alias("do_location_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        *[F.col(c).cast("double").alias(c) for c in money],
        F.col("Airport_fee").cast("double").alias("airport_fee"),
        F.regexp_extract("_source_file", r"(\d{4}-\d{2})\.parquet$", 1).alias("source_month"),
        "_source_file",
        "_ingested_at",
    )
    return (
        out.withColumn("pickup_date", F.to_date("pickup_at"))
        .withColumn("pickup_month", F.date_format("pickup_at", "yyyy-MM"))
        .withColumn(
            "trip_duration_min",
            F.round((F.unix_timestamp("dropoff_at") - F.unix_timestamp("pickup_at")) / 60.0, 2),
        )
        # TLC publishes no trip id: derive a deterministic one from the record's identity
        .withColumn(
            "trip_id",
            F.sha2(
                F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in [
                    "service", "vendor_id", "pickup_at", "dropoff_at", "pu_location_id",
                    "do_location_id", "trip_distance_mi", "total_amount", "passenger_count"]]),
                256,
            ),
        )
    )


def transform_weather(df: DataFrame) -> DataFrame:
    cols = ["time", *WEATHER_VARIABLES]
    flat = df.select("latitude", "longitude", "_source_file", "_ingested_at",
                     *[F.col(f"hourly.{c}").alias(c) for c in cols])
    exploded = flat.select("latitude", "longitude", "_source_file", "_ingested_at",
                           F.explode(F.arrays_zip(*cols)).alias("h"))
    return exploded.select(
        F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm").alias("observed_hour"),
        F.col("h.temperature_2m").alias("temperature_c"),
        F.col("h.precipitation").alias("precipitation_mm"),
        F.col("h.snowfall").alias("snowfall_cm"),
        F.col("h.wind_speed_10m").alias("wind_speed_kmh"),
        F.col("h.weather_code").cast("int").alias("weather_code"),
        "latitude",
        "longitude",
        "_source_file",
        "_ingested_at",
    ).withColumn("observed_date", F.to_date("observed_hour"))


def latest_per_key(df: DataFrame, keys: list[str], order_col: str = "_ingested_at"
                   ) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")


# --------------------------------------------------------------------------- writers

def merge_into(spark: SparkSession, df: DataFrame, target: str, keys: list[str],
               partition_col: str | None = None) -> None:
    """Upsert `df` into Delta table `target`, creating it on first run."""
    if not spark.catalog.tableExists(target):
        writer = df.write.format("delta")
        if partition_col:
            writer = writer.partitionBy(partition_col)
        writer.saveAsTable(target)
        return

    from delta.tables import DeltaTable

    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    if partition_col:
        # Restrict the target scan to the partitions touched by this batch
        values = [r[0] for r in df.select(partition_col).distinct().collect()]
        if values:
            in_list = ", ".join(f"'{v}'" for v in values)
            condition += f" AND t.{partition_col} IN ({in_list})"
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def append_table(df: DataFrame, target: str) -> None:
    df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(target)


# --------------------------------------------------------------------------- pipeline

class SilverJob:
    def __init__(self, name: str, bronze: str, transform: Callable[[DataFrame], DataFrame],
                 rules: list[Rule], keys: list[str], partition_col: str | None):
        self.name = name
        self.bronze = bronze
        self.transform = transform
        self.rules = rules
        self.keys = keys
        self.partition_col = partition_col


SILVER_JOBS = {
    "subway_ridership_hourly": SilverJob(
        "subway_ridership_hourly", "mta_ridership", transform_subway, SUBWAY_RULES,
        ["transit_hour", "station_complex_id", "payment_method", "fare_class_category"],
        "transit_month",
    ),
    "taxi_trips": SilverJob(
        "taxi_trips", "tlc_trips", transform_taxi, TAXI_RULES, ["trip_id"], "pickup_month",
    ),
    "weather_hourly": SilverJob(
        "weather_hourly", "weather", transform_weather, WEATHER_RULES, ["observed_hour"], None,
    ),
}


def _process_batch(spark: SparkSession, config: Config, job: SilverJob, batch: DataFrame,
                   batch_id: int) -> None:
    target = table_name(config, "silver", job.name)
    transformed = job.transform(batch).persist()
    try:
        valid, quarantine, report = apply_rules(transformed, job.rules, target, batch_id,
                                                current_run_id())
        if report.total_rows == 0:
            return
        # Always record results and keep the evidence before deciding to fail the batch
        spark.createDataFrame(report.to_rows(), DQ_RESULTS_SCHEMA).write.format("delta") \
            .mode("append").saveAsTable(table_name(config, "ops", "dq_results"))
        if report.error_rows:
            append_table(quarantine, table_name(config, "silver", f"{job.name}_quarantine"))
        log.info("Quality checks evaluated", extra=kv(
            dataset=target, batch_id=batch_id, total_rows=report.total_rows,
            error_rows=report.error_rows, error_ratio=round(report.error_ratio, 4),
            failures={k: v for k, v in report.rule_failures.items() if v}))
        enforce(report, float(config.quality.get("max_error_ratio", 0.1)))

        clean = latest_per_key(valid, job.keys).withColumn("_silver_updated_at",
                                                           F.current_timestamp())
        merge_into(spark, clean, target, job.keys, job.partition_col)
    finally:
        transformed.unpersist()


def run_silver_job(spark: SparkSession, config: Config, name: str) -> None:
    job = SILVER_JOBS[name]
    source = table_name(config, "bronze", job.bronze)
    if not spark.catalog.tableExists(source):
        log.warning("Bronze table missing, skipping", extra=kv(source=source))
        return
    query = (
        spark.readStream.table(source)
        .writeStream.foreachBatch(lambda df, bid: _process_batch(spark, config, job, df, bid))
        .option("checkpointLocation", lake_path(config, "_checkpoints", "silver", name))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def run_taxi_zones(spark: SparkSession, config: Config) -> None:
    src = spark.table(table_name(config, "bronze", "taxi_zones"))
    df = src.select(
        F.col("LocationID").alias("location_id"),
        F.trim("Borough").alias("borough"),
        F.trim("Zone").alias("zone"),
        F.trim("service_zone").alias("service_zone"),
        F.current_timestamp().alias("_silver_updated_at"),
    ).dropDuplicates(["location_id"])
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(table_name(config, "silver", "taxi_zones")))


def run_silver(spark: SparkSession, config: Config, source: str = "all") -> None:
    names = [*SILVER_JOBS, "taxi_zones"] if source == "all" else [source]
    for name in names:
        with timed(log, f"silver_{name}", layer="silver", table=name):
            if name == "taxi_zones":
                run_taxi_zones(spark, config)
            else:
                run_silver_job(spark, config, name)
