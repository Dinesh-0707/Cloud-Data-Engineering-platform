"""SparkSession factory and table/path naming that works on Databricks and locally.

* On Databricks the runtime owns the session; tables live in Unity Catalog
  (<catalog>.<layer>.<table>) and paths are s3:// external locations.
* Locally we run Spark with delta-spark and a Hive metastore under ./data so that the
  PySpark jobs and dbt (dbt-spark, session method) see the same tables.
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

from mobility.config import Config

LAYERS = ("bronze", "silver", "gold", "ops")


def is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark(app_name: str = "nyc-mobility") -> SparkSession:
    if is_databricks():
        return SparkSession.builder.getOrCreate()

    from delta import configure_spark_with_delta_pip

    data_dir = Path(os.environ.get("MOBILITY_DATA_DIR", "data")).resolve()
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(data_dir / "warehouse"))
        .config("spark.hadoop.javax.jdo.option.ConnectionURL",
                f"jdbc:derby:;databaseName={data_dir / 'metastore_db'};create=true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.sql.adaptive.enabled", "true")
        .enableHiveSupport()
    )
    extra_packages: list[str] = []
    if ol_url := os.environ.get("OPENLINEAGE_URL"):
        version = os.environ.get("OPENLINEAGE_SPARK_VERSION", "1.33.0")
        extra_packages.append(f"io.openlineage:openlineage-spark_2.13:{version}")
        builder = (
            builder.config("spark.extraListeners",
                           "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "http")
            .config("spark.openlineage.transport.url", ol_url)
            .config("spark.openlineage.namespace",
                    os.environ.get("OPENLINEAGE_NAMESPACE", "nyc-mobility"))
        )
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra_packages).getOrCreate()
    spark.sparkContext.setLogLevel(os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    return spark


def table_name(config: Config, layer: str, name: str) -> str:
    if layer not in LAYERS:
        raise ValueError(f"Unknown layer {layer}")
    return f"{config.catalog}.{layer}.{name}" if config.catalog else f"{layer}.{name}"


def lake_path(config: Config, *parts: str) -> str:
    root = config.lake_root.rstrip("/")
    if "://" not in root:
        root = str(Path(root).resolve())
    return "/".join([root, *[p.strip("/") for p in parts]])


def ensure_schemas(spark: SparkSession, config: Config) -> None:
    for layer in LAYERS:
        qualified = f"{config.catalog}.{layer}" if config.catalog else layer
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {qualified}")
