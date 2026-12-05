"""Export the gold tables used by the Power BI report to CSV, plus their schema.

Usage: export_gold.py <output_dir>

Writes one <table>.csv per table (header row, UTF-8, ISO dates, `yyyy-MM-dd HH:mm:ss`
timestamps, empty string for NULL) and _schema.json with column names, Spark types and
row counts. powerbi/generate_model.py turns _schema.json into the semantic model, so the
model's columns always match the data exactly.
"""

from __future__ import annotations

import json
import shutil
import sys
import tempfile
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

from mobility.config import load_config
from mobility.spark.session import get_spark, table_name

TABLES = [
    "dim_date",
    "dim_borough",
    "dim_taxi_zone",
    "dim_subway_station",
    "fct_daily_mobility_by_borough",
    "fct_mobility_hourly_citywide",
    "fct_subway_ridership_daily",
    "fct_taxi_trips_daily",
    "rpt_pipeline_runs",
    "rpt_data_quality_daily",
    "rpt_platform_cost_daily",
]


def main() -> int:
    out = Path(sys.argv[1]).resolve()
    out.mkdir(parents=True, exist_ok=True)
    config = load_config()
    spark = get_spark("export-gold")
    schema: dict[str, dict] = {}

    for name in TABLES:
        df = spark.table(table_name(config, "gold", name))
        # dim_date spans 2022-2027; keep the report's calendar to the years with data
        if name == "dim_date":
            df = df.filter(F.year("date_day").between(2024, 2025))
        # Format timestamps explicitly so Power Query parses them as plain datetimes
        for field in df.schema.fields:
            if isinstance(field.dataType, TimestampType):
                df = df.withColumn(field.name,
                                   F.date_format(field.name, "yyyy-MM-dd HH:mm:ss"))
        sort_cols = [c for c in df.columns if c.endswith(("_date", "_hour", "date_day"))][:1]
        if sort_cols:
            df = df.orderBy(*sort_cols)

        tmp = Path(tempfile.mkdtemp())
        (df.coalesce(1).write.mode("overwrite").option("header", "true")
           .option("emptyValue", "").option("nullValue", "").option("encoding", "UTF-8")
           .csv(str(tmp / name)))
        part = next((tmp / name).glob("part-*.csv"))
        shutil.move(str(part), out / f"{name}.csv")
        shutil.rmtree(tmp)

        source_types = dict(spark.table(table_name(config, "gold", name)).dtypes)
        schema[name] = {
            "rows": df.count(),
            "columns": [[c, source_types[c]] for c in df.columns],
        }
        print(f"{name}: {schema[name]['rows']:,} rows")

    (out / "_schema.json").write_text(json.dumps(schema, indent=2) + "\n")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
