#!/usr/bin/env bash
# Build the Power BI sample dataset: run the real pipeline on January 2024
# (full month of subway ridership, weather and yellow taxi trips), then export the
# report's gold tables to powerbi/data/*.csv, and the dbt docs site to docs/dbt/.
#
# Usage: scripts/build_powerbi_data.sh   (Java 17+, pip install -e ".[spark]" dbt-spark[session])
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
export MOBILITY_DATA_DIR="$ROOT/data-powerbi"
export LAKE_ROOT="$MOBILITY_DATA_DIR/lake"
export MTA_MAX_DAYS_PER_RUN=31 WEATHER_MAX_DAYS_PER_RUN=31 TLC_MAX_MONTHS_PER_RUN=1
export MOBILITY_LOG_FORMAT=text SPARK_LOG_LEVEL=ERROR DBT_TARGET=local
DBT=${DBT:-dbt}
PY=${PYTHON:-python}

rm -rf "$ROOT/data-powerbi"
mkdir -p "$MOBILITY_DATA_DIR/conf"
sed "s#/opt/project/data#$MOBILITY_DATA_DIR#g; /spark.jars.ivy/d" \
  "$ROOT/docker/spark-defaults.conf" > "$MOBILITY_DATA_DIR/conf/spark-defaults.conf"
echo "spark.driver.memory 6g" >> "$MOBILITY_DATA_DIR/conf/spark-defaults.conf"
export SPARK_CONF_DIR="$MOBILITY_DATA_DIR/conf"

mobility ingest all
mobility bronze --source all
mobility silver --source all
(cd "$ROOT/dbt" && "$DBT" deps --quiet && "$DBT" build --target local --profiles-dir .)

# dbt documentation site (models, tests, column docs, lineage graph) as one static file
(cd "$ROOT/dbt" && "$DBT" docs generate --static --target local --profiles-dir .)
mkdir -p "$ROOT/docs/dbt"
cp "$ROOT/dbt/target/static_index.html" "$ROOT/docs/dbt/index.html"

rm -rf "$ROOT/powerbi/data"
"$PY" "$ROOT/scripts/export_gold.py" "$ROOT/powerbi/data"
echo "Power BI dataset written to powerbi/data/"
