#!/usr/bin/env bash
# End-to-end pipeline test on a real slice of data:
#   1 day of MTA subway ridership (~70k rows, live API), 3 days of weather (live API),
#   1 month of yellow taxi trips (~3M rows, real TLC Parquet file).
#
# Phases (each followed by data checks in scripts/e2e_checks.py):
#   initial      ingest -> bronze -> silver -> dbt build
#   rerun        bronze + silver again with no new data: nothing may change (idempotency)
#   incremental  one more day of subway data + a replayed duplicate raw file:
#                only new rows are processed, the duplicate is absorbed by MERGE
#
# Usage: scripts/e2e.sh   (needs Java 17+, pip install -e ".[spark]" dbt-spark[session])
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
export MOBILITY_DATA_DIR="$ROOT/data-e2e"
export LAKE_ROOT="$MOBILITY_DATA_DIR/lake"
export MTA_MAX_DAYS_PER_RUN=1 WEATHER_MAX_DAYS_PER_RUN=3 TLC_MAX_MONTHS_PER_RUN=1
export MOBILITY_LOG_FORMAT=text SPARK_LOG_LEVEL=ERROR DBT_TARGET=local
DBT=${DBT:-dbt}
PY=${PYTHON:-python}

rm -rf "$ROOT/data-e2e"
mkdir -p "$MOBILITY_DATA_DIR/conf"

# Shared Spark config: the PySpark jobs and dbt's in-process Spark session must use the
# same Delta extensions, warehouse and Hive metastore to see each other's tables.
cat > "$MOBILITY_DATA_DIR/conf/spark-defaults.conf" <<EOF
spark.jars.packages                     io.delta:delta-spark_2.13:4.0.0
spark.sql.extensions                    io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog         org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.sql.warehouse.dir                 $MOBILITY_DATA_DIR/warehouse
spark.hadoop.javax.jdo.option.ConnectionURL jdbc:derby:;databaseName=$MOBILITY_DATA_DIR/metastore_db;create=true
spark.sql.session.timeZone              UTC
spark.sql.shuffle.partitions            8
spark.driver.memory                     6g
spark.ui.enabled                        false
EOF
export SPARK_CONF_DIR="$MOBILITY_DATA_DIR/conf"

annotate() {  # GitHub annotation (visible without logging in); no-op locally
  [[ -n "${GITHUB_ACTIONS:-}" ]] || return 0
  local msg
  # root-cause lines first (exceptions are often far above the end of a Spark log)
  msg=$( { grep -E "(Error|Exception|Caused by|FAIL|Failure in)" "$2" | grep -v "^\s*at " | head -15 || true
           echo "..."; tail -c 1500 "$2"; } | sed ':a;N;$!ba;s/%/%25/g;s/\r//g;s/\n/%0A/g')
  echo "::error title=e2e failed: $1::$msg"
}

step() {
  local name=$1; shift
  local out="$MOBILITY_DATA_DIR/step.log"
  echo "::group::$name"
  if "$@" >"$out" 2>&1; then
    cat "$out"; echo "::endgroup::"
  else
    cat "$out"; echo "::endgroup::"
    annotate "$name" "$out"
    exit 1
  fi
}

dbt_build() { (cd "$ROOT/dbt" && "$DBT" deps --quiet && "$DBT" build --target local --profiles-dir .); }

# ---- initial -----------------------------------------------------------------------
step "ingest (all sources)"   mobility ingest all
step "bronze"                 mobility bronze --source all
step "silver"                 mobility silver --source all
step "dbt build"              dbt_build
step "checks: initial"        "$PY" "$ROOT/scripts/e2e_checks.py" initial

# ---- rerun: idempotency ------------------------------------------------------------
step "bronze (rerun)"         mobility bronze --source all
step "silver (rerun)"         mobility silver --source all
step "checks: rerun"          "$PY" "$ROOT/scripts/e2e_checks.py" rerun

# ---- incremental + replay ----------------------------------------------------------
step "ingest (next MTA day)"  mobility ingest mta
first=$(ls "$LAKE_ROOT"/raw/mta_ridership/20240101T0000_20240102T0000/part-00000.jsonl)
mkdir -p "$LAKE_ROOT/raw/mta_ridership/replay_duplicate"
cp "$first" "$LAKE_ROOT/raw/mta_ridership/replay_duplicate/part-00000.jsonl"
step "bronze (incremental)"   mobility bronze --source all
step "silver (incremental)"   mobility silver --source all
step "dbt build (incremental)" dbt_build
step "checks: incremental"    "$PY" "$ROOT/scripts/e2e_checks.py" incremental

echo "End-to-end pipeline test passed."
