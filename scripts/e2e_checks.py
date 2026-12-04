"""Data assertions for scripts/e2e.sh. Usage: e2e_checks.py initial|rerun|incremental

Counts from each phase are saved to $MOBILITY_DATA_DIR/e2e_counts.json so later phases can
compare against earlier ones. In GitHub Actions a markdown table is written to the job
summary.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from mobility.config import load_config
from mobility.spark.session import get_spark

SUBWAY_KEYS = "transit_hour, station_complex_id, payment_method, fare_class_category"

QUERIES = {
    "bronze_mta_rows": "select count(*) from bronze.mta_ridership",
    "bronze_tlc_rows": "select count(*) from bronze.tlc_trips",
    "bronze_weather_files": "select count(*) from bronze.weather",
    "silver_subway_rows": "select count(*) from silver.subway_ridership_hourly",
    "silver_subway_distinct_keys":
        f"select count(*) from (select distinct {SUBWAY_KEYS} from silver.subway_ridership_hourly)",
    "silver_subway_days": "select count(distinct transit_date) from silver.subway_ridership_hourly",
    "silver_subway_ridership": "select sum(ridership) from silver.subway_ridership_hourly",
    "silver_taxi_rows": "select count(*) from silver.taxi_trips",
    "silver_taxi_distinct_ids": "select count(distinct trip_id) from silver.taxi_trips",
    "quarantine_taxi_rows": "select count(*) from silver.taxi_trips_quarantine",
    "quarantine_subway_rows": "select count(*) from silver.subway_ridership_hourly_quarantine",
    "silver_weather_rows": "select count(*) from silver.weather_hourly",
    "silver_taxi_zones": "select count(*) from silver.taxi_zones",
    "gold_taxi_trips": "select sum(trips) from gold.fct_taxi_trips_hourly",
    "gold_subway_ridership": "select sum(ridership) from gold.fct_subway_ridership_hourly",
    "gold_daily_borough_rows": "select count(*) from gold.fct_daily_mobility_by_borough",
    "gold_hourly_citywide_rows": "select count(*) from gold.fct_mobility_hourly_citywide",
    "ops_dq_result_rows": "select count(*) from ops.dq_results",
    "ops_ingestion_runs": "select count(*) from ops.ingestion_runs",
}


def collect(spark) -> dict[str, int]:
    counts = {}
    for name, sql in QUERIES.items():
        table = sql.split(" from ")[-1].split(")")[0].split()[0]
        if not spark.catalog.tableExists(table):
            counts[name] = 0  # e.g. no quarantine table when no row failed a rule
            continue
        counts[name] = int(spark.sql(sql).collect()[0][0] or 0)
    return counts


def check(phase: str, now: dict[str, int], saved: dict[str, dict[str, int]]) -> list[str]:
    failures: list[str] = []

    def expect(cond: bool, msg: str) -> None:
        if not cond:
            failures.append(msg)

    # invariants that must hold after every phase
    for key in ["bronze_mta_rows", "bronze_tlc_rows", "silver_subway_rows", "silver_taxi_rows",
                "silver_weather_rows", "silver_taxi_zones", "gold_taxi_trips",
                "gold_subway_ridership", "gold_daily_borough_rows", "ops_dq_result_rows",
                "ops_ingestion_runs"]:
        expect(now[key] > 0, f"{key} is empty")
    expect(now["silver_subway_rows"] == now["silver_subway_distinct_keys"],
           "duplicate natural keys in silver.subway_ridership_hourly")
    expect(now["silver_taxi_rows"] == now["silver_taxi_distinct_ids"],
           "duplicate trip_id in silver.taxi_trips")
    expect(now["silver_taxi_rows"] + now["quarantine_taxi_rows"] <= now["bronze_tlc_rows"],
           "silver + quarantine taxi rows exceed bronze rows")
    expect(now["silver_taxi_rows"] >= 0.9 * now["bronze_tlc_rows"],
           "more than 10% of taxi rows lost between bronze and silver")
    expect(now["quarantine_taxi_rows"] > 0, "expected real TLC data to trip some quality rules")
    expect(now["gold_taxi_trips"] == now["silver_taxi_rows"],
           "gold taxi trips do not reconcile with silver")
    expect(now["gold_subway_ridership"] == now["silver_subway_ridership"],
           "gold subway ridership does not reconcile with silver")
    expect(now["silver_weather_rows"] == 72, "expected 72 hourly weather rows (3 days)")

    if phase == "initial":
        expect(now["silver_subway_days"] == 1, "expected exactly 1 day of subway data")
    elif phase == "rerun":
        before = saved["initial"]
        for key in QUERIES:
            if key.startswith("ops_"):
                continue
            expect(now[key] == before[key], f"{key} changed on a no-new-data rerun: "
                                            f"{before[key]} -> {now[key]}")
    elif phase == "incremental":
        before = saved["initial"]
        expect(now["silver_subway_days"] == 2, "expected the second subway day to be added")
        expect(now["silver_subway_rows"] > before["silver_subway_rows"],
               "silver subway did not grow after the incremental load")
        expect(now["bronze_mta_rows"] > before["bronze_mta_rows"] + 49_999,
               "bronze did not pick up the new day and the replayed file")
        expect(now["bronze_tlc_rows"] == before["bronze_tlc_rows"],
               "taxi bronze reprocessed files it had already seen")
        expect(now["silver_taxi_rows"] == before["silver_taxi_rows"],
               "taxi silver changed although no taxi data arrived")
    return failures


def write_summary(phase: str, now: dict[str, int], failures: list[str]) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    lines = [f"### e2e checks: {phase} {'✅' if not failures else '❌'}", "",
             "| metric | value |", "|---|---:|"]
    lines += [f"| {k} | {v:,} |" for k, v in now.items()]
    lines += [""] + [f"- ❌ {f}" for f in failures] + [""]
    with open(path, "a") as fh:
        fh.write("\n".join(lines) + "\n")


def main() -> int:
    phase = sys.argv[1]
    store = Path(os.environ["MOBILITY_DATA_DIR"]) / "e2e_counts.json"
    saved = json.loads(store.read_text()) if store.exists() else {}

    load_config()
    spark = get_spark("e2e-checks")
    now = collect(spark)
    spark.stop()

    saved[phase] = now
    store.write_text(json.dumps(saved, indent=2))
    print(json.dumps(now, indent=2))

    failures = check(phase, now, saved)
    write_summary(phase, now, failures)
    if failures:
        print("FAILED CHECKS:\n" + "\n".join(f"  - {f}" for f in failures))
        return 1
    print(f"All {phase} checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
