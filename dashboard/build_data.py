"""Build dashboard/data.json from the exported gold tables in powerbi/data/.

    python dashboard/build_data.py

The dashboard is a static page (index.html + data.json), so it can be hosted anywhere
for free (it is published on GitHub Pages). Aggregates are pre-shaped for the two
filters it offers: borough and day type (weekday / weekend).
"""

from __future__ import annotations

import csv
import json
from collections import defaultdict
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT.parent / "powerbi" / "data"
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]


def rows(name: str) -> list[dict]:
    with open(DATA / f"{name}.csv", newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def num(v: str) -> float:
    return float(v) if v not in ("", None) else 0.0


def day_type(d: str) -> str:
    return "weekend" if date.fromisoformat(d).weekday() >= 5 else "weekday"


def main() -> None:
    # ---- daily by borough ------------------------------------------------------------
    daily = [
        [r["activity_date"], r["borough"], int(num(r["subway_ridership"])),
         int(num(r["omny_ridership"])), int(num(r["taxi_trips"])),
         int(num(r["taxi_passengers"])), round(num(r["taxi_revenue"]), 2)]
        for r in rows("fct_daily_mobility_by_borough")
    ]
    daily.sort()

    # ---- hourly city-wide with weather ------------------------------------------------
    hourly = [
        [r["activity_hour"][:13], int(r["hour_of_day"]),
         day_type(r["activity_hour"][:10]), int(num(r["subway_ridership"])),
         int(num(r["taxi_trips"])), r["is_wet_hour"] == "true",
         round(num(r["precipitation_mm"]), 1), r["weather_condition"]]
        for r in rows("fct_mobility_hourly_citywide")
    ]
    hourly.sort()

    # ---- stations: station x day type ---------------------------------------------------
    stations = {r["station_complex_id"]: r for r in rows("dim_subway_station")}
    st_agg: dict[tuple, int] = defaultdict(int)
    for r in rows("fct_subway_ridership_daily"):
        st_agg[(r["station_complex_id"], day_type(r["transit_date"]))] += int(num(r["ridership"]))
    station_rows = [
        [stations[sid]["station_complex"], stations[sid]["borough"], dt, v]
        for (sid, dt), v in st_agg.items() if sid in stations
    ]

    # ---- pickup zones: zone x day type --------------------------------------------------
    zones = {r["location_id"]: r for r in rows("dim_taxi_zone")}
    z_agg: dict[tuple, list] = defaultdict(lambda: [0, 0.0])
    for r in rows("fct_taxi_trips_daily"):
        key = (r["pu_location_id"], day_type(r["pickup_date"]))
        z_agg[key][0] += int(num(r["trips"]))
        z_agg[key][1] += num(r["total_revenue"])
    zone_rows = [
        [zones[zid]["zone"], zones[zid]["borough"], dt, v[0], round(v[1], 2)]
        for (zid, dt), v in z_agg.items() if zid in zones and zones[zid]["zone"]
    ]

    # ---- pipeline / data quality --------------------------------------------------------
    dq: dict[tuple, list] = {}
    for r in rows("rpt_data_quality_daily"):
        key = (r["dataset"].split(".")[-1], r["rule"], r["severity"])
        agg = dq.setdefault(key, [0, 0])
        agg[0] += int(num(r["failed_rows"]))
        agg[1] = max(agg[1], int(num(r["checked_rows"])))
    dq_rows = sorted(([d, rule, sev, f, c] for (d, rule, sev), (f, c) in dq.items()),
                     key=lambda x: -x[3])
    runs = [[r["source"], r["status"], int(num(r["records"])), num(r["megabytes"])]
            for r in rows("rpt_pipeline_runs")]

    out = {
        "period": "January 2024",
        "boroughs": BOROUGHS,
        "daily": {"cols": ["date", "borough", "subway", "omny", "taxi", "taxi_pax", "revenue"],
                  "rows": daily},
        "hourly": {"cols": ["hour", "hour_of_day", "day_type", "subway", "taxi", "wet",
                            "precip_mm", "condition"], "rows": hourly},
        "stations": {"cols": ["station", "borough", "day_type", "ridership"],
                     "rows": station_rows},
        "zones": {"cols": ["zone", "borough", "day_type", "trips", "revenue"],
                  "rows": zone_rows},
        "dq": {"cols": ["table", "rule", "severity", "failed", "checked"], "rows": dq_rows},
        "runs": {"cols": ["source", "status", "records", "megabytes"], "rows": runs},
    }
    (ROOT / "data.json").write_text(json.dumps(out, separators=(",", ":")))
    size = (ROOT / "data.json").stat().st_size
    print(f"dashboard/data.json: {size / 1024:.0f} KB "
          f"({len(daily)} daily, {len(hourly)} hourly, {len(station_rows)} station, "
          f"{len(zone_rows)} zone rows)")


if __name__ == "__main__":
    main()
