"""Declarative quality rules. Pure Python (no Spark import) so they are easy to review/test.

Each rule is a Spark SQL boolean expression that must be TRUE for a valid row. A NULL
result counts as a failure.
  * severity="error": the row is quarantined and kept out of silver
  * severity="warn":  the row passes but the failure is counted in ops.dq_results
"""

from __future__ import annotations

from dataclasses import dataclass

SEVERITIES = ("error", "warn")


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str
    severity: str = "error"
    description: str = ""

    def __post_init__(self) -> None:
        if self.severity not in SEVERITIES:
            raise ValueError(f"Rule {self.name}: severity must be one of {SEVERITIES}")


NYC_BOROUGHS = ("Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island")
_boroughs_sql = ", ".join(f"'{b}'" for b in NYC_BOROUGHS)

SUBWAY_RULES = [
    Rule("transit_hour_not_null", "transit_hour IS NOT NULL"),
    Rule("station_id_not_null", "station_complex_id IS NOT NULL"),
    Rule("ridership_non_negative", "ridership >= 0"),
    Rule("transfers_non_negative", "transfers >= 0", "warn"),
    Rule("borough_known", f"borough IN ({_boroughs_sql})", "warn",
         "MTA occasionally publishes blank or unexpected borough values"),
    Rule("coordinates_in_nyc",
         "latitude BETWEEN 40.4 AND 41.0 AND longitude BETWEEN -74.3 AND -73.6", "warn"),
]

TAXI_RULES = [
    Rule("pickup_not_null", "pickup_at IS NOT NULL"),
    Rule("dropoff_after_pickup", "dropoff_at > pickup_at"),
    Rule("pickup_in_file_month", "pickup_month = source_month",
         description="TLC files contain stray records dated years before/after the file month"),
    Rule("duration_under_24h", "trip_duration_min <= 1440"),
    Rule("distance_non_negative", "trip_distance_mi >= 0"),
    Rule("total_non_negative", "total_amount >= 0",
         description="Negative totals are voids/disputes, not trips"),
    Rule("distance_plausible", "trip_distance_mi < 250", "warn"),
    Rule("known_pickup_zone", "pu_location_id BETWEEN 1 AND 263", "warn",
         "264/265 are TLC's 'unknown' zones"),
    Rule("passenger_count_plausible", "passenger_count IS NULL OR passenger_count BETWEEN 0 AND 8",
         "warn"),
]

WEATHER_RULES = [
    Rule("observed_hour_not_null", "observed_hour IS NOT NULL"),
    Rule("precipitation_non_negative", "precipitation_mm >= 0"),
    Rule("temperature_plausible", "temperature_c BETWEEN -35 AND 45", "warn"),
]


def validate_rules(rules: list[Rule]) -> None:
    names = [r.name for r in rules]
    dupes = {n for n in names if names.count(n) > 1}
    if dupes:
        raise ValueError(f"Duplicate rule names: {sorted(dupes)}")
