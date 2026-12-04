from datetime import datetime

import pytest

pytestmark = pytest.mark.spark


def test_subway_transform_casts_and_normalises(spark):
    from mobility.spark.silver import transform_subway

    raw = spark.createDataFrame(
        [("2024-01-05T08:00:00.000", "subway", "611", "Times Sq-42 St", " MANHATTAN ", "OMNY",
          "Metrocard - Full Fare", "1234.0", "12", "40.75", "-73.98", "f.jsonl",
          datetime(2024, 1, 6))],
        "transit_timestamp string, transit_mode string, station_complex_id string, "
        "station_complex string, borough string, payment_method string, "
        "fare_class_category string, ridership string, transfers string, latitude string, "
        "longitude string, _source_file string, _ingested_at timestamp",
    )
    row = transform_subway(raw).collect()[0]
    assert row.transit_hour == datetime(2024, 1, 5, 8)
    assert row.borough == "Manhattan" and row.payment_method == "omny"
    assert row.ridership == 1234 and row.transit_month == "2024-01"


def test_weather_transform_explodes_hourly_arrays(spark):
    from pyspark.sql import functions as F

    from mobility.spark.schemas import WEATHER_RAW
    from mobility.spark.silver import transform_weather

    raw = (
        spark.createDataFrame(
            [(40.7, -74.0, "America/New_York",
              (["2024-01-01T00:00", "2024-01-01T01:00"], [1.5, 2.0], [0.0, 0.4], [0.0, 0.0],
               [10.0, 12.0], [3.0, 61.0]))],
            WEATHER_RAW,
        )
        .withColumn("_source_file", F.lit("f"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    rows = transform_weather(raw).orderBy("observed_hour").collect()
    assert len(rows) == 2
    assert rows[1].observed_hour == datetime(2024, 1, 1, 1)
    assert rows[1].precipitation_mm == 0.4 and rows[1].weather_code == 61


def test_taxi_transform_derives_ids_and_quality_columns(spark):
    from pyspark.sql import functions as F

    from mobility.quality.rules import TAXI_RULES
    from mobility.quality.spark_checks import apply_rules
    from mobility.spark.schemas import TLC_TRIPS_RAW
    from mobility.spark.silver import transform_taxi

    def trip(pickup, dropoff, total):
        return (2, pickup, dropoff, 1.0, 2.5, 1.0, "N", 161, 237, 1, 12.0, 1.0, 0.5, 3.0, 0.0,
                1.0, total, 2.5, 0.0, None)

    raw = (
        spark.createDataFrame(
            [trip(datetime(2024, 1, 3, 8, 0), datetime(2024, 1, 3, 8, 20), 20.0),
             trip(datetime(2024, 1, 3, 9, 0), datetime(2024, 1, 3, 8, 50), 20.0),  # time travel
             trip(datetime(2008, 12, 31, 23, 0), datetime(2009, 1, 1, 0, 5), 20.0)],  # stray
            TLC_TRIPS_RAW,
        )
        .withColumn("_source_file", F.lit("s3://lake/raw/tlc_trips/yellow/2024/"
                                          "yellow_tripdata_2024-01.parquet"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_service", F.lit("yellow"))
    )
    out = transform_taxi(raw).cache()
    first = out.orderBy("pickup_at").collect()[1]
    assert first.trip_duration_min == 20.0 and first.source_month == "2024-01"
    assert len(first.trip_id) == 64

    valid, quarantine, report = apply_rules(out, TAXI_RULES, "taxi")
    assert valid.count() == 1
    assert report.rule_failures["dropoff_after_pickup"] == 1
    assert report.rule_failures["pickup_in_file_month"] == 1


def test_quality_rules_split_valid_and_quarantine(spark):
    from mobility.quality.rules import Rule
    from mobility.quality.spark_checks import apply_rules

    df = spark.createDataFrame([(1, 5.0), (2, -1.0), (3, None), (4, 500.0)],
                               "id int, amount double")
    rules = [Rule("amount_non_negative", "amount >= 0"),
             Rule("amount_small", "amount < 100", "warn")]
    valid, quarantine, report = apply_rules(df, rules, "test")

    assert sorted(r.id for r in valid.collect()) == [1, 4]  # warn rule does not quarantine
    q = {r.id: r._dq_errors for r in quarantine.collect()}
    assert q == {2: ["amount_non_negative"], 3: ["amount_non_negative"]}  # NULL fails
    assert report.total_rows == 4 and report.error_rows == 2
    assert report.rule_failures == {"amount_non_negative": 2, "amount_small": 2}


def test_latest_per_key_keeps_most_recent(spark):
    from mobility.spark.silver import latest_per_key

    df = spark.createDataFrame(
        [("a", 1, datetime(2024, 1, 1)), ("a", 2, datetime(2024, 1, 2)),
         ("b", 3, datetime(2024, 1, 1))],
        "k string, v int, _ingested_at timestamp")
    assert sorted((r.k, r.v) for r in latest_per_key(df, ["k"]).collect()) == [("a", 2), ("b", 3)]


def test_conform_to_schema_handles_tlc_type_drift(spark):
    """2024 files use int32/int64 where 2023 used int64/double, and renamed airport_fee."""
    from mobility.spark.bronze import conform_to_schema
    from mobility.spark.schemas import TLC_TRIPS_RAW

    df_2024 = spark.createDataFrame(
        [(2, 1, 1, 161, 3.5)],
        "VendorID int, passenger_count bigint, RatecodeID bigint, PULocationID int, "
        "airport_fee double",
    )
    out = conform_to_schema(df_2024, TLC_TRIPS_RAW)
    assert out.schema == TLC_TRIPS_RAW
    row = out.collect()[0]
    assert row.VendorID == 2 and row.passenger_count == 1.0 and row.PULocationID == 161
    assert row.Airport_fee == 3.5  # matched case-insensitively
    assert row.cbd_congestion_fee is None  # column absent before 2025
