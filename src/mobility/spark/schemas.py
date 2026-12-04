"""Explicit raw-file schemas. Declaring them (instead of inferring) keeps streaming reads
stable across files and makes schema drift visible: unexpected columns land in
_rescued_data with Auto Loader on Databricks."""

from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Socrata returns every value as a JSON string; casting happens in silver.
MTA_RIDERSHIP_RAW = StructType(
    [
        StructField(c, StringType())
        for c in [
            "transit_timestamp",
            "transit_mode",
            "station_complex_id",
            "station_complex",
            "borough",
            "payment_method",
            "fare_class_category",
            "ridership",
            "transfers",
            "latitude",
            "longitude",
        ]
    ]
)

WEATHER_VARIABLES = ["temperature_2m", "precipitation", "snowfall", "wind_speed_10m",
                     "weather_code"]

WEATHER_RAW = StructType(
    [
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
        StructField("timezone", StringType()),
        StructField(
            "hourly",
            StructType(
                [StructField("time", ArrayType(StringType()))]
                + [StructField(v, ArrayType(DoubleType())) for v in WEATHER_VARIABLES]
            ),
        ),
    ]
)

# TLC changed physical types over the years (e.g. passenger_count double vs long);
# the widest common type is declared here.
TLC_TRIPS_RAW = StructType(
    [
        StructField("VendorID", LongType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("tpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count", DoubleType()),
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", DoubleType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", LongType()),
        StructField("DOLocationID", LongType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
        StructField("cbd_congestion_fee", DoubleType()),
    ]
)

TAXI_ZONES_RAW = StructType(
    [
        StructField("LocationID", IntegerType()),
        StructField("Borough", StringType()),
        StructField("Zone", StringType()),
        StructField("service_zone", StringType()),
    ]
)

INGESTION_MANIFEST = StructType(
    [
        StructField("source", StringType()),
        StructField("run_id", StringType()),
        StructField("status", StringType()),
        StructField("window_start", StringType()),
        StructField("window_end", StringType()),
        StructField("records", LongType()),
        StructField("bytes", LongType()),
        StructField("files", ArrayType(StringType())),
        StructField("started_at", StringType()),
        StructField("finished_at", StringType()),
    ]
)
