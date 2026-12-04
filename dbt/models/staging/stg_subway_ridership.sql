select
    transit_hour,
    transit_date,
    station_complex_id,
    station_complex,
    coalesce(borough, 'Unknown')            as borough,
    transit_mode,
    payment_method,
    fare_class_category,
    ridership,
    coalesce(transfers, 0)                  as transfers,
    latitude,
    longitude,
    _silver_updated_at
from {{ source('silver', 'subway_ridership_hourly') }}
