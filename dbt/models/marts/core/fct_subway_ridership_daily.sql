-- Grain: one row per day x station complex. Small enough for Power BI Import mode
-- (~430 stations x 365 days); the hourly fact stays in Databricks for drill-down.
select
    transit_date,
    date_key,
    station_complex_id,
    sum(ridership)                                      as ridership,
    sum(transfers)                                      as transfers,
    sum(omny_ridership)                                 as omny_ridership,
    sum(metrocard_ridership)                            as metrocard_ridership,
    sum(reduced_fare_ridership)                         as reduced_fare_ridership,
    -- busiest hour of the day at this station
    max_by(hour_of_day, ridership)                      as peak_hour
from {{ ref('fct_subway_ridership_hourly') }}
group by transit_date, date_key, station_complex_id
