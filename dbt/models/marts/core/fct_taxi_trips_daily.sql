-- Grain: one row per day x pickup zone x service. Small enough for Power BI Import mode
-- (~260 zones x 365 days); the hourly fact stays in Databricks for drill-down.
select
    pickup_date,
    date_key,
    pu_location_id,
    service,
    sum(trips)                                          as trips,
    sum(passengers)                                     as passengers,
    round(sum(total_distance_mi), 2)                    as total_distance_mi,
    round(sum(total_duration_min), 2)                   as total_duration_min,
    round(sum(fare_amount), 2)                          as fare_amount,
    round(sum(tip_amount), 2)                           as tip_amount,
    round(sum(total_revenue), 2)                        as total_revenue,
    sum(card_trips)                                     as card_trips,
    sum(cash_trips)                                     as cash_trips
from {{ ref('fct_taxi_trips_hourly') }}
group by pickup_date, date_key, pu_location_id, service
