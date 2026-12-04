{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['pickup_hour', 'pu_location_id', 'service'],
    partition_by=['pickup_month'],
    post_hook=["{{ optimize_table(['pickup_date', 'pu_location_id']) }}"]
  )
}}

-- Grain: one row per pickup hour x pickup zone x service.
-- ~3M trips/month collapse to ~150k rows, small enough for Power BI Import mode.
with trips as (
    select *
    from {{ ref('stg_taxi_trips') }}
    where {{ incremental_lookback('pickup_at', 'pickup_hour') }}
)

select
    pickup_hour,
    cast(pickup_hour as date)                           as pickup_date,
    date_format(pickup_hour, 'yyyy-MM')                 as pickup_month,
    cast(date_format(pickup_hour, 'yyyyMMdd') as int)   as date_key,
    hour(pickup_hour)                                   as hour_of_day,
    pu_location_id,
    service,
    count(*)                                            as trips,
    sum(coalesce(passenger_count, 0))                   as passengers,
    round(sum(trip_distance_mi), 2)                     as total_distance_mi,
    round(sum(trip_duration_min), 2)                    as total_duration_min,
    round(sum(fare_amount), 2)                          as fare_amount,
    round(sum(tip_amount), 2)                           as tip_amount,
    round(sum(surcharges_amount), 2)                    as surcharges_amount,
    round(sum(total_amount), 2)                         as total_revenue,
    sum(case when payment_type = 1 then 1 else 0 end)   as card_trips,
    sum(case when payment_type = 2 then 1 else 0 end)   as cash_trips,
    max(_silver_updated_at)                             as _updated_at
from trips
group by pickup_hour, pu_location_id, service
