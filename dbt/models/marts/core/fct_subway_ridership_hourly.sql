{{
  config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key=['transit_hour', 'station_complex_id'],
    partition_by=['transit_month'],
    post_hook=["{{ optimize_table(['transit_date', 'station_complex_id']) }}"]
  )
}}

-- Grain: one row per hour x station complex (payment methods / fare classes pivoted).
with ridership as (
    select *
    from {{ ref('stg_subway_ridership') }}
    where {{ incremental_lookback('transit_hour') }}
)

select
    transit_hour,
    transit_date,
    date_format(transit_hour, 'yyyy-MM')                as transit_month,
    cast(date_format(transit_hour, 'yyyyMMdd') as int)  as date_key,
    hour(transit_hour)                                  as hour_of_day,
    station_complex_id,
    sum(ridership)                                      as ridership,
    sum(transfers)                                      as transfers,
    sum(case when payment_method = 'omny' then ridership else 0 end)      as omny_ridership,
    sum(case when payment_method = 'metrocard' then ridership else 0 end) as metrocard_ridership,
    -- MTA reduced-fare programs: Fair Fare (low income) and Seniors & Disability
    sum(case when fare_class_category ilike '%fair fare%'
               or fare_class_category ilike '%seniors%'
             then ridership else 0 end)                 as reduced_fare_ridership,
    max(_silver_updated_at)                             as _updated_at
from ridership
group by transit_hour, transit_date, station_complex_id
