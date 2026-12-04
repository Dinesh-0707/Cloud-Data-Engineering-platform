-- City-wide hourly demand next to hourly weather: answers "how much does rain move
-- riders from subway to taxi?" at hour resolution.
with subway as (
    select transit_hour as activity_hour, sum(ridership) as subway_ridership
    from {{ ref('fct_subway_ridership_hourly') }}
    group by 1
),

taxi as (
    select pickup_hour as activity_hour, sum(trips) as taxi_trips,
           sum(total_revenue) as taxi_revenue
    from {{ ref('fct_taxi_trips_hourly') }}
    group by 1
)

select
    cast(date_format(coalesce(s.activity_hour, t.activity_hour), 'yyyyMMdd') as int) as date_key,
    coalesce(s.activity_hour, t.activity_hour)          as activity_hour,
    hour(coalesce(s.activity_hour, t.activity_hour))    as hour_of_day,
    coalesce(s.subway_ridership, 0)                     as subway_ridership,
    coalesce(t.taxi_trips, 0)                           as taxi_trips,
    round(coalesce(t.taxi_revenue, 0), 2)               as taxi_revenue,
    w.temperature_c,
    w.precipitation_mm,
    w.snowfall_cm,
    w.weather_condition,
    coalesce(w.precipitation_mm, 0) >= 0.5              as is_wet_hour
from subway s
full outer join taxi t on s.activity_hour = t.activity_hour
left join {{ ref('stg_weather_hourly') }} w
  on coalesce(s.activity_hour, t.activity_hour) = w.observed_hour
