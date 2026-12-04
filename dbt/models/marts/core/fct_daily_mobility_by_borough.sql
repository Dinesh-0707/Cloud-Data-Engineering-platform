-- Headline mart for Power BI: daily subway vs taxi demand per borough, with weather.
with subway as (
    select
        f.transit_date                                  as activity_date,
        s.borough,
        sum(f.ridership)                                as subway_ridership,
        sum(f.omny_ridership)                           as omny_ridership,
        count(distinct f.station_complex_id)            as active_stations
    from {{ ref('fct_subway_ridership_hourly') }} f
    join {{ ref('dim_subway_station') }} s using (station_complex_id)
    group by 1, 2
),

taxi as (
    select
        f.pickup_date                                   as activity_date,
        z.borough,
        sum(f.trips)                                    as taxi_trips,
        sum(f.passengers)                               as taxi_passengers,
        sum(f.total_revenue)                            as taxi_revenue,
        sum(f.total_distance_mi)                        as taxi_distance_mi
    from {{ ref('fct_taxi_trips_hourly') }} f
    join {{ ref('dim_taxi_zone') }} z on f.pu_location_id = z.location_id
    group by 1, 2
),

combined as (
    select
        coalesce(s.activity_date, t.activity_date)      as activity_date,
        coalesce(s.borough, t.borough)                  as borough,
        coalesce(s.subway_ridership, 0)                 as subway_ridership,
        coalesce(s.omny_ridership, 0)                   as omny_ridership,
        coalesce(s.active_stations, 0)                  as active_stations,
        coalesce(t.taxi_trips, 0)                       as taxi_trips,
        coalesce(t.taxi_passengers, 0)                  as taxi_passengers,
        coalesce(t.taxi_revenue, 0)                     as taxi_revenue,
        coalesce(t.taxi_distance_mi, 0)                 as taxi_distance_mi
    from subway s
    full outer join taxi t
      on s.activity_date = t.activity_date and s.borough = t.borough
)

select
    cast(date_format(c.activity_date, 'yyyyMMdd') as int) as date_key,
    c.activity_date,
    b.borough_key,
    c.borough,
    c.subway_ridership,
    c.omny_ridership,
    c.active_stations,
    c.taxi_trips,
    c.taxi_passengers,
    round(c.taxi_revenue, 2)                            as taxi_revenue,
    round(c.taxi_distance_mi, 2)                        as taxi_distance_mi,
    round(c.subway_ridership / nullif(c.subway_ridership + c.taxi_passengers, 0), 4)
                                                        as subway_share,
    w.avg_temperature_c,
    w.precipitation_mm,
    w.snowfall_cm,
    w.day_weather_category
from combined c
left join {{ ref('dim_borough') }} b on c.borough = b.borough
left join {{ ref('int_weather_daily') }} w on c.activity_date = w.weather_date
