-- Reconciliation: the gold hourly fact must account for every silver trip, per day.
-- Returns offending days (a passing test returns zero rows).
with silver as (
    select pickup_date, count(*) as trips
    from {{ ref('stg_taxi_trips') }}
    group by 1
),

gold as (
    select pickup_date, sum(trips) as trips
    from {{ ref('fct_taxi_trips_hourly') }}
    group by 1
)

select s.pickup_date, s.trips as silver_trips, g.trips as gold_trips
from silver s
left join gold g using (pickup_date)
where g.trips is null or g.trips <> s.trips
