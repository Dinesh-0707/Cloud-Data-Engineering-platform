{{ config(severity='warn') }}
-- Volume anomaly check: flag days whose city-wide subway ridership is below 40% of the
-- trailing 28-day average for the same weekday (catches partial loads / API gaps).
with daily as (
    select transit_date, sum(ridership) as ridership
    from {{ ref('fct_subway_ridership_hourly') }}
    group by 1
),

scored as (
    select
        transit_date,
        ridership,
        avg(ridership) over (
            partition by dayofweek(transit_date)
            order by transit_date
            rows between 4 preceding and 1 preceding
        ) as baseline
    from daily
)

select *
from scored
where baseline is not null and ridership < 0.4 * baseline
