-- One row per station complex; attributes from the most recent observation (SCD type 1).
with latest as (
    select
        station_complex_id,
        max_by(station_complex, transit_hour)           as station_complex,
        max_by(borough, transit_hour)                   as borough,
        max_by(latitude, transit_hour)                  as latitude,
        max_by(longitude, transit_hour)                 as longitude,
        min(transit_date)                               as first_seen_date,
        max(transit_date)                               as last_seen_date
    from {{ ref('stg_subway_ridership') }}
    group by station_complex_id
)

select
    l.*,
    b.borough_key
from latest l
left join {{ ref('dim_borough') }} b on l.borough = b.borough
