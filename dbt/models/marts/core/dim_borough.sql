-- Conformed borough dimension: the join point between subway (station borough)
-- and taxi (pickup zone borough) facts.
with boroughs as (
    select distinct borough from {{ ref('stg_taxi_zones') }}
    union
    select distinct borough from {{ ref('stg_subway_ridership') }}
)

select
    dense_rank() over (order by borough)                as borough_key,
    borough,
    borough in ('Manhattan', 'Brooklyn', 'Queens', 'Bronx', 'Staten Island')
                                                        as is_nyc_borough
from boroughs
where borough is not null
