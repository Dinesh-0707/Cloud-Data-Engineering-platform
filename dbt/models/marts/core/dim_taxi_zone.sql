select
    z.location_id,
    z.zone,
    z.borough,
    b.borough_key,
    z.service_zone,
    z.zone in ('JFK Airport', 'LaGuardia Airport', 'Newark Airport') as is_airport
from {{ ref('stg_taxi_zones') }} z
left join {{ ref('dim_borough') }} b on z.borough = b.borough
