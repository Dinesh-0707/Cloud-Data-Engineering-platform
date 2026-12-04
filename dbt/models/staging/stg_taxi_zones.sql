select
    location_id,
    case when borough in ('Unknown', 'N/A') or borough is null then 'Unknown' else borough end
        as borough,
    zone,
    service_zone
from {{ source('silver', 'taxi_zones') }}
