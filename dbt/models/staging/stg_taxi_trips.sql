select
    t.trip_id,
    t.service,
    t.vendor_id,
    t.pickup_at,
    t.dropoff_at,
    date_trunc('hour', t.pickup_at)                     as pickup_hour,
    t.pickup_date,
    t.pu_location_id,
    t.do_location_id,
    t.passenger_count,
    t.trip_distance_mi,
    t.trip_duration_min,
    t.rate_code_id,
    coalesce(r.rate_code_name, 'Unknown')               as rate_code_name,
    t.payment_type,
    coalesce(p.payment_type_name, 'Unknown')            as payment_type_name,
    t.fare_amount,
    t.tip_amount,
    t.tolls_amount,
    t.total_amount,
    coalesce(t.congestion_surcharge, 0)
      + coalesce(t.airport_fee, 0)
      + coalesce(t.cbd_congestion_fee, 0)               as surcharges_amount,
    t._silver_updated_at
from {{ source('silver', 'taxi_trips') }} t
left join {{ ref('taxi_payment_types') }} p on t.payment_type = p.payment_type
left join {{ ref('taxi_rate_codes') }} r on t.rate_code_id = r.rate_code_id
