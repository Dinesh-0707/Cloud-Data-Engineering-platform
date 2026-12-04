select
    source,
    run_id,
    status,
    window_start,
    window_end,
    records,
    round(bytes / 1048576.0, 2)                         as megabytes,
    size(files)                                         as file_count,
    cast(started_at as timestamp)                       as started_at,
    cast(finished_at as timestamp)                      as finished_at,
    unix_timestamp(cast(finished_at as timestamp))
      - unix_timestamp(cast(started_at as timestamp))   as duration_s,
    cast(cast(started_at as timestamp) as date)         as run_date
from {{ source('ops', 'ingestion_runs') }}
