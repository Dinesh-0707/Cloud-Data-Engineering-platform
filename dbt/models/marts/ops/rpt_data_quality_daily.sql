select
    cast(checked_at as date)                            as check_date,
    dataset,
    rule,
    severity,
    sum(failed_rows)                                    as failed_rows,
    sum(total_rows)                                     as checked_rows,
    round(sum(failed_rows) / nullif(sum(total_rows), 0), 6) as failure_rate
from {{ source('ops', 'dq_results') }}
group by 1, 2, 3, 4
