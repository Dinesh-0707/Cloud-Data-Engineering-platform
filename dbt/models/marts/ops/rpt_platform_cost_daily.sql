select
    usage_date,
    date_format(usage_date, 'yyyy-MM')                  as usage_month,
    platform,
    service,
    round(cost_usd, 2)                                  as cost_usd,
    round(sum(cost_usd) over (
        partition by date_format(usage_date, 'yyyy-MM')
        order by usage_date
        rows between unbounded preceding and current row
    ), 2)                                               as running_total_platform_usd
from {{ source('ops', 'cost_daily') }}
