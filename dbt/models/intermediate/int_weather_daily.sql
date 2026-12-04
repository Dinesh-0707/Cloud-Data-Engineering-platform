select
    observed_date                                       as weather_date,
    round(avg(temperature_c), 1)                        as avg_temperature_c,
    round(min(temperature_c), 1)                        as min_temperature_c,
    round(max(temperature_c), 1)                        as max_temperature_c,
    round(sum(precipitation_mm), 1)                     as precipitation_mm,
    round(sum(snowfall_cm), 1)                          as snowfall_cm,
    round(max(wind_speed_kmh), 1)                       as max_wind_speed_kmh,
    sum(case when precipitation_mm >= 0.5 then 1 else 0 end) as wet_hours,
    case
        when sum(snowfall_cm) >= 1 then 'Snow'
        when sum(precipitation_mm) >= 10 then 'Heavy rain'
        when sum(precipitation_mm) >= 1 then 'Rain'
        else 'Dry'
    end                                                 as day_weather_category
from {{ ref('stg_weather_hourly') }}
group by observed_date
