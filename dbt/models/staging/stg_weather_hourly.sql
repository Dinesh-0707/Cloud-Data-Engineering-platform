select
    observed_hour,
    observed_date,
    temperature_c,
    precipitation_mm,
    snowfall_cm,
    wind_speed_kmh,
    weather_code,
    -- WMO weather interpretation codes, grouped
    case
        when weather_code in (0, 1) then 'Clear'
        when weather_code in (2, 3) then 'Cloudy'
        when weather_code in (45, 48) then 'Fog'
        when weather_code between 51 and 67 or weather_code between 80 and 82 then 'Rain'
        when weather_code between 71 and 77 or weather_code in (85, 86) then 'Snow'
        when weather_code >= 95 then 'Thunderstorm'
        else 'Other'
    end                                     as weather_condition,
    _silver_updated_at
from {{ source('silver', 'weather_hourly') }}
