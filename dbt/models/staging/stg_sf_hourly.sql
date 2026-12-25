select
    ts as hour_ts,
    temp_f,
    rain_in,
    loaded_at
from {{ source('raw', 'sf_hourly') }}
