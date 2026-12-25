select
    date as day,
    sunrise,
    sunset,
    loaded_at
from {{ source('raw', 'sf_daily') }}
