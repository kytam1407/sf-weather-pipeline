{{ config(materialized='table') }}

with hourly as (
    select
        hour_ts::date as day,
        max(temp_f) as high_f,
        min(temp_f) as low_f,
        round(avg(temp_f)::numeric, 1) as avg_f,
        round(sum(rain_in)::numeric, 2) as total_rain_in
    from {{ ref('stg_sf_hourly') }}
    group by 1
)

select
    h.day,
    h.high_f,
    h.low_f,
    h.avg_f,
    h.total_rain_in,
    d.sunrise,
    d.sunset,
    round((extract(epoch from (d.sunset - d.sunrise)) / 3600)::numeric, 1) as daylight_hours
from hourly h
left join {{ ref('stg_sf_daily') }} d on d.day = h.day
