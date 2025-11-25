with src as (
  select ts, lat, lon, tz, temperature_2m
  from {{ source('raw_weather', 'weather_hourly') }}
)
select
  ts,
  cast(ts as date) as date,
  extract(hour from ts) as hour_of_day,
  lat, lon, tz,
  temperature_2m as temp_c
from src
