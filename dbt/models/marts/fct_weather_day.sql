{{ config(materialized='table') }}
with h as (select * from {{ ref('stg_weather_hourly') }})
select
  date,
  avg(temp_c) as avg_temp_c,
  max(temp_c) as max_temp_c,
  min(temp_c) as min_temp_c
from h
group by 1
