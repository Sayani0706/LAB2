{{ config(materialized='table') }}
with d as (select * from {{ ref('fct_weather_day') }})
select
  date,
  avg_temp_c, max_temp_c, min_temp_c,
  avg(avg_temp_c) over (order by date rows between 6 preceding and current row) as avg_temp_ma7
from d
