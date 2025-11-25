{% snapshot daily_max_snapshot %}
{{
  config(
    target_database=env_var('DBT_DATABASE'),
    target_schema='ANALYTICS',
    unique_key='date',
    strategy='check',
    check_cols=['max_temp_c']
  )
}}
select * from {{ ref('fct_weather_day') }}
{% endsnapshot %}
