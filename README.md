#Pipeline Architecture
Open-Meteo API  
      ↓
Airflow ETL (Extract → Transform → Load)
      ↓
Snowflake: RAW.WEATHER_HOURLY
      ↓
dbt ELT (staging → fact → analytics → snapshot)
      ↓
Snowflake: ANALYTICS.FCT_WEATHER_DAY
           ANALYTICS.DAILY_METRICS
           ANALYTICS.DAILY_MAX_SNAPSHOT
      ↓
CSV Export → Tableau Public Dashboard

#Project Structure
Airflow_dbt/
│
├── dags/
│   ├── etl_openmeteo_weather.py
│   └── dbt_weather_dag.py
│
├── dbt/
│   ├── models/
│   │   ├── staging/stg_weather_hourly.sql
│   │   ├── marts/fct_weather_day.sql
│   │   ├── marts/daily_metrics.sql
│   │   ├── schema.yml
│   │   └── sources.yml
│   ├── snapshots/daily_max_snapshot.sql
│   ├── dbt_project.yml
│   └── profiles.yml
│
├── docker-compose.yml
├── Dockerfile
├── .gitignore
└── README.md

#Dataset Source
https://archive-api.open-meteo.com/v1/archive
?latitude=52.52
&longitude=13.41
&start_date=2025-11-08
&end_date=2025-11-22
&hourly=temperature_2m

#Data collected:
Timestamp (ts)
Hourly temperature (temperature_2m)
Lat/Lon/Timezone metadata

1. ETL Pipeline (Airflow)
DAG: etl_openmeteo_weather.py
Steps Performed
Extract
API call to Open-Meteo for historical hourly weather
JSON parsed into DataFrame
Timestamp converted to XCom-safe strings
Transform
Flatten arrays into rows
Add lat/lon/timezone
Select required fields
Load
Connect to Snowflake using SnowflakeHook
Load data into: RAW.WEATHER_HOURLY

Idempotent via transaction:
BEGIN
TRUNCATE
INSERT
COMMIT
ROLLBACK on error
Trigger
ETL DAG automatically triggers dbt DAG (dbt_weather_dag)
Outcome
Fresh, clean raw weather data stored in Snowflake RAW layer.

2. ELT Pipeline (dbt)
dbt DAG: dbt_weather_dag.py
Automatically runs:
dbt run
dbt test
dbt snapshot
Models
✔ Staging (stg_weather_hourly.sql)
Convert hourly weather to clean schema
Extract date/hour fields
Standardize naming and types
✔ Fact (fct_weather_day.sql)
Aggregates hourly data → daily metrics:
avg temperature
max temperature
min temperature
✔ Analytics (daily_metrics.sql)
Adds:
7-day moving average (avg_temp_ma7)
Additional analytic metrics
✔ Snapshot (daily_max_snapshot.sql)
Tracks evolving daily max temperature.
#Tests (schema.yml)
not_null
unique
accepted_values
source tests

#Output Tables
ANALYTICS.FCT_WEATHER_DAY
ANALYTICS.DAILY_METRICS
ANALYTICS.DAILY_MAX_SNAPSHOT

3. Visualization (Tableau Public)
Since Tableau Public cannot connect to Snowflake directly, CSV exports were created:
FCT_WEATHER_DAY.csv
DAILY_METRICS.csv
Dashboards Built
✔ Line Chart — Daily Average Temperature
✔ Bar Chart — Min vs Max Temperature
✔ Pie Chart — Temperature Category Distribution
Outcome
Interactive BI dashboard meeting lab visualization requirements.
