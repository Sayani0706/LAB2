# README

## Lab 2 – End-to-End Data Pipeline (Airflow, Snowflake, dbt, Tableau

This project implements a simple end-to-end data pipeline using:

- **Airflow** for ETL  
- **Snowflake** for storage  
- **dbt** for ELT transformations  
- **Tableau Public** for visualization  

The dataset used is **historical weather data** from the **Open-Meteo API**, specifically hourly temperature readings for Berlin.

---

## 1. ETL (Airflow)

**DAG:** `etl_openmeteo_weather.py`

**Steps performed:**
1. **Extract** hourly weather data from the Open-Meteo API  
2. **Transform** JSON response into structured rows  
3. **Load** cleaned data into:
   ```
   RAW.WEATHER_HOURLY
   ```
4. Uses SQL transaction (BEGIN, TRUNCATE, INSERT, COMMIT) for idempotent loading  
5. Triggers the dbt ELT DAG after completion  

---

## 2. ELT (dbt)

**DAG:** `dbt_weather_dag.py`

dbt models created:

- `stg_weather_hourly.sql` – staging table  
- `fct_weather_day.sql` – daily aggregated fact table  
- `daily_metrics.sql` – 7-day moving average table  
- `daily_max_snapshot.sql` – snapshot for slowly changing values

**Output tables:**
```
ANALYTICS.FCT_WEATHER_DAY
ANALYTICS.DAILY_METRICS
ANALYTICS.DAILY_MAX_SNAPSHOT
```

dbt tests (unique, not_null, accepted_values) all passed.

---

## 3. Visualization (Tableau Public)

Since Tableau Public cannot connect directly to Snowflake, the following tables were exported as CSV:
- `FCT_WEATHER_DAY`
- `DAILY_METRICS`

Dashboard includes:
- Daily average temperature (line chart)  
- 7-day moving average (line chart)  
- Min vs Max temperature per day (bar chart)  
- Temperature category distribution (pie chart)  
- Date range filter  

---

## 4. Project Structure

```
Airflow_dbt/
├── dags/
│   ├── etl_openmeteo_weather.py
│   └── dbt_weather_dag.py
├── dbt/
│   ├── models/
│   ├── snapshots/
│   ├── dbt_project.yml
│   └── profiles.yml
├── docker-compose.yml
├── Dockerfile
└── README.md
```

---

## 5. How to Run

**Start Airflow + Scheduler**
```
docker compose up airflow-init
docker compose up -d
```

In Airflow UI:
1. Trigger `etl_openmeteo_weather`
2. dbt pipeline runs automatically (`dbt_weather_dag`)

**Run dbt manually (optional):**
```
docker compose exec airflow-webserver bash
cd /opt/airflow/dbt
dbt run
dbt test
dbt snapshot
```

---

## 6. Final Result

A working modern data pipeline:

- Automated ETL ingestion  
- Clean analytics tables in Snowflake  
- Tested & modeled with dbt  
- Visualized with Tableau  

This completes all Lab 2 requirements.
