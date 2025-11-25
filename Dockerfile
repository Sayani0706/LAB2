FROM apache/airflow:2.9.1


# Install dbt to system path so `dbt` is globally available
USER root
RUN pip install --no-cache-dir "dbt-core==1.8.*" "dbt-snowflake==1.8.*"
USER airflow
