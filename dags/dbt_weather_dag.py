from airflow import DAG
from airflow.operators.bash import BashOperator
from pendulum import datetime

DBT_DIR = "/opt/airflow/dbt"
DBT_BIN = "/home/airflow/.local/bin/dbt"  # <- from `which dbt`

with DAG(
    dag_id="dbt_weather_dag",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    description="dbt run/test/snapshot for weather",
    tags=["dbt", "snowflake", "elt"],
) as dag:

    env = {
        "DBT_USER": "{{ conn.snowflake_conn.login }}",
        "DBT_PASSWORD": "{{ conn.snowflake_conn.password }}",
        "DBT_ACCOUNT": "{{ conn.snowflake_conn.extra_dejson.account }}",
        "DBT_DATABASE": "{{ conn.snowflake_conn.extra_dejson.database }}",
        "DBT_SCHEMA": "ANALYTICS",
        "DBT_ROLE": "{{ conn.snowflake_conn.extra_dejson.role }}",
        "DBT_WAREHOUSE": "{{ conn.snowflake_conn.extra_dejson.warehouse }}",
        "DBT_TYPE": "snowflake",
    }

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"set -euo pipefail; "
            f"{DBT_BIN} --version && "
            f"{DBT_BIN} run --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"
        ),
        env=env,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"set -euo pipefail; "
            f"{DBT_BIN} test --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"
        ),
        env=env,
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            f"set -euo pipefail; "
            f"{DBT_BIN} snapshot --project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"
        ),
        env=env,
    )

    dbt_run >> dbt_test >> dbt_snapshot
