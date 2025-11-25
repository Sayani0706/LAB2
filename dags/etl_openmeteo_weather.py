# dags/etl_openmeteo_weather.py
from __future__ import annotations

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from datetime import datetime, timedelta, date
from typing import List, Dict, Any, Iterator
import requests
import pandas as pd

# ---------- Config ----------
SNOWFLAKE_CONN_ID = "snowflake_conn"
TARGET_TABLE = "RAW.WEATHER_HOURLY"

# Defaults (can be overridden by Airflow Variables of same names)
LAT = float(Variable.get("OPENMETEO_LAT", default_var="52.52"))
LON = float(Variable.get("OPENMETEO_LON", default_var="13.41"))
START_DATE = Variable.get("OPENMETEO_START", default_var="2025-11-08")
END_DATE   = Variable.get("OPENMETEO_END",   default_var="2025-11-22")
HOURLY_VARS = Variable.get("OPENMETEO_HOURLY", default_var="temperature_2m")
TIMEZONE = Variable.get("OPENMETEO_TZ", default_var="auto")

# Open-Meteo allows up to ~31 days per request; we'll chunk the range safely
MAX_DAYS_PER_CALL = 31

default_args = {
    "owner": "student",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

# ---------- Helpers ----------
def daterange_chunks(start: date, end: date, step_days: int = MAX_DAYS_PER_CALL) -> Iterator[tuple[date, date]]:
    """Yield (start, end) inclusive chunks no longer than step_days."""
    cur = start
    one = timedelta(days=1)
    while cur <= end:
        chunk_end = min(cur + timedelta(days=step_days - 1), end)
        yield cur, chunk_end
        cur = chunk_end + one

def _safe_df_to_rows(df: pd.DataFrame) -> List[Dict[str, Any]]:
    """
    Convert DataFrame to a list[dict] that is XCom-safe:
    - No pandas/numpy dtypes (convert to Python primitives)
    - Timestamps are converted to strings
    """
    # Ensure plain Python types
    out = df.copy()
    if pd.api.types.is_datetime64_any_dtype(out["ts"]):
        # stringify for XCom, Snowflake will cast back
        out["ts"] = out["ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
    # Ensure numeric columns are Python floats, not numpy types
    for c in ("lat", "lon", "temperature_2m"):
        if c in out.columns:
            out[c] = out[c].astype(float)
    out["tz"] = out["tz"].astype(str)
    return out.to_dict(orient="records")

# ---------- DAG ----------
with DAG(
    dag_id="etl_openmeteo_weather",
    description="ETL hourly weather from Open-Meteo into Snowflake (RAW)",
    start_date=datetime(2025, 1, 1),
    schedule=None,   # set to "0 7 * * *" if you want daily runs
    catchup=False,
    default_args=default_args,
    tags=["weather", "open-meteo", "snowflake", "elt"],
) as dag:

    @task(retries=2, retry_delay=timedelta(minutes=2))
    def extract_transform(lat: float, lon: float, start: str, end: str, hourly: str, tz: str) -> List[Dict[str, Any]]:
        """
        Pull hourly data from Open-Meteo in <=31-day chunks, flatten to tidy rows,
        and return XCom-safe list[dict].
        """
        url = "https://archive-api.open-meteo.com/v1/archive"
        start_d = date.fromisoformat(start)
        end_d = date.fromisoformat(end)

        frames: List[pd.DataFrame] = []

        for s, e in daterange_chunks(start_d, end_d, MAX_DAYS_PER_CALL):
            params = {
                "latitude": lat,
                "longitude": lon,
                "start_date": s.isoformat(),
                "end_date": e.isoformat(),
                "hourly": hourly,
                "timezone": tz,
            }
            r = requests.get(url, params=params, timeout=60)
            r.raise_for_status()
            j = r.json()

            # Basic sanity
            if "hourly" not in j or "time" not in j["hourly"]:
                continue

            h = j["hourly"]
            df = pd.DataFrame({"ts": pd.to_datetime(h["time"])})

            # Add requested hourly variables
            for k, v in h.items():
                if k != "time":
                    df[k] = v

            # Attach coordinates/timezone coming back from API (or fallbacks)
            df["lat"] = j.get("latitude", lat)
            df["lon"] = j.get("longitude", lon)
            df["tz"] = j.get("timezone", tz)

            # Keep only the columns we store in RAW
            keep = ["ts", "lat", "lon", "tz"]
            for col in hourly.split(","):
                col = col.strip()
                if col and col in df.columns:
                    keep.append(col)
            # We promised just temperature_2m in our RAW; if you add more later, extend the Snowflake table
            if "temperature_2m" not in df.columns:
                # create column if it wasn't returned (rare)
                df["temperature_2m"] = pd.NA

            frames.append(df[["ts", "lat", "lon", "tz", "temperature_2m"]])

        if not frames:
            return []

        all_df = pd.concat(frames, ignore_index=True)
        return _safe_df_to_rows(all_df)

    @task
    def load_snowflake(rows: List[Dict[str, Any]]) -> None:
        """Create RAW table if missing and load data transactionally (TRUNCATE+INSERT)."""
        if not rows:
            return

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)
        conn = hook.get_conn()
        cur = conn.cursor()
        try:
            cur.execute(
                f"""
                CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
                    ts TIMESTAMP,
                    lat FLOAT,
                    lon FLOAT,
                    tz STRING,
                    temperature_2m FLOAT
                );
                """
            )
            conn.autocommit = False
            cur.execute("BEGIN")
            cur.execute(f"TRUNCATE TABLE {TARGET_TABLE}")
            # Cast ts string back to TIMESTAMP on insert
            cur.executemany(
                f"""
                INSERT INTO {TARGET_TABLE} (ts, lat, lon, tz, temperature_2m)
                VALUES (TO_TIMESTAMP(%(ts)s), %(lat)s, %(lon)s, %(tz)s, %(temperature_2m)s)
                """,
                rows,
            )
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise
        finally:
            cur.close()
            conn.close()

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_weather",
        trigger_dag_id="dbt_weather_dag",  # must match your dbt DAG id
        wait_for_completion=False,
    )

    records = extract_transform(LAT, LON, START_DATE, END_DATE, HOURLY_VARS, TIMEZONE)
    loaded = load_snowflake(records)
    loaded >> trigger_dbt
