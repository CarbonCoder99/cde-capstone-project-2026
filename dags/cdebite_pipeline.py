"""CDEBite daily pipeline.

    extract (Postgres | S3 | Sheets) -> S3 raw zone -> load Snowflake RAW -> dbt run -> dbt test

Design rules
  - Idempotent: every task works on ONE data interval and replaces that partition, so a retry or a
    manual re-run never duplicates data.
  - Incremental: each daily run extracts only that day (Postgres by updated_at window, S3 by
    partition, with a short lookback for late files). The first run is the initial full load.
  - Sequential backfill (max_active_runs=1): runs must not overlap because the first run is special.
  - Retries with exponential back-off on every task; a failure alert goes to ALERT_WEBHOOK_URL.
  - dbt waits until the backfill has caught up (DBT_START_DATE, default 2026-11-01, the last day of
    data); from then on it runs after every daily load. Running tests on a half-loaded history would
    fail relationship checks for reasons that are not data problems.
"""
import os
from datetime import date, datetime, timedelta, timezone

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task
from airflow.sdk import CronDataIntervalTimetable

from cde_capstone_project.alerts import notify_failure

START = datetime(2026, 10, 1, tzinfo=timezone.utc)
END = datetime(2026, 11, 1, tzinfo=timezone.utc)  # last day with source data
INITIAL_DATE = START.date()

DBT_BIN = os.getenv("DBT_BIN", "/opt/dbt-venv/bin/dbt")
DBT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_ARGS = f"--project-dir {DBT_DIR} --profiles-dir {DBT_DIR}"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="cdebite_daily",
    description="Extract, load and transform CDEBite data (Postgres + S3 + Google Sheets -> Snowflake).",
    doc_md=__doc__,
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=START,
    end_date=END,
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["cdebite", "elt"],
) as dag:

    @task
    def extract_postgres(data_interval_start=None):
        from cde_capstone_project.extractors import postgres

        load_date = data_interval_start.date()
        postgres.run(load_date, initial=(load_date == INITIAL_DATE))

    @task
    def extract_s3(data_interval_start=None):
        from cde_capstone_project.extractors import s3_events

        s3_events.run(data_interval_start.date())

    @task
    def extract_gsheets(data_interval_start=None):
        from cde_capstone_project.extractors import gsheets

        gsheets.run(data_interval_start.date())

    @task
    def load_postgres(data_interval_start=None):
        from cde_capstone_project.loaders import snowflake_raw

        snowflake_raw.run(data_interval_start.date(), sources=["postgres"])

    @task
    def load_s3(data_interval_start=None):
        from cde_capstone_project.loaders import snowflake_raw

        snowflake_raw.run(data_interval_start.date(), sources=["s3"])

    @task
    def load_gsheets(data_interval_start=None):
        from cde_capstone_project.loaders import snowflake_raw

        snowflake_raw.run(data_interval_start.date(), sources=["gsheets"])

    @task.short_circuit
    def transform_is_due(data_interval_start=None) -> bool:
        first_transform_day = date.fromisoformat(os.getenv("DBT_START_DATE", "2026-11-01"))
        return data_interval_start.date() >= first_transform_day

    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT_BIN} run {DBT_ARGS}", append_env=True)
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT_BIN} test {DBT_ARGS}", append_env=True)

    pg_extract, s3_extract, gs_extract = extract_postgres(), extract_s3(), extract_gsheets()
    pg_load, s3_load, gs_load = load_postgres(), load_s3(), load_gsheets()

    pg_extract >> pg_load
    s3_extract >> s3_load
    gs_extract >> gs_load
    [pg_load, s3_load, gs_load] >> transform_is_due() >> dbt_run >> dbt_test