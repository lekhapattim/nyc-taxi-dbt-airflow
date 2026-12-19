"""Daily NYC taxi pipeline: extract/load -> dbt run -> dbt test -> dbt docs.

The month to load defaults to two months before the run date (TLC
publishes with roughly that lag). Override per run from the Airflow UI
with conf {"month": "2026-10"}.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/opt/airflow/dbt"
SCRIPTS_DIR = "/opt/airflow/scripts"
# Inside compose, Postgres is reachable by service name, not localhost.
PG_ENV = {
    "PGHOST": "postgres",
    "PGPORT": "5432",
    "PGUSER": "taxi",
    "PGPASSWORD": "taxi",
    "PGDATABASE": "taxi",
}

default_args = {
    "owner": "lekha",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="nyc_taxi_pipeline",
    description="NYC TLC Yellow Taxi: Airflow load + dbt models + validation gates",
    start_date=datetime(2026, 12, 12),
    schedule="@daily",
    catchup=False,
    # Runs share one data/ download cache and one warehouse; overlapping
    # runs can corrupt each other's files and race the dbt models.
    # Queue instead of running in parallel.
    max_active_runs=1,
    default_args=default_args,
    tags=["dbt", "nyc-taxi"],
) as dag:
    extract_load = BashOperator(
        task_id="extract_load",
        bash_command=(
            "python {{ params.scripts }}/extract_load.py "
            "--month {{ dag_run.conf.get('month') or macros.ds_add(ds, -60)[:7] }} "
            "--data-dir /opt/airflow/data"
        ),
        params={"scripts": SCRIPTS_DIR},
        env=PG_ENV,
        retries=2,  # network download — the flakiest step gets extra tries
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir .",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && dbt test --profiles-dir .",
    )

    dbt_docs = BashOperator(
        task_id="dbt_docs",
        bash_command=f"cd {DBT_DIR} && dbt docs generate --profiles-dir .",
    )

    extract_load >> dbt_run >> dbt_test >> dbt_docs
