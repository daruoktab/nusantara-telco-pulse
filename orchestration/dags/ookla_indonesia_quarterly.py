"""Quarterly real-data pipeline: Ookla Open Data S3 Parquet -> BigQuery -> dbt."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"
GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "data-eng-porto")
UV = f"cd {PROJECT_DIR} && uv run --project {PROJECT_DIR}"


@dag(
    dag_id="ookla_indonesia_quarterly",
    description="Quarterly Ookla Open Data Indonesia tiles -> BigQuery -> dbt",
    schedule=None,
    start_date=datetime(2026, 7, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"quarter_date": Param("2026-07-01", type="string")},
    default_args={
        "owner": "data-eng",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=30),
    },
    tags=["telco", "ookla", "indonesia", "bigquery", "dbt"],
)
def ookla_indonesia_quarterly() -> None:
    fetch_ookla_indonesia = BashOperator(
        task_id="fetch_ookla_indonesia",
        bash_command=(
            f"{UV} python -m ingest.fetch_ookla "
            "--quarter-date {{ params.quarter_date }}"
        ),
    )

    load_bigquery_ookla = BashOperator(
        task_id="load_bigquery_ookla",
        bash_command=(
            f"{UV} python -m ingest.load_bigquery --project {GCP_PROJECT} "
            "--mode ookla --quarter-date {{ params.quarter_date }}"
        ),
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"{UV} dbt run --project-dir transform --profiles-dir transform",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"{UV} dbt test --project-dir transform --profiles-dir transform",
    )

    publish_run_log = BashOperator(
        task_id="publish_run_log",
        bash_command=(
            f"{UV} python -m ingest.publish_run_log --project {GCP_PROJECT} "
            "--date {{ ds }}"
        ),
    )

    fetch_ookla_indonesia >> load_bigquery_ookla >> dbt_run >> dbt_test >> publish_run_log


ookla_indonesia_quarterly()
