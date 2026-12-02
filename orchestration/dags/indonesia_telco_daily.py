"""Daily real-data pipeline: IODA + PeeringDB/RIPEstat -> BigQuery -> dbt -> run log."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/project"
GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "data-eng-porto")
UV = f"cd {PROJECT_DIR} && uv run --project {PROJECT_DIR}"


@dag(
    dag_id="indonesia_telco_daily",
    description=(
        "Daily real Indonesian telco telemetry (IODA + PeeringDB/RIPEstat) -> BigQuery -> dbt"
    ),
    schedule="@daily",
    start_date=datetime(2026, 11, 25, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-eng",
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(minutes=20),
    },
    tags=["telco", "indonesia", "bigquery", "dbt", "real-data"],
)
def indonesia_telco_daily() -> None:
    fetch_ioda_daily = BashOperator(
        task_id="fetch_ioda_daily",
        bash_command=f"{UV} python -m ingest.fetch_ioda --date {{{{ ds }}}}",
    )

    fetch_peering_ripestat = BashOperator(
        task_id="fetch_peering_ripestat",
        bash_command=f"{UV} python -m ingest.fetch_peering_ripestat --date {{{{ ds }}}}",
    )

    load_bigquery_daily = BashOperator(
        task_id="load_bigquery_daily",
        bash_command=(
            f"{UV} python -m ingest.load_bigquery --project {GCP_PROJECT} "
            "--mode daily --date {{ ds }}"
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

    build_bigquery_graph = BashOperator(
        task_id="build_bigquery_graph",
        bash_command=f"{UV} python -m graph.build_graph --project {GCP_PROJECT}",
    )

    publish_run_log = BashOperator(
        task_id="publish_run_log",
        bash_command=(
            f"{UV} python -m ingest.publish_run_log --project {GCP_PROJECT} --date {{{{ ds }}}}"
        ),
    )

    [fetch_ioda_daily, fetch_peering_ripestat] >> load_bigquery_daily
    load_bigquery_daily >> dbt_run >> dbt_test >> build_bigquery_graph >> publish_run_log


indonesia_telco_daily()
