"""Publish structured pipeline run metrics from BigQuery to logs/run_logs/."""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

from google.cloud import bigquery


def _scalar_count(
    client: bigquery.Client,
    sql: str,
    params: list[bigquery.ScalarQueryParameter] | None = None,
) -> tuple[int, int]:
    job_config = bigquery.QueryJobConfig(query_parameters=params or [])
    job = client.query(sql, job_config=job_config)
    rows = list(job.result())
    val = int(rows[0][0]) if rows else 0
    bytes_proc = int(job.total_bytes_processed or 0)
    return val, bytes_proc


def publish_run_log(
    project: str,
    location: str,
    run_date: date,
    out_dir: Path,
) -> Path:
    """Query BigQuery row counts and write a structured run-log JSON artifact."""
    client = bigquery.Client(project=project, location=location)
    day_param = [bigquery.ScalarQueryParameter("day", "DATE", run_date.isoformat())]

    raw_signals, b1 = _scalar_count(
        client,
        f"SELECT COUNT(*) FROM `{project}.telco_pulse_raw.raw_ioda_signals` "
        "WHERE signal_date = @day",
        day_param,
    )
    raw_probes, b2 = _scalar_count(
        client,
        f"SELECT COUNT(*) FROM `{project}.telco_pulse_raw.raw_ioda_probes` "
        "WHERE signal_date = @day",
        day_param,
    )
    dim_operators, b3 = _scalar_count(
        client, f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.dim_operator`"
    )
    daily_kpis, b4 = _scalar_count(
        client,
        f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.agg_operator_daily_kpi` "
        "WHERE signal_date = @day",
        day_param,
    )
    benchmark_rows, b5 = _scalar_count(
        client, f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.mart_ioh_competitive_benchmark`"
    )
    ookla_tiles, b6 = _scalar_count(
        client, f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.fct_ookla_indonesia`"
    )
    co_peering_rows, b7 = _scalar_count(
        client, f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.mart_graph_co_peering`"
    )
    colocation_rows, b8 = _scalar_count(
        client, f"SELECT COUNT(*) FROM `{project}.telco_pulse_marts.mart_graph_colocation`"
    )

    payload = {
        "pipeline": "nusantara-telco-pulse",
        "project": project,
        "location": location,
        "run_date": run_date.isoformat(),
        "status": "success",
        "published_at_utc": datetime.now(tz=timezone.utc).isoformat(),
        "counts": {
            "raw_ioda_signals_for_date": raw_signals,
            "raw_ioda_probes_for_date": raw_probes,
            "dim_operator": dim_operators,
            "agg_operator_daily_kpi_for_date": daily_kpis,
            "mart_ioh_competitive_benchmark": benchmark_rows,
            "fct_ookla_indonesia": ookla_tiles,
            "mart_graph_co_peering": co_peering_rows,
            "mart_graph_colocation": colocation_rows,
        },
        "finops": {
            "audit_query_bytes_processed": b1 + b2 + b3 + b4 + b5 + b6 + b7 + b8,
        },
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{run_date.isoformat()}.json"
    out_path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return out_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=os.getenv("GCP_PROJECT_ID", "data-eng-porto"))
    parser.add_argument("--location", default=os.getenv("BQ_LOCATION", "asia-southeast2"))
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    parser.add_argument("--out", type=Path, default=Path("logs/run_logs"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    out_path = publish_run_log(args.project, args.location, args.date, args.out)
    print(f"[RUN LOG] wrote {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
