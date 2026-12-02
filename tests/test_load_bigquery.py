"""Offline unit tests for BigQuery loader helpers."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from ingest.load_bigquery import (
    build_ookla_rows,
    discover_partition_dates,
    partition_destination,
)


def test_partition_destination_decorator() -> None:
    dest = partition_destination(
        "data-eng-porto", "telco_pulse_raw", "raw_ioda_probes", date(2026, 12, 1)
    )
    assert dest == "data-eng-porto.telco_pulse_raw.raw_ioda_probes$20261201"


def test_discover_partition_dates(tmp_path: Path) -> None:
    (tmp_path / "2026/11/25").mkdir(parents=True)
    (tmp_path / "2026/12/01").mkdir(parents=True)
    (tmp_path / "invalid/dir").mkdir(parents=True)

    found = discover_partition_dates(tmp_path)
    assert found == [date(2026, 11, 25), date(2026, 12, 1)]


def test_build_ookla_rows_combines_mobile_and_fixed(tmp_path: Path) -> None:
    q_dir = tmp_path / "2026-07-01"
    q_dir.mkdir(parents=True)
    (q_dir / "mobile_indonesia.jsonl").write_text(
        json.dumps({"quadkey": "3100", "network_type": "mobile", "avg_d_kbps": 25000}) + "\n",
        encoding="utf-8",
    )
    (q_dir / "fixed_indonesia.jsonl").write_text(
        json.dumps({"quadkey": "3101", "network_type": "fixed", "avg_d_kbps": 45000}) + "\n",
        encoding="utf-8",
    )

    rows = build_ookla_rows(tmp_path, date(2026, 7, 1))
    assert [r["network_type"] for r in rows] == ["mobile", "fixed"]
