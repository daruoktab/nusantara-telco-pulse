"""Load real landing-zone JSONL files into BigQuery raw tables via Load Jobs.

Uses partition decorators (`table$YYYYMMDD`) with WRITE_TRUNCATE so every run
is idempotent and complies with BigQuery Sandbox (zero DML / MERGE).
"""

from __future__ import annotations

import argparse
import json
import os
import tempfile
from datetime import date
from pathlib import Path

from google.cloud import bigquery
from google.cloud.exceptions import NotFound

from ingest.catalog import get_catalog_rows

DEFAULT_PROJECT = "data-eng-porto"
DEFAULT_LOCATION = "asia-southeast2"
DEFAULT_RAW_DATASET = "telco_pulse_raw"
ALL_DATASETS = ("telco_pulse_raw", "telco_pulse_staging", "telco_pulse_marts")

CATALOG_SCHEMA = [
    bigquery.SchemaField("asn", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("operator_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("operator_group", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("is_ioh_group", "BOOLEAN", mode="REQUIRED"),
    bigquery.SchemaField("operator_type", "STRING", mode="REQUIRED"),
]

IODA_SIGNALS_SCHEMA = [
    bigquery.SchemaField("entity_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("entity_code", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("datasource", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("signal_ts", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("signal_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("value", "FLOAT", mode="REQUIRED"),
]

IODA_PROBES_SCHEMA = [
    bigquery.SchemaField("entity_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("entity_code", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("signal_ts", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("signal_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("team", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("probe_count", "INTEGER"),
    bigquery.SchemaField("loss_pct", "FLOAT"),
    bigquery.SchemaField("min_latency_ms", "FLOAT"),
    bigquery.SchemaField("p10_latency_ms", "FLOAT"),
    bigquery.SchemaField("median_latency_ms", "FLOAT"),
    bigquery.SchemaField("mean_latency_ms", "FLOAT"),
    bigquery.SchemaField("p90_latency_ms", "FLOAT"),
    bigquery.SchemaField("max_latency_ms", "FLOAT"),
]

PEERING_NETWORKS_SCHEMA = [
    bigquery.SchemaField("asn", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("peeringdb_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING"),
    bigquery.SchemaField("website", "STRING"),
    bigquery.SchemaField("info_traffic", "STRING"),
    bigquery.SchemaField("info_prefixes4", "INTEGER"),
    bigquery.SchemaField("info_prefixes6", "INTEGER"),
    bigquery.SchemaField("ix_count", "INTEGER"),
    bigquery.SchemaField("fac_count", "INTEGER"),
    bigquery.SchemaField("policy_general", "STRING"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
]

PEERING_IX_LINKS_SCHEMA = [
    bigquery.SchemaField("asn", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("ix_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("ix_name", "STRING"),
    bigquery.SchemaField("speed_mbps", "INTEGER"),
    bigquery.SchemaField("ipaddr4", "STRING"),
    bigquery.SchemaField("ipaddr6", "STRING"),
    bigquery.SchemaField("is_rs_peer", "BOOLEAN"),
    bigquery.SchemaField("operational", "BOOLEAN"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
]

PEERING_FACILITIES_SCHEMA = [
    bigquery.SchemaField("asn", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("fac_id", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("fac_name", "STRING"),
    bigquery.SchemaField("city", "STRING"),
    bigquery.SchemaField("country", "STRING"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
]

RIPESTAT_ROUTING_SCHEMA = [
    bigquery.SchemaField("asn", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("holder", "STRING"),
    bigquery.SchemaField("announced", "BOOLEAN"),
    bigquery.SchemaField("v4_prefixes", "INTEGER"),
    bigquery.SchemaField("v4_ips", "INTEGER"),
    bigquery.SchemaField("v6_prefixes", "INTEGER"),
    bigquery.SchemaField("v6_48s", "INTEGER"),
    bigquery.SchemaField("v4_ris_peers_seeing", "INTEGER"),
    bigquery.SchemaField("v4_ris_peers_total", "INTEGER"),
    bigquery.SchemaField("v6_ris_peers_seeing", "INTEGER"),
    bigquery.SchemaField("v6_ris_peers_total", "INTEGER"),
    bigquery.SchemaField("observed_neighbours", "INTEGER"),
    bigquery.SchemaField("query_time", "TIMESTAMP"),
    bigquery.SchemaField("snapshot_date", "DATE", mode="REQUIRED"),
]

OOKLA_TILES_SCHEMA = [
    bigquery.SchemaField("quarter_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("network_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("quadkey", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("lat", "FLOAT", mode="REQUIRED"),
    bigquery.SchemaField("lon", "FLOAT", mode="REQUIRED"),
    bigquery.SchemaField("region_group", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nearest_city", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("avg_d_kbps", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("avg_u_kbps", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("avg_lat_ms", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("avg_lat_down_ms", "INTEGER"),
    bigquery.SchemaField("avg_lat_up_ms", "INTEGER"),
    bigquery.SchemaField("tests", "INTEGER", mode="REQUIRED"),
    bigquery.SchemaField("devices", "INTEGER", mode="REQUIRED"),
]


def read_jsonl(path: Path) -> list[dict]:
    """Read newline-delimited JSON rows from disk."""
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def partition_destination(project: str, dataset: str, table: str, day: date) -> str:
    """Format a BigQuery partition-decorator table destination."""
    return f"{project}.{dataset}.{table}${day:%Y%m%d}"


def discover_partition_dates(root: Path) -> list[date]:
    """Discover YYYY/MM/DD date partitions under a landing subdirectory."""
    if not root.exists():
        return []
    dates: list[date] = []
    for year_dir in sorted(root.iterdir()):
        if not year_dir.is_dir() or not year_dir.name.isdigit():
            continue
        for month_dir in sorted(year_dir.iterdir()):
            if not month_dir.is_dir() or not month_dir.name.isdigit():
                continue
            for day_dir in sorted(month_dir.iterdir()):
                if not day_dir.is_dir() or not day_dir.name.isdigit():
                    continue
                try:
                    dates.append(
                        date(int(year_dir.name), int(month_dir.name), int(day_dir.name))
                    )
                except ValueError:
                    continue
    return sorted(dates)


def ensure_datasets(client: bigquery.Client, project: str, location: str) -> None:
    """Create raw, staging, and marts datasets if they do not exist."""
    for name in ALL_DATASETS:
        ds_id = f"{project}.{name}"
        try:
            client.get_dataset(ds_id)
        except NotFound:
            ds = bigquery.Dataset(ds_id)
            ds.location = location
            client.create_dataset(ds, exists_ok=True)


def ensure_partitioned_table(
    client: bigquery.Client,
    table_id: str,
    schema: list[bigquery.SchemaField],
    partition_field: str,
    clustering_fields: list[str],
) -> None:
    """Create a day-partitioned and clustered BigQuery table if missing."""
    try:
        client.get_table(table_id)
        return
    except NotFound:
        pass
    table = bigquery.Table(table_id, schema=schema)
    table.time_partitioning = bigquery.TimePartitioning(
        type_=bigquery.TimePartitioningType.DAY,
        field=partition_field,
    )
    table.clustering_fields = clustering_fields
    client.create_table(table)


def _load_rows(
    client: bigquery.Client,
    destination: str,
    rows: list[dict],
    schema: list[bigquery.SchemaField],
) -> int:
    if not rows:
        return 0
    handle = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False, encoding="utf-8")
    tmp_path = Path(handle.name)
    try:
        for row in rows:
            handle.write(json.dumps(row, sort_keys=True) + "\n")
        handle.close()

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        with tmp_path.open("rb") as rb:
            job = client.load_table_from_file(rb, destination, job_config=job_config)
            job.result()
    finally:
        tmp_path.unlink(missing_ok=True)
    return len(rows)


def load_catalog(client: bigquery.Client, project: str, dataset: str) -> int:
    rows = get_catalog_rows()
    dest = f"{project}.{dataset}.raw_operator_catalog"
    return _load_rows(client, dest, rows, CATALOG_SCHEMA)


def load_ioda_date(
    client: bigquery.Client,
    project: str,
    dataset: str,
    ioda_root: Path,
    day: date,
) -> dict[str, int]:
    day_dir = ioda_root / day.strftime("%Y/%m/%d")
    signals = read_jsonl(day_dir / "signals.jsonl")
    probes = read_jsonl(day_dir / "probes.jsonl")

    sig_table = f"{project}.{dataset}.raw_ioda_signals"
    ensure_partitioned_table(
        client, sig_table, IODA_SIGNALS_SCHEMA, "signal_date", ["entity_code", "datasource"]
    )
    sig_count = _load_rows(
        client,
        partition_destination(project, dataset, "raw_ioda_signals", day),
        signals,
        IODA_SIGNALS_SCHEMA,
    )

    probe_table = f"{project}.{dataset}.raw_ioda_probes"
    ensure_partitioned_table(
        client, probe_table, IODA_PROBES_SCHEMA, "signal_date", ["entity_code"]
    )
    probe_count = _load_rows(
        client,
        partition_destination(project, dataset, "raw_ioda_probes", day),
        probes,
        IODA_PROBES_SCHEMA,
    )
    return {"signals": sig_count, "probes": probe_count}


def load_peering_date(
    client: bigquery.Client,
    project: str,
    dataset: str,
    peering_root: Path,
    day: date,
) -> dict[str, int]:
    day_dir = peering_root / day.strftime("%Y/%m/%d")
    if not day_dir.exists():
        return {"networks": 0, "ix_links": 0, "facilities": 0, "ripestat": 0}

    specs = [
        ("raw_peeringdb_networks", PEERING_NETWORKS_SCHEMA, "networks.jsonl", "networks"),
        ("raw_peeringdb_ix_links", PEERING_IX_LINKS_SCHEMA, "ix_links.jsonl", "ix_links"),
        ("raw_peeringdb_facilities", PEERING_FACILITIES_SCHEMA, "facilities.jsonl", "facilities"),
        ("raw_ripestat_routing", RIPESTAT_ROUTING_SCHEMA, "ripestat_routing.jsonl", "ripestat"),
    ]
    counts: dict[str, int] = {}
    for table_name, schema, filename, key in specs:
        rows = read_jsonl(day_dir / filename)
        table_id = f"{project}.{dataset}.{table_name}"
        ensure_partitioned_table(client, table_id, schema, "snapshot_date", ["asn"])
        counts[key] = _load_rows(
            client,
            partition_destination(project, dataset, table_name, day),
            rows,
            schema,
        )
    return counts


def build_ookla_rows(ookla_root: Path, quarter_date: date) -> list[dict]:
    """Combine mobile and fixed Ookla Indonesia JSONL rows for one quarter."""
    q_dir = ookla_root / quarter_date.isoformat()
    if not q_dir.exists():
        raise FileNotFoundError(f"Ookla landing folder not found: {q_dir}")
    rows: list[dict] = []
    for net_type in ("mobile", "fixed"):
        rows.extend(read_jsonl(q_dir / f"{net_type}_indonesia.jsonl"))
    return rows


def load_ookla_quarter(
    client: bigquery.Client,
    project: str,
    dataset: str,
    ookla_root: Path,
    quarter_date: date,
) -> int:
    rows = build_ookla_rows(ookla_root, quarter_date)
    table_id = f"{project}.{dataset}.raw_ookla_tiles"
    ensure_partitioned_table(
        client,
        table_id,
        OOKLA_TILES_SCHEMA,
        "quarter_date",
        ["network_type", "region_group"],
    )
    return _load_rows(
        client,
        partition_destination(project, dataset, "raw_ookla_tiles", quarter_date),
        rows,
        OOKLA_TILES_SCHEMA,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=os.getenv("GCP_PROJECT_ID", DEFAULT_PROJECT))
    parser.add_argument("--location", default=os.getenv("BQ_LOCATION", DEFAULT_LOCATION))
    parser.add_argument("--raw-dataset", default=os.getenv("BQ_RAW_DATASET", DEFAULT_RAW_DATASET))
    parser.add_argument("--mode", choices=["daily", "ookla", "all"], default="all")
    parser.add_argument("--date", type=date.fromisoformat, default=None)
    parser.add_argument("--quarter-date", type=date.fromisoformat, default=date(2026, 7, 1))
    parser.add_argument("--landing", type=Path, default=Path("data/landing"))
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    client = bigquery.Client(project=args.project, location=args.location)
    ensure_datasets(client, args.project, args.location)

    cat_count = load_catalog(client, args.project, args.raw_dataset)
    print(f"[BQ] raw_operator_catalog: {cat_count} rows")

    if args.mode in {"daily", "all"}:
        ioda_root = args.landing / "ioda"
        peering_root = args.landing / "peering"
        ioda_dates = [args.date] if args.date else discover_partition_dates(ioda_root)
        peering_dates = [args.date] if args.date else discover_partition_dates(peering_root)

        for day in ioda_dates:
            res = load_ioda_date(client, args.project, args.raw_dataset, ioda_root, day)
            print(f"[BQ] IODA {day}: {res['signals']} signals, {res['probes']} probes")

        for day in peering_dates:
            res = load_peering_date(client, args.project, args.raw_dataset, peering_root, day)
            print(
                f"[BQ] Peering/RIPEstat {day}: {res['networks']} nets, "
                f"{res['ix_links']} IX links, {res['facilities']} facilities, "
                f"{res['ripestat']} routing"
            )

    if args.mode in {"ookla", "all"}:
        ookla_root = args.landing / "ookla"
        if (ookla_root / args.quarter_date.isoformat()).exists():
            count = load_ookla_quarter(
                client, args.project, args.raw_dataset, ookla_root, args.quarter_date
            )
            print(f"[BQ] Ookla {args.quarter_date}: {count} Indonesia tiles")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
