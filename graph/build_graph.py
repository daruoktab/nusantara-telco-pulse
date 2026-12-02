"""Build native BigQuery Property Graph (ISO GQL), materialize GQL marts, and export JSON."""

from __future__ import annotations

import argparse
import json
import os
from datetime import date, datetime, timezone
from pathlib import Path

from google.cloud import bigquery

DEFAULT_PROJECT = "data-eng-porto"
DEFAULT_LOCATION = "asia-southeast2"
DEFAULT_MARTS_DATASET = "telco_pulse_marts"


def property_graph_ddl(project: str, marts_dataset: str) -> str:
    """Return BigQuery CREATE OR REPLACE PROPERTY GRAPH DDL for the telco infra graph."""
    fq = f"{project}.{marts_dataset}"
    return f"""
    CREATE OR REPLACE PROPERTY GRAPH `{fq}.telco_infra_graph`
      NODE TABLES (
        `{fq}.dim_operator` AS operator_node
          KEY (asn)
          LABEL Operator,
        `{fq}.dim_ixp` AS ixp_node
          KEY (ix_id)
          LABEL IXP,
        `{fq}.dim_facility` AS facility_node
          KEY (fac_id)
          LABEL Facility
      )
      EDGE TABLES (
        `{fq}.edge_operator_ixp` AS peers_at_edge
          KEY (asn, ix_id)
          SOURCE KEY (asn) REFERENCES operator_node (asn)
          DESTINATION KEY (ix_id) REFERENCES ixp_node (ix_id)
          LABEL PEERS_AT,
        `{fq}.edge_operator_facility` AS colocated_edge
          KEY (asn, fac_id)
          SOURCE KEY (asn) REFERENCES operator_node (asn)
          DESTINATION KEY (fac_id) REFERENCES facility_node (fac_id)
          LABEL CO_LOCATED_AT
      )
    """


def co_peering_table_ddl(project: str, marts_dataset: str) -> str:
    """Return DDL materializing 2-hop GQL co-peering paths into mart_graph_co_peering."""
    fq = f"{project}.{marts_dataset}"
    return f"""
    CREATE OR REPLACE TABLE `{fq}.mart_graph_co_peering` AS
    SELECT
      asn_a,
      operator_a,
      asn_b,
      operator_b,
      is_ioh_involved,
      ix_id,
      ix_name,
      capacity_a_gbps,
      capacity_b_gbps,
      ROUND(capacity_a_gbps + capacity_b_gbps, 2) AS combined_capacity_gbps
    FROM GRAPH_TABLE(
      `{fq}.telco_infra_graph`
      MATCH (a:Operator)-[e1:PEERS_AT]->(ix:IXP)<-[e2:PEERS_AT]-(b:Operator)
      WHERE a.asn < b.asn
      RETURN
        a.asn AS asn_a,
        a.operator_name AS operator_a,
        b.asn AS asn_b,
        b.operator_name AS operator_b,
        (a.is_ioh_group OR b.is_ioh_group) AS is_ioh_involved,
        ix.ix_id AS ix_id,
        ix.ix_name AS ix_name,
        e1.total_speed_gbps AS capacity_a_gbps,
        e2.total_speed_gbps AS capacity_b_gbps
    )
    ORDER BY combined_capacity_gbps DESC, ix_name
    """


def colocation_table_ddl(project: str, marts_dataset: str) -> str:
    """Return DDL materializing 2-hop GQL physical co-location into mart_graph_colocation."""
    fq = f"{project}.{marts_dataset}"
    return f"""
    CREATE OR REPLACE TABLE `{fq}.mart_graph_colocation` AS
    SELECT
      asn_a,
      operator_a,
      asn_b,
      operator_b,
      is_ioh_involved,
      fac_id,
      fac_name,
      city,
      country
    FROM GRAPH_TABLE(
      `{fq}.telco_infra_graph`
      MATCH (a:Operator)-[:CO_LOCATED_AT]->(f:Facility)<-[:CO_LOCATED_AT]-(b:Operator)
      WHERE a.asn < b.asn
      RETURN
        a.asn AS asn_a,
        a.operator_name AS operator_a,
        b.asn AS asn_b,
        b.operator_name AS operator_b,
        (a.is_ioh_group OR b.is_ioh_group) AS is_ioh_involved,
        f.fac_id AS fac_id,
        f.fac_name AS fac_name,
        f.city AS city,
        f.country AS country
    )
    ORDER BY country, city, fac_name, operator_a
    """


def _query_dicts(client: bigquery.Client, sql: str) -> tuple[list[dict], int]:
    job = client.query(sql)
    rows = []
    for row in job.result():
        item = {}
        for k, v in dict(row).items():
            if isinstance(v, (date, datetime)):
                item[k] = v.isoformat()
            else:
                item[k] = v
        rows.append(item)
    return rows, int(job.total_bytes_processed or 0)


def build_and_export(
    project: str,
    location: str,
    marts_dataset: str,
    export_json: Path | None = None,
) -> dict:
    """Create Property Graph, materialize GQL marts, and optionally export static snapshot."""
    client = bigquery.Client(project=project, location=location)
    fq = f"{project}.{marts_dataset}"

    client.query(property_graph_ddl(project, marts_dataset)).result()
    co_peering_job = client.query(co_peering_table_ddl(project, marts_dataset))
    co_peering_job.result()
    colocation_job = client.query(colocation_table_ddl(project, marts_dataset))
    colocation_job.result()

    co_peering_rows, b1 = _query_dicts(
        client, f"SELECT * FROM `{fq}.mart_graph_co_peering` ORDER BY combined_capacity_gbps DESC"
    )
    colocation_rows, b2 = _query_dicts(
        client, f"SELECT * FROM `{fq}.mart_graph_colocation` ORDER BY country, city, fac_name"
    )

    summary = {
        "graph": f"{fq}.telco_infra_graph",
        "co_peering_edges": len(co_peering_rows),
        "colocation_edges": len(colocation_rows),
    }

    if export_json is not None:
        operators, b3 = _query_dicts(
            client, f"SELECT * FROM `{fq}.dim_operator` ORDER BY is_ioh_group DESC, asn"
        )
        ixps, b4 = _query_dicts(
            client,
            f"SELECT * FROM `{fq}.dim_ixp` "
            "ORDER BY connected_operators DESC, total_capacity_gbps DESC",
        )
        facilities, b5 = _query_dicts(
            client,
            f"SELECT * FROM `{fq}.dim_facility` "
            "ORDER BY connected_operators DESC, country, city",
        )
        edge_ixp, b6 = _query_dicts(
            client, f"SELECT * FROM `{fq}.edge_operator_ixp` ORDER BY total_speed_gbps DESC"
        )
        edge_fac, b7 = _query_dicts(
            client, f"SELECT * FROM `{fq}.edge_operator_facility` ORDER BY asn, fac_id"
        )
        benchmark, b8 = _query_dicts(
            client,
            f"SELECT * FROM `{fq}.mart_ioh_competitive_benchmark` ORDER BY latency_rank",
        )
        daily_kpi, b9 = _query_dicts(
            client,
            f"SELECT * FROM `{fq}.agg_operator_daily_kpi` ORDER BY signal_date, asn",
        )
        ookla_reg, b10 = _query_dicts(
            client,
            f"SELECT * FROM `{fq}.agg_indonesia_broadband_regional` "
            "ORDER BY network_type, total_tests DESC",
        )

        snapshot = {
            "generated_at_utc": datetime.now(tz=timezone.utc).isoformat(),
            "project": project,
            "location": location,
            "graph_name": f"{fq}.telco_infra_graph",
            "finops": {
                "total_export_bytes_processed": b1 + b2 + b3 + b4 + b5 + b6 + b7 + b8 + b9 + b10,
                "benchmark_query_bytes": b8,
                "ookla_regional_query_bytes": b10,
                "co_peering_gql_bytes": int(co_peering_job.total_bytes_processed or 0),
                "colocation_gql_bytes": int(colocation_job.total_bytes_processed or 0),
            },
            "graph_data": {
                "operators": operators,
                "ixps": ixps,
                "facilities": facilities,
                "edges_operator_ixp": edge_ixp,
                "edges_operator_facility": edge_fac,
                "co_peering_paths": co_peering_rows,
                "colocation_paths": colocation_rows,
            },
            "benchmark": benchmark,
            "daily_kpi": daily_kpi,
            "ookla_regional": ookla_reg,
        }

        export_json.parent.mkdir(parents=True, exist_ok=True)
        export_json.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")

    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default=os.getenv("GCP_PROJECT_ID", DEFAULT_PROJECT))
    parser.add_argument("--location", default=os.getenv("BQ_LOCATION", DEFAULT_LOCATION))
    parser.add_argument(
        "--marts-dataset", default=os.getenv("BQ_MARTS_DATASET", DEFAULT_MARTS_DATASET)
    )
    parser.add_argument("--export-json", type=Path, default=None)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    summary = build_and_export(args.project, args.location, args.marts_dataset, args.export_json)
    print(
        f"[BQ GRAPH] {summary['graph']}: "
        f"{summary['co_peering_edges']} co-peering paths, "
        f"{summary['colocation_edges']} co-location paths"
    )
    if args.export_json:
        print(f"[BQ GRAPH] exported snapshot -> {args.export_json}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
