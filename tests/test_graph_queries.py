"""Offline tests for BigQuery Property Graph DDL and GQL query definitions."""

from __future__ import annotations

from pathlib import Path

from graph.build_graph import (
    co_peering_table_ddl,
    colocation_table_ddl,
    property_graph_ddl,
)


def test_property_graph_ddl_contains_all_nodes_and_edges() -> None:
    ddl = property_graph_ddl("data-eng-porto", "telco_pulse_marts")
    expected_header = (
        "CREATE OR REPLACE PROPERTY GRAPH "
        "`data-eng-porto.telco_pulse_marts.telco_infra_graph`"
    )
    assert expected_header in ddl
    for token in (
        "LABEL Operator",
        "LABEL IXP",
        "LABEL Facility",
        "LABEL PEERS_AT",
        "LABEL CO_LOCATED_AT",
        "REFERENCES operator_node (asn)",
        "REFERENCES ixp_node (ix_id)",
        "REFERENCES facility_node (fac_id)",
    ):
        assert token in ddl


def test_gql_mart_ddls_use_graph_table() -> None:
    co_peer = co_peering_table_ddl("data-eng-porto", "telco_pulse_marts")
    coloc = colocation_table_ddl("data-eng-porto", "telco_pulse_marts")
    assert "FROM GRAPH_TABLE(" in co_peer
    assert "MATCH (a:Operator)-[e1:PEERS_AT]->(ix:IXP)<-[e2:PEERS_AT]-(b:Operator)" in co_peer
    assert "FROM GRAPH_TABLE(" in coloc
    expected_coloc = (
        "MATCH (a:Operator)-[:CO_LOCATED_AT]->(f:Facility)<-[:CO_LOCATED_AT]-(b:Operator)"
    )
    assert expected_coloc in coloc


def test_reference_queries_sql_exists_and_valid() -> None:
    sql_path = Path("graph/queries.sql")
    assert sql_path.exists()
    text = sql_path.read_text(encoding="utf-8")
    assert "CREATE OR REPLACE PROPERTY GRAPH" in text
    assert text.count("GRAPH_TABLE(") == 3
