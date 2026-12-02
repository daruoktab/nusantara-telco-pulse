-- ============================================================================
-- Nusantara Telco Pulse — Native BigQuery Property Graph (ISO GQL)
-- Models Indonesian Telco ASNs, Internet Exchange Points (IXPs), and
-- Physical Data Center Facilities directly on top of dbt mart tables.
-- ============================================================================

-- 1. Create Property Graph DDL
CREATE OR REPLACE PROPERTY GRAPH `data-eng-porto.telco_pulse_marts.telco_infra_graph`
  NODE TABLES (
    `data-eng-porto.telco_pulse_marts.dim_operator` AS operator_node
      KEY (asn)
      LABEL Operator,
    `data-eng-porto.telco_pulse_marts.dim_ixp` AS ixp_node
      KEY (ix_id)
      LABEL IXP,
    `data-eng-porto.telco_pulse_marts.dim_facility` AS facility_node
      KEY (fac_id)
      LABEL Facility
  )
  EDGE TABLES (
    `data-eng-porto.telco_pulse_marts.edge_operator_ixp` AS peers_at_edge
      KEY (asn, ix_id)
      SOURCE KEY (asn) REFERENCES operator_node (asn)
      DESTINATION KEY (ix_id) REFERENCES ixp_node (ix_id)
      LABEL PEERS_AT,
    `data-eng-porto.telco_pulse_marts.edge_operator_facility` AS colocated_edge
      KEY (asn, fac_id)
      SOURCE KEY (asn) REFERENCES operator_node (asn)
      DESTINATION KEY (fac_id) REFERENCES facility_node (fac_id)
      LABEL CO_LOCATED_AT
  );

-- 2. 2-Hop Co-Peering Analysis: Which Indonesian Telcos meet at the same IXP?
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
  `data-eng-porto.telco_pulse_marts.telco_infra_graph`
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
ORDER BY combined_capacity_gbps DESC;

-- 3. 2-Hop Physical Co-Location / Shared Facility Analysis (SPOF & Interconnection)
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
  `data-eng-porto.telco_pulse_marts.telco_infra_graph`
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
ORDER BY country, city, fac_name, operator_a;

-- 4. IOH-Centered 2-Hop Interconnection Reachability (Indosat / Tri -> IXP -> Peer)
SELECT *
FROM GRAPH_TABLE(
  `data-eng-porto.telco_pulse_marts.telco_infra_graph`
  MATCH (ioh:Operator {is_ioh_group: TRUE})-[e1:PEERS_AT]->(ix:IXP)<-[e2:PEERS_AT]-(peer:Operator)
  WHERE ioh.asn != peer.asn
  RETURN
    ioh.operator_name AS ioh_entity,
    ix.ix_name AS shared_ixp,
    peer.operator_name AS peer_operator,
    e1.total_speed_gbps AS ioh_gbps,
    e2.total_speed_gbps AS peer_gbps
)
ORDER BY ioh_gbps DESC, peer_gbps DESC;
