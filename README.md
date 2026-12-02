# Nusantara Telco Pulse — Indonesia Internet & Telecom Observatory

[![CI](https://github.com/daruoktab/nusantara-telco-pulse/actions/workflows/ci.yml/badge.svg)](https://github.com/daruoktab/nusantara-telco-pulse/actions/workflows/ci.yml)

**An independent, 100% real-data observatory tracking Indonesia's broadband performance, network interconnection topology, and operator reachability.**

- **Live Interactive Dashboard & Network Graph:** [https://daruoktab.github.io/nusantara-telco-pulse/](https://daruoktab.github.io/nusantara-telco-pulse/)
- **Live Interactive dbt Lineage & Data Docs:** [https://daruoktab.github.io/nusantara-telco-pulse/dbt-docs/](https://daruoktab.github.io/nusantara-telco-pulse/dbt-docs/)

---

## Executive Overview

### What Problem This Solves
Indonesia spans more than 17,000 islands, and internet quality varies sharply between Java, regional hubs, and eastern provinces. Yet public visibility into how the country's major telecom networks perform, route traffic, and interconnect with one another is fragmented across separate telemetry portals, routing registries, and geospatial speed datasets.

**Nusantara Telco Pulse** unifies those public datasets into a single automated warehouse and public observatory covering Indonesia's six major telecom Autonomous System Numbers (ASNs) across three operator groups:
- **Telkom Group:** Telkom / IndiHome (`AS7713`) and Telkomsel (`AS23693`)
- **Indosat Ooredoo Hutchison:** Indosat (`AS4761`) and Tri / Hutchison 3 (`AS45727`)
- **XLSmart Group:** XLSmart / XL Axiata (`AS24203`) and Smartfren (`AS18004`)

Zero synthetic data is used. Every figure in the dashboard and warehouse comes directly from live public internet measurements, peering registries, and consumer Speedtest aggregates.

### Real Public Data Sources
1. **Ookla Open Data (Speedtest):** Nearly **8.93 million** consumer speed tests across **443,501** ~610-meter map tiles across Indonesia (Q3 2026), measuring real-world download/upload speeds and domestic latency for both fixed broadband and mobile networks.
2. **PeeringDB:** Public registry of where telecom operators exchange traffic at Internet Exchange Points (**58** IXP port links) and share physical space inside data centers (**74** facility footprints).
3. **CAIDA / Georgia Tech IODA:** Global internet health monitoring (**21,633** routing/reachability signals and **6,048** active probe snapshots across Nov 23 – Dec 1, 2026) tracking international reachability, packet loss, and round-trip latency.
4. **RIPEstat:** Global Border Gateway Protocol (BGP) routing tables measuring how many IPv4 and IPv6 addresses each Indonesian operator announces to the wider internet.

### Key Takeaways from the Live Data
1. **Significant East–West Broadband & Latency Divide (Ookla Q3 2026):**
   - **Fixed broadband** delivers **80.76 Mbps** test-weighted download (**10.84 ms** latency) in **Java** and peaks at **102.80 Mbps** (**18.92 ms** latency) in **Bali & Nusa Tenggara**, compared to **61.57 Mbps** (**46.10 ms** latency) in **Maluku & Papua**.
   - **Mobile broadband** shows an even wider responsiveness gap: **87.80 Mbps** (**21.47 ms** latency) in **Java** versus **48.45 Mbps** (**91.52 ms** latency) in **Maluku & Papua**.
2. **Interconnection Concentrates in Jakarta and Singapore Hubs (108 Nodes, 127 Edges):**
   - Across **43** Internet Exchange Points and **59** physical data centers, operators overlap along **13 shared IXP co-peering paths** and **23 shared data center co-location pairs**.
   - Domestically, **Datacenter APJII-Cyber** (South Jakarta) hosts four operators together and **JKT-IX: Main** connects three operators (**400 Gbps** combined); regionally, **Equinix Singapore** (**1,100 Gbps** across 3 operators) and **BBIX Singapore** (**310 Gbps** across 3 operators) serve as major international peering hubs.
3. **Transit Scale vs. Global Probe Responsiveness:**
   - **Telkom / IndiHome (`AS7713`)** maintains the largest international peering and routing footprint (**39 IXPs**, **2,695 Gbps** IX capacity, **7.97M** announced IPv4 addresses), whereas **XLSmart (`AS24203`)** recorded the lowest 6-day global active-probe median latency (**236.37 ms**) and packet loss (**4.18%**) across CAIDA's international vantage points.
   - *Note on latency scales:* Global active probes measure ~**236–243 ms** international round-trip time from overseas vantage points to Indonesian networks, whereas consumer Ookla Speedtests measure ~**11–92 ms** domestic latency to nearby Indonesian test servers.

---

## Technical Architecture & Data Engineering Deep-Dive

**Stack:** Python 3.12 (`uv`) · DuckDB (`httpfs`) · Google BigQuery (`asia-southeast2`) · dbt Core (17 models, 69 tests) · BigQuery Property Graph (ISO GQL) · Apache Airflow 2.10.5 (Docker) · GitHub Actions CI · GitHub Pages

### System Architecture

```mermaid
flowchart LR
  subgraph sources[Public Data Sources - No Auth Required]
    IODA[CAIDA / Georgia Tech IODA API v2<br/>5m/10m BGP, /24 Loss & Latency]
    PDB[PeeringDB API<br/>58 IXP Links & 74 Facility Links]
    RIPE[RIPEstat Data API<br/>Announced IPv4/IPv6 Prefixes & Space]
    OOKLA[Ookla Open Data AWS S3<br/>Q3 2026 Mobile & Fixed Parquet]
  end

  subgraph landing[Local Landing Zone - Partitioned JSONL]
    L1[data/landing/ioda/YYYY/MM/DD/]
    L2[data/landing/peering/YYYY/MM/DD/]
    L3[data/landing/ookla/2026-07-01/]
  end

  subgraph bq[Google BigQuery Sandbox - asia-southeast2]
    RAW[telco_pulse_raw<br/>Partitioned + Clustered Load Jobs]
    STG[telco_pulse_staging<br/>6 dbt Views - Deduplicated & Typed]
    MRT[telco_pulse_marts<br/>11 dbt Tables - Star Schema & Graph]
    GRAPH[telco_infra_graph<br/>Native Property Graph / ISO GQL]
  end

  subgraph orch[Apache Airflow 2.10.5 Docker]
    DAG1[indonesia_telco_daily<br/>@daily LocalExecutor]
    DAG2[ookla_indonesia_quarterly<br/>Manual / Quarterly]
    LOG[logs/run_logs/YYYY-MM-DD.json]
  end

  subgraph serve[Serving & Documentation]
    PAGES[GitHub Pages Dashboard + dbt Docs]
    LS[Looker Studio]
  end

  IODA --> L1
  PDB --> L2
  RIPE --> L2
  OOKLA -->|DuckDB HTTPFS Predicate Pushdown| L3
  L1 & L2 & L3 -->|WRITE_TRUNCATE $YYYYMMDD| RAW
  RAW --> STG --> MRT --> GRAPH --> PAGES
  MRT --> LS
  DAG1 -.-> L1 & L2 & RAW & STG & MRT & GRAPH & LOG
  DAG2 -.-> L3 & RAW & STG & MRT & LOG
```

### Real Data Inventory (Verified Snapshot)

| Source | Granularity / Scope | Real Volume Loaded | Ingestion Module |
|---|---|---|---|
| **CAIDA / Georgia Tech IODA API v2** | 5–10 min intervals across 6 Indonesian Telco ASNs + `country/ID` baseline (`2026-11-23` to `2026-12-01` UTC) | **21,633** scalar signals + **6,048** active `/24` probe rows | [`ingest/fetch_ioda.py`](ingest/fetch_ioda.py) |
| **PeeringDB API** | Public IXP port links & physical data center co-location footprints (`2026-12-01`) | **6** network profiles, **58** IXP links, **74** facility links | [`ingest/fetch_peering_ripestat.py`](ingest/fetch_peering_ripestat.py) |
| **RIPEstat Data API** | Globally announced IPv4/IPv6 prefixes & IP space per ASN (`2026-12-01`) | **6** routing snapshots | [`ingest/fetch_peering_ripestat.py`](ingest/fetch_peering_ripestat.py) |
| **Ookla Open Data (AWS S3)** | Q3 2026 (`2026-07-01`) Zoom-16 (~610 m) Speedtest tiles filtered to Indonesia | **443,501** Indonesia tiles (`258,677` fixed + `184,824` mobile; **8,931,757** tests) | [`ingest/fetch_ookla.py`](ingest/fetch_ookla.py) (DuckDB `httpfs`) |

---

### Warehouse Benchmark Outputs (`telco_pulse_marts`)

#### 1. Indonesian Operator Network & Reachability Benchmark
Materialized in BigQuery (`mart_ioh_competitive_benchmark`); snapshot export query processed **1,072 bytes**. Ordered by 6-day observed active-probe median latency (`latency_rank`):

| ASN | Operator | Corporate Group | IXs | IX Cap (Gbps) | IPv4 Prefixes | IPv4 IPs | 6d Median RTT (ms) | 6d Avg Loss (%) | Avg BGP Prefixes |
|---:|---|---|---:|---:|---:|---:|---:|---:|---:|
| `24203` | XLSmart (XL Axiata) | XLSmart Group | 2 | 500.0 | 342 | 231,424 | 236.37 | 4.18% | 572.94 |
| `45727` | Tri (Hutchison 3) | Indosat Ooredoo Hutchison | 0 | 0.0 | 11 | 2,816 | 238.48 | 37.98% | 10.01 |
| `18004` | Smartfren | XLSmart Group | 3 | 151.0 | 164 | 43,520 | 239.63 | 8.51% | 146.61 |
| `7713` | Telkom / IndiHome (TELIN) | Telkom Group | 39 | 2,695.0 | 3,573 | 7,965,696 | 241.39 | 36.40% | 16,696.97 |
| `23693` | Telkomsel | Telkom Group | 4 | 280.0 | 489 | 2,526,976 | 242.97 | 86.71% | 6,207.00 |
| `4761` | Indosat | Indosat Ooredoo Hutchison | 5 | 330.0 | 890 | 543,744 | 243.01 | 16.82% | 1,386.66 |

#### 2. Indonesia Q3 2026 Regional Broadband (`agg_indonesia_broadband_regional`)
Aggregated across **443,501** Zoom-16 tiles (`2026-07-01`); snapshot export query processed **1,104 bytes**:

| Network | Region Group | Tiles | Speedtest Tests | Devices | Weighted Download (Mbps) | Weighted Upload (Mbps) | Weighted Latency (ms) | p90 Download (Mbps) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `fixed` | Java | 139,488 | 4,463,747 | 1,226,550 | 80.76 | 65.30 | 10.84 | 116.11 |
| `fixed` | Sumatra | 56,360 | 905,908 | 244,010 | 77.92 | 62.76 | 19.02 | 126.13 |
| `fixed` | Kalimantan | 25,918 | 419,394 | 99,919 | 80.19 | 53.66 | 25.00 | 143.37 |
| `fixed` | Bali & Nusa Tenggara | 12,547 | 366,220 | 102,626 | 102.80 | 83.26 | 18.92 | 151.33 |
| `fixed` | Sulawesi | 18,720 | 318,839 | 74,058 | 85.74 | 57.19 | 26.90 | 153.20 |
| `fixed` | Maluku & Papua | 5,644 | 87,126 | 14,937 | 61.57 | 22.32 | 46.10 | 132.79 |
| `mobile` | Java | 90,471 | 1,477,700 | 547,697 | 87.80 | 27.10 | 21.47 | 142.75 |
| `mobile` | Sumatra | 43,329 | 350,877 | 123,402 | 62.58 | 21.73 | 25.39 | 105.98 |
| `mobile` | Sulawesi | 15,418 | 202,248 | 48,279 | 63.46 | 23.53 | 30.79 | 118.31 |
| `mobile` | Kalimantan | 19,206 | 164,651 | 57,723 | 64.41 | 21.66 | 33.10 | 108.73 |
| `mobile` | Bali & Nusa Tenggara | 10,185 | 120,919 | 39,370 | 86.60 | 28.16 | 32.26 | 128.67 |
| `mobile` | Maluku & Papua | 6,215 | 54,128 | 14,369 | 48.45 | 20.55 | 91.52 | 99.34 |

---

### Native BigQuery Property Graph (ISO GQL)

[`graph/build_graph.py`](graph/build_graph.py) defines a native BigQuery Property Graph (`data-eng-porto.telco_pulse_marts.telco_infra_graph`) directly over dbt-materialized node and edge tables—with no external graph database:

- **Graph Schema — 108 Nodes & 127 Edges:**
  - **Nodes (`108`):** `Operator` (`dim_operator`, 6 ASNs) · `IXP` (`dim_ixp`, 43 Internet Exchange Points) · `Facility` (`dim_facility`, 59 physical data centers)
  - **Edges (`127`):** `PEERS_AT` (`edge_operator_ixp`, 53 operator-to-IXP edges) · `CO_LOCATED_AT` (`edge_operator_facility`, 74 operator-to-facility edges)
- **Materialized 2-Hop ISO GQL Traversals (`GRAPH_TABLE`):**
  - `mart_graph_co_peering`: **13** shared IXP co-peering paths (**2,635 bytes processed**), led by **Equinix Singapore** (Telkom + XLSmart `1,000` Gbps combined; Indosat + Telkom `700` Gbps; Indosat + XLSmart `500` Gbps), **BBIX Singapore** (`300` / `210` / `110` Gbps), and **JKT-IX: Main** (Telkom, Telkomsel, Smartfren).
  - `mart_graph_colocation`: **23** shared physical facility paths (**4,325 bytes processed**), including **Datacenter APJII-Cyber** (4 operators: Telkom, Telkomsel, XLSmart, Smartfren), **BDx CGK3 - Jakarta TBS** (Indosat, Telkom, Smartfren), **NTT Jakarta 2 (JKT2)**, **IDC 3D**, **Equinix SG1**, and **Global Switch Singapore**.

```sql
SELECT
  asn_a,
  operator_a,
  asn_b,
  operator_b,
  ix_name,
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
    ix.ix_name AS ix_name,
    e1.total_speed_gbps AS capacity_a_gbps,
    e2.total_speed_gbps AS capacity_b_gbps
)
ORDER BY combined_capacity_gbps DESC, ix_name;
```

---

### Engineering Decisions & BigQuery Sandbox Constraints

1. **Zero-DML Idempotency (BigQuery Sandbox):** BigQuery Sandbox disables DML (`INSERT`/`UPDATE`/`DELETE`/`MERGE`). [`ingest/load_bigquery.py`](ingest/load_bigquery.py) loads landing JSONL via `load_table_from_file` with partition decorators (`table$YYYYMMDD`) and `WRITE_TRUNCATE`, while dbt models use `view` (6 staging models) and `table` (11 mart models) materializations exclusively—no `incremental` or `snapshot` models. Re-running `2026-12-01` preserves exact row counts (`4,269` signals, `1,008` probes).
2. **DuckDB `httpfs` Predicate Pushdown for Ookla S3:** Instead of downloading full global Ookla Parquet files upfront, [`ingest/fetch_ookla.py`](ingest/fetch_ookla.py) pushes `WHERE LEFT(quadkey, 3) IN ('132', '133', '310', '311')` directly to S3 via DuckDB `httpfs` (with automatic local Parquet download fallback if `httpfs` fails).
3. **Partitioning, Clustering & FinOps:** Raw and mart tables are partitioned by `signal_date` / `quarter_date` and clustered by operator/region dimensions (`operator_group`, `asn`/`datasource`, `network_type`, `region_group`). Exporting the entire dashboard snapshot across 10 BigQuery queries processed **21,759 bytes** total, and the daily pipeline audit ([`logs/run_logs/2026-12-01.json`](logs/run_logs/2026-12-01.json)) processed **42,264 bytes**.
4. **Resilience to Real-World Upstream Quirks:**
   - **IODA payload polymorphism:** `ping-slash24-loss` and `ping-slash24-latency` return nested lists of team-aggregated dicts, whereas `bgp`, `ping-slash24`, `merit-nt`, `gtr`, and `gtr-norm` emit scalar series (and unknown list series like `gtr-sarima` are safely ignored).
   - **Upstream telemetry gaps:** Real IODA feeds returned `0` active `/24` probe rows on `2026-11-27`–`2026-11-29` (and `0` scalar signals on Nov 27–28). The loader and dbt reconciliation handle empty days cleanly without failing, and `mart_ioh_competitive_benchmark` tracks `days_observed` (`6`) explicitly.
   - **RIPEstat large-ASN timeouts:** `routing-status` frequently times out on massive ASNs such as Telkom `AS7713` (`3,573` IPv4 prefixes). [`ingest/fetch_peering_ripestat.py`](ingest/fetch_peering_ripestat.py) uses `announced-prefixes` (25s timeout) plus Python `ipaddress` CIDR arithmetic as its reliable primary source and treats `routing-status` as best-effort enrichment (5s timeout).

---

## Reproducible Quickstart

### Prerequisites
- Python 3.12 with [`uv`](https://docs.astral.sh/uv/)
- Google Cloud CLI (`gcloud auth application-default login`) targeting a BigQuery project (default: `data-eng-porto`, region `asia-southeast2`)
- Docker Desktop (optional, for local Apache Airflow)

### 1. Install Dependencies & Run Offline CI Checks
```powershell
uv sync
uv run ruff check .
uv run pytest
uv run dbt parse --project-dir transform --profiles-dir transform
```

### 2. Ingest Real Public Telemetry & Load BigQuery
```powershell
uv run python -m ingest.fetch_ioda --start-date 2026-11-25 --days 7
uv run python -m ingest.fetch_peering_ripestat --date 2026-12-01
uv run python -m ingest.fetch_ookla --quarter-date 2026-07-01
uv run python -m ingest.load_bigquery --mode all --quarter-date 2026-07-01
```

### 3. Build dbt Models, Property Graph & Static Docs
```powershell
uv run dbt debug --project-dir transform --profiles-dir transform
uv run dbt build --project-dir transform --profiles-dir transform
uv run python -m graph.build_graph --export-json docs/data/pulse_snapshot.json
uv run dbt docs generate --static --project-dir transform --profiles-dir transform
```
*(All 69 dbt tests in `dbt build` pass cleanly: 64 schema tests + 5 singular data tests.)*

### 4. Run Local Apache Airflow (Docker)
```powershell
docker compose -f infra/airflow/docker-compose.yml up -d --build
docker exec ntp-airflow airflow dags list
docker exec ntp-airflow airflow dags test indonesia_telco_daily 2026-12-01
```
- Airflow UI runs at `http://localhost:8080` (`admin`; retrieve password with `docker exec ntp-airflow cat /opt/airflow/standalone_admin_password.txt`).
- [`indonesia_telco_daily`](orchestration/dags/indonesia_telco_daily.py) (`@daily`): `[fetch_ioda_daily, fetch_peering_ripestat] >> load_bigquery_daily >> dbt_run >> dbt_test >> build_bigquery_graph >> publish_run_log`
- [`ookla_indonesia_quarterly`](orchestration/dags/ookla_indonesia_quarterly.py) (manual/quarterly): `fetch_ookla_indonesia >> load_bigquery_ookla >> dbt_run >> dbt_test >> publish_run_log`

### 5. Connect Looker Studio (Optional BI)
1. Open [Looker Studio](https://lookerstudio.google.com/) → **Create → Data Source → BigQuery**.
2. Select project `data-eng-porto` → dataset `telco_pulse_marts` → tables `mart_ioh_competitive_benchmark`, `agg_operator_daily_kpi`, and `agg_indonesia_broadband_regional`.

---

## Honest Limitations & Roadmap

- **Ookla Geography:** Uses quadkey-to-centroid conversion and tuned Indonesian macro-region bounding boxes (trimmed against Singapore, Malaysia, Brunei, Timor-Leste, and PNG) rather than official BPS administrative boundary polygons.
- **IODA Active Probing Perspective:** IODA `/24` probes measure reachability and RTT from CAIDA's global probing infrastructure (~`236–243 ms` to Indonesia), reflecting international transit and backbone visibility rather than domestic last-mile RAN/fiber latency (measured by Ookla Speedtest at ~`11–92 ms`).
- **PeeringDB Self-Reported Coverage:** PeeringDB entries are operator-maintained; for example, `AS45727` (Tri) lists 0 public IXP/facility records in PeeringDB while its BGP announcements remain visible via RIPEstat and IODA.
- **BigQuery Sandbox 60-Day Expiry:** Sandbox tables expire 60 days after creation. The warehouse is fully reproducible from the commands above, and the live GitHub Pages observatory serves from the exported [`docs/data/pulse_snapshot.json`](docs/data/pulse_snapshot.json) snapshot so it stays permanently online.
- **Roadmap:** PySpark spatial joins using official BPS Shapefiles, Cloud Composer + GCS orchestration when cloud billing is attached, and Pub/Sub + Dataflow streaming ingestion for near-real-time outage alerting.
