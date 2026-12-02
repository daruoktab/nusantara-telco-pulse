# Nusantara Telco Pulse

[![CI](https://github.com/daruoktab/nusantara-telco-pulse/actions/workflows/ci.yml/badge.svg)](https://github.com/daruoktab/nusantara-telco-pulse/actions/workflows/ci.yml)

**100% Real-Data Indonesian Telecommunications Network Intelligence Pipeline + Native BigQuery Property Graph (ISO GQL)**  
Public Telco APIs & Open Data → Local Landing Zone → Google BigQuery Sandbox → dbt (17 models, 69 tests) → BigQuery Property Graph (GQL) → Apache Airflow (Docker)

- **Live Interactive Dashboard & Infrastructure Graph:** https://daruoktab.github.io/nusantara-telco-pulse/
- **Live Interactive dbt Lineage & Docs:** https://daruoktab.github.io/nusantara-telco-pulse/dbt-docs/

Zero synthetic generators. Every row in this warehouse comes directly from live public internet telemetry, BGP routing registries, peering & physical facility directories, and open Speedtest spatial tiles covering Indonesia's major telco operators — including **Indosat Ooredoo Hutchison (`AS4761` Indosat, `AS45727` Tri)** alongside **Telkom (`AS7713`)**, **Telkomsel (`AS23693`)**, **XLSmart (`AS24203`)**, and **Smartfren (`AS18004`)**.

---

## Architecture

```mermaid
flowchart LR
  subgraph sources[Real Public Data Sources - No Auth Required]
    IODA[CAIDA / Georgia Tech IODA API v2<br/>5m/10m BGP, /24 Loss & Latency]
    PDB[PeeringDB API<br/>IXP Ports & 74 Physical Facilities]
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

  subgraph serve[Online Showcase & BI]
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

---

## Real Data Sources & Scale (Verified Live)

| Source | Granularity / Scope | Real Volume Loaded | How Ingested |
|---|---|---|---|
| **CAIDA / Georgia Tech IODA API v2** | 5–10 min intervals across 6 Indonesian Telco ASNs + `country/ID` baseline (`2026-11-23` to `2026-12-01` UTC) | **21,633** scalar signals + **6,048** active `/24` probe rows | `ingest/fetch_ioda.py` |
| **PeeringDB API** | Public IXP port links & physical data center co-location footprints (`2026-12-01`) | **6** network profiles, **58** IXP port links, **74** facility links | `ingest/fetch_peering_ripestat.py` |
| **RIPEstat Data API** | Globally announced IPv4/IPv6 prefixes & IP space per ASN (`2026-12-01`) | **6** routing snapshots | `ingest/fetch_peering_ripestat.py` |
| **Ookla Open Data (AWS S3)** | Q3 2026 (`2026-07-01`) Zoom-16 (~610m) Speedtest tiles filtered to Indonesia | **443,501** Indonesia tiles (`184,824` mobile + `258,677` fixed) | `ingest/fetch_ookla.py` (DuckDB `httpfs`) |

---

## Real Benchmark Outputs from BigQuery (`telco_pulse_marts`)

### 1. Indonesian Operator Competitive Benchmark (`mart_ioh_competitive_benchmark`)
Query cost: **893 bytes processed**.

| ASN | Operator | Group | IOH? | IXs | IX Cap (Gbps) | IPv4 Prefixes | IPv4 IPs | 6d Median Latency (ms) | 6d Avg Loss (%) | Avg BGP Prefixes |
|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| `24203` | XLSmart (XL Axiata) | XLSmart Group | No | 2 | 500.0 | 342 | 231,424 | 236.37 | 4.18% | 572.94 |
| `45727` | Tri (Hutchison 3) | **Indosat Ooredoo Hutchison** | **Yes** | 0 | 0.0 | 11 | 2,816 | 238.48 | 37.98% | 10.02 |
| `18004` | Smartfren | XLSmart Group | No | 3 | 151.0 | 164 | 43,520 | 239.63 | 8.51% | 146.61 |
| `7713` | Telkom / IndiHome (TELIN) | Telkom Group | No | 39 | 2,695.0 | 3,573 | 7,965,696 | 241.39 | 36.40% | 16,696.97 |
| `23693` | Telkomsel | Telkom Group | No | 4 | 280.0 | 489 | 2,526,976 | 242.97 | 86.71% | 6,207.00 |
| `4761` | Indosat | **Indosat Ooredoo Hutchison** | **Yes** | 5 | 330.0 | 890 | 543,744 | 243.01 | 16.82% | 1,386.66 |

### 2. Indonesia Q3 2026 Regional Broadband (`agg_indonesia_broadband_regional`)
Query cost: **1,104 bytes processed** across **443,501** Zoom-16 tiles (`2026-07-01`).

| Network | Region Group | Tiles | Speedtest Tests | Devices | Test-Weighted Download (Mbps) | Test-Weighted Upload (Mbps) | Test-Weighted Latency (ms) | p90 Download (Mbps) |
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

## Native BigQuery Property Graph (ISO GQL)

Bridging **Knowledge Graph modeling** with **GCP Data Engineering**, `graph/build_graph.py` creates a native BigQuery Property Graph (`telco_pulse_marts.telco_infra_graph`) directly on top of dbt node & edge tables — with zero external graph database required:

- **Nodes (`108`):** `Operator` (`dim_operator`, 6 ASNs), `IXP` (`dim_ixp`, 43 Internet Exchange Points), `Facility` (`dim_facility`, 59 physical data centers).
- **Edges (`127`):** `PEERS_AT` (`edge_operator_ixp`, 53 weighted IXP edges) and `CO_LOCATED_AT` (`edge_operator_facility`, 74 data center co-location edges).
- **2-Hop ISO GQL Traversals (`GRAPH_TABLE`):**
  - `mart_graph_co_peering`: **13** shared IXP co-peering paths (`2,635` bytes processed) — e.g., Indosat (`AS4761`) peers alongside Telkom (`AS7713`, 700 Gbps combined) and XLSmart (`AS24203`, 500 Gbps combined) at **Equinix Singapore** and **BBIX Singapore**.
  - `mart_graph_colocation`: **23** shared physical data center paths (`4,325` bytes processed) — e.g., Indosat (`AS4761`) is physically co-located with Telkom and Smartfren inside **BDx CGK3 (Jakarta TBS)** and **BDx CGK1**.

```sql
SELECT asn_a, operator_a, asn_b, operator_b, ix_name,
       ROUND(capacity_a_gbps + capacity_b_gbps, 2) AS combined_capacity_gbps
FROM GRAPH_TABLE(
  `data-eng-porto.telco_pulse_marts.telco_infra_graph`
  MATCH (a:Operator)-[e1:PEERS_AT]->(ix:IXP)<-[e2:PEERS_AT]-(b:Operator)
  WHERE a.asn < b.asn
  RETURN a.asn AS asn_a, a.operator_name AS operator_a,
         b.asn AS asn_b, b.operator_name AS operator_b,
         ix.ix_name AS ix_name,
         e1.total_speed_gbps AS capacity_a_gbps,
         e2.total_speed_gbps AS capacity_b_gbps
);
```

---

## Engineering Decisions & BigQuery Sandbox Constraints

1. **Zero-DML Idempotency (BigQuery Sandbox):** BigQuery Sandbox disables `INSERT`/`UPDATE`/`DELETE`/`MERGE`. All loads use `load_table_from_file` with partition decorators (`table$YYYYMMDD`) and `WRITE_TRUNCATE`, while dbt models use `view` (staging) and `table` (marts) materializations exclusively — zero `incremental` or `snapshot` models. Re-running `2026-12-01` preserves exact row counts (`4,269` signals, `1,008` probes).
2. **DuckDB HTTPFS Predicate Pushdown for Ookla S3:** Instead of downloading entire 189 MB + 365 MB global Ookla Parquet files, `ingest/fetch_ookla.py` pushes `WHERE LEFT(quadkey, 3) IN ('132', '133', '310', '311')` directly to S3 via DuckDB `httpfs` (with automatic local download fallback if `httpfs` fails).
3. **Partitioning & Clustering + FinOps:** `fct_network_probes`, `fct_bgp_signals`, and `agg_operator_daily_kpi` are partitioned by `signal_date` and clustered by `operator_group, asn/datasource`; `fct_ookla_indonesia` is partitioned by `quarter_date` and clustered by `network_type, region_group`.
4. **Resilience to Real-World Upstream Quirks:**
   - **IODA payload polymorphism:** `ping-slash24-loss` and `ping-slash24-latency` return nested lists of team-aggregated dicts, whereas `bgp`/`ping-slash24`/`merit-nt` return scalars.
   - **Upstream probe gaps:** Real IODA data had 0 active probe rows on `2026-11-27`..`2026-11-29`; pipeline handles empty partitions without crashing and `agg_operator_daily_kpi` reconciles against observed days.
   - **RIPEstat large-ASN timeouts:** `routing-status` frequently times out (>25s) on massive ASNs such as Telkom `AS7713` (3,573 IPv4 prefixes). `fetch_peering_ripestat.py` uses `announced-prefixes` (0.7–9.3s) + `ipaddress` CIDR math as its reliable primary source and treats `routing-status` as best-effort enrichment (5s timeout).

---

## Quickstart (Reproducible Without `make`)

### Prerequisites
- Python 3.12 (`uv`)
- Google Cloud CLI (`gcloud auth application-default login` with BigQuery Sandbox project, e.g. `data-eng-porto`)
- Docker Desktop (for local Apache Airflow)

### 1. Install & Run Unit Tests
```powershell
uv sync
uv run pytest
uv run ruff check .
```

### 2. Fetch Real Data & Load BigQuery
```powershell
uv run python -m ingest.fetch_ioda --start-date 2026-11-25 --days 7
uv run python -m ingest.fetch_peering_ripestat --date 2026-12-01
uv run python -m ingest.fetch_ookla --quarter-date 2026-07-01
uv run python -m ingest.load_bigquery --mode all --quarter-date 2026-07-01
```

### 3. Build & Test dbt Models + Property Graph + Static Docs
```powershell
uv run dbt debug --project-dir transform --profiles-dir transform
uv run dbt build --project-dir transform --profiles-dir transform
uv run python -m graph.build_graph --export-json docs/data/pulse_snapshot.json
uv run dbt docs generate --static --project-dir transform --profiles-dir transform
```

### 4. Run Local Apache Airflow (Docker)
```powershell
docker compose -f infra/airflow/docker-compose.yml up -d --build
docker exec ntp-airflow airflow dags list
docker exec ntp-airflow airflow dags test indonesia_telco_daily 2026-12-01
```
- Airflow UI runs at `http://localhost:8080` (`admin`, password via `docker exec ntp-airflow cat /opt/airflow/standalone_admin_password.txt`).
- `indonesia_telco_daily` runs `[fetch_ioda_daily, fetch_peering_ripestat] >> load_bigquery_daily >> dbt_run >> dbt_test >> build_bigquery_graph >> publish_run_log`.
- `ookla_indonesia_quarterly` runs `fetch_ookla_indonesia >> load_bigquery_ookla >> dbt_run >> dbt_test >> publish_run_log`.

### 5. Connect Looker Studio (Optional BI)
1. Open [Looker Studio](https://lookerstudio.google.com/) → **Create → Data Source → BigQuery**.
2. Select project `data-eng-porto` → dataset `telco_pulse_marts` → tables `mart_ioh_competitive_benchmark`, `agg_operator_daily_kpi`, and `agg_indonesia_broadband_regional`.

---

## Honest Limitations & Roadmap

- **Ookla Geography:** Uses quadkey-to-centroid conversion + regional Indonesian bounding boxes (with neighbor exclusions for Singapore, Malaysia, Brunei, Timor-Leste) rather than official BPS administrative boundary Shapefiles.
- **IODA Active Probing Perspective:** IODA `/24` probes measure reachability and RTT from CAIDA's global probing vantage points (~236–243 ms RTT to Indonesia), which captures international transit & backbone health rather than local domestic tower-to-handset RAN latency (which Ookla Speedtest measures at ~10–91 ms).
- **BigQuery Sandbox 60-Day Expiry:** Sandbox tables expire automatically 60 days after creation; the entire pipeline is reproducible from scratch via the commands above, while the live GitHub Pages showcase uses the exported `docs/data/pulse_snapshot.json` artifact so the demo stays permanently online.
- **Roadmap:** PySpark local/Dataproc job for Ookla WKT spatial joins, Cloud Composer / GCS deployment when billing is enabled, and Pub/Sub + Dataflow streaming extension.
