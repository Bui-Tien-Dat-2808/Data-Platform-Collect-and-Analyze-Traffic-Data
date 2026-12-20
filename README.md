# Urban Traffic Data Platform

An end-to-end **Medallion Lakehouse & Real-Time GIS Analytics Platform** that collects, cleans, models, and visualizes urban traffic congestion and road incidents across **all 63 provinces and centrally-governed cities of Vietnam** (`3` Tier-1 continuously monitored cities + `60` Tier-2 on-demand cached provinces + Nationwide `ALL` mode).

- **Live Production Dashboard:** [https://urban-traffic-intelligence-d1m3.onrender.com/](https://urban-traffic-intelligence-d1m3.onrender.com/)
- **Cloud Deployment Guide (0 VND):** [docs/CLOUD_DEPLOYMENT_GUIDE.md](docs/CLOUD_DEPLOYMENT_GUIDE.md)

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render-46E3B7.svg)](https://urban-traffic-intelligence-d1m3.onrender.com/)
[![Orchestration](https://img.shields.io/badge/Orchestrator-Airflow%20%7C%20GH%20Actions-017CEE.svg)](#architecture-dual-mode)
[![Transformations](https://img.shields.io/badge/Transform-dbt%20Postgres-FF694B.svg)](dbt/dbt_project.yml)
[![Object Storage](https://img.shields.io/badge/S3%20Storage-RustFS%20%7C%20Cloudflare%20R2-F38020.svg)](config/storage.py)
[![Serving](https://img.shields.io/badge/Web%20GIS-FastAPI%20%2B%20Map4D%20v2.4-009688.svg)](web/server.py)

---

## Architecture (Dual-Mode)

The platform runs in **Dual-Mode** from a single codebase:
1. **Local Docker Mode (Enterprise Lakehouse Demo):** Full containerized stack with Kafka (KRaft), RustFS S3 (`boto3`, replacing archived MinIO), Apache Airflow (LocalExecutor), PostgreSQL, dbt, and FastAPI + Map4D.
2. **Cloud 24/7 Serverless Mode (Zero-Cost Production):** GitHub Actions scheduled runner (`scripts/run_cloud_pipeline.py`) ingesting directly to **Cloudflare R2** (`--direct-s3`), transforming to Silver Parquet, loading **Neon Serverless Postgres** with 7-day detail retention + permanent Gold lifecycle/hourly marts, running `dbt`, and serving via **Render** (or Hugging Face Spaces).

```mermaid
flowchart LR
    API["TomTom Traffic API<br/>(Incidents 3 Tier-1 + Flow 12 pts)"]

    subgraph LOCAL["Mode 1: Local Docker (Enterprise Lakehouse)"]
        LC["Collectors"] --> K["Kafka (KRaft)"]
        K --> KB["kafka_to_bronze.py"]
        KB --> RFS["RustFS S3 (boto3)"]
        AF["Airflow Scheduler"] -.-> KB
        RFS --> LS["Pandas / PyArrow Silver"]
        LS --> LPG["Local PostgreSQL + dbt"]
    end

    subgraph CLOUD["Mode 2: Cloud 24/7 Serverless (0 VND)"]
        GHA["GitHub Actions Cron<br/>(scripts/run_cloud_pipeline.py)"] --> CC["Collectors (--direct-s3)"]
        CC --> R2["Cloudflare R2<br/>(Bronze JSON + Silver Parquet)"]
        R2 --> CS["Pandas / PyArrow + Loaders<br/>(+ 7-Day Detail Retention)"]
        CS --> NEON["Neon Postgres + dbt Gold<br/>(Lifecycle + Hourly Marts)"]
        NEON --> WEB["FastAPI + Map4D v2.4<br/>(Render / HF Spaces)"]
    end

    API --> LC
    API --> CC
```

| Layer | Local Docker Mode | Cloud 24/7 Serverless Mode |
| :--- | :--- | :--- |
| **Ingestion** | `multi_city_collector.py` & `tomtom_collector.py` -> Kafka | Direct-S3 mode (`--direct-s3`) without Kafka |
| **Orchestration** | Apache Airflow 2.8 (`dag_traffic_pipeline.py`) | GitHub Actions Cron + DB-watermark `run_cloud_pipeline.py` |
| **Object Storage (Bronze/Silver)** | **RustFS** (`rustfs/rustfs`, `boto3` S3 API) | **Cloudflare R2** (10 GB Free, $0 egress) |
| **Processing** | Pandas & PyArrow Snappy Parquet | Pandas & PyArrow Snappy Parquet |
| **Warehouse & Marts** | PostgreSQL 15 + `dbt-postgres` | **Neon Postgres** (SSL + 7-day detail retention + permanent Gold) |
| **Serving & GIS UI** | FastAPI + Map4D Web SDK v2.4 (`localhost:8000`) | Render Web Service (`web/Dockerfile`) / Hugging Face Spaces |

---

## Key Features

- **All 63 Provinces & Centrally-Governed Cities ([`config/cities_config.json`](config/cities_config.json)):**
  - **Tier 1 (Automated 24/7 Polling):** Hà Nội (`HAN`), Đà Nẵng (`DAD`), TP. Hồ Chí Minh (`SGN`).
  - **Tier 2 (60 Provinces — On-Demand Cached Polling):** Grouped by `Miền Bắc` (25), `Miền Trung` (19), and `Miền Nam` (19) via [`web/on_demand.py`](web/on_demand.py) with singleflight locking, 10-minute TTL cache (`ON_DEMAND_CACHE_TTL_MINUTES=10`), and a Postgres-backed daily quota guard (`ON_DEMAND_DAILY_LIMIT=300`).
  - **Nationwide `ALL` Mode:** Aggregates live incidents (`LIMIT 500`) and KPIs across all active Vietnamese provinces, with parallel Tier-1 stale fallback (`TIER1_STALE_FALLBACK_MINUTES=15`).
- **SCD Type 2 Incident Lifecycle ([`dbt/models/fact_incident_lifecycle.sql`](dbt/models/fact_incident_lifecycle.sql)):**
  - Consolidates 5-minute raw snapshots into permanent, deduplicated incident lifecycles (`first_seen_utc`, `last_seen_utc`, `duration_minutes`, `snapshot_count`, `max_delay_minutes`, `is_active`), unlocking **Mean Time To Clear (MTTC)** metrics while cutting Neon Postgres storage growth by **>80%** as raw 5-minute snapshots roll off after 7 days.
- **Vietnam Map Sovereignty Compliance:** Built with **Map4D Web SDK v2.4** (`api.map4d.vn`), accurately displaying Biển Đông, Quần đảo Hoàng Sa, and Quần đảo Trường Sa. Keys are supplied via `/api/map-config` from environment variables and domain-restricted in the Map4D console.
- **Streamlined 3-KPI GIS Dashboard & 2×2 Analytics ([`web/server.py`](web/server.py), [`web/static/app.js`](web/static/app.js)):**
  - **Live Map Tab:** Clean full-bleed Map4D view (without map control clutter), 3 balanced KPI cards, Vietnamese-localized incident categories & severity badges, polyline-anchored focus pulse & popup (`getFeatureAnchorPoint`), preserved Top list ranking, nationwide zoom-out overlays, and stay-in-place background/Escape unfocus.
  - **Analytics Tab (`Xu hướng 24h & So sánh`):** MTTC Incident Lifecycle summary strip (`#lifecycleSummaryBar`) + **2×2 4-chart grid**: (1) 24h Smooth Gradient Area & Delay Chart, (2) Multi-City Comparison Bar Chart & Interactive Drilldown List, (3) 6-Tier Severity Breakdown, and (4) Top 5 Most Congested Roads.
- **Quota, Jitter & Pool Resilience:**
  - **Day/Night Adaptive Quota:** Incidents every 5m day / 30m night + Flow every 15m day / 30m night = **`1,746` TomTom req/day** (under the `2,500 req/day` free limit, reserving headroom for Tier-2 on-demand lookups).
  - **Jitter-Proof Cloud Scheduling:** [`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py) uses Tier-1 PostgreSQL watermarks (`pipeline_maintenance_log`) so GitHub Actions cron jitter never skips 15-minute Flow runs or daily `prune_old_snapshots.py` retention (`VACUUM ANALYZE`).
  - **Neon Pool Auto-Recovery:** Both [`web/database.py`](web/database.py) (`_run_query`) and [`web/on_demand.py`](web/on_demand.py) configure TCP keepalives and automatically roll back, close stale SSL sockets, and retry once after Neon auto-suspend wakeups.
- **Automated Test Suite:** `67+` unit tests (`pytest`) covering S3 storage adapter, Kafka-to-Bronze, Silver batch reads, Day/Night & watermark scheduling, FastAPI endpoints, pool retry, and quota guards.

---

## Web API Endpoints

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/api/health` | `GET` | Zero-DB liveness probe for Render/UptimeRobot (keeps Neon auto-suspend working) |
| `/api/health/db` | `GET` | Readiness probe executing `SELECT 1` against Postgres (`200` / `503`) |
| `/api/map-config` | `GET` | Returns public Map4D browser key & SDK version from `.env` |
| `/api/cities` | `GET` | Returns all 63 Vietnamese provinces grouped with `region` and `tier` |
| `/api/dashboard` | `GET` | Composite payload (`kpi`, `incidents`, `map_incidents`, `distribution`) with single `ensure_city_fresh()` |
| `/api/trends` | `GET` | 24h deduplicated hourly series, multi-city comparison, 6-tier severity breakdown, top 5 roads & MTTC lifecycle summary |
| `/api/incidents`, `/api/kpi`, `/api/distribution` | `GET` | Granular per-city / `ALL` endpoints (backward-compatible) |

---

## Repository Structure

```text
.
├── .github/workflows/
│   └── cloud_pipeline.yml              # GitHub Actions 24/7 serverless cron workflow
├── airflow/dags/
│   ├── dag_traffic_pipeline.py         # Local Airflow DAG (Kafka -> RustFS -> Postgres -> dbt)
│   └── schedule_utils.py               # Day/Night adaptive quota helpers
├── collector/
│   ├── multi_city_collector.py         # Tier-1 incident collector (Kafka & --direct-s3)
│   ├── tomtom_collector.py             # Hanoi corridor flow collector (Kafka & --direct-s3)
│   └── kafka_producer.py               # Kafka batch publisher
├── config/
│   ├── cities_config.json              # All 63 Vietnamese provinces (3 Tier 1 + 60 Tier 2)
│   ├── hanoi_corridors.json            # 5 corridors / 12 Hanoi flow monitoring points
│   ├── constants.py                    # Shared TomTom incident category mappings
│   ├── storage.py                      # Unified boto3 S3 adapter (RustFS / Cloudflare R2)
│   ├── db_config.py                    # Postgres connection helper (DATABASE_URL / SSL)
│   └── sync_cities.py                  # Bbox validation & stg_cities synchronization
├── dbt/
│   ├── dbt_project.yml & profiles.yml
│   └── models/
│       ├── dim_city.sql, dim_corridor.sql, dim_incident_type.sql
│       ├── fact_traffic_incidents.sql  # Incremental snapshots (composite unique key, 2h lookback)
│       ├── fact_incident_lifecycle.sql # Permanent SCD Type 2 lifecycle & MTTC Gold mart
│       ├── agg_hourly_incident_summary.sql
│       ├── fact_traffic_flow_15min.sql
│       ├── fact_hourly_traffic_summary.sql
│       ├── sources.yml & schema.yml    # dbt data quality tests
├── deploy/huggingface/README.md        # Hugging Face Spaces Docker deployment template
├── docker/docker-compose.yml           # Postgres, RustFS, Kafka, Airflow, Web App
├── docs/CLOUD_DEPLOYMENT_GUIDE.md      # Step-by-step 0 VND Cloud deployment guide
├── scripts/run_cloud_pipeline.py       # Serverless Cloud orchestrator CLI
├── spark/jobs/
│   ├── kafka_to_bronze.py              # Kafka consumer -> S3 Bronze JSON
│   ├── bronze_to_silver.py             # Flow Bronze JSON -> Silver Parquet
│   ├── bronze_to_silver_incidents.py   # Incidents Bronze JSON -> Silver Parquet
│   ├── load_incidents_to_postgres.py   # Idempotent Silver -> stg_traffic_incidents
│   ├── load_to_postgres.py             # Idempotent Silver -> stg_traffic_flow
│   └── prune_old_snapshots.py          # 7-day rolling retention + VACUUM ANALYZE (keeps Gold marts)
├── tests/                              # pytest test suite (67+ tests)
├── web/
│   ├── Dockerfile & requirements-web.txt
│   ├── server.py, database.py, on_demand.py
│   ├── templates/index.html
│   └── static/app.js
├── .env.example
├── render.yaml                         # Render Blueprint for Web Service
├── requirements.txt
└── requirements-cloud.txt
```

---

## Quick Start (Local Docker Mode)

### 1. Prerequisites
- Docker Engine & Docker Compose v24+
- Python 3.10+ (for local development & running `pytest`)
- API Keys: [TomTom Developer](https://developer.tomtom.com/) (`TOMTOM_API_KEY`) and [Map4D](https://map4d.vn/) (`MAP4D_API_KEY`)

### 2. Configure Root `.env`
```bash
git clone https://github.com/Bui-Tien-Dat-2808/Data-Platform-Collect-and-Analyze-Traffic-Data.git
cd Data-Platform-Collect-and-Analyze-Traffic-Data
cp .env.example .env
```
Fill in your credentials in `.env` (never commit `.env` to Git; keep strong unique passwords and your `TOMTOM_API_KEY` / `MAP4D_API_KEY`).

### 3. Start Containers
```bash
docker compose --env-file .env -f docker/docker-compose.yml up -d --build
```

| Service | Local URL | Purpose |
| :--- | :--- | :--- |
| **Web GIS Dashboard** | `http://localhost:8000` | Map4D real-time traffic map, 3 KPIs & 2×2 Analytics |
| **Apache Airflow UI** | `http://localhost:8080` | DAG `traffic_data_platform_pipeline` monitoring |
| **RustFS S3 Console** | `http://localhost:9001` | Inspect `lakehouse-bronze` & `lakehouse-silver` |
| **RustFS S3 API** | `http://localhost:9000` | S3-compatible endpoint (`/health/ready`) |
| **PostgreSQL** | `localhost:5433` (`traffic_dw`) | Serving Warehouse & Gold marts |

### 4. Run Automated Tests
```bash
python -m pytest -q tests/
node --check web/static/app.js
```

### 5. Deploy 24/7 on Cloud (0 VND)
Follow the complete step-by-step walkthrough in [docs/CLOUD_DEPLOYMENT_GUIDE.md](docs/CLOUD_DEPLOYMENT_GUIDE.md) to set up **Cloudflare R2**, **Neon Postgres**, **GitHub Actions**, and **Render / Hugging Face Spaces**.

---

## License

This project is released under the [MIT License](LICENSE).
