# Urban Traffic Data Platform

An end-to-end **Medallion Lakehouse & Real-Time GIS Analytics Platform** that collects, cleans, models, and visualizes urban traffic congestion and road incidents across **10 Vietnamese cities** (`3` Tier-1 continuously monitored cities + `7` Tier-2 on-demand cached provinces).

- **Live Production Dashboard:** [https://urban-traffic-intelligence-d1m3.onrender.com/](https://urban-traffic-intelligence-d1m3.onrender.com/)
- **Cloud Deployment Guide (0 VND):** [docs/CLOUD_DEPLOYMENT_GUIDE.md](docs/CLOUD_DEPLOYMENT_GUIDE.md)

[![Live Demo](https://img.shields.io/badge/Live%20Demo-Render-46E3B7.svg)](https://urban-traffic-intelligence-d1m3.onrender.com/)
[![Orchestration](https://img.shields.io/badge/Orchestrator-Airflow%20%7C%20GH%20Actions-017CEE.svg)](#architecture)
[![Transformations](https://img.shields.io/badge/Transform-dbt%20Postgres-FF694B.svg)](dbt/dbt_project.yml)
[![Object Storage](https://img.shields.io/badge/S3%20Storage-RustFS%20%7C%20Cloudflare%20R2-F38020.svg)](config/storage.py)
[![Serving](https://img.shields.io/badge/Web%20GIS-FastAPI%20%2B%20Map4D%20v2.4-009688.svg)](web/server.py)

---

## Architecture (Dual-Mode)

The platform runs in **Dual-Mode** from a single codebase:
1. **Local Docker Mode (Enterprise Lakehouse Demo):** Full containerized stack with Kafka (KRaft), RustFS S3 (`boto3`, replacing archived MinIO), Apache Airflow (LocalExecutor), PostgreSQL, dbt, and FastAPI + Map4D.
2. **Cloud 24/7 Serverless Mode (Zero-Cost Production):** GitHub Actions scheduled runner (`scripts/run_cloud_pipeline.py`) ingesting directly to **Cloudflare R2** (`--direct-s3`), transforming to Silver Parquet, loading **Neon Serverless Postgres** with 7-day detail retention, running `dbt`, and serving via **Render** (or Hugging Face Spaces).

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
        R2 --> CS["Pandas / PyArrow + Loaders<br/>(+ 7-Day Rolling Retention)"]
        CS --> NEON["Neon Postgres + dbt Gold"]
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
| **Warehouse & Marts** | PostgreSQL 15 + `dbt-postgres` | **Neon Postgres** (SSL + 7-day retention) + `dbt-postgres` |
| **Serving & GIS UI** | FastAPI + Map4D Web SDK v2.4 (`localhost:8000`) | Render Web Service (`web/Dockerfile`) / Hugging Face Spaces |

---

## Key Features

- **10 Monitored Vietnamese Cities ([`config/cities_config.json`](config/cities_config.json)):**
  - **Tier 1 (Automated 24/7 Polling):** Hà Nội (`HAN`), TP. Hồ Chí Minh (`SGN`), Đà Nẵng (`DAD`).
  - **Tier 2 (On-Demand Cached Polling):** Hải Phòng (`HPH`), Cần Thơ (`CTO`), Bình Dương (`BDG`), Đồng Nai (`DNI`), Khánh Hòa (`KHA`), Huế (`HUE`), Quảng Ninh (`QNI`) via [`web/on_demand.py`](web/on_demand.py) with singleflight locking, TTL cache (`ON_DEMAND_CACHE_TTL_MINUTES=10`), and Postgres-backed daily quota guard (`ON_DEMAND_DAILY_LIMIT=300`).
- **Vietnam Map Sovereignty Compliance:** Built with **Map4D Web SDK v2.4** (`api.map4d.vn`), accurately displaying Biển Đông, Quần đảo Hoàng Sa, and Quần đảo Trường Sa. Keys are supplied via `/api/map-config` from environment variables and domain-restricted in the Map4D console.
- **Vietnamese GIS Dashboard & Analytics ([`web/server.py`](web/server.py), [`web/static/app.js`](web/static/app.js)):**
  - Vietnamese-localized incident categories, severity badges, smooth camera focus animations, `Escape` popup close, and a **Data Staleness Badge** (`> 20 min` warning).
  - Composite `/api/dashboard` endpoint (single round-trip) and `/api/trends` powering the **24h Hourly Trends** & **Multi-City Comparison** analytics tab.
  - GZip response compression, masked HTTP 500 errors, non-root `web/Dockerfile`, and split `/api/health` (zero-DB liveness) vs `/api/health/db` (readiness).
- **Quota, Jitter & Pool Resilience:**
  - **Day/Night Adaptive Quota:** Incidents every 5m day / 30m night + Flow every 15m day / 30m night = **`1,746` TomTom req/day** (well under the `2,500 req/day` free limit, reserving headroom for Tier-2 on-demand lookups).
  - **Jitter-Proof Cloud Scheduling:** [`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py) uses PostgreSQL watermarks (`pipeline_maintenance_log`) so GitHub Actions cron jitter never skips 15-minute Flow runs or daily `prune_old_snapshots.py` retention.
  - **Neon Pool Auto-Recovery:** [`web/database.py`](web/database.py) configures TCP keepalives and automatically rolls back, closes stale SSL sockets, and retries once after Neon auto-suspend wakeups.
- **Automated Test Suite:** `59+` unit tests (`pytest`) covering S3 storage adapter, Kafka-to-Bronze, Silver batch reads, Day/Night & watermark scheduling, FastAPI endpoints, pool retry, and quota guards.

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
│   ├── cities_config.json              # 10 Vietnamese cities (Tier 1 & Tier 2)
│   ├── hanoi_corridors.json            # 5 corridors / 12 Hanoi flow monitoring points
│   ├── constants.py                    # Shared TomTom incident category mappings
│   ├── storage.py                      # Unified boto3 S3 adapter (RustFS / Cloudflare R2)
│   ├── db_config.py                    # Postgres connection helper (DATABASE_URL / SSL)
│   └── sync_cities.py                  # Bbox validation & stg_cities synchronization
├── dbt/
│   ├── dbt_project.yml & profiles.yml
│   └── models/
│       ├── dim_city.sql, dim_corridor.sql, dim_incident_type.sql
│       ├── fact_traffic_incidents.sql  # Incremental incident snapshots (2h lookback)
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
│   └── prune_old_snapshots.py          # 7-day rolling retention (keeps Gold aggregates)
├── tests/                              # pytest test suite (59+ tests)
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
| **Web GIS Dashboard** | `http://localhost:8000` | Map4D real-time traffic map, KPIs & 24h Trends |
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
