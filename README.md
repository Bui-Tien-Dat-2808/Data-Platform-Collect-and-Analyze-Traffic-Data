# Urban Traffic Data Platform

An end-to-end **Medallion Lakehouse & Real-Time GIS Analytics Platform** that collects, cleans, models, and visualizes urban traffic congestion and road incidents across **all 63 provinces and centrally-governed cities of Vietnam** (`3` Tier-1 continuously monitored cities + `60` Tier-2 on-demand cached provinces + Nationwide `ALL` mode).

- **Live Production Dashboard:** [https://urban-traffic-intelligence-d1m3.onrender.com/](https://urban-traffic-intelligence-d1m3.onrender.com/)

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
    API["TomTom Traffic API<br/>(Incidents v5 — 3 Tier-1 + 60 Tier-2 On-Demand)"]
    OWM["OpenWeatherMap 2.5 API<br/>(63 Provinces + 3h Forecast)"]

    subgraph LOCAL["Mode 1: Local Docker (Enterprise Lakehouse)"]
        LC["Collectors"] --> K["Kafka (KRaft)"]
        K --> KB["kafka_to_bronze.py"]
        KB --> RFS["RustFS S3 (boto3)"]
        AF["Airflow Scheduler"] -.-> KB
        RFS --> LS["Pandas / PyArrow Silver"]
        LS --> LPG["Local PostgreSQL + dbt"]
    end

    subgraph CLOUD["Mode 2: Cloud 24/7 Serverless (0 VND)"]
        GHA["GitHub Actions Cron<br/>(scripts/run_cloud_pipeline.py)"] --> CC["Collectors (--direct-s3)<br/>Traffic + Weather"]
        CC --> R2["Cloudflare R2<br/>(Bronze/Silver + ML .joblib)"]
        R2 --> CS["Pandas / PyArrow + Loaders<br/>(+ 7-Day Detail Retention)"]
        CS --> NEON["Neon Postgres + dbt Gold<br/>(Lifecycle + Weather Marts)"]
        NEON --> ML["ml/train_and_forecast.py<br/>(HistGBT / Cold-Start -> pred_traffic_forecast)"]
        ML --> NEON
        NEON --> WEB["FastAPI + Map4D v2.4<br/>(Render / HF Spaces — No scikit-learn)"]
    end

    API --> LC
    API --> CC
    OWM --> CC
```

| Layer | Local Docker Mode | Cloud 24/7 Serverless Mode |
| :--- | :--- | :--- |
| **Ingestion** | `multi_city_collector.py` -> Kafka; `weather_collector.py` | Direct-S3 mode (`--direct-s3`) without Kafka + `weather_collector.py` (63 provinces) |
| **Orchestration** | Apache Airflow 2.8 (`dag_traffic_pipeline.py`) | GitHub Actions Cron + DB-watermark `run_cloud_pipeline.py` |
| **Object Storage (Bronze/Silver)** | **RustFS** (`rustfs/rustfs`, `boto3` S3 API) | **Cloudflare R2** (10 GB Free, $0 egress, ML `.joblib` artifacts) |
| **Processing** | Pandas & PyArrow Snappy Parquet | Pandas & PyArrow Snappy Parquet |
| **Warehouse & Marts** | PostgreSQL 15 + `dbt-postgres` | **Neon Postgres** (SSL + 7-day detail retention + permanent Gold) |
| **ML Forecasting** | `ml/train_and_forecast.py` (`HistGradientBoostingRegressor` + Cold-Start) | Runs in GitHub Actions (`requirements-cloud.txt`); writes `pred_traffic_forecast` |
| **Serving & GIS UI** | FastAPI + Map4D Web SDK v2.4 (`localhost:8000`) | Render Web Service (`web/Dockerfile`) / Hugging Face Spaces (reads pre-computed forecasts) |

---

## Key Features

- **63 Provinces & Nationwide Coverage:** Polls 3 Tier-1 cities (`HAN`, `DAD`, `SGN`) 24/7, fetches 60 Tier-2 provinces on demand with 10-minute TTL caching & daily quota guards, and balances Nationwide `ALL` mode with a 30-second cache.
- **Vietnam Map Sovereignty:** Powered by **Map4D Web SDK v2.4** (`api.map4d.vn`), accurately displaying Biển Đông, Quần đảo Hoàng Sa, and Quần đảo Trường Sa.
- **3-Tab GIS Dashboard with Independent Selectors:** Live Map (`Bản đồ trực tiếp`), 24h / 7-Day Analytics (`Xu hướng 24h & So sánh` with inline lifecycle KPI chips, 2×2 charts & Weather-Traffic correlation), and ML Forecast (`Dự báo ùn tắc ML` with Top 5 high-risk corridors & Forecast-vs-Actual backtesting), each with its own province selector defaulting to Nationwide (`ALL`).
- **Weather & ML Forecasting:** Ingests 63-province OpenWeatherMap 2.5 data + 3-hour forecasts, Vietnam holiday calendar & `day_of_week × hour` features to power `HistGradientBoostingRegressor` (`+1h..+3h` predictions, automatic backtesting, and diurnal/historical fallback).
- **SCD Type 2 Lifecycle & Retention:** Consolidates 5-minute raw snapshots into permanent `fact_incident_lifecycle` MTTC marts with 7-day detail retention (>80% DB storage savings) and optional S3 Silver pruning.
- **Resilient & Hardened:** Adaptive Day/Night TomTom quota (`714` / `2,500 req/day` scheduled + up to `300/day` Tier-2 on-demand), automated `dbt test` + failure alerting, Render zero-DB keep-alive, Neon pool auto-recovery, CSP & per-IP rate limiting, and CI gate (`pytest`, `node --check`, `node --test`, `dbt parse`).

---

## Web API Endpoints

| Endpoint | Method | Description |
| :--- | :--- | :--- |
| `/api/health` | `GET` | Zero-DB liveness probe for Render/UptimeRobot (keeps Neon auto-suspend working) |
| `/api/health/db` | `GET` | Readiness probe executing `SELECT 1` against Postgres (`200` / `503`) |
| `/api/map-config` | `GET` | Returns public Map4D browser key & SDK version from `.env` |
| `/api/cities` | `GET` | Returns all 63 Vietnamese provinces grouped with `region` and `tier` |
| `/api/dashboard` | `GET` | Composite payload (`kpi`, `incidents`, `map_incidents`, `distribution`) with single `ensure_city_fresh()` |
| `/api/trends` | `GET` | 24h / 7-day deduplicated hourly series, multi-city comparison, 6-tier severity breakdown, top 5 roads, MTTC lifecycle & weather-traffic correlation |
| `/api/weather-forecast` | `GET` | Returns current weather (`pressure_hpa`, `clouds_pct`, 30m cache), `+1h..+3h` ML forecast, Top 5 high-risk corridors & forecast-vs-actual backtest |
| `/api/incidents`, `/api/kpi`, `/api/distribution` | `GET` | Granular per-city / `ALL` endpoints (backward-compatible) |

---

## Local Development (Optional)

The live dashboard is already running at [https://urban-traffic-intelligence-d1m3.onrender.com/](https://urban-traffic-intelligence-d1m3.onrender.com/). To run the full stack locally with Docker:

```bash
cp .env.example .env                                                  # Fill TOMTOM_API_KEY, MAP4D_API_KEY, OPENWEATHER_API_KEY
docker compose --env-file .env -f docker/docker-compose.yml up -d --build  # Dashboard at http://localhost:8000
python -m pytest -q tests/                                            # Run automated test suite
```

---

## License

This project is released under the [MIT License](LICENSE).
