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
| **Ingestion** | `multi_city_collector.py` & `tomtom_collector.py` -> Kafka; `weather_collector.py` | Direct-S3 mode (`--direct-s3`) without Kafka + `weather_collector.py` (63 provinces) |
| **Orchestration** | Apache Airflow 2.8 (`dag_traffic_pipeline.py`) | GitHub Actions Cron + DB-watermark `run_cloud_pipeline.py` |
| **Object Storage (Bronze/Silver)** | **RustFS** (`rustfs/rustfs`, `boto3` S3 API) | **Cloudflare R2** (10 GB Free, $0 egress, ML `.joblib` artifacts) |
| **Processing** | Pandas & PyArrow Snappy Parquet | Pandas & PyArrow Snappy Parquet |
| **Warehouse & Marts** | PostgreSQL 15 + `dbt-postgres` | **Neon Postgres** (SSL + 7-day detail retention + permanent Gold) |
| **ML Forecasting** | `ml/train_and_forecast.py` (`HistGradientBoostingRegressor` + Cold-Start) | Runs in GitHub Actions (`requirements-cloud.txt`); writes `pred_traffic_forecast` |
| **Serving & GIS UI** | FastAPI + Map4D Web SDK v2.4 (`localhost:8000`) | Render Web Service (`web/Dockerfile`) / Hugging Face Spaces (reads pre-computed forecasts) |

---

## Key Features

- **All 63 Provinces & Centrally-Governed Cities ([`config/cities_config.json`](config/cities_config.json)):**
  - **Tier 1 (Automated 24/7 Polling):** Hà Nội (`HAN`), Đà Nẵng (`DAD`), TP. Hồ Chí Minh (`SGN`).
  - **Tier 2 (60 Provinces — On-Demand Cached Polling):** Grouped by `Miền Bắc` (25), `Miền Trung` (19), and `Miền Nam` (19) via [`web/on_demand.py`](web/on_demand.py) with singleflight locking, 10-minute TTL cache (`ON_DEMAND_CACHE_TTL_MINUTES=10`), and a Postgres-backed daily quota guard (`ON_DEMAND_DAILY_LIMIT=300`).
  - **Nationwide `ALL` Mode:** Aggregates live incidents across all active Vietnamese provinces with balanced per-province partitioning (`ROW_NUMBER() OVER (PARTITION BY city_id ...)`, preventing large cities from crowding out smaller provinces within `LIMIT 500`), backed by a 30-second TTL cache and parallel Tier-1 stale fallback (`TIER1_STALE_FALLBACK_MINUTES=15`).
- **SCD Type 2 Incident Lifecycle ([`dbt/models/fact_incident_lifecycle.sql`](dbt/models/fact_incident_lifecycle.sql)):**
  - Consolidates 5-minute raw snapshots into permanent, deduplicated incident lifecycles (`first_seen_utc`, `last_seen_utc`, `duration_minutes`, `snapshot_count`, `max_delay_minutes`, `is_active`), unlocking **Mean Time To Clear (MTTC)** metrics while cutting Neon Postgres storage growth by **>80%** as raw 5-minute snapshots roll off after 7 days.
- **Vietnam Map Sovereignty Compliance:** Built with **Map4D Web SDK v2.4** (`api.map4d.vn`), accurately displaying Biển Đông, Quần đảo Hoàng Sa, and Quần đảo Trường Sa. Keys are supplied via `/api/map-config` from environment variables and domain-restricted in the Map4D console.
- **OpenWeatherMap 2.5 Weather & ML Congestion Forecasting ([`collector/weather_collector.py`](collector/weather_collector.py), [`ml/train_and_forecast.py`](ml/train_and_forecast.py)):**
  - **63-Province Weather Ingestion:** Fetches current weather across all 63 provinces (paced under OpenWeatherMap's `60 calls/min`, `1M calls/month` free tier) + 3-hour forecasts (`/forecast?cnt=2`), stored in `stg_weather_observations` and [`dbt/models/fact_weather_hourly.sql`](dbt/models/fact_weather_hourly.sql), plus a 30-minute on-demand weather cache (`WEATHER_CACHE_TTL_MINUTES=30`) in [`web/on_demand.py`](web/on_demand.py).
  - **Feature Mart & ML Engine:** [`dbt/models/mart_traffic_weather_features.sql`](dbt/models/mart_traffic_weather_features.sql) combines hourly incidents with cyclical time, lag/rolling traffic, and native `NULL`-preserving rain/visibility features. [`ml/train_and_forecast.py`](ml/train_and_forecast.py) trains `HistGradientBoostingRegressor` with categorical `city_id` encoding, per-city baselines, and chronological timestamp-grouped CV daily at `>= 03:00 VN` (with automatic `baseline_weather_weighted` Cold-Start fallback when `< 48` hourly rows) and writes `+1h..+3h` predictions to `pred_traffic_forecast` so Render Web App stays slim without installing `scikit-learn`.
- **Streamlined 3-Tab GIS Dashboard with Independent Per-Tab Selectors ([`web/server.py`](web/server.py), [`web/static/app.js`](web/static/app.js)):**
  - **Clean Topbar & Independent Province Scopes:** The topbar stays uncluttered with only the 3 tab pills, while each tab carries its own independent province dropdown (`#citySelect`, `#analyticsCitySelect`, `#forecastCitySelect` — all defaulting to `Toàn quốc (Việt Nam)` / `ALL`) so users can explore different provinces side by side across tabs without cross-overwriting.
  - **Live Map Tab (`Bản đồ trực tiếp`):** Clean full-bleed Map4D view (without map control clutter), compact `#citySelect` + rich inline OpenWeatherMap detail strip (`#mapWeatherChip`: temp, feels-like, humidity, rain 1h, wind, visibility + pressure/clouds/3h forecast tooltip) alongside right-aligned hotspot, 3 balanced KPI cards (`Điểm ùn tắc`, `Chiều dài ùn tắc`, `Độ trễ trung bình`), Vietnamese-localized incident categories & severity badges, polyline-anchored focus pulse & popup (`getFeatureAnchorPoint`), preserved Top list ranking, automatic nationwide incident reveal on zoom-out, cross-province map click auto-switching only Tab 1's province/KPIs/weather/list with `#citySwitchToast`, stale-tab auto-sync when returning after `>= 60s`, and stay-in-place background/Escape unfocus.
  - **Analytics Tab (`Xu hướng 24h & So sánh`):** Compact single-row `Khu vực phân tích` toolbar integrating the 4 lifecycle KPI chips (`Sự cố ghi nhận`, `Đã giải tỏa`, `Đang diễn ra`, `MTTC` in `#lifecycleSummaryBar`) directly alongside `#analyticsCitySelect`, plus **2×2 4-chart grid**: pure 24h observed Smooth Gradient Area & Delay Chart (`#hourlyTrendChart`), Multi-City Comparison Bar Chart & Interactive Drilldown List, 6-Tier Severity Breakdown, and Top 5 Most Congested Roads.
  - **ML Forecast Tab (`Dự báo ùn tắc ML`):** Independent `#forecastCitySelect` header, current + 3h OpenWeatherMap context (`#forecastWeatherBar`), 3 hourly forecast cards (`+1h`/`+2h`/`+3h`) driven by a 24-hour Vietnam diurnal traffic curve blended with historical hourly averages and weather weighting, `#mlForecastChart` (`0h → +3h`), and `#mlImpactChart` (5 driver factors).
- **Quota, Security, Jitter & Pool Resilience:**
  - **Day/Night Adaptive Quota:** Incidents every 5m day / 30m night + Flow every 15m day / 30m night = **`1,746` TomTom req/day** (under the `2,500 req/day` free limit, reserving headroom for Tier-2 on-demand lookups); Weather runs every 30m day / 60m night via `OPENWEATHER_API_KEY` (0 impact on TomTom quota).
  - **Jitter-Proof Cloud Scheduling & S3 Retention:** [`scripts/run_cloud_pipeline.py`](scripts/run_cloud_pipeline.py) uses Tier-1 PostgreSQL watermarks (`pipeline_maintenance_log`) and batch-only weather watermarks so GitHub Actions cron jitter never skips Flow, 63-province Weather/ML runs, or daily `prune_old_snapshots.py` retention (`VACUUM ANALYZE` + optional S3 Silver `--prune-s3-silver` / `S3_SILVER_RETENTION_DAYS`).
  - **Neon Pool Auto-Recovery & API Hardening:** Both [`web/database.py`](web/database.py) (`_run_query`, `check_db_health`) and [`web/on_demand.py`](web/on_demand.py) configure TCP keepalives and automatically roll back, close stale SSL sockets, and retry once after Neon auto-suspend wakeups; [`web/server.py`](web/server.py) enforces `Content-Security-Policy` headers and per-IP rate limiting (`API_RATE_LIMIT_PER_MIN`) on `/api/dashboard` and `/api/weather-forecast`.
- **Automated CI Gate & Modular Test Suite:** [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs the full unit test suite (`pytest` across `tests/`, including [`tests/test_database_units.py`](tests/test_database_units.py) and [`tests/test_weather_ml.py`](tests/test_weather_ml.py)), `node --check`, and `dbt parse` on every push/PR covering S3 storage adapter (`boto3` retries), Kafka-to-Bronze, Silver batch reads, Day/Night & watermark scheduling, Weather & ML forecasting, FastAPI endpoints, pool retry, rate limiting, and quota guards.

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
| `/api/weather-forecast` | `GET` | Returns current weather (`pressure_hpa`, `clouds_pct`, 30m on-demand cache) & `+1h..+3h` ML forecast (`current`, `points` blended from 24h diurnal curve + historical hourly averages + weather, `factors`, `model_info`) |
| `/api/incidents`, `/api/kpi`, `/api/distribution` | `GET` | Granular per-city / `ALL` endpoints (backward-compatible) |

---

## Repository Structure

```text
.
├── .github/workflows/
│   ├── ci.yml                          # PR/push CI gate (pytest, node --check, dbt parse)
│   └── cloud_pipeline.yml              # GitHub Actions 24/7 serverless cron workflow
├── airflow/dags/
│   ├── dag_traffic_pipeline.py         # Local Airflow DAG (Kafka -> RustFS -> Postgres -> dbt)
│   └── schedule_utils.py               # Day/Night adaptive quota helpers
├── collector/
│   ├── multi_city_collector.py         # Tier-1 incident collector (Kafka & --direct-s3)
│   ├── tomtom_collector.py             # Hanoi corridor flow collector (Kafka & --direct-s3)
│   ├── weather_collector.py            # 63-province OpenWeatherMap 2.5 collector & 3h forecast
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
│       ├── fact_weather_hourly.sql     # Incremental hourly weather Gold table
│       ├── mart_traffic_weather_features.sql # ML feature mart (cyclical time, lags, rain)
│       ├── sources.yml & schema.yml    # dbt data quality tests
├── deploy/huggingface/README.md        # Hugging Face Spaces Docker deployment template
├── docker/docker-compose.yml           # Postgres, RustFS, Kafka, Airflow, Web App
├── docs/CLOUD_DEPLOYMENT_GUIDE.md      # Step-by-step 0 VND Cloud deployment guide
├── ml/
│   └── train_and_forecast.py           # HistGradientBoostingRegressor + Cold-Start forecaster
├── scripts/run_cloud_pipeline.py       # Serverless Cloud orchestrator CLI
├── spark/jobs/
│   ├── kafka_to_bronze.py              # Kafka consumer -> S3 Bronze JSON
│   ├── bronze_to_silver.py             # Flow Bronze JSON -> Silver Parquet
│   ├── bronze_to_silver_incidents.py   # Incidents Bronze JSON -> Silver Parquet
│   ├── load_incidents_to_postgres.py   # Idempotent Silver -> stg_traffic_incidents
│   ├── load_to_postgres.py             # Idempotent Silver -> stg_traffic_flow
│   └── prune_old_snapshots.py          # 7-day rolling retention + VACUUM ANALYZE + optional S3 Silver prune
├── tests/                              # pytest suite (incl. test_database_units.py & test_weather_ml.py)
├── web/
│   ├── Dockerfile & requirements-web.txt
│   ├── server.py & on_demand.py
│   ├── database.py                     # Backward-compatible facade re-exporting web/db/*
│   ├── db/                             # Modular DB layer: pool.py, incidents.py, analytics.py, forecast.py
│   ├── templates/index.html            # Clean semantic HTML shell
│   └── static/
│       ├── styles.css                  # Extracted responsive stylesheet
│       ├── app.js                      # Main orchestrator & Map4D controller
│       └── js/                         # Native ESM: constants.js, analyticsView.js, forecastView.js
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
- API Keys: [TomTom Developer](https://developer.tomtom.com/) (`TOMTOM_API_KEY`), [Map4D](https://map4d.vn/) (`MAP4D_API_KEY`), and optionally [OpenWeatherMap](https://openweathermap.org/api) (`OPENWEATHER_API_KEY`) for weather & ML forecasting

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
| **Web GIS Dashboard** | `http://localhost:8000` | Map4D real-time traffic map, 3 KPIs, 2×2 Analytics & ML Forecast |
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
