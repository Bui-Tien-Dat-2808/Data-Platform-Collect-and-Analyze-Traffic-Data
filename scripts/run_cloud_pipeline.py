"""Serverless cloud orchestrator CLI for GitHub Actions and local Direct-S3 runs."""

import argparse
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from airflow.dags.schedule_utils import (
    should_collect_incidents,
    should_collect_traffic_flow,
    should_run_daily_retention,
)
from config.db_config import connect_postgres

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

INCIDENT_DBT_MODELS = [
    "dim_city",
    "dim_incident_type",
    "fact_traffic_incidents",
    "agg_hourly_incident_summary",
    "fact_incident_lifecycle",
]
FLOW_DBT_MODELS = [
    "dim_corridor",
    "fact_traffic_flow_15min",
    "fact_hourly_traffic_summary",
]
WEATHER_DBT_MODELS = [
    "fact_weather_hourly",
    "mart_traffic_weather_features",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CloudPipeline: %(message)s",
)
logger = logging.getLogger("CloudPipeline")


def populate_postgres_env_from_database_url(environ: dict | None = None) -> dict:
    """
    Populate missing POSTGRES_* env vars from DATABASE_URL so dbt/profiles.yml
    works seamlessly when only DATABASE_URL is configured.
    """
    env = environ if environ is not None else os.environ
    database_url = (env.get("DATABASE_URL") or "").strip()
    if not database_url:
        return env

    parsed = urlparse(database_url)
    mapping = {}
    if parsed.hostname:
        mapping["POSTGRES_HOST"] = parsed.hostname
    if parsed.port:
        mapping["POSTGRES_PORT"] = str(parsed.port)
    elif parsed.scheme.startswith("postgres"):
        mapping["POSTGRES_PORT"] = "5432"
    db_name = parsed.path.lstrip("/")
    if db_name:
        mapping["POSTGRES_DB"] = db_name
    if parsed.username:
        mapping["POSTGRES_USER"] = unquote(parsed.username)
    if parsed.password is not None:
        mapping["POSTGRES_PASSWORD"] = unquote(parsed.password)

    query_params = parse_qs(parsed.query)
    if "sslmode" in query_params and query_params["sslmode"]:
        mapping["POSTGRES_SSLMODE"] = query_params["sslmode"][0]

    for key, value in mapping.items():
        if not (env.get(key) or "").strip():
            env[key] = value

    return env


def _floor_to_five_minutes(dt_utc: datetime) -> datetime:
    floored_minute = (dt_utc.minute // 5) * 5
    return dt_utc.replace(minute=floored_minute, second=0, microsecond=0)


def _normalize_utc(dt_value: Any) -> datetime | None:
    if not isinstance(dt_value, datetime):
        return None
    if dt_value.tzinfo is None:
        return dt_value.replace(tzinfo=timezone.utc)
    return dt_value.astimezone(timezone.utc)


def _get_tier1_city_ids() -> list[str]:
    """Load Tier-1 city IDs from config/cities_config.json (fallback HAN/DAD/SGN)."""
    config_path = PROJECT_ROOT / "config" / "cities_config.json"
    try:
        cities = json.loads(config_path.read_text(encoding="utf-8"))
        tier1 = [
            str(entry["city_id"]).strip().upper()
            for entry in cities
            if int(entry.get("tier", 1)) == 1 and entry.get("city_id")
        ]
        return tier1 or ["HAN", "DAD", "SGN"]
    except Exception:
        return ["HAN", "DAD", "SGN"]


def _get_db_watermarks() -> dict | None:
    """
    Query Postgres for the latest Tier-1 incident, flow, weather, ML, and retention watermarks.
    Fails open returning None if Postgres is unreachable.
    """
    conn = None
    try:
        conn = connect_postgres()
        watermarks: dict = {
            "last_incident_utc": None,
            "last_flow_vn": None,
            "last_weather_utc": None,
            "last_forecast_utc": None,
            "last_prune_date_vn": None,
            "last_ml_retrain_date_vn": None,
            "has_flow_table": False,
        }
        tier1_ids = _get_tier1_city_ids()
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('public.stg_traffic_incidents');")
            if cur.fetchone()[0]:
                cur.execute(
                    "SELECT MAX(fetched_at_utc) FROM stg_traffic_incidents WHERE city_id = ANY(%s);",
                    (tier1_ids,),
                )
                watermarks["last_incident_utc"] = _normalize_utc(cur.fetchone()[0])

            cur.execute("SELECT to_regclass('public.stg_traffic_flow');")
            has_flow = bool(cur.fetchone()[0])
            watermarks["has_flow_table"] = has_flow
            if has_flow:
                cur.execute("SELECT MAX(timestamp_vn) FROM stg_traffic_flow;")
                last_flow = cur.fetchone()[0]
                if isinstance(last_flow, datetime):
                    if last_flow.tzinfo is None:
                        last_flow = last_flow.replace(tzinfo=VN_TZ)
                    else:
                        last_flow = last_flow.astimezone(VN_TZ)
                    watermarks["last_flow_vn"] = last_flow

            cur.execute("SELECT to_regclass('public.stg_weather_observations');")
            if cur.fetchone()[0]:
                cur.execute(
                    """
                    SELECT MAX(batch_utc)
                    FROM (
                        SELECT MAX(observed_at_utc) AS batch_utc
                        FROM stg_weather_observations
                        GROUP BY FLOOR(EXTRACT(EPOCH FROM observed_at_utc) / 600)
                        HAVING COUNT(DISTINCT city_id) >= 3
                    ) batch_obs;
                    """
                )
                watermarks["last_weather_utc"] = _normalize_utc(cur.fetchone()[0])

            cur.execute("SELECT to_regclass('public.pred_traffic_forecast');")
            if cur.fetchone()[0]:
                cur.execute("SELECT MAX(generated_at_utc) FROM pred_traffic_forecast;")
                watermarks["last_forecast_utc"] = _normalize_utc(cur.fetchone()[0])

            cur.execute("SELECT to_regclass('public.pipeline_maintenance_log');")
            if cur.fetchone()[0]:
                cur.execute(
                    "SELECT task_name, last_run_date_vn FROM pipeline_maintenance_log "
                    "WHERE task_name IN ('prune_old_snapshots', 'ml_retrain');"
                )
                for task_name, run_date in cur.fetchall():
                    if task_name == "prune_old_snapshots":
                        watermarks["last_prune_date_vn"] = run_date
                    elif task_name == "ml_retrain":
                        watermarks["last_ml_retrain_date_vn"] = run_date

        return watermarks
    except Exception as exc:
        logger.warning("Could not query Postgres watermarks (falling back to schedule_utils): %s", exc)
        return None
    finally:
        if conn is not None:
            conn.close()


def _record_maintenance_completed(task_name: str, vn_date: date) -> None:
    """Persist the latest VN date on which a maintenance/training task succeeded."""
    conn = connect_postgres()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS pipeline_maintenance_log (
                    task_name TEXT PRIMARY KEY,
                    last_run_date_vn DATE NOT NULL,
                    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                INSERT INTO pipeline_maintenance_log (task_name, last_run_date_vn, updated_at_utc)
                VALUES (%s, %s, NOW())
                ON CONFLICT (task_name) DO UPDATE SET
                    last_run_date_vn = EXCLUDED.last_run_date_vn,
                    updated_at_utc = NOW();
                """,
                (task_name, vn_date),
            )
        conn.commit()
    finally:
        conn.close()


def _record_prune_completed(vn_date: date) -> None:
    """Persist the latest VN date on which retention pruning succeeded."""
    _record_maintenance_completed("prune_old_snapshots", vn_date)


def resolve_execution_plan(
    mode: str,
    reference_utc: datetime | None = None,
    now_utc: datetime | None = None,
    watermarks: dict | None = None,
) -> dict:
    """Determine which pipeline stages should run for the given CLI mode."""
    if mode == "full":
        return {
            "incidents": True,
            "flow": True,
            "weather": True,
            "ml_forecast": True,
            "ml_retrain": False,
            "prune": False,
        }
    if mode == "incidents":
        return {
            "incidents": True,
            "flow": False,
            "weather": False,
            "ml_forecast": False,
            "ml_retrain": False,
            "prune": False,
        }
    if mode == "flow":
        return {
            "incidents": False,
            "flow": True,
            "weather": False,
            "ml_forecast": False,
            "ml_retrain": False,
            "prune": False,
        }
    if mode == "weather":
        return {
            "incidents": False,
            "flow": False,
            "weather": True,
            "ml_forecast": True,
            "ml_retrain": False,
            "prune": False,
        }
    if mode == "ml":
        return {
            "incidents": False,
            "flow": False,
            "weather": False,
            "ml_forecast": True,
            "ml_retrain": True,
            "prune": False,
        }
    if mode == "prune":
        return {
            "incidents": False,
            "flow": False,
            "weather": False,
            "ml_forecast": False,
            "ml_retrain": False,
            "prune": True,
        }
    if mode != "auto":
        raise ValueError(f"Unsupported mode: {mode}")

    current_utc = now_utc or reference_utc or datetime.now(timezone.utc)
    if current_utc.tzinfo is None:
        current_utc = current_utc.replace(tzinfo=timezone.utc)
    else:
        current_utc = current_utc.astimezone(timezone.utc)

    if watermarks is None:
        logical_date = _floor_to_five_minutes(current_utc)
        scheduled_run = SimpleNamespace(run_type="scheduled")
        return {
            "logical_date_utc": logical_date.isoformat(),
            "incidents": should_collect_incidents(logical_date=logical_date, dag_run=scheduled_run),
            "flow": should_collect_traffic_flow(logical_date=logical_date, dag_run=scheduled_run),
            "weather": False,
            "ml_forecast": False,
            "ml_retrain": False,
            "prune": should_run_daily_retention(logical_date=logical_date, dag_run=scheduled_run),
        }

    vn_now = current_utc.astimezone(VN_TZ)
    is_night = 0 <= vn_now.hour < 5

    last_incident_utc = _normalize_utc(watermarks.get("last_incident_utc"))

    last_flow_vn = watermarks.get("last_flow_vn")
    if isinstance(last_flow_vn, datetime):
        if last_flow_vn.tzinfo is None:
            last_flow_vn = last_flow_vn.replace(tzinfo=VN_TZ)
        else:
            last_flow_vn = last_flow_vn.astimezone(VN_TZ)

    last_weather_utc = _normalize_utc(watermarks.get("last_weather_utc"))
    last_forecast_utc = _normalize_utc(watermarks.get("last_forecast_utc"))
    last_prune_date_vn = watermarks.get("last_prune_date_vn")
    last_ml_retrain_date_vn = watermarks.get("last_ml_retrain_date_vn")

    if not is_night:
        run_incidents = True
    else:
        run_incidents = (last_incident_utc is None) or (
            (current_utc - last_incident_utc) >= timedelta(minutes=25)
        )

    flow_interval = timedelta(minutes=25) if is_night else timedelta(minutes=13)
    run_flow = (last_flow_vn is None) or ((vn_now - last_flow_vn) >= flow_interval)

    has_openweather_key = bool((os.getenv("OPENWEATHER_API_KEY") or "").strip())
    weather_interval = timedelta(minutes=55) if is_night else timedelta(minutes=28)
    run_weather = has_openweather_key and (
        (last_weather_utc is None) or ((current_utc - last_weather_utc) >= weather_interval)
    )

    run_ml_retrain = (vn_now.hour >= 3) and (last_ml_retrain_date_vn != vn_now.date())
    forecast_stale = (last_forecast_utc is None) or (
        (current_utc - last_forecast_utc) >= timedelta(minutes=28)
    )
    run_ml_forecast = run_weather or (run_incidents and forecast_stale)

    run_prune = (vn_now.hour >= 3) and (last_prune_date_vn != vn_now.date())

    return {
        "logical_date_utc": current_utc.isoformat(),
        "incidents": run_incidents,
        "flow": run_flow,
        "weather": run_weather,
        "ml_forecast": run_ml_forecast,
        "ml_retrain": run_ml_retrain,
        "prune": run_prune,
    }


def _run_step(cmd: list[str], dry_run: bool, env: dict) -> None:
    logger.info("%sRunning: %s", "[DRY-RUN] " if dry_run else "", " ".join(cmd))
    if dry_run:
        return
    subprocess.run(cmd, cwd=str(PROJECT_ROOT), env=env, check=True)


def _resolve_dbt_executable() -> str:
    scripts_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        candidate_path = scripts_dir / candidate
        if candidate_path.exists():
            return str(candidate_path)
    return shutil.which("dbt") or "dbt"


def _build_dbt_run_command(mode: str, plan: dict) -> list[str]:
    base_cmd = [_resolve_dbt_executable(), "run", "--profiles-dir", "dbt", "--project-dir", "dbt"]
    if mode == "full" or (plan.get("incidents") and plan.get("flow") and plan.get("weather")):
        return base_cmd
    selected: list[str] = []
    if plan.get("incidents"):
        selected.extend(INCIDENT_DBT_MODELS)
    if plan.get("flow"):
        selected.extend(FLOW_DBT_MODELS)
    if plan.get("weather"):
        selected.extend(WEATHER_DBT_MODELS)
    if selected:
        return base_cmd + ["--select", *selected]
    return base_cmd


def run_cloud_pipeline(
    mode: str = "auto",
    skip_dbt: bool = False,
    dry_run: bool = False,
) -> dict:
    """Execute the serverless Direct-S3 traffic, weather, and ML pipeline."""
    env = os.environ.copy()
    populate_postgres_env_from_database_url(env)

    watermarks = _get_db_watermarks() if (mode == "auto" and not dry_run) else None
    plan = resolve_execution_plan(mode, watermarks=watermarks)
    logger.info("Execution plan for mode=%s: %s", mode, plan)

    py = sys.executable
    flow_silver_dir = str(Path(tempfile.gettempdir()) / "traffic_flow_silver" / "cloud_batch")

    # 1. Sync monitored cities catalog
    _run_step([py, str(PROJECT_ROOT / "config" / "sync_cities.py")], dry_run=dry_run, env=env)

    # 2. Incidents pipeline (Bronze Direct-S3 -> Silver Parquet -> Postgres)
    if plan["incidents"]:
        _run_step(
            [py, str(PROJECT_ROOT / "collector" / "multi_city_collector.py"), "--direct-s3"],
            dry_run=dry_run,
            env=env,
        )
        _run_step(
            [py, str(PROJECT_ROOT / "spark" / "jobs" / "bronze_to_silver_incidents.py"), "--latest-s3-batch"],
            dry_run=dry_run,
            env=env,
        )
        _run_step(
            [
                py,
                str(PROJECT_ROOT / "spark" / "jobs" / "load_incidents_to_postgres.py"),
                "--lookback-days",
                "1",
            ],
            dry_run=dry_run,
            env=env,
        )

    # 3. Traffic Flow pipeline (Bronze Direct-S3 -> Silver Parquet -> Postgres)
    if plan["flow"]:
        _run_step(
            [py, str(PROJECT_ROOT / "collector" / "tomtom_collector.py"), "--direct-s3"],
            dry_run=dry_run,
            env=env,
        )
        _run_step(
            [
                py,
                str(PROJECT_ROOT / "spark" / "jobs" / "bronze_to_silver.py"),
                "--latest-s3-batch",
                "--output-dir",
                flow_silver_dir,
            ],
            dry_run=dry_run,
            env=env,
        )
        _run_step(
            [
                py,
                str(PROJECT_ROOT / "spark" / "jobs" / "load_to_postgres.py"),
                "--parquet-path",
                flow_silver_dir,
                "--cleanup-after-load",
            ],
            dry_run=dry_run,
            env=env,
        )

    # 4. Weather ingestion (OpenWeatherMap 2.5 -> S3 Bronze + Postgres)
    if plan.get("weather"):
        _run_step(
            [py, str(PROJECT_ROOT / "collector" / "weather_collector.py"), "--direct-s3"],
            dry_run=dry_run,
            env=env,
        )

    # 5. Gold layer dbt transformation
    if (plan["incidents"] or plan["flow"] or plan.get("weather")) and not skip_dbt:
        _run_step(
            _build_dbt_run_command(mode, plan),
            dry_run=dry_run,
            env=env,
        )

    # 6. ML Congestion Training & Forecasting (+1h..+3h)
    if plan.get("ml_retrain"):
        _run_step(
            [py, str(PROJECT_ROOT / "ml" / "train_and_forecast.py"), "--mode", "retrain"],
            dry_run=dry_run,
            env=env,
        )
        if not dry_run:
            _record_maintenance_completed("ml_retrain", datetime.now(VN_TZ).date())
    elif plan.get("ml_forecast"):
        _run_step(
            [py, str(PROJECT_ROOT / "ml" / "train_and_forecast.py"), "--mode", "forecast"],
            dry_run=dry_run,
            env=env,
        )

    # 7. Rolling retention prune
    if plan["prune"]:
        _run_step(
            [py, str(PROJECT_ROOT / "spark" / "jobs" / "prune_old_snapshots.py")],
            dry_run=dry_run,
            env=env,
        )
        if not dry_run:
            _record_prune_completed(datetime.now(VN_TZ).date())

    logger.info("Cloud pipeline completed successfully.")
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description="Run serverless traffic data pipeline")
    parser.add_argument(
        "--mode",
        choices=["auto", "incidents", "flow", "weather", "ml", "full", "prune"],
        default="auto",
        help="Pipeline execution mode (default: auto)",
    )
    parser.add_argument(
        "--skip-dbt",
        action="store_true",
        help="Skip dbt run after loading staging tables",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Log planned commands without executing them",
    )
    args = parser.parse_args()

    try:
        run_cloud_pipeline(
            mode=args.mode,
            skip_dbt=args.skip_dbt,
            dry_run=args.dry_run,
        )
        return 0
    except subprocess.CalledProcessError as exc:
        logger.error("Pipeline step failed with exit code %s: %s", exc.returncode, exc.cmd)
        return exc.returncode or 1
    except Exception:
        logger.exception("Cloud pipeline failed unexpectedly.")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
