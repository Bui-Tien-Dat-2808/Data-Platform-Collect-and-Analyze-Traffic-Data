"""Serverless cloud orchestrator CLI for GitHub Actions and local Direct-S3 runs."""

import argparse
import logging
import os
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, unquote, urlparse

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


def resolve_execution_plan(mode: str, reference_utc: datetime | None = None) -> dict:
    """Determine which pipeline stages should run for the given CLI mode."""
    if mode == "full":
        return {"incidents": True, "flow": True, "prune": False}
    if mode == "incidents":
        return {"incidents": True, "flow": False, "prune": False}
    if mode == "flow":
        return {"incidents": False, "flow": True, "prune": False}
    if mode == "prune":
        return {"incidents": False, "flow": False, "prune": True}
    if mode != "auto":
        raise ValueError(f"Unsupported mode: {mode}")

    now_utc = reference_utc or datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    logical_date = _floor_to_five_minutes(now_utc.astimezone(timezone.utc))
    scheduled_run = SimpleNamespace(run_type="scheduled")

    return {
        "logical_date_utc": logical_date.isoformat(),
        "incidents": should_collect_incidents(logical_date=logical_date, dag_run=scheduled_run),
        "flow": should_collect_traffic_flow(logical_date=logical_date, dag_run=scheduled_run),
        "prune": should_run_daily_retention(logical_date=logical_date, dag_run=scheduled_run),
    }


def _run_step(cmd: list[str], dry_run: bool, env: dict) -> None:
    logger.info("%sRunning: %s", "[DRY-RUN] " if dry_run else "", " ".join(cmd))
    if dry_run:
        return
    subprocess.run(cmd, cwd=str(PROJECT_ROOT), env=env, check=True)


def run_cloud_pipeline(
    mode: str = "auto",
    skip_dbt: bool = False,
    dry_run: bool = False,
) -> dict:
    """Execute the serverless Direct-S3 traffic pipeline."""
    env = os.environ.copy()
    populate_postgres_env_from_database_url(env)
    plan = resolve_execution_plan(mode)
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
            [py, str(PROJECT_ROOT / "spark" / "jobs" / "load_incidents_to_postgres.py")],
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

    # 4. Gold layer dbt transformation
    if (plan["incidents"] or plan["flow"]) and not skip_dbt:
        _run_step(
            ["dbt", "run", "--profiles-dir", "dbt", "--project-dir", "dbt"],
            dry_run=dry_run,
            env=env,
        )

    # 5. Rolling retention prune
    if plan["prune"]:
        _run_step(
            [py, str(PROJECT_ROOT / "spark" / "jobs" / "prune_old_snapshots.py")],
            dry_run=dry_run,
            env=env,
        )

    logger.info("Cloud pipeline completed successfully.")
    return plan


def main() -> int:
    parser = argparse.ArgumentParser(description="Run serverless traffic data pipeline")
    parser.add_argument(
        "--mode",
        choices=["auto", "incidents", "flow", "full", "prune"],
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
