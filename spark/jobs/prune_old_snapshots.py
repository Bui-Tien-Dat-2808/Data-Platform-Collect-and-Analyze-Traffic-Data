"""
Rolling 7-day retention pruning for PostgreSQL detail staging & fact tables.
Preserves the latest snapshot per city/point and never deletes Gold hourly aggregates,
`fact_weather_hourly`, `fact_incident_lifecycle`, or `ml_model_metrics`.
"""

import argparse
import logging
import os
import re
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Dict
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from config.db_config import connect_postgres

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
_KEY_DATE_RE = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] PruneSnapshots: %(message)s",
)
logger = logging.getLogger("PruneSnapshots")


def get_retention_days(override_days: int | None = None) -> int:
    if override_days is not None:
        return max(1, int(override_days))
    raw = os.getenv("RETENTION_DAYS", "7").strip()
    try:
        return max(1, int(raw))
    except ValueError:
        return 7


def _table_exists(cur, table_name: str) -> bool:
    cur.execute("SELECT to_regclass(%s);", (f"public.{table_name}",))
    row = cur.fetchone()
    return bool(row and row[0])


def prune_old_snapshots(retention_days: int | None = None, dry_run: bool = False) -> Dict[str, int]:
    """
    Prune detail rows older than `retention_days` while retaining the latest snapshot
    per city_id (for incidents) and per point_id (for flow).
    """
    days = get_retention_days(retention_days)
    interval_str = f"{days} days"

    conn = connect_postgres()

    specs = [
        (
            "stg_traffic_incidents",
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM stg_traffic_incidents
                GROUP BY city_id
            )
            DELETE FROM stg_traffic_incidents t
            USING latest_per_city l
            WHERE t.city_id = l.city_id
              AND t.fetched_at_utc < l.max_utc
              AND t.fetched_at_utc < NOW() - (%s)::interval;
            """,
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM stg_traffic_incidents
                GROUP BY city_id
            )
            SELECT COUNT(*)
            FROM stg_traffic_incidents t
            JOIN latest_per_city l ON t.city_id = l.city_id
            WHERE t.fetched_at_utc < l.max_utc
              AND t.fetched_at_utc < NOW() - (%s)::interval;
            """,
        ),
        (
            "fact_traffic_incidents",
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            )
            DELETE FROM fact_traffic_incidents t
            USING latest_per_city l
            WHERE t.city_id = l.city_id
              AND t.fetched_at_utc < l.max_utc
              AND t.fetched_at_utc < NOW() - (%s)::interval;
            """,
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            )
            SELECT COUNT(*)
            FROM fact_traffic_incidents t
            JOIN latest_per_city l ON t.city_id = l.city_id
            WHERE t.fetched_at_utc < l.max_utc
              AND t.fetched_at_utc < NOW() - (%s)::interval;
            """,
        ),
        (
            "stg_traffic_flow",
            """
            WITH latest_per_point AS (
                SELECT point_id, MAX(timestamp_vn) AS max_ts
                FROM stg_traffic_flow
                GROUP BY point_id
            )
            DELETE FROM stg_traffic_flow t
            USING latest_per_point l
            WHERE t.point_id = l.point_id
              AND t.timestamp_vn < l.max_ts
              AND t.timestamp_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - (%s)::interval;
            """,
            """
            WITH latest_per_point AS (
                SELECT point_id, MAX(timestamp_vn) AS max_ts
                FROM stg_traffic_flow
                GROUP BY point_id
            )
            SELECT COUNT(*)
            FROM stg_traffic_flow t
            JOIN latest_per_point l ON t.point_id = l.point_id
            WHERE t.timestamp_vn < l.max_ts
              AND t.timestamp_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - (%s)::interval;
            """,
        ),
        (
            "fact_traffic_flow_15min",
            """
            WITH latest_per_point AS (
                SELECT point_id, MAX(timestamp_vn) AS max_ts
                FROM fact_traffic_flow_15min
                GROUP BY point_id
            )
            DELETE FROM fact_traffic_flow_15min t
            USING latest_per_point l
            WHERE t.point_id = l.point_id
              AND t.timestamp_vn < l.max_ts
              AND t.timestamp_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - (%s)::interval;
            """,
            """
            WITH latest_per_point AS (
                SELECT point_id, MAX(timestamp_vn) AS max_ts
                FROM fact_traffic_flow_15min
                GROUP BY point_id
            )
            SELECT COUNT(*)
            FROM fact_traffic_flow_15min t
            JOIN latest_per_point l ON t.point_id = l.point_id
            WHERE t.timestamp_vn < l.max_ts
              AND t.timestamp_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - (%s)::interval;
            """,
        ),
        (
            "stg_weather_observations",
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(observed_at_utc) AS max_utc
                FROM stg_weather_observations
                GROUP BY city_id
            )
            DELETE FROM stg_weather_observations t
            USING latest_per_city l
            WHERE t.city_id = l.city_id
              AND t.observed_at_utc < l.max_utc
              AND t.observed_at_utc < NOW() - (%s)::interval;
            """,
            """
            WITH latest_per_city AS (
                SELECT city_id, MAX(observed_at_utc) AS max_utc
                FROM stg_weather_observations
                GROUP BY city_id
            )
            SELECT COUNT(*)
            FROM stg_weather_observations t
            JOIN latest_per_city l ON t.city_id = l.city_id
            WHERE t.observed_at_utc < l.max_utc
              AND t.observed_at_utc < NOW() - (%s)::interval;
            """,
        ),
        (
            "pred_traffic_forecast",
            """
            DELETE FROM pred_traffic_forecast
            WHERE forecast_for_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '2 days';
            """,
            """
            SELECT COUNT(*)
            FROM pred_traffic_forecast
            WHERE forecast_for_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '2 days';
            """,
        ),
    ]

    results: Dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            for table_name, delete_sql, count_sql in specs:
                if not _table_exists(cur, table_name):
                    logger.info("Skipping missing table %s.", table_name)
                    results[table_name] = 0
                    continue

                if dry_run:
                    if "%s" in count_sql:
                        cur.execute(count_sql, (interval_str,))
                    else:
                        cur.execute(count_sql)
                    count = int(cur.fetchone()[0])
                    results[table_name] = count
                    logger.info("[DRY-RUN] %s: %d row(s) older than %d days.", table_name, count, days)
                else:
                    if "%s" in delete_sql:
                        cur.execute(delete_sql, (interval_str,))
                    else:
                        cur.execute(delete_sql)
                    deleted = cur.rowcount
                    results[table_name] = deleted
                    logger.info("Pruned %d row(s) older than %d days from %s.", deleted, days, table_name)

        if not dry_run:
            conn.commit()
            pruned_tables = [table for table, deleted in results.items() if deleted > 0]
            if pruned_tables:
                try:
                    conn.autocommit = True
                    with conn.cursor() as cur:
                        for table_name in pruned_tables:
                            cur.execute(f"VACUUM ANALYZE {table_name};")
                    logger.info("Ran VACUUM ANALYZE on pruned tables: %s", ", ".join(pruned_tables))
                except Exception as exc:
                    logger.warning("VACUUM ANALYZE skipped/failed after prune: %s", exc)
        return results
    finally:
        conn.close()


def _extract_object_date(key: str, last_modified: datetime | None) -> date | None:
    match = _KEY_DATE_RE.search(key)
    if match:
        try:
            return date.fromisoformat(match.group(1))
        except ValueError:
            pass
    if isinstance(last_modified, datetime):
        if last_modified.tzinfo is None:
            return last_modified.date()
        return last_modified.astimezone(VN_TZ).date()
    return None


def prune_s3_silver_partitions(
    retention_days: int = 30,
    dry_run: bool = False,
) -> Dict[str, int]:
    """Prune expired Silver Parquet objects under incidents/ and traffic_flow/ in S3."""
    from config.storage import get_s3_client, get_s3_config

    days = max(1, int(retention_days))
    cutoff_date = datetime.now(VN_TZ).date() - timedelta(days=days)
    s3_cfg = get_s3_config()
    bucket_silver = s3_cfg["bucket_silver"]
    client = get_s3_client(s3_cfg)
    paginator = client.get_paginator("list_objects_v2")

    counts: Dict[str, int] = {}
    for prefix in ("incidents/", "traffic_flow/"):
        expired_keys: list[str] = []
        for page in paginator.paginate(Bucket=bucket_silver, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj.get("Key")
                if not key:
                    continue
                obj_date = _extract_object_date(key, obj.get("LastModified"))
                if obj_date is not None and obj_date < cutoff_date:
                    expired_keys.append(key)

        if dry_run:
            counts[prefix] = len(expired_keys)
            logger.info(
                "[DRY-RUN] s3://%s/%s: %d object(s) older than %d days.",
                bucket_silver,
                prefix,
                len(expired_keys),
                days,
            )
            continue

        deleted = 0
        for idx in range(0, len(expired_keys), 1000):
            chunk = expired_keys[idx : idx + 1000]
            client.delete_objects(
                Bucket=bucket_silver,
                Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True},
            )
            deleted += len(chunk)
        counts[prefix] = deleted
        logger.info(
            "Pruned %d Silver object(s) older than %d days from s3://%s/%s.",
            deleted,
            days,
            bucket_silver,
            prefix,
        )

    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Prune detail traffic snapshots older than RETENTION_DAYS")
    parser.add_argument("--retention-days", type=int, default=None, help="Override RETENTION_DAYS env var")
    parser.add_argument("--dry-run", action="store_true", help="Report row counts without deleting")
    parser.add_argument(
        "--prune-s3-silver",
        action="store_true",
        help="Also prune expired Silver Parquet objects from S3 lakehouse-silver",
    )
    parser.add_argument(
        "--s3-retention-days",
        type=int,
        default=None,
        help="Override S3_SILVER_RETENTION_DAYS (default 30 when --prune-s3-silver is set)",
    )
    args = parser.parse_args()
    prune_old_snapshots(retention_days=args.retention_days, dry_run=args.dry_run)

    env_s3_days = int((os.getenv("S3_SILVER_RETENTION_DAYS") or "0").strip() or "0")
    if args.prune_s3_silver or env_s3_days > 0:
        s3_days = args.s3_retention_days or (env_s3_days if env_s3_days > 0 else 30)
        prune_s3_silver_partitions(retention_days=s3_days, dry_run=args.dry_run)
