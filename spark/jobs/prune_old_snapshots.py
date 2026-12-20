"""
Rolling 7-day retention pruning for PostgreSQL detail staging & fact tables.
Preserves the latest snapshot per city/point and never deletes Gold hourly aggregates,
`fact_weather_hourly`, `fact_incident_lifecycle`, or `ml_model_metrics`.
"""

import argparse
import logging
import os
import sys
from pathlib import Path
from typing import Dict

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from config.db_config import connect_postgres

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
            WHERE (%s)::interval IS NOT NULL
              AND forecast_for_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '2 days';
            """,
            """
            SELECT COUNT(*)
            FROM pred_traffic_forecast
            WHERE (%s)::interval IS NOT NULL
              AND forecast_for_vn < (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '2 days';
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
                    cur.execute(count_sql, (interval_str,))
                    count = int(cur.fetchone()[0])
                    results[table_name] = count
                    logger.info("[DRY-RUN] %s: %d row(s) older than %d days.", table_name, count, days)
                else:
                    cur.execute(delete_sql, (interval_str,))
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Prune detail traffic snapshots older than RETENTION_DAYS")
    parser.add_argument("--retention-days", type=int, default=None, help="Override RETENTION_DAYS env var")
    parser.add_argument("--dry-run", action="store_true", help="Report row counts without deleting")
    args = parser.parse_args()
    prune_old_snapshots(retention_days=args.retention_days, dry_run=args.dry_run)
