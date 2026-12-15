"""
Load Cleaned Silver Parquet Data into PostgreSQL Staging Table
Serves as the bridge between Lakehouse Silver (Parquet) and Data Warehouse Gold (dbt)
"""

import argparse
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd
from psycopg2.extras import execute_values
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from config.db_config import connect_postgres

TEMP_SILVER_ROOT = (Path(tempfile.gettempdir()) / "traffic_flow_silver").resolve()
LEGACY_TEMP_SILVER_ROOT = Path("/tmp/traffic_flow_silver").resolve()


def cleanup_temp_batch(parquet_path: str):
    batch_path = Path(parquet_path).resolve()
    if batch_path.parent not in {TEMP_SILVER_ROOT, LEGACY_TEMP_SILVER_ROOT}:
        raise ValueError(
            f"Refusing to remove Parquet path outside {TEMP_SILVER_ROOT}: {batch_path}"
        )
    shutil.rmtree(batch_path)


def load_silver_to_postgres(
    parquet_path: str = "data/silver_traffic_parquet",
    cleanup_after_load: bool = False,
):
    print(f"Reading Parquet datasets from {parquet_path}...")
    target = Path(parquet_path)
    if not target.exists() or (target.is_dir() and not any(target.rglob("*.parquet"))):
        print("No Silver flow Parquet files found; skipping load cleanly.")
        if cleanup_after_load and target.exists():
            cleanup_temp_batch(parquet_path)
        return

    df = pd.read_parquet(parquet_path)
    if df.empty:
        print("No records found to load.")
        if cleanup_after_load:
            cleanup_temp_batch(parquet_path)
        return

    conn = connect_postgres()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS stg_traffic_flow (
                    point_id VARCHAR(50),
                    point_name VARCHAR(100),
                    corridor_id VARCHAR(50),
                    corridor_name VARCHAR(100),
                    district VARCHAR(100),
                    latitude DOUBLE PRECISION,
                    longitude DOUBLE PRECISION,
                    frc VARCHAR(20),
                    current_speed_kmh DOUBLE PRECISION,
                    free_flow_speed_kmh DOUBLE PRECISION,
                    current_travel_time_sec INT,
                    free_flow_travel_time_sec INT,
                    confidence DOUBLE PRECISION,
                    road_closure BOOLEAN,
                    speed_reduction_ratio_pct DOUBLE PRECISION,
                    travel_delay_seconds INT,
                    congestion_level VARCHAR(50),
                    timestamp_vn TIMESTAMP
                );
                CREATE UNIQUE INDEX IF NOT EXISTS uq_stg_traffic_flow_point_time
                ON stg_traffic_flow (point_id, timestamp_vn);
            """)

            cols = list(df.columns)
            col_str = ", ".join(cols)
            values = [
                tuple(None if pd.isna(val) else val for val in row)
                for row in df.itertuples(index=False)
            ]
            insert_query = f"""
                INSERT INTO stg_traffic_flow ({col_str})
                VALUES %s
                ON CONFLICT (point_id, timestamp_vn) DO NOTHING
            """
            execute_values(cur, insert_query, values)
        conn.commit()
    finally:
        conn.close()

    print(f"Successfully loaded/upserted {len(values)} records into PostgreSQL table 'stg_traffic_flow'!")
    if cleanup_after_load:
        cleanup_temp_batch(parquet_path)

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Load Flow Silver Parquet into PostgreSQL")
    parser.add_argument(
        "parquet_path",
        nargs="?",
        default=None,
        help="Parquet file or directory to load",
    )
    parser.add_argument(
        "--parquet-path",
        dest="parquet_path_option",
        default=None,
        help="Parquet file or directory to load",
    )
    parser.add_argument(
        "--cleanup-after-load",
        action="store_true",
        help="Remove a per-run batch directory under /tmp/traffic_flow_silver after a successful load",
    )
    args = parser.parse_args()
    target_path = args.parquet_path_option or args.parquet_path or "data/silver_traffic_parquet"
    load_silver_to_postgres(target_path, cleanup_after_load=args.cleanup_after_load)

