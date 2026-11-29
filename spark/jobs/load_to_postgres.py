"""
Load Cleaned Silver Parquet Data into PostgreSQL Staging Table
Serves as the bridge between Lakehouse Silver (Parquet) and Data Warehouse Gold (dbt)
"""

import argparse
import os
import shutil
from pathlib import Path

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

load_dotenv()

DB_HOST = os.getenv("POSTGRES_HOST", "127.0.0.1")
DB_PORT = os.getenv("POSTGRES_PORT", "5433")
DB_NAME = os.getenv("POSTGRES_DB", "traffic_dw")
DB_USER = os.getenv("POSTGRES_USER", "postgres")
DB_PASS = os.getenv("POSTGRES_PASSWORD")
TEMP_SILVER_ROOT = Path("/tmp/traffic_flow_silver").resolve()


def cleanup_temp_batch(parquet_path: str):
    batch_path = Path(parquet_path).resolve()
    if batch_path.parent != TEMP_SILVER_ROOT:
        raise ValueError(
            f"Refusing to remove Parquet path outside {TEMP_SILVER_ROOT}: {batch_path}"
        )
    shutil.rmtree(batch_path)


def load_silver_to_postgres(
    parquet_path: str = "data/silver_traffic_parquet",
    cleanup_after_load: bool = False,
):
    print(f"Reading Parquet datasets from {parquet_path}...")
    if not Path(parquet_path).exists():
        raise FileNotFoundError(f"Silver Parquet path does not exist: {parquet_path}")

    df = pd.read_parquet(parquet_path)
    if df.empty:
        print("No records found to load.")
        return

    conn = psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )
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
        default="data/silver_traffic_parquet",
        help="Parquet file or directory to load",
    )
    parser.add_argument(
        "--cleanup-after-load",
        action="store_true",
        help="Remove a per-run batch directory under /tmp/traffic_flow_silver after a successful load",
    )
    args = parser.parse_args()
    load_silver_to_postgres(args.parquet_path, cleanup_after_load=args.cleanup_after_load)

