"""
Lightweight ML Congestion Forecasting Engine for Urban Traffic Data Platform.
Trains scikit-learn HistGradientBoostingRegressor on mart_traffic_weather_features
with city_id categorical + per-city baseline features, timestamp-grouped CV,
native NaN weather handling, Cold-Start fallback when < 48 hourly rows,
fail-open S3 artifact caching, and +1h..+3h Postgres forecast upserts.
"""

import argparse
import io
import json
import logging
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import joblib
import numpy as np
import pandas as pd
from dotenv import load_dotenv
from psycopg2.extras import execute_values
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
from sklearn.model_selection import TimeSeriesSplit

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from config.db_config import connect_postgres
from config.vn_holidays import is_vn_holiday

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
CITIES_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
MODEL_S3_KEY = "ml_models/congestion_model_latest.joblib"
MIN_ML_TRAINING_ROWS = 48

FEATURE_COLUMNS = [
    "city_code",
    "city_baseline_incidents",
    "city_baseline_delay",
    "hour_sin",
    "hour_cos",
    "day_of_week",
    "dow_sin",
    "dow_cos",
    "is_weekend",
    "is_rush_hour",
    "is_friday_evening",
    "is_monday_morning",
    "is_vn_holiday",
    "lag_1h_incidents",
    "lag_1h_delay",
    "rolling_3h_incidents",
    "rain_1h_mm",
    "is_raining",
    "heavy_rain",
    "visibility_km",
    "temp_c",
    "humidity_pct",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] CongestionML: %(message)s",
)
logger = logging.getLogger("CongestionML")


def ensure_ml_tables(cur) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS pred_traffic_forecast (
            city_id VARCHAR(20) NOT NULL,
            forecast_for_vn TIMESTAMP NOT NULL,
            horizon_hours INTEGER NOT NULL,
            predicted_incidents DOUBLE PRECISION NOT NULL,
            predicted_avg_delay_minutes DOUBLE PRECISION NOT NULL,
            risk_level VARCHAR(30) NOT NULL,
            weather_impact_note TEXT,
            model_type VARCHAR(60) NOT NULL,
            mae_incidents DOUBLE PRECISION,
            generated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (city_id, forecast_for_vn)
        );
        CREATE INDEX IF NOT EXISTS idx_pred_forecast_city_time
            ON pred_traffic_forecast (city_id, forecast_for_vn);

        CREATE TABLE IF NOT EXISTS ml_model_metrics (
            id SERIAL PRIMARY KEY,
            trained_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            model_type VARCHAR(60) NOT NULL,
            training_rows INTEGER NOT NULL,
            mae_incidents DOUBLE PRECISION,
            rmse_incidents DOUBLE PRECISION,
            mae_delay DOUBLE PRECISION
        );

        CREATE TABLE IF NOT EXISTS pred_forecast_backtest (
            city_id VARCHAR(20) NOT NULL,
            forecast_for_vn TIMESTAMP NOT NULL,
            horizon_hours INTEGER NOT NULL,
            predicted_incidents DOUBLE PRECISION NOT NULL,
            actual_incidents DOUBLE PRECISION NOT NULL,
            abs_error_incidents DOUBLE PRECISION NOT NULL,
            predicted_delay DOUBLE PRECISION NOT NULL,
            actual_delay DOUBLE PRECISION NOT NULL,
            abs_error_delay DOUBLE PRECISION NOT NULL,
            evaluated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (city_id, forecast_for_vn, horizon_hours)
        );
        CREATE INDEX IF NOT EXISTS idx_pred_backtest_city_time
            ON pred_forecast_backtest (city_id, forecast_for_vn DESC);
        """
    )


def _get_tier1_cities() -> List[str]:
    try:
        cities = json.loads(CITIES_CONFIG_PATH.read_text(encoding="utf-8"))
        tier1 = [
            str(c["city_id"]).strip().upper()
            for c in cities
            if int(c.get("tier", 1)) == 1 and c.get("city_id")
        ]
        return tier1 or ["HAN", "DAD", "SGN"]
    except Exception:
        return ["HAN", "DAD", "SGN"]


def _table_exists(cur, table_name: str) -> bool:
    cur.execute("SELECT to_regclass(%s);", (f"public.{table_name}",))
    row = cur.fetchone()
    return bool(row and row[0])


def _ml_metrics_table_empty(conn) -> bool:
    with conn.cursor() as cur:
        if not _table_exists(cur, "ml_model_metrics"):
            return True
        cur.execute("SELECT NOT EXISTS (SELECT 1 FROM ml_model_metrics LIMIT 1);")
        row = cur.fetchone()
        return bool(row and row[0])


def _load_training_dataframe(conn) -> pd.DataFrame:
    with conn.cursor() as cur:
        if _table_exists(cur, "mart_traffic_weather_features"):
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = 'mart_traffic_weather_features';
                """
            )
            mart_cols = {row[0] for row in cur.fetchall()}
            dow_sin_sql = "dow_sin" if "dow_sin" in mart_cols else "SIN(2 * PI() * day_of_week / 7.0) AS dow_sin"
            dow_cos_sql = "dow_cos" if "dow_cos" in mart_cols else "COS(2 * PI() * day_of_week / 7.0) AS dow_cos"
            fri_sql = (
                "CASE WHEN is_friday_evening THEN 1.0 ELSE 0.0 END AS is_friday_evening"
                if "is_friday_evening" in mart_cols
                else "CASE WHEN day_of_week = 5 AND hour_key BETWEEN 16 AND 20 THEN 1.0 ELSE 0.0 END AS is_friday_evening"
            )
            mon_sql = (
                "CASE WHEN is_monday_morning THEN 1.0 ELSE 0.0 END AS is_monday_morning"
                if "is_monday_morning" in mart_cols
                else "CASE WHEN day_of_week = 1 AND hour_key BETWEEN 7 AND 9 THEN 1.0 ELSE 0.0 END AS is_monday_morning"
            )
            hol_sql = (
                "CASE WHEN is_vn_holiday THEN 1.0 ELSE 0.0 END AS is_vn_holiday"
                if "is_vn_holiday" in mart_cols
                else "0.0 AS is_vn_holiday"
            )
            cur.execute(
                f"""
                SELECT
                    city_id, date_key, hour_key,
                    hour_sin, hour_cos, day_of_week,
                    {dow_sin_sql},
                    {dow_cos_sql},
                    CASE WHEN is_weekend THEN 1.0 ELSE 0.0 END AS is_weekend,
                    CASE WHEN is_rush_hour THEN 1.0 ELSE 0.0 END AS is_rush_hour,
                    {fri_sql},
                    {mon_sql},
                    {hol_sql},
                    lag_1h_incidents, lag_1h_delay, rolling_3h_incidents,
                    rain_1h_mm,
                    CASE WHEN is_raining THEN 1.0 ELSE 0.0 END AS is_raining,
                    CASE WHEN heavy_rain THEN 1.0 ELSE 0.0 END AS heavy_rain,
                    visibility_km, temp_c, humidity_pct,
                    total_incidents, avg_delay_minutes
                FROM mart_traffic_weather_features
                ORDER BY date_key ASC, hour_key ASC, city_id ASC;
                """
            )
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
            if rows:
                df_mart = pd.DataFrame(rows, columns=cols)
                if "is_vn_holiday" not in mart_cols and "date_key" in df_mart.columns:
                    df_mart["is_vn_holiday"] = df_mart["date_key"].map(lambda d: 1.0 if is_vn_holiday(d) else 0.0)
                return df_mart

        if not _table_exists(cur, "fact_traffic_incidents"):
            return pd.DataFrame(
                columns=["city_id", "date_key", "hour_key", *FEATURE_COLUMNS, "total_incidents", "avg_delay_minutes"]
            )

        cur.execute(
            """
            WITH deduped AS (
                SELECT
                    city_id,
                    date_key,
                    hour_key,
                    incident_id,
                    MAX(EXTRACT(DOW FROM (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT) AS day_of_week,
                    MAX(delay_minutes) AS delay_minutes
                FROM fact_traffic_incidents
                GROUP BY city_id, date_key, hour_key, incident_id
            ),
            hourly AS (
                SELECT
                    city_id,
                    date_key,
                    hour_key,
                    MIN(day_of_week) AS day_of_week,
                    COUNT(*)::DOUBLE PRECISION AS total_incidents,
                    COALESCE(AVG(delay_minutes), 0.0)::DOUBLE PRECISION AS avg_delay_minutes
                FROM deduped
                GROUP BY city_id, date_key, hour_key
            )
            SELECT
                city_id, date_key, hour_key,
                SIN(2 * PI() * hour_key / 24.0) AS hour_sin,
                COS(2 * PI() * hour_key / 24.0) AS hour_cos,
                day_of_week::DOUBLE PRECISION AS day_of_week,
                CASE WHEN day_of_week IN (0, 6) THEN 1.0 ELSE 0.0 END AS is_weekend,
                CASE WHEN (hour_key BETWEEN 7 AND 9) OR (hour_key BETWEEN 17 AND 19) THEN 1.0 ELSE 0.0 END AS is_rush_hour,
                COALESCE(LAG(total_incidents, 1) OVER (PARTITION BY city_id ORDER BY date_key, hour_key), total_incidents) AS lag_1h_incidents,
                COALESCE(LAG(avg_delay_minutes, 1) OVER (PARTITION BY city_id ORDER BY date_key, hour_key), avg_delay_minutes) AS lag_1h_delay,
                COALESCE(AVG(total_incidents) OVER (PARTITION BY city_id ORDER BY date_key, hour_key ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING), total_incidents) AS rolling_3h_incidents,
                NULL::DOUBLE PRECISION AS rain_1h_mm,
                0.0 AS is_raining,
                0.0 AS heavy_rain,
                NULL::DOUBLE PRECISION AS visibility_km,
                NULL::DOUBLE PRECISION AS temp_c,
                NULL::DOUBLE PRECISION AS humidity_pct,
                total_incidents,
                avg_delay_minutes
            FROM hourly
            ORDER BY date_key ASC, hour_key ASC, city_id ASC;
            """
        )
        rows = cur.fetchall()
        cols = [desc[0] for desc in cur.description]
        return pd.DataFrame(rows, columns=cols)


def _load_latest_weather_by_city(conn) -> Dict[str, Dict[str, Any]]:
    with conn.cursor() as cur:
        if not _table_exists(cur, "stg_weather_observations"):
            return {}
        cur.execute(
            """
            SELECT DISTINCT ON (city_id)
                city_id,
                temp_c,
                humidity_pct,
                visibility_m,
                rain_1h_mm,
                forecast_rain_3h_mm,
                forecast_temp_3h_c
            FROM stg_weather_observations
            ORDER BY city_id, observed_at_utc DESC;
            """
        )
        result: Dict[str, Dict[str, Any]] = {}
        for row in cur.fetchall():
            vis_m = row[3]
            result[str(row[0]).upper()] = {
                "temp_c": float(row[1]) if row[1] is not None else np.nan,
                "humidity_pct": float(row[2]) if row[2] is not None else np.nan,
                "visibility_km": round(float(vis_m) / 1000.0, 2) if vis_m is not None else np.nan,
                "rain_1h_mm": float(row[4]) if row[4] is not None else np.nan,
                "forecast_rain_3h_mm": float(row[5]) if row[5] is not None else None,
                "forecast_temp_3h_c": float(row[6]) if row[6] is not None else None,
            }
        return result


def _load_target_cities_and_baselines(conn) -> Dict[str, Dict[str, float]]:
    baselines: Dict[str, Dict[str, float]] = {
        cid: {"lag_1h_incidents": 25.0, "lag_1h_delay": 3.5, "rolling_3h_incidents": 25.0}
        for cid in _get_tier1_cities()
    }
    with conn.cursor() as cur:
        if not _table_exists(cur, "fact_traffic_incidents"):
            return baselines
        cur.execute(
            """
            WITH recent AS (
                SELECT
                    city_id,
                    date_key,
                    hour_key,
                    incident_id,
                    MAX(delay_minutes) AS delay_minutes
                FROM fact_traffic_incidents
                WHERE fetched_at_utc >= NOW() - INTERVAL '24 hours'
                GROUP BY city_id, date_key, hour_key, incident_id
            ),
            hourly AS (
                SELECT
                    city_id,
                    date_key,
                    hour_key,
                    COUNT(*)::DOUBLE PRECISION AS cnt,
                    COALESCE(AVG(delay_minutes), 3.0)::DOUBLE PRECISION AS avg_delay
                FROM recent
                GROUP BY city_id, date_key, hour_key
            ),
            ranked AS (
                SELECT
                    city_id,
                    cnt,
                    avg_delay,
                    ROW_NUMBER() OVER (PARTITION BY city_id ORDER BY date_key DESC, hour_key DESC) AS rn,
                    AVG(cnt) OVER (PARTITION BY city_id) AS roll3
                FROM hourly
            )
            SELECT city_id, cnt, avg_delay, roll3
            FROM ranked
            WHERE rn = 1;
            """
        )
        for city_id, cnt, avg_delay, roll3 in cur.fetchall():
            cid = str(city_id).upper()
            baselines[cid] = {
                "lag_1h_incidents": float(cnt or 0.0),
                "lag_1h_delay": float(avg_delay or 0.0),
                "rolling_3h_incidents": float(roll3 or cnt or 0.0),
            }
    return baselines


def classify_risk_and_weather_note(
    predicted_incidents: float,
    predicted_avg_delay: float,
    rain_mm: float,
    visibility_km: float,
) -> Tuple[str, str]:
    """Map predicted metrics and weather conditions to Vietnamese risk_level and note."""
    if predicted_avg_delay >= 8.0 or predicted_incidents >= 120:
        risk_level = "Rất cao"
    elif predicted_avg_delay >= 5.0 or predicted_incidents >= 60:
        risk_level = "Cao"
    elif predicted_avg_delay >= 2.5 or predicted_incidents >= 20:
        risk_level = "Trung bình"
    else:
        risk_level = "Thấp"

    safe_rain = 0.0 if (rain_mm is None or np.isnan(rain_mm)) else float(rain_mm)
    safe_vis = 10.0 if (visibility_km is None or np.isnan(visibility_km)) else float(visibility_km)

    if safe_rain >= 5.0:
        note = "Mưa lớn có thể làm tăng ùn tắc ~35%"
    elif safe_rain >= 1.0:
        note = "Có mưa vừa, nguy cơ ùn tắc tăng ~15%"
    elif safe_vis < 3.0:
        note = "Tầm nhìn hạn chế, di chuyển chậm hơn ~10%"
    else:
        note = "Thời tiết khô ráo, ít ảnh hưởng giao thông"

    return risk_level, note


def compute_weather_multiplier(rain_mm: float, visibility_km: float) -> float:
    safe_rain = 0.0 if (rain_mm is None or np.isnan(rain_mm)) else float(rain_mm)
    safe_vis = 10.0 if (visibility_km is None or np.isnan(visibility_km)) else float(visibility_km)
    multiplier = 1.0
    if safe_rain >= 5.0:
        multiplier *= 1.35
    elif safe_rain >= 1.0:
        multiplier *= 1.15
    if safe_vis < 3.0:
        multiplier *= 1.10
    return multiplier


def _build_feature_row(
    target_vn: datetime,
    lag_1h_incidents: float,
    lag_1h_delay: float,
    rolling_3h_incidents: float,
    weather: Dict[str, Any],
    city_code: float = np.nan,
    city_baseline_incidents: Optional[float] = None,
    city_baseline_delay: Optional[float] = None,
) -> Dict[str, float]:
    hour = target_vn.hour
    pg_dow = (target_vn.weekday() + 1) % 7

    raw_rain = weather.get("forecast_rain_3h_mm")
    if raw_rain is None:
        raw_rain = weather.get("rain_1h_mm")
    rain_mm = float(raw_rain) if raw_rain is not None and not pd.isna(raw_rain) else np.nan

    raw_temp = weather.get("forecast_temp_3h_c")
    if raw_temp is None:
        raw_temp = weather.get("temp_c")
    temp_c = float(raw_temp) if raw_temp is not None and not pd.isna(raw_temp) else np.nan

    raw_vis = weather.get("visibility_km")
    visibility_km = float(raw_vis) if raw_vis is not None and not pd.isna(raw_vis) else np.nan

    raw_hum = weather.get("humidity_pct")
    humidity_pct = float(raw_hum) if raw_hum is not None and not pd.isna(raw_hum) else np.nan

    is_raining = 1.0 if (not np.isnan(rain_mm) and rain_mm > 0.1) else 0.0
    heavy_rain = 1.0 if (not np.isnan(rain_mm) and rain_mm >= 5.0) else 0.0

    return {
        "city_code": float(city_code),
        "city_baseline_incidents": float(
            city_baseline_incidents if city_baseline_incidents is not None else rolling_3h_incidents
        ),
        "city_baseline_delay": float(
            city_baseline_delay if city_baseline_delay is not None else lag_1h_delay
        ),
        "hour_sin": round(math.sin(2.0 * math.pi * hour / 24.0), 6),
        "hour_cos": round(math.cos(2.0 * math.pi * hour / 24.0), 6),
        "day_of_week": float(pg_dow),
        "dow_sin": round(math.sin(2.0 * math.pi * pg_dow / 7.0), 6),
        "dow_cos": round(math.cos(2.0 * math.pi * pg_dow / 7.0), 6),
        "is_weekend": 1.0 if pg_dow in (0, 6) else 0.0,
        "is_rush_hour": 1.0 if (7 <= hour <= 9 or 17 <= hour <= 19) else 0.0,
        "is_friday_evening": 1.0 if (pg_dow == 5 and 16 <= hour <= 20) else 0.0,
        "is_monday_morning": 1.0 if (pg_dow == 1 and 7 <= hour <= 9) else 0.0,
        "is_vn_holiday": 1.0 if is_vn_holiday(target_vn) else 0.0,
        "lag_1h_incidents": float(lag_1h_incidents),
        "lag_1h_delay": float(lag_1h_delay),
        "rolling_3h_incidents": float(rolling_3h_incidents),
        "rain_1h_mm": rain_mm,
        "is_raining": is_raining,
        "heavy_rain": heavy_rain,
        "visibility_km": visibility_km,
        "temp_c": temp_c,
        "humidity_pct": humidity_pct,
    }


def _prepare_training_frame(
    df: pd.DataFrame,
) -> Tuple[pd.DataFrame, Dict[str, int], Dict[str, Dict[str, float]]]:
    work = df.dropna(subset=["total_incidents", "avg_delay_minutes"]).copy()
    if work.empty:
        raise ValueError("Training dataframe has no rows with valid target values.")

    if "city_id" not in work.columns:
        work["city_id"] = "UNKNOWN"
    work["city_id"] = work["city_id"].fillna("UNKNOWN").astype(str).str.strip().str.upper()

    unique_cities = sorted(work["city_id"].unique())
    city_mapping = {cid: idx for idx, cid in enumerate(unique_cities)}
    work["city_code"] = work["city_id"].map(city_mapping).astype(float)

    city_stats: Dict[str, Dict[str, float]] = {}
    for cid, grp in work.groupby("city_id"):
        city_stats[cid] = {
            "incidents": float(grp["total_incidents"].astype(float).mean()),
            "delay": float(grp["avg_delay_minutes"].astype(float).mean()),
        }

    work["city_baseline_incidents"] = work["city_id"].map(lambda c: city_stats[c]["incidents"]).astype(float)
    work["city_baseline_delay"] = work["city_id"].map(lambda c: city_stats[c]["delay"]).astype(float)

    dow_series = work["day_of_week"].astype(float) if "day_of_week" in work.columns else pd.Series(0.0, index=work.index)
    hour_series = work["hour_key"].astype(float) if "hour_key" in work.columns else pd.Series(0.0, index=work.index)
    if "dow_sin" not in work.columns:
        work["dow_sin"] = np.round(np.sin(2.0 * np.pi * dow_series / 7.0), 6)
    if "dow_cos" not in work.columns:
        work["dow_cos"] = np.round(np.cos(2.0 * np.pi * dow_series / 7.0), 6)
    if "is_friday_evening" not in work.columns:
        work["is_friday_evening"] = ((dow_series == 5) & (hour_series >= 16) & (hour_series <= 20)).astype(float)
    if "is_monday_morning" not in work.columns:
        work["is_monday_morning"] = ((dow_series == 1) & (hour_series >= 7) & (hour_series <= 9)).astype(float)
    if "is_vn_holiday" not in work.columns:
        if "date_key" in work.columns:
            work["is_vn_holiday"] = work["date_key"].map(lambda d: 1.0 if is_vn_holiday(d) else 0.0).astype(float)
        else:
            work["is_vn_holiday"] = 0.0

    return work, city_mapping, city_stats


def _iter_chronological_splits(work: pd.DataFrame):
    """Yield chronological (train_mask, val_mask) grouped by (date_key, hour_key) when available."""
    if {"date_key", "hour_key"}.issubset(work.columns):
        slots = (
            work[["date_key", "hour_key"]]
            .drop_duplicates()
            .sort_values(["date_key", "hour_key"])
            .reset_index(drop=True)
        )
        if len(slots) >= 4:
            n_splits = min(3, len(slots) - 1)
            tscv = TimeSeriesSplit(n_splits=n_splits)
            slot_keys = list(zip(work["date_key"], work["hour_key"]))
            for tr_slot_idx, val_slot_idx in tscv.split(slots):
                tr_set = set(zip(slots.iloc[tr_slot_idx]["date_key"], slots.iloc[tr_slot_idx]["hour_key"]))
                val_set = set(zip(slots.iloc[val_slot_idx]["date_key"], slots.iloc[val_slot_idx]["hour_key"]))
                tr_mask = np.array([k in tr_set for k in slot_keys])
                val_mask = np.array([k in val_set for k in slot_keys])
                if tr_mask.any() and val_mask.any():
                    yield tr_mask, val_mask
            return

    n_splits = min(3, max(2, len(work) // 16))
    tscv = TimeSeriesSplit(n_splits=n_splits)
    for tr_idx, val_idx in tscv.split(work):
        yield tr_idx, val_idx


def _make_regressor() -> HistGradientBoostingRegressor:
    return HistGradientBoostingRegressor(
        max_depth=4,
        max_iter=120,
        learning_rate=0.08,
        min_samples_leaf=5,
        categorical_features=[0],  # index 0 = city_code
        random_state=42,
    )


def train_ml_bundle(df: pd.DataFrame) -> Dict[str, Any]:
    """Train HistGradientBoostingRegressor models for incidents and delay with grouped TimeSeriesSplit."""
    work, city_mapping, city_stats = _prepare_training_frame(df)
    X = work[FEATURE_COLUMNS].astype(float)
    y_inc = work["total_incidents"].astype(float)
    y_delay = work["avg_delay_minutes"].astype(float)

    maes_inc: List[float] = []
    rmses_inc: List[float] = []
    maes_delay: List[float] = []

    for train_sel, val_sel in _iter_chronological_splits(work):
        m_inc = _make_regressor()
        m_del = _make_regressor()
        m_inc.fit(X.iloc[train_sel], y_inc.iloc[train_sel])
        m_del.fit(X.iloc[train_sel], y_delay.iloc[train_sel])
        pred_inc = np.maximum(0.0, m_inc.predict(X.iloc[val_sel]))
        pred_del = np.maximum(0.0, m_del.predict(X.iloc[val_sel]))
        maes_inc.append(float(mean_absolute_error(y_inc.iloc[val_sel], pred_inc)))
        rmses_inc.append(float(root_mean_squared_error(y_inc.iloc[val_sel], pred_inc)))
        maes_delay.append(float(mean_absolute_error(y_delay.iloc[val_sel], pred_del)))

    final_inc = _make_regressor()
    final_delay = _make_regressor()
    final_inc.fit(X, y_inc)
    final_delay.fit(X, y_delay)

    return {
        "model_type": "HistGradientBoostingRegressor",
        "training_rows": int(len(work)),
        "mae_incidents": round(float(np.mean(maes_inc)), 2),
        "rmse_incidents": round(float(np.mean(rmses_inc)), 2),
        "mae_delay": round(float(np.mean(maes_delay)), 2),
        "model_incidents": final_inc,
        "model_delay": final_delay,
        "feature_columns": FEATURE_COLUMNS,
        "city_mapping": city_mapping,
        "city_baselines": city_stats,
    }


def _try_save_model_to_s3(bundle: Dict[str, Any]) -> None:
    try:
        from config.storage import ensure_bucket_exists, get_s3_client, get_s3_config, put_bytes

        s3_cfg = get_s3_config()
        if not s3_cfg.get("access_key_id") or not s3_cfg.get("secret_access_key"):
            return
        client = get_s3_client(s3_cfg)
        bucket = s3_cfg["bucket_silver"]
        ensure_bucket_exists(client, bucket)
        buf = io.BytesIO()
        joblib.dump(bundle, buf)
        put_bytes(client, bucket, MODEL_S3_KEY, buf.getvalue(), content_type="application/octet-stream")
        logger.info("Saved ML model bundle to s3://%s/%s", bucket, MODEL_S3_KEY)
    except Exception as exc:
        logger.warning("Skipping S3 model artifact upload (fail-open): %s", exc)


def _try_load_model_from_s3() -> Optional[Dict[str, Any]]:
    try:
        from config.storage import get_bytes, get_s3_client, get_s3_config

        s3_cfg = get_s3_config()
        if not s3_cfg.get("access_key_id") or not s3_cfg.get("secret_access_key"):
            return None
        client = get_s3_client(s3_cfg)
        raw = get_bytes(client, s3_cfg["bucket_silver"], MODEL_S3_KEY)
        bundle = joblib.load(io.BytesIO(raw))
        if (
            isinstance(bundle, dict)
            and "model_incidents" in bundle
            and "model_delay" in bundle
            and bundle.get("feature_columns") == FEATURE_COLUMNS
        ):
            return bundle
    except Exception as exc:
        logger.info("No compatible ML model loaded from S3 (%s); will train/fallback.", exc)
    return None


def generate_forecasts(
    baselines: Dict[str, Dict[str, float]],
    weather_by_city: Dict[str, Dict[str, Any]],
    bundle: Optional[Dict[str, Any]],
    now_utc: Optional[datetime] = None,
) -> List[Dict[str, Any]]:
    """Generate +1h, +2h, +3h congestion forecasts per city."""
    ref_utc = now_utc or datetime.now(timezone.utc)
    base_vn = ref_utc.astimezone(VN_TZ).replace(minute=0, second=0, microsecond=0)
    forecasts: List[Dict[str, Any]] = []

    model_type = bundle["model_type"] if bundle else "baseline_weather_weighted"
    mae_incidents = bundle.get("mae_incidents") if bundle else None
    city_mapping = bundle.get("city_mapping", {}) if bundle else {}
    city_baselines = bundle.get("city_baselines", {}) if bundle else {}

    for city_id, state in sorted(baselines.items()):
        weather = weather_by_city.get(city_id, {})
        lag_inc = state["lag_1h_incidents"]
        lag_del = state["lag_1h_delay"]
        roll_3h = state["rolling_3h_incidents"]

        city_code = float(city_mapping[city_id]) if city_id in city_mapping else np.nan
        city_base = city_baselines.get(city_id, {})
        base_inc = city_base.get("incidents", roll_3h)
        base_del = city_base.get("delay", lag_del)

        for horizon in (1, 2, 3):
            target_vn = base_vn + timedelta(hours=horizon)
            feat = _build_feature_row(
                target_vn,
                lag_inc,
                lag_del,
                roll_3h,
                weather,
                city_code=city_code,
                city_baseline_incidents=base_inc,
                city_baseline_delay=base_del,
            )
            rain_mm = feat["rain_1h_mm"]
            vis_km = feat["visibility_km"]

            if bundle is not None:
                row_df = pd.DataFrame([feat])[FEATURE_COLUMNS]
                pred_inc = max(0.0, float(bundle["model_incidents"].predict(row_df)[0]))
                pred_del = max(0.0, float(bundle["model_delay"].predict(row_df)[0]))
            else:
                hour = target_vn.hour
                hour_factor = (
                    1.15
                    if (7 <= hour <= 9 or 17 <= hour <= 19)
                    else (0.65 if 0 <= hour < 5 else 1.0)
                )
                w_mult = compute_weather_multiplier(rain_mm, vis_km)
                pred_inc = max(0.0, round(0.6 * lag_inc + 0.4 * roll_3h, 1) * hour_factor * w_mult)
                pred_del = max(0.5, lag_del * (1.0 + 0.4 * (w_mult - 1.0)))

            pred_inc_rounded = round(pred_inc, 1)
            pred_del_rounded = round(pred_del, 1)
            risk_level, weather_note = classify_risk_and_weather_note(
                pred_inc_rounded, pred_del_rounded, rain_mm, vis_km
            )

            forecasts.append(
                {
                    "city_id": city_id,
                    "forecast_for_vn": target_vn.replace(tzinfo=None),
                    "horizon_hours": horizon,
                    "predicted_incidents": pred_inc_rounded,
                    "predicted_avg_delay_minutes": pred_del_rounded,
                    "risk_level": risk_level,
                    "weather_impact_note": weather_note,
                    "model_type": model_type,
                    "mae_incidents": mae_incidents,
                    "generated_at_utc": ref_utc,
                }
            )

            roll_3h = round((2.0 * roll_3h + pred_inc) / 3.0, 2)
            lag_inc = pred_inc
            lag_del = pred_del

    return forecasts


def evaluate_recent_forecasts(conn) -> int:
    """Compare realized hourly actuals against past +1h..+3h predictions and upsert pred_forecast_backtest."""
    with conn.cursor() as cur:
        if not _table_exists(cur, "pred_traffic_forecast") or not _table_exists(cur, "pred_forecast_backtest"):
            return 0
        has_agg = _table_exists(cur, "agg_hourly_incident_summary")
        has_fact = _table_exists(cur, "fact_traffic_incidents")
        if not has_agg and not has_fact:
            return 0

        if has_agg and has_fact:
            actuals_cte = """
                agg_actuals AS (
                    SELECT
                        city_id,
                        (date_key::timestamp + make_interval(hours => hour_key)) AS slot_vn,
                        COALESCE(SUM(total_incidents), 0)::DOUBLE PRECISION AS actual_incidents,
                        CASE
                            WHEN COALESCE(SUM(total_incidents), 0) > 0
                            THEN (SUM(COALESCE(avg_delay_minutes, 0) * total_incidents) / SUM(total_incidents))::DOUBLE PRECISION
                            ELSE 0.0
                        END AS actual_delay
                    FROM agg_hourly_incident_summary
                    WHERE (date_key::timestamp + make_interval(hours => hour_key))
                          >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '7 days'
                    GROUP BY city_id, date_key, hour_key
                ),
                fact_deduped AS (
                    SELECT
                        city_id,
                        DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                        incident_id,
                        MAX(delay_minutes) AS delay_minutes
                    FROM fact_traffic_incidents
                    WHERE fetched_at_utc >= NOW() - INTERVAL '7 days'
                    GROUP BY 1, 2, 3
                ),
                fact_actuals AS (
                    SELECT
                        city_id,
                        slot_vn,
                        COUNT(*)::DOUBLE PRECISION AS actual_incidents,
                        COALESCE(AVG(delay_minutes), 0.0)::DOUBLE PRECISION AS actual_delay
                    FROM fact_deduped
                    GROUP BY 1, 2
                ),
                actuals AS (
                    SELECT city_id, slot_vn, actual_incidents, actual_delay FROM agg_actuals
                    UNION ALL
                    SELECT f.city_id, f.slot_vn, f.actual_incidents, f.actual_delay
                    FROM fact_actuals f
                    WHERE NOT EXISTS (
                        SELECT 1 FROM agg_actuals a
                        WHERE a.city_id = f.city_id AND a.slot_vn = f.slot_vn
                    )
                )
            """
        elif has_agg:
            actuals_cte = """
                actuals AS (
                    SELECT
                        city_id,
                        (date_key::timestamp + make_interval(hours => hour_key)) AS slot_vn,
                        COALESCE(SUM(total_incidents), 0)::DOUBLE PRECISION AS actual_incidents,
                        CASE
                            WHEN COALESCE(SUM(total_incidents), 0) > 0
                            THEN (SUM(COALESCE(avg_delay_minutes, 0) * total_incidents) / SUM(total_incidents))::DOUBLE PRECISION
                            ELSE 0.0
                        END AS actual_delay
                    FROM agg_hourly_incident_summary
                    WHERE (date_key::timestamp + make_interval(hours => hour_key))
                          >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '7 days'
                    GROUP BY city_id, date_key, hour_key
                )
            """
        else:
            actuals_cte = """
                fact_deduped AS (
                    SELECT
                        city_id,
                        DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                        incident_id,
                        MAX(delay_minutes) AS delay_minutes
                    FROM fact_traffic_incidents
                    WHERE fetched_at_utc >= NOW() - INTERVAL '7 days'
                    GROUP BY 1, 2, 3
                ),
                actuals AS (
                    SELECT
                        city_id,
                        slot_vn,
                        COUNT(*)::DOUBLE PRECISION AS actual_incidents,
                        COALESCE(AVG(delay_minutes), 0.0)::DOUBLE PRECISION AS actual_delay
                    FROM fact_deduped
                    GROUP BY 1, 2
                )
            """

        cur.execute(
            f"""
            WITH {actuals_cte}
            INSERT INTO pred_forecast_backtest (
                city_id,
                forecast_for_vn,
                horizon_hours,
                predicted_incidents,
                actual_incidents,
                abs_error_incidents,
                predicted_delay,
                actual_delay,
                abs_error_delay,
                evaluated_at_utc
            )
            SELECT
                p.city_id,
                p.forecast_for_vn,
                p.horizon_hours,
                p.predicted_incidents,
                a.actual_incidents,
                ROUND(ABS(p.predicted_incidents - a.actual_incidents)::NUMERIC, 2)::DOUBLE PRECISION,
                p.predicted_avg_delay_minutes,
                ROUND(a.actual_delay::NUMERIC, 2)::DOUBLE PRECISION,
                ROUND(ABS(p.predicted_avg_delay_minutes - a.actual_delay)::NUMERIC, 2)::DOUBLE PRECISION,
                NOW()
            FROM pred_traffic_forecast p
            JOIN actuals a
              ON a.city_id = p.city_id
             AND a.slot_vn = DATE_TRUNC('hour', p.forecast_for_vn)
            WHERE p.forecast_for_vn <= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '1 hour'
              AND p.forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '7 days'
            ON CONFLICT (city_id, forecast_for_vn, horizon_hours) DO UPDATE SET
                predicted_incidents = EXCLUDED.predicted_incidents,
                actual_incidents = EXCLUDED.actual_incidents,
                abs_error_incidents = EXCLUDED.abs_error_incidents,
                predicted_delay = EXCLUDED.predicted_delay,
                actual_delay = EXCLUDED.actual_delay,
                abs_error_delay = EXCLUDED.abs_error_delay,
                evaluated_at_utc = EXCLUDED.evaluated_at_utc;
            """
        )
        affected = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
    conn.commit()
    return affected


def run_train_and_forecast(mode: str = "auto", dry_run: bool = False) -> Dict[str, Any]:
    """Run ML training/evaluation (when due or >=48 rows) and generate +1h..+3h forecasts."""
    conn = connect_postgres()
    try:
        if not dry_run:
            with conn.cursor() as cur:
                ensure_ml_tables(cur)
            conn.commit()

        df = _load_training_dataframe(conn)
        weather_by_city = _load_latest_weather_by_city(conn)
        baselines = _load_target_cities_and_baselines(conn)

        valid_df = df.dropna(subset=["total_incidents", "avg_delay_minutes"])
        bundle: Optional[Dict[str, Any]] = None
        if len(valid_df) >= MIN_ML_TRAINING_ROWS:
            loaded_from_s3 = False
            if mode == "forecast":
                bundle = _try_load_model_from_s3()
                loaded_from_s3 = bundle is not None

            if bundle is None:
                bundle = train_ml_bundle(valid_df)
                should_persist_metrics = (
                    mode in ("retrain", "full") or _ml_metrics_table_empty(conn)
                )
                if mode == "forecast" and not loaded_from_s3 and not should_persist_metrics:
                    logger.info(
                        "cold_start forecast fit on %d rows (S3 miss; skipping duplicate ml_model_metrics row).",
                        bundle["training_rows"],
                    )
                else:
                    logger.info(
                        "Trained %s on %d rows (MAE incidents=%.2f, RMSE=%.2f, MAE delay=%.2f).",
                        bundle["model_type"],
                        bundle["training_rows"],
                        bundle["mae_incidents"],
                        bundle["rmse_incidents"],
                        bundle["mae_delay"],
                    )
                if not dry_run and should_persist_metrics:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            INSERT INTO ml_model_metrics (
                                model_type, training_rows, mae_incidents, rmse_incidents, mae_delay
                            )
                            VALUES (%s, %s, %s, %s, %s);
                            """,
                            (
                                bundle["model_type"],
                                bundle["training_rows"],
                                bundle["mae_incidents"],
                                bundle["rmse_incidents"],
                                bundle["mae_delay"],
                            ),
                        )
                    conn.commit()
                    _try_save_model_to_s3(bundle)
        else:
            logger.info(
                "Cold-Start mode (%d < %d hourly rows); using baseline_weather_weighted.",
                len(valid_df),
                MIN_ML_TRAINING_ROWS,
            )

        forecasts = generate_forecasts(baselines, weather_by_city, bundle)
        if not dry_run and forecasts:
            cols = [
                "city_id",
                "forecast_for_vn",
                "horizon_hours",
                "predicted_incidents",
                "predicted_avg_delay_minutes",
                "risk_level",
                "weather_impact_note",
                "model_type",
                "mae_incidents",
                "generated_at_utc",
            ]
            values = [tuple(f[c] for c in cols) for f in forecasts]
            upsert_sql = f"""
                INSERT INTO pred_traffic_forecast ({", ".join(cols)})
                VALUES %s
                ON CONFLICT (city_id, forecast_for_vn) DO UPDATE SET
                    horizon_hours = EXCLUDED.horizon_hours,
                    predicted_incidents = EXCLUDED.predicted_incidents,
                    predicted_avg_delay_minutes = EXCLUDED.predicted_avg_delay_minutes,
                    risk_level = EXCLUDED.risk_level,
                    weather_impact_note = EXCLUDED.weather_impact_note,
                    model_type = EXCLUDED.model_type,
                    mae_incidents = EXCLUDED.mae_incidents,
                    generated_at_utc = EXCLUDED.generated_at_utc;
            """
            with conn.cursor() as cur:
                execute_values(cur, upsert_sql, values, page_size=100)
            conn.commit()
            logger.info("Upserted %d forecast points into pred_traffic_forecast.", len(forecasts))

        backtest_rows = 0
        if not dry_run:
            try:
                backtest_rows = evaluate_recent_forecasts(conn)
                if backtest_rows > 0:
                    logger.info("Evaluated %d forecast-vs-actual backtest rows.", backtest_rows)
            except Exception as exc:
                logger.warning("Skipping forecast backtest evaluation (fail-open): %s", exc)
                conn.rollback()

        return {
            "mode": mode,
            "training_rows": int(len(valid_df)),
            "model_type": bundle["model_type"] if bundle else "baseline_weather_weighted",
            "mae_incidents": bundle.get("mae_incidents") if bundle else None,
            "forecast_count": len(forecasts),
            "backtest_rows": backtest_rows,
            "dry_run": dry_run,
        }
    finally:
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Train ML model and forecast traffic congestion (+1h..+3h)")
    parser.add_argument(
        "--mode",
        choices=["auto", "forecast", "retrain"],
        default="auto",
        help="ML execution mode (default: auto)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Compute forecasts without DB/S3 writes")
    args = parser.parse_args()
    summary = run_train_and_forecast(mode=args.mode, dry_run=args.dry_run)
    logger.info("ML summary: %s", summary)
