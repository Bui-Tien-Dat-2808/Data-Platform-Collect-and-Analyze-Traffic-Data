"""OpenWeatherMap queries, 24h diurnal ML fallback, and impact factor helpers."""

from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

from psycopg2.extras import RealDictCursor

from web.db.pool import _run_query, dispatch_query

HOURLY_DIURNAL_PROFILE: Dict[int, float] = {
    0: 0.30,
    1: 0.26,
    2: 0.24,
    3: 0.25,
    4: 0.34,
    5: 0.55,
    6: 0.84,
    7: 1.22,
    8: 1.34,
    9: 1.12,
    10: 0.94,
    11: 1.05,
    12: 0.96,
    13: 0.88,
    14: 0.92,
    15: 0.98,
    16: 1.12,
    17: 1.32,
    18: 1.38,
    19: 1.16,
    20: 0.92,
    21: 0.76,
    22: 0.58,
    23: 0.42,
}


def get_city_weather(city_id: str) -> Optional[Dict[str, Any]]:
    """Retrieve latest OpenWeatherMap observation for city_id (or None for 'ALL'/missing)."""
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        return None

    query = """
        SELECT
            city_id,
            ROUND(temp_c::NUMERIC, 1)::FLOAT AS temp_c,
            ROUND(feels_like_c::NUMERIC, 1)::FLOAT AS feels_like_c,
            humidity_pct,
            pressure_hpa,
            clouds_pct,
            ROUND(wind_speed_ms::NUMERIC, 1)::FLOAT AS wind_speed_ms,
            visibility_m,
            ROUND(COALESCE(rain_1h_mm, 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            weather_main,
            weather_desc,
            weather_icon,
            ROUND(COALESCE(forecast_rain_3h_mm, 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            ROUND(forecast_temp_3h_c::NUMERIC, 1)::FLOAT AS forecast_temp_3h_c,
            forecast_weather_main,
            TO_CHAR(observed_at_utc AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI:SS') AS observed_at_vn
        FROM stg_weather_observations
        WHERE city_id = %s
        ORDER BY observed_at_utc DESC
        LIMIT 1;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.stg_weather_observations') IS NOT NULL AS exists;")
            if not bool((cur.fetchone() or {}).get("exists")):
                return None
            cur.execute(query, (normalized_id,))
            row = cur.fetchone()
            return dict(row) if row else None

    return dispatch_query(_run_query, _query)


def _classify_forecast_risk(pred_inc: float, pred_delay: float, is_all: bool) -> str:
    """Classify congestion risk level consistently across single-city and ALL modes."""
    if is_all:
        if pred_inc >= 400 or pred_delay >= 8.0:
            return "Rất cao"
        if pred_inc >= 220 or pred_delay >= 6.0:
            return "Cao"
        if pred_inc >= 80 or pred_delay >= 4.0:
            return "Trung bình"
        return "Thấp"
    if pred_inc >= 120 or pred_delay >= 8.0:
        return "Rất cao"
    if pred_inc >= 50 or pred_delay >= 6.0:
        return "Cao"
    if pred_inc >= 15 or pred_delay >= 3.5:
        return "Trung bình"
    return "Thấp"


def _rush_multiplier(hour_vn: int) -> float:
    """Return 24-hour Vietnam urban traffic diurnal multiplier for local hour (0-23)."""
    return HOURLY_DIURNAL_PROFILE.get(int(hour_vn) % 24, 1.0)


def _build_live_fallback_forecast_points(
    normalized_id: str,
    current_inc: int,
    current_delay: float,
    weather_row: Optional[Dict[str, Any]],
    vn_now: datetime,
    hourly_history: Optional[Dict[int, Dict[str, float]]] = None,
) -> List[Dict[str, Any]]:
    """
    Compute deterministic +1h..+3h forecast points blending historical hourly averages
    (55%), the 24-hour Vietnam diurnal curve (45%), weather multipliers, and horizon
    mean-reversion so consecutive horizons move realistically instead of staying flat.
    """
    is_all = normalized_id == "ALL"
    base_hour = vn_now.replace(minute=0, second=0, microsecond=0)
    cur_hour = base_hour.hour
    cur_diurnal = _rush_multiplier(cur_hour)
    history = hourly_history or {}
    cur_hist_row = history.get(cur_hour) or {}
    cur_hist_inc = float(cur_hist_row.get("avg_incidents") or 0.0)
    cur_hist_delay = float(cur_hist_row.get("avg_delay") or 0.0)

    rain_now = float((weather_row or {}).get("rain_1h_mm") or 0.0)
    rain_3h = float((weather_row or {}).get("forecast_rain_3h_mm") or 0.0)
    vis_m = (weather_row or {}).get("visibility_m")
    vis_km = (float(vis_m) / 1000.0) if vis_m is not None else 10.0

    points: List[Dict[str, Any]] = []
    for horizon in (1, 2, 3):
        target_vn = base_hour + timedelta(hours=horizon)
        target_hour = target_vn.hour
        target_diurnal = _rush_multiplier(target_hour)
        diurnal_ratio = target_diurnal / cur_diurnal if cur_diurnal > 0 else 1.0

        tgt_hist_row = history.get(target_hour) or {}
        tgt_hist_inc = float(tgt_hist_row.get("avg_incidents") or 0.0)
        tgt_hist_delay = float(tgt_hist_row.get("avg_delay") or 0.0)

        if cur_hist_inc > 0 and tgt_hist_inc > 0:
            hist_ratio = tgt_hist_inc / cur_hist_inc
            inc_ratio = (0.55 * hist_ratio) + (0.45 * diurnal_ratio)
        else:
            inc_ratio = diurnal_ratio
        inc_ratio = max(0.55, min(1.55, inc_ratio))

        diurnal_delay_ratio = 0.72 + 0.28 * diurnal_ratio
        if cur_hist_delay > 0 and tgt_hist_delay > 0:
            hist_delay_ratio = tgt_hist_delay / cur_hist_delay
            delay_ratio = (0.55 * hist_delay_ratio) + (0.45 * diurnal_delay_ratio)
        else:
            delay_ratio = diurnal_delay_ratio
        delay_ratio = max(0.65, min(1.45, delay_ratio))

        rain_val = rain_now if horizon == 1 and rain_now > rain_3h else max(rain_now, rain_3h)
        if rain_val >= 5.0:
            weather_mult = 1.35
            rain_note = "Mưa lớn có thể làm tăng ùn tắc ~35%"
        elif rain_val >= 1.0:
            weather_mult = 1.15
            rain_note = "Mưa nhẹ có thể làm tăng ùn tắc ~15%"
        else:
            weather_mult = 1.0
            rain_note = "Thời tiết khô ráo, ít ảnh hưởng giao thông"

        if vis_km < 3.0:
            weather_mult += 0.10
            rain_note = f"{rain_note}; tầm nhìn giảm ({vis_km:.1f} km)"

        if target_hour in (7, 8, 9, 17, 18, 19):
            note = f"Khung giờ cao điểm; {rain_note.lower()}"
        elif target_hour in (11, 16):
            note = f"Giờ chuyển giao mật độ tăng; {rain_note.lower()}"
        else:
            note = rain_note

        reversion_weight = 0.08 * horizon
        anchor_inc = float(current_inc) * inc_ratio
        baseline_inc = tgt_hist_inc if tgt_hist_inc > 0 else (float(current_inc) * diurnal_ratio)
        pred_inc = round(
            max(0.0, ((1.0 - reversion_weight) * anchor_inc + reversion_weight * baseline_inc) * weather_mult),
            1,
        )

        anchor_delay = float(current_delay) * delay_ratio
        baseline_delay = tgt_hist_delay if tgt_hist_delay > 0 else (float(current_delay) * diurnal_delay_ratio)
        weather_delay_mult = 1.0 + (weather_mult - 1.0) * 0.7
        pred_delay = round(
            max(0.0, ((1.0 - reversion_weight) * anchor_delay + reversion_weight * baseline_delay) * weather_delay_mult),
            1,
        )
        risk = _classify_forecast_risk(pred_inc, pred_delay, is_all=is_all)

        points.append({
            "forecast_for_vn": target_vn.strftime("%Y-%m-%d %H:%M"),
            "hour_label": target_vn.strftime("%H:00"),
            "horizon_hours": horizon,
            "predicted_incidents": pred_inc,
            "predicted_avg_delay_minutes": pred_delay,
            "risk_level": risk,
            "weather_impact_note": note,
            "model_type": "baseline_weather_weighted",
            "mae_incidents": None,
        })
    return points


def _build_ml_impact_factors(
    current_inc: int,
    current_delay: float,
    weather_row: Optional[Dict[str, Any]],
    vn_now: datetime,
    is_all: bool,
) -> List[Dict[str, Any]]:
    """Build 5 structured impact drivers (0-100) for #mlImpactChart."""
    next_hour = (vn_now + timedelta(hours=1)).hour
    if next_hour in (7, 8, 9, 17, 18, 19) or vn_now.hour in (7, 8, 9, 17, 18, 19):
        rush_score, rush_level = 85, "high"
        rush_text = f"{next_hour:02d}:00 (Cao điểm)"
    elif next_hour in (6, 10, 16, 20):
        rush_score, rush_level = 50, "medium"
        rush_text = f"{next_hour:02d}:00 (Chuyển giao)"
    else:
        rush_score, rush_level = 20, "low"
        rush_text = f"{next_hour:02d}:00 (Ngoài cao điểm)"

    if weather_row:
        rain_now = float(weather_row.get("rain_1h_mm") or 0.0)
        rain_3h = float(weather_row.get("forecast_rain_3h_mm") or 0.0)
        vis_m = weather_row.get("visibility_m")
        vis_km = (float(vis_m) / 1000.0) if vis_m is not None else 10.0

        if rain_now >= 5.0:
            rnow_score, rnow_level = min(100, int(68 + rain_now * 4)), "high"
        elif rain_now >= 1.0:
            rnow_score, rnow_level = min(70, int(35 + rain_now * 7)), "medium"
        elif rain_now > 0:
            rnow_score, rnow_level = 25, "low"
        else:
            rnow_score, rnow_level = 5, "low"
        rnow_text = f"{rain_now:.1f} mm/h"

        if rain_3h >= 5.0:
            r3_score, r3_level = min(100, int(70 + rain_3h * 3)), "high"
        elif rain_3h >= 1.0:
            r3_score, r3_level = min(70, int(38 + rain_3h * 6)), "medium"
        elif rain_3h > 0:
            r3_score, r3_level = 25, "low"
        else:
            r3_score, r3_level = 5, "low"
        r3_text = f"{rain_3h:.1f} mm/3h"

        if vis_km < 2.0:
            vis_score, vis_level = 85, "high"
        elif vis_km < 5.0:
            vis_score, vis_level = 55, "medium"
        elif vis_km < 8.0:
            vis_score, vis_level = 30, "medium"
        else:
            vis_score, vis_level = 10, "low"
        vis_text = f"{vis_km:.1f} km"
    else:
        rnow_score, rnow_level, rnow_text = 0, "low", "Chưa có dữ liệu"
        r3_score, r3_level, r3_text = 0, "low", "Chưa có dữ liệu"
        vis_score, vis_level, vis_text = 0, "low", "Chưa có dữ liệu"

    raw_cong = (current_inc * (0.16 if is_all else 0.70)) + (current_delay * 5.0)
    cong_score = max(0, min(100, int(round(raw_cong))))
    cong_level = "high" if cong_score >= 65 else ("medium" if cong_score >= 35 else "low")
    cong_text = f"{current_inc} điểm · {current_delay:.1f} phút"

    return [
        {"key": "rush_hour", "label": "Khung giờ cao điểm", "score": rush_score, "value_text": rush_text, "level": rush_level},
        {"key": "rain_now", "label": "Lượng mưa hiện tại", "score": rnow_score, "value_text": rnow_text, "level": rnow_level},
        {"key": "rain_3h", "label": "Dự báo mưa 3h tới", "score": r3_score, "value_text": r3_text, "level": r3_level},
        {"key": "visibility", "label": "Tầm nhìn ngang", "score": vis_score, "value_text": vis_text, "level": vis_level},
        {"key": "congestion_now", "label": "Mật độ ùn tắc hiện tại", "score": cong_score, "value_text": cong_text, "level": cong_level},
    ]


def get_city_ml_forecast(city_id: str) -> Dict[str, Any]:
    """
    Retrieve upcoming +1h..+3h ML congestion forecast, live current snapshot,
    model metrics, and 5 structured weather/traffic impact drivers.
    Falls back cleanly to live weather-weighted baseline when pred_traffic_forecast
    has missing or partially expired horizons for city_id.
    """
    normalized_id = str(city_id).strip().upper()
    is_all = normalized_id == "ALL"

    current_query = """
        WITH latest_per_city AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY city_id
        )
        SELECT
            COUNT(DISTINCT f.incident_id)::INT AS total_incidents,
            ROUND(COALESCE(AVG(f.delay_minutes), 0)::NUMERIC, 1)::FLOAT AS avg_delay_minutes
        FROM latest_per_city l
        JOIN fact_traffic_incidents f
          ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc;
    """

    weather_single_query = """
        SELECT
            ROUND(COALESCE(rain_1h_mm, 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            ROUND(COALESCE(forecast_rain_3h_mm, 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            visibility_m
        FROM stg_weather_observations
        WHERE city_id = %s
        ORDER BY observed_at_utc DESC
        LIMIT 1;
    """

    weather_all_query = """
        WITH latest_w AS (
            SELECT DISTINCT ON (city_id)
                rain_1h_mm,
                forecast_rain_3h_mm,
                visibility_m
            FROM stg_weather_observations
            ORDER BY city_id ASC, observed_at_utc DESC
        )
        SELECT
            ROUND(COALESCE(AVG(rain_1h_mm), 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            ROUND(COALESCE(AVG(forecast_rain_3h_mm), 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            ROUND(COALESCE(AVG(visibility_m), 10000)::NUMERIC, 0)::INT AS visibility_m
        FROM latest_w;
    """

    model_metrics_query = """
        SELECT
            model_type,
            training_rows::INT AS training_rows,
            ROUND(mae_incidents::NUMERIC, 2)::FLOAT AS mae_incidents,
            ROUND(rmse_incidents::NUMERIC, 2)::FLOAT AS rmse_incidents,
            ROUND(mae_delay::NUMERIC, 2)::FLOAT AS mae_delay,
            TO_CHAR(trained_at_utc AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI') AS trained_at_vn
        FROM ml_model_metrics
        ORDER BY trained_at_utc DESC
        LIMIT 1;
    """

    single_city_query = """
        WITH latest_per_horizon AS (
            SELECT DISTINCT ON (horizon_hours)
                forecast_for_vn,
                horizon_hours,
                predicted_incidents,
                predicted_avg_delay_minutes,
                risk_level,
                weather_impact_note,
                model_type,
                mae_incidents,
                generated_at_utc
            FROM pred_traffic_forecast
            WHERE city_id = %s
              AND forecast_for_vn >= DATE_TRUNC('hour', NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') + INTERVAL '1 hour'
            ORDER BY horizon_hours ASC, generated_at_utc DESC
        )
        SELECT
            TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(forecast_for_vn, 'HH24:00') AS hour_label,
            horizon_hours::INT AS horizon_hours,
            ROUND(COALESCE(predicted_incidents, 0)::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(COALESCE(predicted_avg_delay_minutes, 0)::NUMERIC, 1)::FLOAT AS predicted_avg_delay_minutes,
            risk_level,
            weather_impact_note,
            model_type,
            ROUND(mae_incidents::NUMERIC, 2)::FLOAT AS mae_incidents
        FROM latest_per_horizon
        ORDER BY horizon_hours ASC;
    """

    all_cities_query = """
        WITH latest_city_horizon AS (
            SELECT DISTINCT ON (city_id, horizon_hours)
                city_id,
                forecast_for_vn,
                horizon_hours,
                predicted_incidents,
                predicted_avg_delay_minutes,
                risk_level,
                weather_impact_note,
                model_type,
                mae_incidents,
                generated_at_utc
            FROM pred_traffic_forecast
            WHERE forecast_for_vn >= DATE_TRUNC('hour', NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') + INTERVAL '1 hour'
            ORDER BY city_id ASC, horizon_hours ASC, generated_at_utc DESC
        )
        SELECT
            TO_CHAR(MAX(forecast_for_vn), 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(MAX(forecast_for_vn), 'HH24:00') AS hour_label,
            horizon_hours::INT AS horizon_hours,
            ROUND(COALESCE(SUM(predicted_incidents), 0)::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(COALESCE(AVG(predicted_avg_delay_minutes), 0)::NUMERIC, 1)::FLOAT AS predicted_avg_delay_minutes,
            MAX(risk_level) AS risk_level,
            MAX(weather_impact_note) AS weather_impact_note,
            MAX(model_type) AS model_type,
            ROUND(AVG(mae_incidents)::NUMERIC, 2)::FLOAT AS mae_incidents
        FROM latest_city_horizon
        GROUP BY horizon_hours
        ORDER BY horizon_hours ASC;
    """

    hourly_agg_query = """
        WITH daily_hourly AS (
            SELECT
                date_key,
                hour_key,
                SUM(total_incidents)::FLOAT AS total_incidents,
                CASE
                    WHEN COALESCE(SUM(total_incidents), 0) > 0
                    THEN SUM(avg_delay_minutes * total_incidents) / SUM(total_incidents)
                    ELSE 0.0
                END AS avg_delay
            FROM agg_hourly_incident_summary
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY date_key, hour_key
        )
        SELECT
            hour_key::INT AS hour_key,
            AVG(total_incidents)::FLOAT AS avg_incidents,
            AVG(avg_delay)::FLOAT AS avg_delay
        FROM daily_hourly
        GROUP BY hour_key;
    """

    hourly_fact_query = """
        WITH fact_deduped AS (
            SELECT
                city_id,
                DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                EXTRACT(HOUR FROM (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT AS hour_key,
                incident_id,
                MAX(delay_minutes) AS max_delay_minutes
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY 1, 2, 3, 4
        ),
        slot_totals AS (
            SELECT
                slot_vn,
                hour_key,
                COUNT(*)::FLOAT AS slot_incidents,
                COALESCE(AVG(max_delay_minutes), 0)::FLOAT AS slot_delay
            FROM fact_deduped
            GROUP BY 1, 2
        )
        SELECT
            hour_key,
            AVG(slot_incidents)::FLOAT AS avg_incidents,
            AVG(slot_delay)::FLOAT AS avg_delay
        FROM slot_totals
        GROUP BY hour_key;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(current_query, (normalized_id, normalized_id))
            cur_row = cur.fetchone() or {}
            current_inc = int(cur_row.get("total_incidents") or 0)
            current_delay = float(cur_row.get("avg_delay_minutes") or 0.0)
            current_payload = {
                "total_incidents": current_inc,
                "avg_delay_minutes": current_delay,
            }

            cur.execute(
                """
                SELECT
                    to_regclass('public.pred_traffic_forecast') IS NOT NULL AS has_pred,
                    to_regclass('public.stg_weather_observations') IS NOT NULL AS has_weather,
                    to_regclass('public.ml_model_metrics') IS NOT NULL AS has_metrics,
                    to_regclass('public.agg_hourly_incident_summary') IS NOT NULL AS has_agg;
                """
            )
            tables = cur.fetchone() or {}

            weather_row: Optional[Dict[str, Any]] = None
            if bool(tables.get("has_weather")):
                if is_all:
                    cur.execute(weather_all_query)
                else:
                    cur.execute(weather_single_query, (normalized_id,))
                w_res = cur.fetchone()
                if w_res:
                    weather_row = dict(w_res)

            model_info: Optional[Dict[str, Any]] = None
            if bool(tables.get("has_metrics")):
                cur.execute(model_metrics_query)
                m_res = cur.fetchone()
                if m_res:
                    model_info = dict(m_res)

            rows: List[Dict[str, Any]] = []
            if bool(tables.get("has_pred")):
                if is_all:
                    cur.execute(all_cities_query)
                else:
                    cur.execute(single_city_query, (normalized_id,))
                rows = [dict(r) for r in cur.fetchall()]

            vn_now = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
            by_horizon: Dict[int, Dict[str, Any]] = {}
            for row in rows:
                h_val = row.get("horizon_hours")
                if h_val is not None and int(h_val) in (1, 2, 3):
                    by_horizon.setdefault(int(h_val), row)

            if len(by_horizon) < 3:
                hourly_history: Dict[int, Dict[str, float]] = {}
                if bool(tables.get("has_agg")):
                    cur.execute(hourly_agg_query, (normalized_id, normalized_id))
                    for h_row in cur.fetchall():
                        hk = h_row.get("hour_key")
                        if hk is not None:
                            hourly_history[int(hk)] = {
                                "avg_incidents": float(h_row.get("avg_incidents") or 0.0),
                                "avg_delay": float(h_row.get("avg_delay") or 0.0),
                            }
                if len(hourly_history) < 4:
                    cur.execute(hourly_fact_query, (normalized_id, normalized_id))
                    for h_row in cur.fetchall():
                        hk = h_row.get("hour_key")
                        if hk is not None and int(hk) not in hourly_history:
                            hourly_history[int(hk)] = {
                                "avg_incidents": float(h_row.get("avg_incidents") or 0.0),
                                "avg_delay": float(h_row.get("avg_delay") or 0.0),
                            }

                fallback_points = _build_live_fallback_forecast_points(
                    normalized_id=normalized_id,
                    current_inc=current_inc,
                    current_delay=current_delay,
                    weather_row=weather_row,
                    vn_now=vn_now,
                    hourly_history=hourly_history,
                )
                fb_by_horizon = {int(pt["horizon_hours"]): pt for pt in fallback_points}
                rows = [by_horizon.get(h) or fb_by_horizon[h] for h in (1, 2, 3)]
            else:
                rows = [by_horizon[h] for h in (1, 2, 3)]

            factors = _build_ml_impact_factors(
                current_inc=current_inc,
                current_delay=current_delay,
                weather_row=weather_row,
                vn_now=vn_now,
                is_all=is_all,
            )

            risk_rank = {"Thấp": 1, "Trung bình": 2, "Cao": 3, "Rất cao": 4}
            peak_row = max(rows, key=lambda r: risk_rank.get(str(r.get("risk_level") or ""), 0))
            first = rows[0]
            ml_rows = [r for r in rows if "hist" in str(r.get("model_type") or "").lower()]
            rep_row = ml_rows[0] if ml_rows else first
            return {
                "points": rows,
                "model_type": rep_row.get("model_type"),
                "mae_incidents": rep_row.get("mae_incidents"),
                "weather_impact_note": peak_row.get("weather_impact_note") or first.get("weather_impact_note"),
                "risk_level": peak_row.get("risk_level") or first.get("risk_level"),
                "current": current_payload,
                "model_info": model_info,
                "factors": factors,
            }

    return dispatch_query(_run_query, _query)


def get_forecast_backtest_summary(city_id: str, hours: int = 168) -> Dict[str, Any]:
    """
    Retrieve recent forecast-vs-actual evaluation points from pred_forecast_backtest
    so the UI can visualize real-world accuracy over time. Falls back to a live
    join between pred_traffic_forecast and agg_hourly_incident_summary /
    fact_traffic_incidents when pred_forecast_backtest has not been materialized yet.
    """
    normalized_id = str(city_id).strip().upper()
    window_hours = max(12, min(168, int(hours)))
    empty_result: Dict[str, Any] = {
        "points": [],
        "avg_error_incidents": None,
        "accuracy_pct": None,
        "sample_count": 0,
    }

    single_query = """
        WITH latest_eval AS (
            SELECT DISTINCT ON (forecast_for_vn)
                forecast_for_vn,
                predicted_incidents,
                actual_incidents,
                abs_error_incidents
            FROM pred_forecast_backtest
            WHERE city_id = %s
              AND forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
            ORDER BY forecast_for_vn DESC, horizon_hours ASC
            LIMIT 16
        )
        SELECT
            TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(forecast_for_vn, 'DD/MM HH24:00') AS hour_label,
            ROUND(predicted_incidents::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(actual_incidents::NUMERIC, 1)::FLOAT AS actual_incidents,
            ROUND(abs_error_incidents::NUMERIC, 1)::FLOAT AS abs_error_incidents
        FROM latest_eval
        ORDER BY forecast_for_vn ASC;
    """

    all_query = """
        WITH per_city_slot AS (
            SELECT DISTINCT ON (city_id, forecast_for_vn)
                city_id,
                forecast_for_vn,
                predicted_incidents,
                actual_incidents
            FROM pred_forecast_backtest
            WHERE forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
            ORDER BY city_id ASC, forecast_for_vn DESC, horizon_hours ASC
        ),
        grouped AS (
            SELECT
                forecast_for_vn,
                SUM(predicted_incidents) AS predicted_incidents,
                SUM(actual_incidents) AS actual_incidents,
                ABS(SUM(predicted_incidents) - SUM(actual_incidents)) AS abs_error_incidents
            FROM per_city_slot
            GROUP BY forecast_for_vn
            ORDER BY forecast_for_vn DESC
            LIMIT 16
        )
        SELECT
            TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(forecast_for_vn, 'DD/MM HH24:00') AS hour_label,
            ROUND(predicted_incidents::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(actual_incidents::NUMERIC, 1)::FLOAT AS actual_incidents,
            ROUND(abs_error_incidents::NUMERIC, 1)::FLOAT AS abs_error_incidents
        FROM grouped
        ORDER BY forecast_for_vn ASC;
    """

    def _build_live_fallback_query(has_agg: bool, has_fact: bool, is_all: bool) -> str:
        if has_agg and has_fact:
            actuals_cte = """
                agg_actuals AS (
                    SELECT
                        city_id,
                        (date_key::timestamp + make_interval(hours => hour_key)) AS slot_vn,
                        COALESCE(SUM(total_incidents), 0)::DOUBLE PRECISION AS actual_incidents
                    FROM agg_hourly_incident_summary
                    WHERE (date_key::timestamp + make_interval(hours => hour_key))
                          >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
                    GROUP BY city_id, date_key, hour_key
                ),
                fact_deduped AS (
                    SELECT
                        city_id,
                        DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                        incident_id
                    FROM fact_traffic_incidents
                    WHERE fetched_at_utc >= NOW() - make_interval(hours => %s)
                    GROUP BY 1, 2, 3
                ),
                fact_actuals AS (
                    SELECT
                        city_id,
                        slot_vn,
                        COUNT(*)::DOUBLE PRECISION AS actual_incidents
                    FROM fact_deduped
                    GROUP BY 1, 2
                ),
                actuals AS (
                    SELECT city_id, slot_vn, actual_incidents FROM agg_actuals
                    UNION ALL
                    SELECT f.city_id, f.slot_vn, f.actual_incidents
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
                        COALESCE(SUM(total_incidents), 0)::DOUBLE PRECISION AS actual_incidents
                    FROM agg_hourly_incident_summary
                    WHERE (date_key::timestamp + make_interval(hours => hour_key))
                          >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
                    GROUP BY city_id, date_key, hour_key
                )
            """
        else:
            actuals_cte = """
                fact_deduped AS (
                    SELECT
                        city_id,
                        DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                        incident_id
                    FROM fact_traffic_incidents
                    WHERE fetched_at_utc >= NOW() - make_interval(hours => %s)
                    GROUP BY 1, 2, 3
                ),
                actuals AS (
                    SELECT
                        city_id,
                        slot_vn,
                        COUNT(*)::DOUBLE PRECISION AS actual_incidents
                    FROM fact_deduped
                    GROUP BY 1, 2
                )
            """

        if is_all:
            return f"""
                WITH {actuals_cte},
                per_city_slot AS (
                    SELECT DISTINCT ON (p.city_id, p.forecast_for_vn)
                        p.city_id,
                        p.forecast_for_vn,
                        p.predicted_incidents,
                        a.actual_incidents
                    FROM pred_traffic_forecast p
                    JOIN actuals a
                      ON a.city_id = p.city_id
                     AND a.slot_vn = DATE_TRUNC('hour', p.forecast_for_vn)
                    WHERE p.forecast_for_vn <= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '1 hour'
                      AND p.forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
                    ORDER BY p.city_id ASC, p.forecast_for_vn DESC, p.horizon_hours ASC
                ),
                grouped AS (
                    SELECT
                        forecast_for_vn,
                        SUM(predicted_incidents) AS predicted_incidents,
                        SUM(actual_incidents) AS actual_incidents,
                        ABS(SUM(predicted_incidents) - SUM(actual_incidents)) AS abs_error_incidents
                    FROM per_city_slot
                    GROUP BY forecast_for_vn
                    ORDER BY forecast_for_vn DESC
                    LIMIT 16
                )
                SELECT
                    TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
                    TO_CHAR(forecast_for_vn, 'DD/MM HH24:00') AS hour_label,
                    ROUND(predicted_incidents::NUMERIC, 1)::FLOAT AS predicted_incidents,
                    ROUND(actual_incidents::NUMERIC, 1)::FLOAT AS actual_incidents,
                    ROUND(abs_error_incidents::NUMERIC, 1)::FLOAT AS abs_error_incidents
                FROM grouped
                ORDER BY forecast_for_vn ASC;
            """

        return f"""
            WITH {actuals_cte},
            latest_eval AS (
                SELECT DISTINCT ON (p.forecast_for_vn)
                    p.forecast_for_vn,
                    p.predicted_incidents,
                    a.actual_incidents,
                    ABS(p.predicted_incidents - a.actual_incidents) AS abs_error_incidents
                FROM pred_traffic_forecast p
                JOIN actuals a
                  ON a.city_id = p.city_id
                 AND a.slot_vn = DATE_TRUNC('hour', p.forecast_for_vn)
                WHERE p.city_id = %s
                  AND p.forecast_for_vn <= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '1 hour'
                  AND p.forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
                ORDER BY p.forecast_for_vn DESC, p.horizon_hours ASC
                LIMIT 16
            )
            SELECT
                TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
                TO_CHAR(forecast_for_vn, 'DD/MM HH24:00') AS hour_label,
                ROUND(predicted_incidents::NUMERIC, 1)::FLOAT AS predicted_incidents,
                ROUND(actual_incidents::NUMERIC, 1)::FLOAT AS actual_incidents,
                ROUND(abs_error_incidents::NUMERIC, 1)::FLOAT AS abs_error_incidents
            FROM latest_eval
            ORDER BY forecast_for_vn ASC;
        """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT
                    to_regclass('public.pred_forecast_backtest') IS NOT NULL AS has_backtest,
                    to_regclass('public.pred_traffic_forecast') IS NOT NULL AS has_pred,
                    to_regclass('public.agg_hourly_incident_summary') IS NOT NULL AS has_agg,
                    to_regclass('public.fact_traffic_incidents') IS NOT NULL AS has_fact;
                """
            )
            tbls = cur.fetchone() or {}
            has_backtest = bool(tbls.get("has_backtest"))
            has_pred = bool(tbls.get("has_pred"))
            has_agg = bool(tbls.get("has_agg"))
            has_fact = bool(tbls.get("has_fact"))

            rows: List[Dict[str, Any]] = []
            if has_backtest:
                if normalized_id == "ALL":
                    cur.execute(all_query, (window_hours,))
                else:
                    cur.execute(single_query, (normalized_id, window_hours))
                rows = [dict(r) for r in cur.fetchall()]

            if not rows and has_pred and (has_agg or has_fact):
                is_all = normalized_id == "ALL"
                fb_query = _build_live_fallback_query(has_agg, has_fact, is_all)
                actual_params = (window_hours, window_hours) if (has_agg and has_fact) else (window_hours,)
                if is_all:
                    cur.execute(fb_query, (*actual_params, window_hours))
                else:
                    cur.execute(fb_query, (*actual_params, normalized_id, window_hours))
                rows = [dict(r) for r in cur.fetchall()]

            if not rows:
                return dict(empty_result)

            avg_err = round(sum(float(r["abs_error_incidents"]) for r in rows) / len(rows), 1)
            total_actual = sum(max(1.0, float(r["actual_incidents"])) for r in rows)
            total_abs_err = sum(float(r["abs_error_incidents"]) for r in rows)
            acc = round(max(0.0, min(99.0, (1.0 - (total_abs_err / total_actual)) * 100.0)), 1)
            return {
                "points": rows,
                "avg_error_incidents": avg_err,
                "accuracy_pct": acc,
                "sample_count": len(rows),
            }

    return dispatch_query(_run_query, _query)


def get_corridor_forecast(
    city_id: str,
    forecast_points: Optional[List[Dict[str, Any]]] = None,
    weather_row: Optional[Dict[str, Any]] = None,
    limit: int = 5,
) -> List[Dict[str, Any]]:
    """
    Predict Top N high-risk road corridors over the next +1h..+3h by combining
    7-day historical recurrence during the upcoming VN target hours with live
    delay severity and current/upcoming rain intensity.
    """
    normalized_id = str(city_id).strip().upper()
    top_n = max(1, min(10, int(limit)))

    vn_now = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    target_hours: List[int] = []
    hour_labels: Dict[int, str] = {}
    for pt in forecast_points or []:
        lbl = str(pt.get("hour_label") or "")
        if len(lbl) >= 2 and lbl[:2].isdigit():
            h = int(lbl[:2]) % 24
            if h not in target_hours:
                target_hours.append(h)
                hour_labels[h] = lbl
    if not target_hours:
        for step in (1, 2, 3):
            dt = vn_now + timedelta(hours=step)
            target_hours.append(dt.hour)
            hour_labels[dt.hour] = dt.strftime("%H:00")

    rain_now = float((weather_row or {}).get("rain_1h_mm") or 0.0)
    rain_3h = float((weather_row or {}).get("forecast_rain_3h_mm") or 0.0)
    rain_peak = max(rain_now, rain_3h)
    rain_mult = 1.25 if rain_peak >= 5.0 else (1.12 if rain_peak >= 1.0 else 1.0)

    history_query = """
        WITH recent AS (
            SELECT
                f.city_id,
                COALESCE(c.city_name, f.city_name, f.city_id) AS city_name,
                TRIM(COALESCE(NULLIF(f.road_from, ''), NULLIF(f.road_to, ''), 'Tuyến đường chưa rõ')) AS road_name,
                f.hour_key,
                f.date_key,
                MAX(COALESCE(f.delay_minutes, 0)) AS max_delay,
                MAX(COALESCE(f.length_km, 0)) AS max_length
            FROM fact_traffic_incidents f
            LEFT JOIN dim_city c ON c.city_id = f.city_id
            WHERE (%s = 'ALL' OR f.city_id = %s)
              AND f.fetched_at_utc >= NOW() - INTERVAL '7 days'
              AND f.hour_key = ANY(%s)
              AND COALESCE(NULLIF(TRIM(f.road_from), ''), NULLIF(TRIM(f.road_to), '')) IS NOT NULL
            GROUP BY 1, 2, 3, 4, 5
        ),
        live_latest AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY city_id
        ),
        live_roads AS (
            SELECT
                f.city_id,
                TRIM(COALESCE(NULLIF(f.road_from, ''), NULLIF(f.road_to, ''), 'Tuyến đường chưa rõ')) AS road_name,
                MAX(COALESCE(f.delay_minutes, 0)) AS live_delay
            FROM fact_traffic_incidents f
            JOIN live_latest l ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
            GROUP BY 1, 2
        ),
        agg AS (
            SELECT
                r.city_id,
                r.city_name,
                r.road_name,
                COUNT(*)::INT AS recurrence_count,
                ROUND(AVG(r.max_delay)::NUMERIC, 1)::FLOAT AS hist_avg_delay,
                ROUND(MAX(r.max_delay)::NUMERIC, 1)::FLOAT AS hist_max_delay,
                COALESCE(MAX(lr.live_delay), 0)::FLOAT AS current_delay_minutes,
                (ARRAY_AGG(r.hour_key ORDER BY r.max_delay DESC, r.date_key DESC))[1]::INT AS peak_hour_key
            FROM recent r
            LEFT JOIN live_roads lr ON lr.city_id = r.city_id AND lr.road_name = r.road_name
            GROUP BY r.city_id, r.city_name, r.road_name
        )
        SELECT
            city_id,
            city_name,
            road_name,
            recurrence_count,
            hist_avg_delay,
            hist_max_delay,
            current_delay_minutes,
            peak_hour_key
        FROM agg
        ORDER BY (recurrence_count * 2.0 + hist_avg_delay + current_delay_minutes * 0.7) DESC, hist_max_delay DESC
        LIMIT %s;
    """

    live_only_query = """
        WITH live_latest AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY city_id
        )
        SELECT
            f.city_id,
            COALESCE(c.city_name, f.city_name, f.city_id) AS city_name,
            TRIM(COALESCE(NULLIF(f.road_from, ''), NULLIF(f.road_to, ''), 'Tuyến đường chưa rõ')) AS road_name,
            1::INT AS recurrence_count,
            ROUND(COALESCE(f.delay_minutes, 0)::NUMERIC, 1)::FLOAT AS hist_avg_delay,
            ROUND(COALESCE(f.delay_minutes, 0)::NUMERIC, 1)::FLOAT AS hist_max_delay,
            ROUND(COALESCE(f.delay_minutes, 0)::NUMERIC, 1)::FLOAT AS current_delay_minutes,
            %s::INT AS peak_hour_key
        FROM fact_traffic_incidents f
        JOIN live_latest l ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
        LEFT JOIN dim_city c ON c.city_id = f.city_id
        WHERE COALESCE(NULLIF(TRIM(f.road_from), ''), NULLIF(TRIM(f.road_to), '')) IS NOT NULL
        ORDER BY f.delay_minutes DESC NULLS LAST, f.length_km DESC NULLS LAST
        LIMIT %s;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.fact_traffic_incidents') IS NOT NULL AS exists;")
            if not bool((cur.fetchone() or {}).get("exists")):
                return []
            cur.execute(
                history_query,
                (normalized_id, normalized_id, target_hours, normalized_id, normalized_id, top_n),
            )
            rows = [dict(r) for r in cur.fetchall()]
            if not rows:
                cur.execute(live_only_query, (normalized_id, normalized_id, target_hours[0], top_n))
                rows = [dict(r) for r in cur.fetchall()]

            results: List[Dict[str, Any]] = []
            for row in rows:
                cur_d = float(row.get("current_delay_minutes") or 0.0)
                hist_d = float(row.get("hist_avg_delay") or 0.0)
                base_d = (0.55 * hist_d + 0.45 * cur_d) if cur_d > 0 else hist_d
                pred_d = round(max(1.0, base_d * rain_mult), 1)
                peak_h = int(row.get("peak_hour_key") or target_hours[0]) % 24
                results.append({
                    "city_id": row.get("city_id"),
                    "city_name": row.get("city_name") or row.get("city_id"),
                    "road_name": row.get("road_name") or "Tuyến đường chưa rõ",
                    "current_delay_minutes": round(cur_d, 1),
                    "predicted_delay_minutes": pred_d,
                    "peak_hour_label": hour_labels.get(peak_h, f"{peak_h:02d}:00"),
                    "recurrence_count": int(row.get("recurrence_count") or 1),
                })
            return results

    return dispatch_query(_run_query, _query)
