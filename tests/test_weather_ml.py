import json
import math
import os
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pandas as pd

from collector import weather_collector
from ml import train_and_forecast
from web import on_demand


class WeatherCollectorTests(unittest.TestCase):
    def test_missing_openweather_api_key_exits_cleanly_returning_empty(self):
        with patch.dict(os.environ, {"OPENWEATHER_API_KEY": ""}, clear=False):
            records = weather_collector.run_weather_collector(skip_db=True)
        self.assertEqual(records, [])

    def test_direct_s3_upload_and_normalization_for_tier1(self):
        fake_client = MagicMock()
        put_calls = []

        def fake_request(url, params, limiter, max_retries=2):
            if "forecast" in url:
                return {
                    "list": [
                        {"main": {"temp": 25.0}, "weather": [{"main": "Rain"}], "rain": {"3h": 6.4}},
                        {"main": {"temp": 24.5}, "weather": [{"main": "Rain"}], "rain": {"3h": 2.0}},
                    ]
                }
            return {
                "main": {"temp": 27.5, "feels_like": 29.0, "humidity": 82, "pressure": 1009},
                "wind": {"speed": 4.2},
                "clouds": {"all": 75},
                "visibility": 6000,
                "rain": {"1h": 2.1},
                "weather": [{"main": "Rain", "description": "mưa vừa", "icon": "10d"}],
            }

        def record_put(client, bucket, key, data, content_type="application/octet-stream"):
            put_calls.append((bucket, key, json.loads(data.decode("utf-8")), content_type))

        with patch.dict(os.environ, {"OPENWEATHER_API_KEY": "dummy-owm-key"}, clear=False), \
                patch.object(weather_collector, "_request_with_retry", side_effect=fake_request), \
                patch("config.storage.get_s3_config", return_value={"bucket_bronze": "lakehouse-bronze"}), \
                patch("config.storage.get_s3_client", return_value=fake_client), \
                patch("config.storage.ensure_bucket_exists") as mock_ensure, \
                patch("config.storage.put_bytes", side_effect=record_put):
            records = weather_collector.run_weather_collector(
                tier1_only=True,
                direct_s3=True,
                skip_db=True,
            )

        self.assertEqual(len(records), 3)
        self.assertEqual({r["city_id"] for r in records}, {"HAN", "DAD", "SGN"})
        for rec in records:
            self.assertEqual(rec["temp_c"], 27.5)
            self.assertEqual(rec["rain_1h_mm"], 2.1)
            self.assertEqual(rec["forecast_rain_3h_mm"], 6.4)
            self.assertEqual(rec["forecast_temp_3h_c"], 25.0)
            self.assertEqual(rec["forecast_weather_main"], "Rain")

        mock_ensure.assert_called_once_with(fake_client, "lakehouse-bronze")
        self.assertEqual(len(put_calls), 1)
        bucket, key, raw_batch, content_type = put_calls[0]
        self.assertEqual(bucket, "lakehouse-bronze")
        self.assertEqual(content_type, "application/json")
        self.assertRegex(key, r"^openweather/\d{4}/\d{2}/\d{2}/weather_batch_\d{8}_\d{6}\.json$")
        self.assertEqual(len(raw_batch), 3)


class MLForecastTests(unittest.TestCase):
    def test_cold_start_baseline_applies_rain_multiplier_and_generates_3_horizons(self):
        baselines = {
            "HAN": {"lag_1h_incidents": 40.0, "lag_1h_delay": 4.0, "rolling_3h_incidents": 40.0}
        }
        dry_weather = {"HAN": {"forecast_rain_3h_mm": 0.0, "visibility_km": 10.0, "temp_c": 26.0, "humidity_pct": 70.0}}
        heavy_rain_weather = {"HAN": {"forecast_rain_3h_mm": 7.5, "visibility_km": 5.0, "temp_c": 24.0, "humidity_pct": 95.0}}
        fixed_utc = datetime(2026, 12, 20, 6, 30, tzinfo=timezone.utc)

        dry_fc = train_and_forecast.generate_forecasts(baselines, dry_weather, bundle=None, now_utc=fixed_utc)
        rain_fc = train_and_forecast.generate_forecasts(baselines, heavy_rain_weather, bundle=None, now_utc=fixed_utc)

        self.assertEqual([item["horizon_hours"] for item in rain_fc], [1, 2, 3])
        self.assertTrue(all(item["model_type"] == "baseline_weather_weighted" for item in rain_fc))
        self.assertGreater(rain_fc[0]["predicted_incidents"], dry_fc[0]["predicted_incidents"])
        self.assertIn("35%", rain_fc[0]["weather_impact_note"])
        self.assertIn("khô ráo", dry_fc[0]["weather_impact_note"])

    def test_ml_training_and_forecasting_with_60_rows(self):
        rows = []
        for idx in range(60):
            hour = idx % 24
            pg_dow = (idx // 24) % 7
            is_rush = 1.0 if (7 <= hour <= 9 or 17 <= hour <= 19) else 0.0
            rain = 6.0 if idx % 7 == 0 else 0.0
            base_inc = 35.0 + (45.0 * is_rush) + (18.0 if rain >= 5.0 else 0.0) + (idx % 5)
            rows.append({
                "hour_sin": math.sin(2.0 * math.pi * hour / 24.0),
                "hour_cos": math.cos(2.0 * math.pi * hour / 24.0),
                "day_of_week": float(pg_dow),
                "is_weekend": 1.0 if pg_dow in (0, 6) else 0.0,
                "is_rush_hour": is_rush,
                "lag_1h_incidents": base_inc - 3.0,
                "lag_1h_delay": 3.5 + (2.0 * is_rush),
                "rolling_3h_incidents": base_inc - 2.0,
                "rain_1h_mm": rain,
                "is_raining": 1.0 if rain > 0.1 else 0.0,
                "heavy_rain": 1.0 if rain >= 5.0 else 0.0,
                "visibility_km": 4.0 if rain >= 5.0 else 10.0,
                "temp_c": 26.0,
                "humidity_pct": 85.0 if rain > 0 else 68.0,
                "total_incidents": base_inc,
                "avg_delay_minutes": 3.2 + (2.5 * is_rush) + (1.2 if rain >= 5.0 else 0.0),
            })

        df = pd.DataFrame(rows)
        bundle = train_and_forecast.train_ml_bundle(df)

        self.assertEqual(bundle["model_type"], "HistGradientBoostingRegressor")
        self.assertEqual(bundle["training_rows"], 60)
        self.assertGreaterEqual(bundle["mae_incidents"], 0.0)
        self.assertGreaterEqual(bundle["rmse_incidents"], 0.0)
        self.assertGreaterEqual(bundle["mae_delay"], 0.0)

        forecasts = train_and_forecast.generate_forecasts(
            {"HAN": {"lag_1h_incidents": 65.0, "lag_1h_delay": 5.2, "rolling_3h_incidents": 60.0}},
            {"HAN": {"forecast_rain_3h_mm": 2.0, "visibility_km": 8.0, "temp_c": 25.0, "humidity_pct": 88.0}},
            bundle=bundle,
            now_utc=datetime(2026, 12, 20, 9, 15, tzinfo=timezone.utc),
        )
        self.assertEqual(len(forecasts), 3)
        self.assertTrue(all(f["model_type"] == "HistGradientBoostingRegressor" for f in forecasts))
        self.assertIn("15%", forecasts[0]["weather_impact_note"])
        self.assertIn(forecasts[0]["risk_level"], {"Thấp", "Trung bình", "Cao", "Rất cao"})


class OnDemandWeatherCacheTests(unittest.TestCase):
    def setUp(self):
        on_demand._weather_last_checked_utc.clear()
        on_demand._cities_cache = None

    def test_ensure_weather_fresh_skips_all_unknown_and_missing_key(self):
        self.assertEqual(on_demand.ensure_weather_fresh("all")["reason"], "all_mode")
        self.assertEqual(on_demand.ensure_weather_fresh("XYZ")["reason"], "unknown_city")
        with patch.dict(os.environ, {"OPENWEATHER_API_KEY": ""}, clear=False):
            res = on_demand.ensure_weather_fresh("HAN")
        self.assertEqual(res["action"], "skip")
        self.assertEqual(res["reason"], "missing_api_key")

    def test_ensure_weather_fresh_hits_db_and_memory_cache(self):
        recent = datetime.now(timezone.utc) - timedelta(minutes=10)
        with patch.dict(os.environ, {"OPENWEATHER_API_KEY": "dummy-owm-key", "WEATHER_CACHE_TTL_MINUTES": "30"}, clear=False), \
                patch.object(on_demand, "_get_latest_weather_snapshot_utc", return_value=recent), \
                patch.object(on_demand, "_fetch_openweather") as mock_fetch:
            first = on_demand.ensure_weather_fresh("HPH")
            second = on_demand.ensure_weather_fresh("HPH")

        self.assertEqual(first, {"action": "cache_hit", "source": "db", "city_id": "HPH"})
        self.assertEqual(second, {"action": "cache_hit", "source": "memory", "city_id": "HPH"})
        mock_fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
