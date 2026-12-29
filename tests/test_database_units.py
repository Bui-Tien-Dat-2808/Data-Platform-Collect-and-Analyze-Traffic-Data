import os
import sys
import unittest
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

from fastapi import HTTPException

from web import database as web_database
from web import server as web_server

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")


class DatabaseUnitTests(unittest.TestCase):
    def setUp(self):
        web_database.clear_nationwide_incidents_cache()

    def tearDown(self):
        web_database.clear_nationwide_incidents_cache()

    def test_hourly_diurnal_profile_covers_24_hours_and_is_non_flat_midday(self):
        profile = web_database.HOURLY_DIURNAL_PROFILE
        self.assertEqual(set(profile.keys()), set(range(24)))
        for hour, factor in profile.items():
            self.assertGreater(factor, 0.0, f"hour {hour} factor must be positive")
        midday_values = [profile[10], profile[11], profile[12], profile[13]]
        self.assertEqual(len(set(midday_values)), 4)

    def test_classify_forecast_risk_single_city_and_all_thresholds(self):
        self.assertEqual(web_database._classify_forecast_risk(10.0, 2.0, is_all=False), "Thấp")
        self.assertEqual(web_database._classify_forecast_risk(15.0, 2.0, is_all=False), "Trung bình")
        self.assertEqual(web_database._classify_forecast_risk(50.0, 2.0, is_all=False), "Cao")
        self.assertEqual(web_database._classify_forecast_risk(120.0, 2.0, is_all=False), "Rất cao")
        self.assertEqual(web_database._classify_forecast_risk(5.0, 8.0, is_all=False), "Rất cao")

        self.assertEqual(web_database._classify_forecast_risk(70.0, 2.0, is_all=True), "Thấp")
        self.assertEqual(web_database._classify_forecast_risk(80.0, 2.0, is_all=True), "Trung bình")
        self.assertEqual(web_database._classify_forecast_risk(220.0, 2.0, is_all=True), "Cao")
        self.assertEqual(web_database._classify_forecast_risk(400.0, 2.0, is_all=True), "Rất cao")

    def test_build_ml_impact_factors_for_rush_rain_visibility_and_missing_weather(self):
        rush_vn = datetime(2026, 12, 21, 7, 15, tzinfo=VN_TZ)
        heavy_weather = {
            "rain_1h_mm": 6.5,
            "forecast_rain_3h_mm": 8.0,
            "visibility_m": 1500,
        }
        rush_factors = web_database._build_ml_impact_factors(
            current_inc=110,
            current_delay=5.0,
            weather_row=heavy_weather,
            vn_now=rush_vn,
            is_all=False,
        )
        by_key = {item["key"]: item for item in rush_factors}
        self.assertEqual(len(rush_factors), 5)
        self.assertEqual(by_key["rush_hour"]["level"], "high")
        self.assertEqual(by_key["rain_now"]["level"], "high")
        self.assertEqual(by_key["rain_3h"]["level"], "high")
        self.assertEqual(by_key["visibility"]["level"], "high")
        self.assertEqual(by_key["congestion_now"]["level"], "high")

        offpeak_vn = datetime(2026, 12, 21, 2, 0, tzinfo=VN_TZ)
        clear_factors = web_database._build_ml_impact_factors(
            current_inc=5,
            current_delay=1.0,
            weather_row={"rain_1h_mm": 0.0, "forecast_rain_3h_mm": 0.0, "visibility_m": 10000},
            vn_now=offpeak_vn,
            is_all=False,
        )
        clear_by_key = {item["key"]: item for item in clear_factors}
        self.assertEqual(clear_by_key["rush_hour"]["level"], "low")
        self.assertEqual(clear_by_key["rain_now"]["level"], "low")
        self.assertEqual(clear_by_key["visibility"]["level"], "low")
        self.assertEqual(clear_by_key["congestion_now"]["level"], "low")

        no_weather_factors = web_database._build_ml_impact_factors(
            current_inc=10,
            current_delay=2.0,
            weather_row=None,
            vn_now=offpeak_vn,
            is_all=True,
        )
        no_w_by_key = {item["key"]: item for item in no_weather_factors}
        self.assertEqual(no_w_by_key["rain_now"]["value_text"], "Chưa có dữ liệu")
        self.assertEqual(no_w_by_key["visibility"]["score"], 0)

    def test_clear_nationwide_incidents_cache_forces_fresh_db_query(self):
        incidents_mod = sys.modules[web_database.get_live_city_incidents.__module__]
        sample_rows = [{"city_id": "HAN", "incident_id": "INC-1", "delay_minutes": 4.0}]
        calls = {"count": 0}

        def fake_run_query(fn):
            calls["count"] += 1
            return list(sample_rows)

        with patch.object(incidents_mod, "_run_query", side_effect=fake_run_query):
            first = web_database.get_live_city_incidents("ALL")
            second = web_database.get_live_city_incidents("ALL")
            self.assertEqual(calls["count"], 1)
            self.assertEqual(first, second)

            web_database.clear_nationwide_incidents_cache()
            third = web_database.get_live_city_incidents("ALL")
            self.assertEqual(calls["count"], 2)
            self.assertEqual(third, sample_rows)

    def test_weather_correlation_and_backtest_gracefully_handle_missing_tables(self):
        analytics_mod = sys.modules[web_database.get_weather_traffic_correlation.__module__]
        forecast_mod = sys.modules[web_database.get_forecast_backtest_summary.__module__]

        fake_cur = MagicMock()
        fake_cur.fetchone.return_value = {"exists": False}
        fake_conn = MagicMock()
        fake_conn.cursor.return_value.__enter__.return_value = fake_cur

        with patch.object(analytics_mod, "_run_query", side_effect=lambda fn: fn(fake_conn)):
            corr = web_database.get_weather_traffic_correlation("HAN", hours=168)
        self.assertEqual(corr["total_observed_hours"], 0)
        self.assertEqual(len(corr["buckets"]), 3)
        self.assertIsNone(corr["rain_delay_lift_pct"])

        with patch.object(forecast_mod, "_run_query", side_effect=lambda fn: fn(fake_conn)):
            bt = web_database.get_forecast_backtest_summary("HAN")
            corridors = web_database.get_corridor_forecast("HAN")
        self.assertEqual(bt["sample_count"], 0)
        self.assertEqual(corridors, [])

    def test_backtest_summary_defaults_to_7d_and_falls_back_when_table_missing(self):
        forecast_mod = sys.modules[web_database.get_forecast_backtest_summary.__module__]
        fake_cur = MagicMock()
        fake_cur.fetchone.return_value = {
            "has_backtest": False,
            "has_pred": True,
            "has_agg": True,
            "has_fact": True,
        }
        fake_cur.fetchall.return_value = [
            {
                "forecast_for_vn": "2026-12-27 06:00",
                "hour_label": "27/12 06:00",
                "predicted_incidents": 80.0,
                "actual_incidents": 70.0,
                "abs_error_incidents": 10.0,
            },
            {
                "forecast_for_vn": "2026-12-27 09:00",
                "hour_label": "27/12 09:00",
                "predicted_incidents": 160.0,
                "actual_incidents": 150.0,
                "abs_error_incidents": 10.0,
            },
        ]
        fake_conn = MagicMock()
        fake_conn.cursor.return_value.__enter__.return_value = fake_cur

        with patch.object(forecast_mod, "_run_query", side_effect=lambda fn: fn(fake_conn)):
            bt = web_database.get_forecast_backtest_summary("HAN")

        self.assertEqual(bt["sample_count"], 2)
        self.assertEqual(bt["avg_error_incidents"], 10.0)
        self.assertGreater(bt["accuracy_pct"], 80.0)
        # Verify default 168-hour window was passed to fallback query
        last_params = fake_cur.execute.call_args_list[-1].args[1]
        self.assertIn(168, last_params)

    def test_cloud_pipeline_runs_dbt_tests_after_dbt_run(self):
        from scripts import run_cloud_pipeline as cloud_mod

        with patch.object(cloud_mod, "_run_step") as mock_step, \
                patch.object(cloud_mod, "_record_maintenance_completed") as mock_rec:
            cloud_mod.run_cloud_pipeline(mode="incidents", skip_dbt=False, skip_dbt_tests=False, dry_run=True)

        cmds = [c.args[0] for c in mock_step.call_args_list]
        self.assertTrue(any("run" in cmd and "dbt" in " ".join(cmd) for cmd in cmds))
        self.assertTrue(any("test" in cmd and "dbt" in " ".join(cmd) for cmd in cmds))
        mock_rec.assert_not_called()


class ServerRateLimitTests(unittest.TestCase):
    def setUp(self):
        with web_server._rate_lock:
            web_server._rate_buckets.clear()

    def tearDown(self):
        with web_server._rate_lock:
            web_server._rate_buckets.clear()

    def test_enforce_rate_limit_allows_up_to_limit_blocks_excess_and_exempts_local(self):
        remote_req = SimpleNamespace(
            headers={"x-forwarded-for": "203.0.113.42"},
            client=SimpleNamespace(host="10.0.0.5"),
        )
        local_req = SimpleNamespace(
            headers={},
            client=SimpleNamespace(host="127.0.0.1"),
        )

        with patch.dict(os.environ, {"API_RATE_LIMIT_PER_MIN": "3"}, clear=False):
            for _ in range(3):
                web_server._enforce_rate_limit(remote_req)

            with self.assertRaises(HTTPException) as ctx:
                web_server._enforce_rate_limit(remote_req)
            self.assertEqual(ctx.exception.status_code, 429)

            for _ in range(5):
                web_server._enforce_rate_limit(local_req)


if __name__ == "__main__":
    unittest.main()
