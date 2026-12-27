from datetime import datetime
import os
import re
import unittest
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import psycopg2
from fastapi.testclient import TestClient

from web import database as web_database
from web import server


class WebApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(server.app)

    def test_health_liveness_returns_200_without_db_check(self):
        with patch.object(server, "check_db_health") as mock_db_health:
            response = self.client.get("/api/health")

        mock_db_health.assert_not_called()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "healthy",
                "service": "traffic-web-backend",
            },
        )

    def test_health_db_returns_200_when_db_connected(self):
        with patch.object(server, "check_db_health", return_value=True):
            response = self.client.get("/api/health/db")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "healthy",
                "service": "traffic-web-backend",
                "database": "connected",
            },
        )

    def test_health_db_returns_503_when_db_disconnected(self):
        with patch.object(server, "check_db_health", return_value=False):
            response = self.client.get("/api/health/db")

        self.assertEqual(response.status_code, 503)
        self.assertEqual(
            response.json(),
            {
                "status": "unhealthy",
                "service": "traffic-web-backend",
                "database": "disconnected",
            },
        )

    def test_map_config_present_and_missing(self):
        with patch.dict(
            os.environ,
            {"MAP4D_API_KEY": "test-public-map4d-key", "MAP4D_SDK_VERSION": "2.4"},
            clear=False,
        ):
            present = self.client.get("/api/map-config")

        self.assertEqual(present.status_code, 200)
        self.assertEqual(
            present.json(),
            {
                "status": "success",
                "api_key": "test-public-map4d-key",
                "version": "2.4",
            },
        )

        with patch.dict(os.environ, {"MAP4D_API_KEY": "", "MAP4D_SDK_VERSION": ""}, clear=False):
            missing = self.client.get("/api/map-config")

        self.assertEqual(missing.status_code, 200)
        self.assertEqual(
            missing.json(),
            {
                "status": "missing",
                "api_key": "",
                "version": "2.4",
            },
        )

    def test_cities_endpoint_returns_data(self):
        sample_cities = [
            {
                "city_id": "HAN",
                "city_name": "Hà Nội",
                "center_latitude": 21.0285,
                "center_longitude": 105.8542,
                "default_zoom": 12,
            }
        ]
        with patch.object(server, "get_monitored_cities", return_value=sample_cities):
            response = self.client.get("/api/cities")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"status": "success", "data": sample_cities})

    def test_incidents_endpoint_returns_data_and_uppercases_city_id(self):
        sample_incidents = [
            {
                "incident_id": "inc-1",
                "city_id": "HAN",
                "congestion_severity": "severe",
                "color_hex": "#EA2027",
                "fetched_at_vn": "2026-12-07 14:30:00",
            }
        ]
        with patch.object(server, "ensure_city_fresh") as mock_fresh, \
                patch.object(server, "get_live_city_incidents", return_value=sample_incidents) as mock_fn:
            response = self.client.get("/api/incidents?city_id=han")

        mock_fresh.assert_called_once_with("HAN")
        mock_fn.assert_called_once_with("HAN")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "success",
                "city_id": "HAN",
                "count": 1,
                "data": sample_incidents,
            },
        )

    def test_kpi_endpoint_returns_data(self):
        sample_kpi = {
            "total_incidents": 12,
            "total_congestion_length_km": 4.5,
            "avg_delay_minutes": 3.2,
            "max_delay_minutes": 11.0,
            "top_congested_corridor": "Nguyễn Trãi -> Ngã Tư Sở",
            "last_updated_time": "14:30:00 07/12/2026",
        }
        with patch.object(server, "ensure_city_fresh") as mock_fresh, \
                patch.object(server, "get_live_city_kpi", return_value=sample_kpi) as mock_fn:
            response = self.client.get("/api/kpi?city_id=sgn")

        mock_fresh.assert_called_once_with("SGN")
        mock_fn.assert_called_once_with("SGN")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"status": "success", "city_id": "SGN", "data": sample_kpi},
        )

    def test_distribution_endpoint_returns_data(self):
        sample_dist = [
            {"type_label": "Ùn tắc", "incident_count": 8, "sum_length_km": 3.1}
        ]
        with patch.object(server, "ensure_city_fresh") as mock_fresh, \
                patch.object(server, "get_incident_type_distribution", return_value=sample_dist) as mock_fn:
            response = self.client.get("/api/distribution?city_id=dad")

        mock_fresh.assert_called_once_with("DAD")
        mock_fn.assert_called_once_with("DAD")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"status": "success", "city_id": "DAD", "data": sample_dist},
        )

    def test_500_errors_mask_internal_exception_details(self):
        leaked_secret = "psycopg2 error: password=super_secret_internal_detail"
        endpoints = [
            ("/api/cities", "get_monitored_cities"),
            ("/api/dashboard?city_id=HAN", "get_live_city_kpi"),
            ("/api/incidents?city_id=HAN", "get_live_city_incidents"),
            ("/api/kpi?city_id=HAN", "get_live_city_kpi"),
            ("/api/distribution?city_id=HAN", "get_incident_type_distribution"),
            ("/api/trends?city_id=HAN&hours=24", "get_city_hourly_trends"),
            ("/api/weather-forecast?city_id=HAN", "get_city_weather"),
        ]
        for url, target_fn in endpoints:
            with self.subTest(url=url):
                with patch.object(server, "ensure_city_fresh"), \
                        patch.object(server, "ensure_weather_fresh"), \
                        patch.object(server, target_fn, side_effect=RuntimeError(leaked_secret)):
                    response = self.client.get(url)

                self.assertEqual(response.status_code, 500)
                self.assertEqual(response.json(), {"detail": "Internal server error"})
                self.assertNotIn("super_secret_internal_detail", response.text)

    def test_gzip_compression_enabled_for_large_incident_payload(self):
        large_incidents = [
            {
                "incident_id": f"inc-{i}",
                "city_id": "HAN",
                "road_from": f"Đường Nguyễn Trãi đoạn {i}",
                "road_to": "Ngã Tư Sở",
                "description": "Heavy congestion along arterial corridor " * 3,
                "congestion_severity": "severe",
                "color_hex": "#EA2027",
                "fetched_at_vn": "2026-12-07 14:30:00",
            }
            for i in range(25)
        ]
        with patch.object(server, "ensure_city_fresh"), \
                patch.object(server, "get_live_city_incidents", return_value=large_incidents):
            response = self.client.get(
                "/api/incidents?city_id=HAN",
                headers={"Accept-Encoding": "gzip"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers.get("content-encoding"), "gzip")
        self.assertEqual(response.json()["count"], 25)

    def test_dashboard_endpoint_returns_composite_payload_with_single_fresh_check(self):
        sample_kpi = {"total_incidents": 3}
        sample_incidents = [{"incident_id": "inc-1"}]
        sample_map_incidents = [{"incident_id": "inc-1"}, {"incident_id": "inc-2", "city_id": "SGN"}]
        sample_dist = [{"type_label": "Ùn tắc", "incident_count": 3}]

        with patch.object(server, "ensure_city_fresh") as mock_fresh, \
                patch.object(server, "get_live_city_kpi", return_value=sample_kpi) as mock_kpi, \
                patch.object(
                    server,
                    "get_live_city_incidents",
                    side_effect=[sample_incidents, sample_map_incidents],
                ) as mock_inc, \
                patch.object(server, "get_incident_type_distribution", return_value=sample_dist) as mock_dist:
            response = self.client.get("/api/dashboard?city_id=han")

        mock_fresh.assert_called_once_with("HAN")
        mock_kpi.assert_called_once_with("HAN")
        self.assertEqual([c.args for c in mock_inc.call_args_list], [("HAN",), ("ALL",)])
        mock_dist.assert_called_once_with("HAN")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "success",
                "city_id": "HAN",
                "data": {
                    "kpi": sample_kpi,
                    "incidents": sample_incidents,
                    "map_incidents": sample_map_incidents,
                    "distribution": sample_dist,
                },
            },
        )

    def test_city_endpoints_reject_invalid_city_id(self):
        for path in ("/api/dashboard", "/api/incidents", "/api/kpi", "/api/distribution", "/api/trends", "/api/weather-forecast"):
            for bad_id in ("A", "HAN;DROP"):
                with self.subTest(path=path, city_id=bad_id):
                    response = self.client.get(f"{path}?city_id={bad_id}")
                    self.assertEqual(response.status_code, 422)

    def test_weather_forecast_endpoint_returns_weather_and_ml_forecast(self):
        sample_weather = {
            "city_id": "HAN",
            "temp_c": 26.5,
            "feels_like_c": 27.0,
            "humidity_pct": 86,
            "pressure_hpa": 1012,
            "clouds_pct": 75,
            "wind_speed_ms": 2.1,
            "visibility_m": 10000,
            "rain_1h_mm": 0.0,
            "weather_main": "Clouds",
            "weather_desc": "mây rải rác",
            "forecast_rain_3h_mm": 1.2,
            "forecast_temp_3h_c": 25.0,
        }
        sample_forecast = {
            "points": [
                {
                    "forecast_for_vn": "2026-12-20 22:00",
                    "hour_label": "22:00",
                    "horizon_hours": 1,
                    "predicted_incidents": 85.0,
                    "predicted_avg_delay_minutes": 4.2,
                    "risk_level": "Cao",
                    "weather_impact_note": "Mưa nhẹ có thể làm tăng ùn tắc ~15%",
                    "model_type": "HistGradientBoostingRegressor",
                    "mae_incidents": 6.4,
                }
            ],
            "current": {"total_incidents": 78, "avg_delay_minutes": 3.9},
            "model_info": {
                "model_type": "HistGradientBoostingRegressor",
                "training_rows": 120,
                "mae_incidents": 6.4,
                "rmse_incidents": 8.1,
                "mae_delay": 0.9,
                "trained_at_vn": "2026-12-20 03:05",
            },
            "factors": [
                {"key": "rush_hour", "label": "Khung giờ cao điểm", "score": 85, "value_text": "18:00 (Cao điểm)", "level": "high"},
                {"key": "rain_now", "label": "Lượng mưa hiện tại", "score": 5, "value_text": "0.0 mm/h", "level": "low"},
                {"key": "rain_3h", "label": "Dự báo mưa 3h tới", "score": 45, "value_text": "1.2 mm/3h", "level": "medium"},
                {"key": "visibility", "label": "Tầm nhìn ngang", "score": 10, "value_text": "10.0 km", "level": "low"},
                {"key": "congestion_now", "label": "Mật độ ùn tắc hiện tại", "score": 74, "value_text": "78 điểm · 3.9 phút", "level": "high"},
            ],
            "model_type": "HistGradientBoostingRegressor",
            "mae_incidents": 6.4,
            "weather_impact_note": "Mưa nhẹ có thể làm tăng ùn tắc ~15%",
            "risk_level": "Cao",
        }
        sample_backtest = {
            "points": [{"hour_label": "17:00", "forecast_for_vn": "2026-12-20 17:00", "predicted_incidents": 80.0, "actual_incidents": 76.0}],
            "avg_error_incidents": 4.0,
            "accuracy_pct": 94.7,
            "sample_count": 1,
        }
        sample_corridors = [
            {
                "city_id": "HAN",
                "city_name": "Hà Nội",
                "road_name": "Đường Vành Đai 3",
                "current_delay_minutes": 14.0,
                "predicted_delay_minutes": 15.7,
                "peak_hour_label": "18:00",
                "recurrence_count": 5,
            }
        ]
        with patch.object(server, "ensure_weather_fresh") as mock_fresh, \
                patch.object(server, "get_city_weather", return_value=sample_weather) as mock_weather, \
                patch.object(server, "get_city_ml_forecast", return_value=sample_forecast) as mock_fc, \
                patch.object(server, "get_forecast_backtest_summary", return_value=sample_backtest) as mock_bt, \
                patch.object(server, "get_corridor_forecast", return_value=sample_corridors) as mock_corr:
            response = self.client.get("/api/weather-forecast?city_id=han")

        mock_fresh.assert_called_once_with("HAN")
        mock_weather.assert_called_once_with("HAN")
        mock_fc.assert_called_once_with("HAN")
        mock_bt.assert_called_once_with("HAN")
        mock_corr.assert_called_once_with("HAN", sample_forecast["points"], sample_weather)
        self.assertEqual(response.status_code, 200)
        body = response.json()
        self.assertEqual(
            body,
            {
                "status": "success",
                "city_id": "HAN",
                "data": {
                    "weather": sample_weather,
                    "forecast": sample_forecast,
                    "backtest": sample_backtest,
                    "corridor_forecasts": sample_corridors,
                },
            },
        )
        self.assertEqual(body["data"]["weather"]["pressure_hpa"], 1012)
        self.assertEqual(body["data"]["weather"]["clouds_pct"], 75)
        self.assertEqual(body["data"]["forecast"]["current"]["total_incidents"], 78)
        self.assertEqual(body["data"]["forecast"]["model_info"]["training_rows"], 120)
        self.assertEqual(len(body["data"]["forecast"]["factors"]), 5)

    def test_trends_endpoint_returns_hourly_and_city_comparison(self):
        sample_hourly = [
            {
                "date_key": "2026-12-15",
                "hour_key": 11,
                "hour_label": "11:00",
                "total_incidents": 42,
                "avg_delay_minutes": 4.5,
                "total_length_km": 18.2,
            }
        ]
        sample_comparison = [
            {
                "city_id": "HAN",
                "city_name": "Hà Nội",
                "tier": 1,
                "total_incidents": 222,
                "avg_delay_minutes": 4.1,
                "total_length_km": 152.8,
                "last_updated_short": "12:15 15/12",
            }
        ]
        sample_severity = [
            {"severity": "severe", "label": "Ùn tắc", "color_hex": "#EA2027", "count": 100}
        ]
        sample_top_roads = [
            {"road_from": "Nguyễn Trãi", "road_to": "Ngã Tư Sở", "delay_minutes": 18.5, "length_km": 2.4}
        ]
        sample_lifecycle = {
            "total_unique_incidents": 180,
            "active_incidents": 60,
            "cleared_incidents": 120,
            "avg_clear_minutes": 24.5,
            "max_duration_minutes": 95.0,
        }
        sample_weather_corr = {
            "buckets": [
                {"key": "dry", "label": "Khô ráo", "hours_count": 100, "avg_incidents": 40.0, "avg_delay_minutes": 4.0},
                {"key": "light_rain", "label": "Mưa nhẹ", "hours_count": 20, "avg_incidents": 48.0, "avg_delay_minutes": 4.8},
                {"key": "heavy_rain", "label": "Mưa lớn", "hours_count": 5, "avg_incidents": 62.0, "avg_delay_minutes": 6.2},
            ],
            "rain_incident_lift_pct": 27.0,
            "rain_delay_lift_pct": 27.0,
            "total_observed_hours": 125,
        }
        with patch.object(server, "get_city_hourly_trends", return_value=sample_hourly) as mock_hourly, \
                patch.object(server, "get_multi_city_comparison", return_value=sample_comparison) as mock_cmp, \
                patch.object(server, "get_severity_breakdown", return_value=sample_severity) as mock_sev, \
                patch.object(server, "get_top_congested_roads", return_value=sample_top_roads) as mock_roads, \
                patch.object(server, "get_incident_lifecycle_summary", return_value=sample_lifecycle) as mock_lifecycle, \
                patch.object(server, "get_weather_traffic_correlation", return_value=sample_weather_corr) as mock_wcorr:
            response = self.client.get("/api/trends?city_id=han&hours=24")

        mock_hourly.assert_called_once_with("HAN", hours=24)
        mock_cmp.assert_called_once_with()
        mock_sev.assert_called_once_with("HAN")
        mock_roads.assert_called_once_with("HAN", limit=5)
        mock_lifecycle.assert_called_once_with("HAN", hours=24)
        mock_wcorr.assert_called_once_with("HAN", hours=168)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "success",
                "city_id": "HAN",
                "hours": 24,
                "data": {
                    "hourly": sample_hourly,
                    "city_comparison": sample_comparison,
                    "severity_breakdown": sample_severity,
                    "top_roads": sample_top_roads,
                    "lifecycle": sample_lifecycle,
                    "weather_correlation": sample_weather_corr,
                },
            },
        )

    def test_trends_endpoint_rejects_out_of_range_hours(self):
        for bad_hours in (2, 500):
            with self.subTest(hours=bad_hours):
                response = self.client.get(f"/api/trends?city_id=HAN&hours={bad_hours}")
                self.assertEqual(response.status_code, 422)

    def test_dashboard_and_trends_support_all_nationwide_mode(self):
        sample_kpi = {"total_incidents": 612}
        sample_incidents = [{"incident_id": "inc-1", "city_id": "HAN", "city_name": "Hà Nội"}]
        sample_dist = [{"type_label": "Ùn tắc", "incident_count": 612}]
        sample_hourly = [{"date_key": "2026-12-15", "hour_key": 17, "hour_label": "17:00", "total_incidents": 300}]
        sample_cmp = [{"city_id": "SGN", "city_name": "TP. Hồ Chí Minh", "total_incidents": 335}]
        sample_sev = [{"severity": "severe", "count": 200}]
        sample_roads = [{"road_from": "Vành đai 3", "delay_minutes": 25.0}]
        sample_lifecycle = {"total_unique_incidents": 500, "active_incidents": 220, "cleared_incidents": 280, "avg_clear_minutes": 21.0}

        with patch.object(server, "ensure_city_fresh") as mock_fresh, \
                patch.object(server, "get_live_city_kpi", return_value=sample_kpi) as mock_kpi, \
                patch.object(server, "get_live_city_incidents", return_value=sample_incidents) as mock_inc, \
                patch.object(server, "get_incident_type_distribution", return_value=sample_dist) as mock_dist:
            dash_resp = self.client.get("/api/dashboard?city_id=all")

        mock_fresh.assert_called_once_with("ALL")
        mock_kpi.assert_called_once_with("ALL")
        mock_inc.assert_called_once_with("ALL")
        mock_dist.assert_called_once_with("ALL")
        self.assertEqual(dash_resp.status_code, 200)
        self.assertEqual(dash_resp.json()["city_id"], "ALL")
        self.assertEqual(dash_resp.json()["data"]["map_incidents"], sample_incidents)

        sample_wcorr = {"buckets": [], "rain_incident_lift_pct": None, "rain_delay_lift_pct": None, "total_observed_hours": 0}
        with patch.object(server, "get_city_hourly_trends", return_value=sample_hourly) as mock_hourly, \
                patch.object(server, "get_multi_city_comparison", return_value=sample_cmp), \
                patch.object(server, "get_severity_breakdown", return_value=sample_sev) as mock_sev, \
                patch.object(server, "get_top_congested_roads", return_value=sample_roads) as mock_roads, \
                patch.object(server, "get_incident_lifecycle_summary", return_value=sample_lifecycle) as mock_lifecycle, \
                patch.object(server, "get_weather_traffic_correlation", return_value=sample_wcorr) as mock_wcorr:
            trends_resp = self.client.get("/api/trends?city_id=ALL&hours=168")

        mock_hourly.assert_called_once_with("ALL", hours=168)
        mock_sev.assert_called_once_with("ALL")
        mock_roads.assert_called_once_with("ALL", limit=5)
        mock_lifecycle.assert_called_once_with("ALL", hours=168)
        mock_wcorr.assert_called_once_with("ALL", hours=168)
        self.assertEqual(trends_resp.status_code, 200)
        self.assertEqual(trends_resp.json()["city_id"], "ALL")
        self.assertEqual(trends_resp.json()["data"]["severity_breakdown"], sample_sev)
        self.assertEqual(trends_resp.json()["data"]["top_roads"], sample_roads)
        self.assertEqual(trends_resp.json()["data"]["lifecycle"], sample_lifecycle)
        self.assertEqual(trends_resp.json()["data"]["weather_correlation"], sample_wcorr)

    def test_index_html_streamlined_ui_and_v10_assets(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        csp = response.headers.get("content-security-policy", "")
        self.assertIn("default-src 'self'", csp)
        self.assertIn("https://api.map4d.vn", csp)
        html = response.text
        self.assertIn("/static/styles.css?v=10.0", html)
        self.assertIn("/static/app.js?v=10.0", html)
        for select_id in ("citySelect", "analyticsCitySelect", "forecastCitySelect"):
            self.assertRegex(
                html,
                rf'<select id="{select_id}"[^>]*>\s*<option value="ALL" selected>',
            )
        for expected_id in (
            "tabForecast",
            "forecastView",
            "mlForecastChart",
            "mlImpactChart",
            "forecastCardsGrid",
            "forecastWeatherBar",
            "corridorForecastList",
            "mlBacktestChart",
            "mapWeatherChip",
            "citySwitchToast",
            "lifecycleSummaryBar",
            "lcMttc",
            "btnRange24h",
            "btnRange7d",
            "weatherCorrelationChart",
            "severityChart",
            "topRoadsChart",
            "btnAnalyticsAll",
            "tabAnalytics",
        ):
            self.assertIn(expected_id, html)
        for removed_id in ('id="mlForecastBanner"', 'id="btnToggleFlow"', 'id="dataStatus"', 'id="refreshTimer"', 'id="btnRefresh"', 'id="kpiTime"'):
            self.assertNotIn(removed_id, html)
        for removed_name in ("mlForecastBanner", "forecastCityName", "btnForecastAll", "forecastModelBadge", "forecastOverallRisk"):
            self.assertNotIn(removed_name, html)

    def test_static_app_js_removes_flow_tile_overlay(self):
        response = self.client.get("/static/app.js")
        self.assertEqual(response.status_code, 200)
        self.assertNotIn("traffic-tiles", response.text)
        self.assertNotIn("createFlowTileOverlay", response.text)

    def test_static_v90_css_and_es_modules_served(self):
        for asset in ("/static/styles.css", "/static/js/constants.js"):
            response = self.client.get(asset)
            self.assertEqual(response.status_code, 200, f"Expected 200 for {asset}")

    def test_security_headers_attached_to_responses(self):
        response = self.client.get("/api/health")
        self.assertEqual(response.headers.get("x-content-type-options"), "nosniff")
        self.assertEqual(response.headers.get("x-frame-options"), "SAMEORIGIN")
        self.assertEqual(
            response.headers.get("referrer-policy"),
            "strict-origin-when-cross-origin",
        )
        self.assertIn("default-src 'self'", response.headers.get("content-security-policy", ""))


class WebDatabaseRetryTests(unittest.TestCase):
    def test_run_query_retries_once_on_operational_error_and_closes_stale_conn(self):
        stale_conn = MagicMock()
        fresh_conn = MagicMock()
        attempts = {"count": 0}

        def flaky_query(conn):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise psycopg2.OperationalError("SSL connection closed unexpectedly")
            return ["ok"]

        with patch.object(web_database, "get_db_connection", side_effect=[stale_conn, fresh_conn]), \
                patch.object(web_database, "release_db_connection") as mock_release:
            result = web_database._run_query(flaky_query)

        self.assertEqual(result, ["ok"])
        self.assertEqual(attempts["count"], 2)
        stale_conn.rollback.assert_called_once()
        fresh_conn.rollback.assert_not_called()
        self.assertEqual(
            mock_release.call_args_list,
            [
                ((stale_conn,), {"close": True}),
                ((fresh_conn,), {"close": False}),
            ],
        )

    def test_live_fallback_forecast_produces_non_flat_midday_horizons(self):
        vn_1049 = datetime(2026, 12, 21, 10, 49, tzinfo=ZoneInfo("Asia/Ho_Chi_Minh"))
        points = web_database._build_live_fallback_forecast_points(
            normalized_id="HAN",
            current_inc=181,
            current_delay=4.8,
            weather_row={"rain_1h_mm": 0.0, "forecast_rain_3h_mm": 0.0, "visibility_m": 10000},
            vn_now=vn_1049,
        )
        self.assertEqual([p["horizon_hours"] for p in points], [1, 2, 3])
        self.assertEqual([p["hour_label"] for p in points], ["11:00", "12:00", "13:00"])
        incidents = [p["predicted_incidents"] for p in points]
        self.assertEqual(len(set(incidents)), 3)
        self.assertGreater(incidents[0], incidents[1])
        self.assertGreater(incidents[1], incidents[2])


if __name__ == "__main__":
    unittest.main()
