import os
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from web import server


class WebApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.client = TestClient(server.app)

    def test_health_returns_200_when_db_connected(self):
        with patch.object(server, "check_db_health", return_value=True):
            response = self.client.get("/api/health")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {
                "status": "healthy",
                "service": "traffic-web-backend",
                "database": "connected",
            },
        )

    def test_health_returns_503_when_db_disconnected(self):
        with patch.object(server, "check_db_health", return_value=False):
            response = self.client.get("/api/health")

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
            ("/api/incidents?city_id=HAN", "get_live_city_incidents"),
            ("/api/kpi?city_id=HAN", "get_live_city_kpi"),
            ("/api/distribution?city_id=HAN", "get_incident_type_distribution"),
        ]
        for url, target_fn in endpoints:
            with self.subTest(url=url):
                with patch.object(server, "ensure_city_fresh"), \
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


if __name__ == "__main__":
    unittest.main()
