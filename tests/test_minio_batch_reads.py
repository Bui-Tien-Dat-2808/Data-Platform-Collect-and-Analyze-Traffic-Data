import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
from spark.jobs import bronze_to_silver, bronze_to_silver_incidents


class FakeIncidentMinio:
    def __init__(self, objects):
        self.objects = objects

    def list_objects(self, bucket, prefix, recursive):
        return [
            SimpleNamespace(object_name=object_name)
            for object_name in self.objects
            if object_name.startswith(prefix)
        ]


class MinioBatchReadTests(unittest.TestCase):
    def test_incident_reader_selects_latest_complete_city_batch(self):
        cities = [
            city
            for city in json.loads(bronze_to_silver_incidents.LOCAL_CITIES_CONFIG.read_text(encoding="utf-8"))
            if int(city.get("tier", 1)) == 1
        ]
        today = datetime.now(timezone.utc).date()
        older_batch = (datetime.now(timezone.utc) - timedelta(minutes=5)).strftime("%Y%m%d_%H%M%S")
        latest_batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        object_names = [
            f"tomtom/incidents/city={city['city_id']}/{today:%Y/%m/%d}/incidents_{city['city_id']}_{batch}.json"
            for city in cities
            for batch in (older_batch, latest_batch)
        ]
        client = FakeIncidentMinio(object_names)
        read_objects = []

        with patch.object(bronze_to_silver_incidents, "get_minio_client", return_value=client):
            with patch.object(
                bronze_to_silver_incidents,
                "read_minio_json",
                side_effect=lambda name: read_objects.append(name) or {"incidents": []},
            ):
                payloads = bronze_to_silver_incidents.read_latest_minio_batch()

        self.assertEqual(set(payloads), {city["city_id"] for city in cities})
        self.assertEqual(len(read_objects), len(cities))
        self.assertTrue(all(latest_batch in name for name in read_objects))

    def test_incident_reader_rejects_incomplete_latest_batch(self):
        cities = [
            city
            for city in json.loads(bronze_to_silver_incidents.LOCAL_CITIES_CONFIG.read_text(encoding="utf-8"))
            if int(city.get("tier", 1)) == 1
        ]
        today = datetime.now(timezone.utc).date()
        batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        object_names = [
            f"tomtom/incidents/city={city['city_id']}/{today:%Y/%m/%d}/incidents_{city['city_id']}_{batch}.json"
            for city in cities[:-1]
        ]

        with patch.object(
            bronze_to_silver_incidents,
            "get_minio_client",
            return_value=FakeIncidentMinio(object_names),
        ):
            with self.assertRaisesRegex(FileNotFoundError, "missing cities"):
                bronze_to_silver_incidents.read_latest_minio_batch()

    def test_flow_reader_downloads_latest_object(self):
        batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        today = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        object_name = f"tomtom/flow/{today}/traffic_raw_{batch}.json"

        class Response:
            def read(self):
                return b"[]"

            def close(self):
                self.closed = True

            def release_conn(self):
                self.released = True

        class FlowMinio:
            def list_objects(self, bucket, prefix, recursive):
                if object_name.startswith(prefix):
                    return [SimpleNamespace(object_name=object_name)]
                return []

            def get_object(self, bucket, name):
                self.requested_object = name
                return Response()

        client = FlowMinio()
        with patch.object(bronze_to_silver, "get_minio_client", return_value=client):
            payload = bronze_to_silver.read_latest_minio_flow_batch()

        self.assertEqual(payload, [])
        self.assertEqual(client.requested_object, object_name)

    def test_flow_transform_writes_parquet_from_minio_payload(self):
        batch = [{
            "metadata": {
                "status": "SUCCESS",
                "ingestion_timestamp_utc": "2026-11-29T14:00:00+00:00",
                "corridor_id": "CR_TEST",
                "corridor_name": "Test Corridor",
                "district": "Test",
                "point_id": "P_TEST",
                "point_name": "Test Point",
                "request_latitude": 21.0,
                "request_longitude": 105.0,
            },
            "payload": {
                "flowSegmentData": {
                    "currentSpeed": 30,
                    "freeFlowSpeed": 50,
                    "confidence": 0.9,
                    "currentTravelTime": 90,
                    "freeFlowTravelTime": 60,
                    "frc": "FRC2",
                    "roadClosure": False,
                }
            },
        }]

        with tempfile.TemporaryDirectory() as output_dir:
            with patch.object(bronze_to_silver, "upload_silver_to_minio"):
                bronze_to_silver.process_bronze_to_silver(
                    output_parquet_dir=output_dir,
                    input_data=batch,
                )
            frame = pd.read_parquet(output_dir)

        self.assertEqual(frame.iloc[0]["point_id"], "P_TEST")
        self.assertEqual(frame.iloc[0]["current_speed_kmh"], 30)


if __name__ == "__main__":
    unittest.main()
