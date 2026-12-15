import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pandas as pd
from spark.jobs import bronze_to_silver, bronze_to_silver_incidents


class FakePaginator:
    def __init__(self, objects):
        self.objects = objects

    def paginate(self, Bucket, Prefix=""):
        contents = [
            {"Key": object_name}
            for object_name in self.objects
            if object_name.startswith(Prefix)
        ]
        return [{"Contents": contents}]


class FakeIncidentS3:
    def __init__(self, objects):
        self.objects = objects

    def get_paginator(self, operation_name):
        assert operation_name == "list_objects_v2"
        return FakePaginator(self.objects)


class MinioBatchReadTests(unittest.TestCase):
    def test_incident_reader_selects_latest_complete_city_batch(self):
        all_cities = json.loads(bronze_to_silver_incidents.LOCAL_CITIES_CONFIG.read_text(encoding="utf-8"))
        tier1_cities = [city for city in all_cities if int(city.get("tier", 1)) == 1]
        today = datetime.now(timezone.utc).date()
        older_batch = (datetime.now(timezone.utc) - timedelta(minutes=5)).strftime("%Y%m%d_%H%M%S")
        latest_batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        object_names = [
            f"tomtom/incidents/city={city['city_id']}/{today:%Y/%m/%d}/incidents_{city['city_id']}_{batch}.json"
            for city in tier1_cities
            for batch in (older_batch, latest_batch)
        ]
        client = FakeIncidentS3(object_names)
        read_objects = []

        with patch.object(bronze_to_silver_incidents, "get_s3_client", return_value=client):
            with patch.object(
                bronze_to_silver_incidents,
                "read_minio_json",
                side_effect=lambda name: read_objects.append(name) or {"incidents": []},
            ):
                payloads = bronze_to_silver_incidents.read_latest_minio_batch()

        self.assertEqual(set(payloads), {city["city_id"] for city in tier1_cities})
        self.assertEqual(len(read_objects), len(tier1_cities))
        self.assertTrue(all(latest_batch in name for name in read_objects))

    def test_incident_reader_selects_latest_per_city_when_one_city_missing(self):
        all_cities = json.loads(bronze_to_silver_incidents.LOCAL_CITIES_CONFIG.read_text(encoding="utf-8"))
        tier1_cities = [city for city in all_cities if int(city.get("tier", 1)) == 1]
        today = datetime.now(timezone.utc).date()
        older_batch = (datetime.now(timezone.utc) - timedelta(minutes=5)).strftime("%Y%m%d_%H%M%S")
        latest_batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        available_cities = tier1_cities[:-1]
        object_names = [
            f"tomtom/incidents/city={city['city_id']}/{today:%Y/%m/%d}/incidents_{city['city_id']}_{batch}.json"
            for city in available_cities
            for batch in (older_batch, latest_batch)
        ]
        read_objects = []

        with patch.object(
            bronze_to_silver_incidents,
            "get_s3_client",
            return_value=FakeIncidentS3(object_names),
        ):
            with patch.object(
                bronze_to_silver_incidents,
                "read_minio_json",
                side_effect=lambda name: read_objects.append(name) or {"incidents": []},
            ):
                payloads = bronze_to_silver_incidents.read_latest_minio_batch()

        self.assertEqual(set(payloads), {city["city_id"] for city in available_cities})
        self.assertEqual(len(read_objects), len(available_cities))
        self.assertTrue(all(latest_batch in name for name in read_objects))

    def test_incident_reader_raises_when_zero_cities_have_batches(self):
        with patch.object(
            bronze_to_silver_incidents,
            "get_s3_client",
            return_value=FakeIncidentS3([]),
        ):
            with self.assertRaisesRegex(FileNotFoundError, "No S3 incident batches found"):
                bronze_to_silver_incidents.read_latest_minio_batch()

    def test_flow_reader_downloads_latest_object(self):
        batch = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        today = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        object_name = f"tomtom/flow/{today}/traffic_raw_{batch}.json"

        class Body:
            def __init__(self):
                self.closed = False

            def read(self):
                return b"[]"

            def close(self):
                self.closed = True

        class FlowS3:
            def __init__(self):
                self.body = Body()
                self.requested_object = None

            def get_paginator(self, operation_name):
                assert operation_name == "list_objects_v2"
                return FakePaginator([object_name])

            def get_object(self, Bucket, Key):
                self.requested_object = Key
                return {"Body": self.body}

        client = FlowS3()
        with patch.object(bronze_to_silver, "get_s3_client", return_value=client):
            payload = bronze_to_silver.read_latest_minio_flow_batch()

        self.assertEqual(payload, [])
        self.assertEqual(client.requested_object, object_name)
        self.assertTrue(client.body.closed)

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
