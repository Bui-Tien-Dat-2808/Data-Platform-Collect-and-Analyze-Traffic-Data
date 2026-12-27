import json
import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from collector.kafka_producer import publish_batch
from spark.jobs import kafka_to_bronze


class FakeMessage:
    def __init__(self, envelope, offset):
        self._value = json.dumps(envelope).encode("utf-8")
        self._offset = offset

    def value(self):
        return self._value

    def error(self):
        return None

    def topic(self):
        return "traffic.raw.tomtom"

    def partition(self):
        return 0

    def offset(self):
        return self._offset


class FakeS3Client:
    def __init__(self, fail_on_upload=False):
        self.objects = {}
        self.fail_on_upload = fail_on_upload

    def head_bucket(self, Bucket):
        return {}

    def put_object(self, Bucket, Key, Body, ContentType=None):
        if self.fail_on_upload:
            raise RuntimeError("upload failed")
        self.objects[Key] = Body


class FakeConsumer:
    def __init__(self, messages):
        self.messages = list(messages)
        self.committed_offsets = None
        self.closed = False

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, timeout):
        if self.messages:
            return self.messages.pop(0)
        return None

    def commit(self, offsets, asynchronous):
        self.committed_offsets = offsets
        return offsets

    def close(self):
        self.closed = True


class KafkaToBronzeTests(unittest.TestCase):
    def test_publisher_reports_delivery_failure(self):
        class Producer:
            def __init__(self, config):
                self.config = config

            def produce(self, topic, key, value, on_delivery):
                on_delivery(RuntimeError("broker unavailable"), None)

            def flush(self, timeout):
                return 0

        with patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "broker:9092"}):
            with patch("collector.kafka_producer.Producer", Producer):
                with self.assertRaisesRegex(RuntimeError, "delivery failed"):
                    publish_batch("traffic.raw.tomtom", "flow:batch", {"schema_version": 1})

    def test_drains_and_commits_after_bronze_persistence(self):
        ingested_at = datetime.now(timezone.utc).isoformat()
        envelopes = [
            {
                "schema_version": 1,
                "data_type": "traffic_incidents",
                "batch_id": "20261129_140000",
                "city_id": city_id,
                "payload": {
                    "metadata": {
                        "city_id": city_id,
                        "ingestion_timestamp_utc": ingested_at,
                    },
                    "incidents": [],
                },
            }
            for city_id in ("HAN", "SGN", "DAD")
        ]
        consumer = FakeConsumer([
            FakeMessage(envelope, offset)
            for offset, envelope in enumerate(envelopes)
        ])
        s3_client = FakeS3Client()

        with patch.dict(os.environ, {
            "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
            "KAFKA_TOPIC_TRAFFIC_RAW": "traffic.raw.tomtom",
            "S3_BUCKET_BRONZE": "lakehouse-bronze",
            "S3_ACCESS_KEY_ID": "test-key",
            "S3_SECRET_ACCESS_KEY": "test-secret",
            "STRICT_OBJECT_STORAGE": "true",
        }):
            with patch.object(kafka_to_bronze, "get_s3_client", return_value=s3_client):
                with patch.object(kafka_to_bronze, "Consumer", return_value=consumer):
                    objects = kafka_to_bronze.drain_topic(idle_timeout_seconds=0)

        self.assertEqual(len(objects), 3)
        self.assertEqual(len(s3_client.objects), 3)
        self.assertEqual(consumer.committed_offsets[0].offset, 3)
        self.assertTrue(consumer.closed)

    def test_does_not_commit_when_bronze_upload_fails(self):
        ingested_at = datetime.now(timezone.utc).isoformat()
        envelope = {
            "schema_version": 1,
            "data_type": "traffic_incidents",
            "batch_id": "20261129_140000",
            "city_id": "HAN",
            "payload": {
                "metadata": {
                    "city_id": "HAN",
                    "ingestion_timestamp_utc": ingested_at,
                },
                "incidents": [],
            },
        }
        consumer = FakeConsumer([FakeMessage(envelope, 0)])
        s3_client = FakeS3Client(fail_on_upload=True)

        with patch.dict(os.environ, {
            "KAFKA_BOOTSTRAP_SERVERS": "broker:9092",
            "KAFKA_TOPIC_TRAFFIC_RAW": "traffic.raw.tomtom",
            "S3_BUCKET_BRONZE": "lakehouse-bronze",
            "S3_ACCESS_KEY_ID": "test-key",
            "S3_SECRET_ACCESS_KEY": "test-secret",
            "STRICT_OBJECT_STORAGE": "true",
        }):
            with patch.object(kafka_to_bronze, "get_s3_client", return_value=s3_client):
                with patch.object(kafka_to_bronze, "Consumer", return_value=consumer):
                    with self.assertRaisesRegex(RuntimeError, "upload failed"):
                        kafka_to_bronze.drain_topic(idle_timeout_seconds=0)

        self.assertIsNone(consumer.committed_offsets)
        self.assertTrue(consumer.closed)


if __name__ == "__main__":
    unittest.main()
