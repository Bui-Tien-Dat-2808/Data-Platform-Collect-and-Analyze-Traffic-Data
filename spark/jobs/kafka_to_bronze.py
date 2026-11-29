"""Drain TomTom batches from Kafka into the Bronze object store."""

import json
import logging
import os
import re
import time
from datetime import datetime, timezone
from io import BytesIO
from urllib.parse import urlparse

from confluent_kafka import Consumer, KafkaError, TopicPartition
from dotenv import load_dotenv
from minio import Minio


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] KafkaToBronze: %(message)s"
)
logger = logging.getLogger("KafkaToBronze")

load_dotenv()


def get_minio_client():
    endpoint_raw = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    if "://" in endpoint_raw:
        parsed_endpoint = urlparse(endpoint_raw)
        endpoint = parsed_endpoint.netloc
        secure = parsed_endpoint.scheme == "https"
    else:
        endpoint = endpoint_raw
        secure = False

    access_key = os.getenv("MINIO_ACCESS_KEY")
    secret_key = os.getenv("MINIO_SECRET_KEY")
    if not access_key or not secret_key:
        raise ValueError("MINIO_ACCESS_KEY and MINIO_SECRET_KEY must be configured.")

    return Minio(
        endpoint,
        access_key=access_key,
        secret_key=secret_key,
        secure=secure,
    )


def timestamp_from_value(value):
    if not isinstance(value, str):
        raise ValueError("Batch ingestion timestamp must be a string.")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError(f"Batch ingestion timestamp must include a timezone: {value}")
    return parsed.astimezone(timezone.utc)


def object_name_for_batch(envelope):
    data_type = envelope.get("data_type")
    batch_id = envelope.get("batch_id")

    if data_type == "traffic_incidents":
        city_id = envelope.get("city_id")
        payload = envelope.get("payload")
        if not isinstance(city_id, str) or not re.fullmatch(r"[A-Z0-9]+", city_id):
            raise ValueError("Incident Kafka message has an invalid city_id.")
        metadata = payload.get("metadata") if isinstance(payload, dict) else None
        if not isinstance(metadata, dict) or metadata.get("city_id") != city_id:
            raise ValueError("Incident Kafka message payload does not match city_id.")
        batch_time = timestamp_from_value(metadata.get("ingestion_timestamp_utc"))
        path = f"tomtom/incidents/city={city_id}"
        filename = f"incidents_{city_id}_{batch_time.strftime('%Y%m%d_%H%M%S')}.json"

    elif data_type == "traffic_flow":
        payload = envelope.get("payload")
        if not isinstance(payload, list):
            raise ValueError("Flow Kafka message payload must be a list.")
        if payload:
            first_record = payload[0]
            metadata = first_record.get("metadata") if isinstance(first_record, dict) else None
            timestamp = metadata.get("ingestion_timestamp_utc") if isinstance(metadata, dict) else None
            batch_time = timestamp_from_value(timestamp)
        elif isinstance(batch_id, str) and re.fullmatch(r"\d{8}_\d{6}", batch_id):
            batch_time = datetime.strptime(batch_id, "%Y%m%d_%H%M%S").replace(tzinfo=timezone.utc)
        else:
            raise ValueError("Empty Flow batch must have a valid UTC batch_id.")
        path = "tomtom/flow"
        filename = f"traffic_raw_{batch_time.strftime('%Y%m%d_%H%M%S')}.json"

    else:
        raise ValueError(f"Unsupported Kafka data_type: {data_type!r}")

    return f"{path}/{batch_time.strftime('%Y/%m/%d')}/{filename}", envelope["payload"]


def persist_message(client, bucket, message):
    envelope = json.loads(message.value().decode("utf-8"))
    if envelope.get("schema_version") != 1:
        raise ValueError(f"Unsupported Kafka schema version: {envelope.get('schema_version')!r}")

    object_name, payload = object_name_for_batch(envelope)
    encoded = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    client.put_object(
        bucket,
        object_name,
        BytesIO(encoded),
        length=len(encoded),
        content_type="application/json",
    )
    logger.info("Persisted Kafka message to s3://%s/%s", bucket, object_name)
    return object_name


def drain_topic(idle_timeout_seconds=10):
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    topic = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw.tomtom")
    if not bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS must be configured.")

    bucket = os.getenv("MINIO_BUCKET_BRONZE", "lakehouse-bronze")
    client = get_minio_client()
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)

    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": "traffic-bronze-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "fetch.max.bytes": 10485760,
        "max.partition.fetch.bytes": 10485760,
    })
    persisted_objects = []
    latest_messages = {}
    last_message_at = time.monotonic()

    try:
        consumer.subscribe([topic])
        while True:
            message = consumer.poll(1.0)
            if message is None:
                if time.monotonic() - last_message_at >= idle_timeout_seconds:
                    if persisted_objects:
                        break
                    raise RuntimeError(f"No Kafka messages were available on topic {topic}.")
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consumer error: {message.error()}")

            object_name = persist_message(client, bucket, message)
            persisted_objects.append(object_name)
            latest_messages[(message.topic(), message.partition())] = message
            last_message_at = time.monotonic()

        if not persisted_objects:
            raise RuntimeError(f"No Kafka messages were available on topic {topic}.")

        offsets = [
            TopicPartition(topic_name, partition, message.offset() + 1)
            for (topic_name, partition), message in latest_messages.items()
        ]
        committed_offsets = consumer.commit(offsets=offsets, asynchronous=False)
        commit_errors = [item.error for item in committed_offsets if item.error is not None]
        if commit_errors:
            raise RuntimeError(f"Kafka offset commit failed: {commit_errors[0]}")

        logger.info("Persisted %s message(s) and committed offsets.", len(persisted_objects))
        return persisted_objects
    finally:
        consumer.close()


if __name__ == "__main__":
    drain_topic()
