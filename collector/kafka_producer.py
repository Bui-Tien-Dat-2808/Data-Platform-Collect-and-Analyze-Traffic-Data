import json
import os

from confluent_kafka import Producer


def publish_batch(topic: str, message_key: str, payload: dict) -> None:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    if not bootstrap_servers:
        raise ValueError("KAFKA_BOOTSTRAP_SERVERS must be configured.")

    delivery_errors = []

    def on_delivery(error, _message):
        if error is not None:
            delivery_errors.append(error)

    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "gzip",
        "message.max.bytes": 10485760,
    })
    producer.produce(
        topic,
        key=message_key.encode("utf-8"),
        value=json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        on_delivery=on_delivery,
    )
    pending = producer.flush(timeout=30)
    if pending:
        raise TimeoutError(f"Kafka did not acknowledge {pending} message(s) within 30 seconds.")
    if delivery_errors:
        raise RuntimeError(f"Kafka message delivery failed: {delivery_errors[0]}")
