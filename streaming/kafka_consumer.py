from __future__ import annotations

import json
from pathlib import Path

from kafka import KafkaConsumer


def consume_once(
    output: Path,
    bootstrap_servers: str = "127.0.0.1:9092",
    topic: str = "banking.transactions",
) -> dict:
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    records = []
    for message in consumer:
        records.append(message.value)
        if len(records) >= 100:
            break
    consumer.close()
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(records, indent=2), encoding="utf-8")
    return {"topic": topic, "consumed": len(records), "output": str(output)}
