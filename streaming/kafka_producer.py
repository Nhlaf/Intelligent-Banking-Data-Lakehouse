from __future__ import annotations

import json
import time
from datetime import datetime, timezone

from kafka import KafkaProducer


def produce_demo_transaction(
    bootstrap_servers: str = "127.0.0.1:9092",
    topic: str = "banking.transactions",
) -> dict:
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        key_serializer=lambda value: value.encode("utf-8"),
    )
    event_id = f"TX-{int(time.time_ns())}"
    payload = {
        "event_id": event_id,
        "operation": "INSERT",
        "transaction_id": event_id,
        "account_id": "A000000001",
        "channel_id": "H001",
        "event_ts": datetime.now(timezone.utc).isoformat(),
        "direction": "credit",
        "transaction_type": "deposit",
        "amount_cents": 250000,
        "fee_cents": 0,
        "status": "posted",
        "currency": "ZAR",
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    producer.send(topic, key=event_id, value=payload).get(timeout=10)
    producer.flush()
    producer.close()
    return payload
