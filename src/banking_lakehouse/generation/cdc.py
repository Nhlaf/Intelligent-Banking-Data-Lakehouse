from __future__ import annotations

import json
from datetime import date, datetime, time, timezone


def generate_customer_cdc_events(
    customers: list[dict],
    seed: int = 2026,
    as_of: date = date(2026, 12, 17),
) -> list[dict]:
    """Generate deterministic INSERT, UPDATE and DELETE customer events."""
    if len(customers) < 2:
        raise ValueError("At least two customers are required to generate CDC events")

    first_customer = customers[0].copy()
    second_customer = customers[1].copy()

    updated_customer = first_customer.copy()
    updated_customer["segment"] = (
        "Premium" if first_customer.get("segment") != "Premium" else "SME"
    )
    updated_customer["updated_at"] = as_of.isoformat() + "T00:00:00Z"

    new_customer = first_customer.copy()
    new_customer["customer_id"] = f"C_CDC_{seed:06d}"
    new_customer["synthetic_name"] = "Synthetic CDC Customer"
    new_customer["segment"] = "Retail"
    new_customer["created_at"] = as_of.isoformat() + "T00:00:00Z"
    new_customer["updated_at"] = as_of.isoformat() + "T00:00:00Z"

    events = [
        {
            "change_id": f"CDC-{seed}-001",
            "op": "INSERT",
            "business_key": new_customer["customer_id"],
            "sequence": 1,
            "event_ts": datetime.combine(
                as_of, time(9, 0), tzinfo=timezone.utc
            ).isoformat(),
            "payload": json.dumps(new_customer, sort_keys=True),
        },
        {
            "change_id": f"CDC-{seed}-002",
            "op": "UPDATE",
            "business_key": updated_customer["customer_id"],
            "sequence": 2,
            "event_ts": datetime.combine(
                as_of, time(10, 0), tzinfo=timezone.utc
            ).isoformat(),
            "payload": json.dumps(updated_customer, sort_keys=True),
        },
        {
            "change_id": f"CDC-{seed}-003",
            "op": "DELETE",
            "business_key": second_customer["customer_id"],
            "sequence": 3,
            "event_ts": datetime.combine(
                as_of, time(11, 0), tzinfo=timezone.utc
            ).isoformat(),
            "payload": json.dumps({}, sort_keys=True),
        },
    ]

    return events
