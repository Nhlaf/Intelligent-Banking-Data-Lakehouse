from __future__ import annotations

import random
from datetime import date, datetime, timedelta, timezone

TRANSACTION_TYPES = ["deposit", "withdrawal", "payment", "transfer", "fee"]
STATUSES = ["posted", "pending", "reversed"]


def generate_transactions(
    count: int,
    account_count: int,
    channel_count: int,
    seed: int,
    as_of: date,
) -> tuple[list[dict], list[dict]]:
    rng = random.Random(seed)
    rows = []
    start = datetime.combine(as_of - timedelta(days=365), datetime.min.time(), tzinfo=timezone.utc)
    for index in range(1, count + 1):
        account_id = f"A{rng.randint(1, account_count):09d}"
        channel_id = f"H{rng.randint(1, channel_count):03d}"
        kind = TRANSACTION_TYPES[rng.randrange(len(TRANSACTION_TYPES))]
        status = "posted" if rng.random() < 0.88 else ("pending" if rng.random() < 0.7 else "reversed")
        event = start + timedelta(minutes=rng.randint(0, 525599))
        direction = "credit" if kind in {"deposit", "transfer"} and rng.random() < 0.45 else "debit"
        amount = rng.randint(100, 250000)
        fee = rng.randint(0, 500) if kind in {"payment", "transfer", "fee"} else 0
        rows.append(
            {
                "transaction_id": f"T{index:010d}",
                "account_id": account_id,
                "channel_id": channel_id,
                "event_ts": event.isoformat().replace("+00:00", "Z"),
                "direction": direction,
                "transaction_type": kind,
                "amount_cents": amount,
                "fee_cents": fee,
                "status": status,
                "currency": "ZAR",
                "updated_at": f"{as_of.isoformat()}T00:00:00Z",
            }
        )
    return rows, []
