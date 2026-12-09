from __future__ import annotations

from datetime import date

ACCOUNT_TYPES = ["current", "savings", "credit", "fixed_deposit"]


def generate_accounts(count: int, customer_count: int, branch_count: int, as_of: date) -> list[dict]:
    rows = []
    for index in range(1, count + 1):
        opened = date(2019, 1, 1).replace(
            month=((index * 5) % 12) + 1,
            day=((index * 13) % 27) + 1,
        )
        rows.append(
            {
                "account_id": f"A{index:09d}",
                "customer_id": f"C{((index - 1) % customer_count) + 1:08d}",
                "branch_id": f"B{((index - 1) % branch_count) + 1:04d}",
                "account_type": ACCOUNT_TYPES[index % len(ACCOUNT_TYPES)],
                "status": "active" if index % 25 else "closed",
                "opened_at": f"{opened.isoformat()}T09:00:00Z",
                "opening_balance_cents": 100000 + (index * 7319) % 5_000_000,
                "updated_at": f"{as_of.isoformat()}T00:00:00Z",
            }
        )
    return rows
