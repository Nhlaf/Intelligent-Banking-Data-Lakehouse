from __future__ import annotations

from datetime import date, timedelta


def generate_loans(count: int, customer_count: int, branch_count: int, as_of: date) -> list[dict]:
    loan_types = ["personal", "home", "vehicle", "business"]
    statuses = ["current", "arrears", "paid_off"]
    rows = []
    for index in range(1, count + 1):
        issued = as_of - timedelta(days=365 + ((index * 47) % 1800))
        maturity = issued + timedelta(days=365 * (3 + index % 8))
        principal = 1000000 + (index * 137777) % 20_000_000
        outstanding = principal * (50 + index % 50) // 100
        if maturity < as_of:
            status = "paid_off"
        else:
            status = statuses[index % len(statuses)]
        rows.append(
            {
                "loan_id": f"L{index:08d}",
                "customer_id": f"C{((index - 1) % customer_count) + 1:08d}",
                "branch_id": f"B{((index - 1) % branch_count) + 1:04d}",
                "loan_type": loan_types[index % len(loan_types)],
                "principal_cents": principal,
                "outstanding_cents": outstanding,
                "annual_rate_bps": 800 + (index * 37) % 1800,
                "issued_date": issued.isoformat(),
                "maturity_date": maturity.isoformat(),
                "status": status,
                "updated_at": f"{as_of.isoformat()}T00:00:00Z",
            }
        )
    return rows
