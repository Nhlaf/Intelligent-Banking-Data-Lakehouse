from __future__ import annotations

import csv
import hashlib
import json
from datetime import date
from pathlib import Path

from .accounts import generate_accounts
from .customers import generate_customers
from .loans import generate_loans
from .transactions import generate_transactions

PROFILES = {
    "small": {"customers": 100, "accounts": 150, "transactions": 5000, "loans": 50, "branches": 10, "channels": 6},
    "scale": {"customers": 10000, "accounts": 15000, "transactions": 1000000, "loans": 5000, "branches": 100, "channels": 6},
}


def write_csv(path: Path, rows: list[dict]) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        if not rows:
            handle.write("")
            return hashlib.sha256(b"").hexdigest()
        writer = csv.DictWriter(
            handle,
            fieldnames=list(rows[0].keys()),
            extrasaction="ignore",
        )
        writer.writeheader()
        writer.writerows(rows)
    return hashlib.sha256(path.read_bytes()).hexdigest()


def generate_dataset(
    data_root: Path,
    profile: str = "small",
    seed: int = 2026,
    as_of: date = date(2026, 12, 9),
    quality_demo: bool = False,
) -> dict:
    if profile not in PROFILES:
        raise ValueError(f"Unknown data profile: {profile}")
    counts = PROFILES[profile]
    output = data_root / "raw"
    output.mkdir(parents=True, exist_ok=True)

    customers = generate_customers(counts["customers"], seed, as_of)
    branches = [
        {"branch_id": f"B{i:04d}", "branch_name": f"Synthetic Branch {i}", "region": ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Limpopo"][i % 5]}
        for i in range(1, counts["branches"] + 1)
    ]
    channels = [
        {"channel_id": f"H{i:03d}", "channel_name": name}
        for i, name in enumerate(["ATM", "branch", "mobile", "web", "POS", "EFT"], start=1)
    ]
    accounts = generate_accounts(counts["accounts"], counts["customers"], counts["branches"], as_of)
    transactions, _ = generate_transactions(
        counts["transactions"], counts["accounts"], counts["channels"], seed, as_of
    )
    loans = generate_loans(counts["loans"], counts["customers"], counts["branches"], as_of)

    invalid_expected = {"duplicate": 0, "missing_fk": 0, "negative_amount": 0, "invalid_currency_status": 0, "malformed_timestamp": 0}
    if quality_demo and transactions:
        template = transactions[0].copy()
        duplicates = template.copy()
        duplicates["_quality_type"] = "duplicate"
        transactions.append(duplicates)
        invalid_expected["duplicate"] = 1
        missing_fk = template.copy()
        missing_fk["transaction_id"] = "T9999999997"
        missing_fk["account_id"] = "A999999999"
        missing_fk["_quality_type"] = "missing_fk"
        transactions.append(missing_fk)
        invalid_expected["missing_fk"] = 1
        negative = template.copy()
        negative["transaction_id"] = "T9999999998"
        negative["amount_cents"] = -100
        negative["_quality_type"] = "negative_amount"
        transactions.append(negative)
        invalid_expected["negative_amount"] = 1
        invalid_enum = template.copy()
        invalid_enum["transaction_id"] = "T9999999996"
        invalid_enum["currency"] = "USD"
        invalid_enum["status"] = "unknown"
        invalid_enum["_quality_type"] = "invalid_currency_status"
        transactions.append(invalid_enum)
        invalid_expected["invalid_currency_status"] = 1
        malformed = template.copy()
        malformed["transaction_id"] = "T9999999995"
        malformed["event_ts"] = "not-a-timestamp"
        malformed["_quality_type"] = "malformed_timestamp"
        transactions.append(malformed)
        invalid_expected["malformed_timestamp"] = 1

    datasets = {
        "customers": customers,
        "branches": branches,
        "accounts": accounts,
        "channels": channels,
        "transactions": transactions,
        "loans": loans,
    }
    manifest = {
        "profile": profile,
        "seed": seed,
        "as_of": as_of.isoformat(),
        "quality_demo": quality_demo,
        "expected_rejected_counts": invalid_expected,
        "files": {},
    }
    for name, rows in datasets.items():
        checksum = write_csv(output / f"{name}.csv", rows)
        manifest["files"][name] = {"row_count": len(rows), "checksum": checksum}

    manifest_path = output / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest
