import csv
import json
from datetime import date

from banking_lakehouse.generation.generate import generate_dataset


def test_small_generation_is_deterministic(tmp_path) -> None:
    first = generate_dataset(tmp_path / "first", "small", seed=2026, as_of=date(2026, 12, 9))
    second = generate_dataset(tmp_path / "second", "small", seed=2026, as_of=date(2026, 12, 9))
    assert first["files"] == second["files"]
    assert sum(row["row_count"] for row in first["files"].values()) == 5316


def test_generated_foreign_keys_are_valid(tmp_path) -> None:
    root = tmp_path / "data"
    generate_dataset(root, "small", quality_demo=False)
    raw = root / "raw"

    def read(name: str) -> list[dict]:
        with (raw / f"{name}.csv").open(newline="", encoding="utf-8") as handle:
            return list(csv.DictReader(handle))

    customers = {row["customer_id"] for row in read("customers")}
    branches = {row["branch_id"] for row in read("branches")}
    accounts = {row["account_id"] for row in read("accounts")}
    channels = {row["channel_id"] for row in read("channels")}
    account_rows = read("accounts")
    assert all(row["customer_id"] in customers for row in account_rows)
    assert all(row["branch_id"] in branches for row in account_rows)
    assert all(row["account_id"] in accounts for row in read("transactions"))
    assert all(row["channel_id"] in channels for row in read("transactions"))
    assert all(row["customer_id"] in customers for row in read("loans"))


def test_quality_demo_records_are_separated_and_manifested(tmp_path) -> None:
    root = tmp_path / "data"
    manifest = generate_dataset(root, "small", quality_demo=True)
    assert manifest["quality_demo"] is True
    assert all(count == 1 for count in manifest["expected_rejected_counts"].values())
    persisted = json.loads((root / "raw" / "manifest.json").read_text(encoding="utf-8"))
    assert persisted["files"]["transactions"]["row_count"] == 5005
