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


def test_customer_cdc_events_are_deterministic() -> None:
    from banking_lakehouse.generation.cdc import generate_customer_cdc_events
    from banking_lakehouse.generation.customers import generate_customers

    customers = generate_customers(2, seed=2026, as_of=date(2026, 12, 9))

    first = generate_customer_cdc_events(customers, seed=2026)
    second = generate_customer_cdc_events(customers, seed=2026)

    assert first == second


def test_customer_cdc_events_have_valid_operations_and_sequences() -> None:
    from banking_lakehouse.generation.cdc import generate_customer_cdc_events
    from banking_lakehouse.generation.customers import generate_customers

    customers = generate_customers(2, seed=2026, as_of=date(2026, 12, 9))
    events = generate_customer_cdc_events(customers)

    assert [event["op"] for event in events] == ["INSERT", "UPDATE", "DELETE"]
    assert [event["sequence"] for event in events] == [1, 2, 3]
    assert len({event["change_id"] for event in events}) == 3
    assert all(event["business_key"] for event in events)


def test_customer_cdc_event_payloads_are_valid_json() -> None:
    from banking_lakehouse.generation.cdc import generate_customer_cdc_events
    from banking_lakehouse.generation.customers import generate_customers

    customers = generate_customers(2, seed=2026, as_of=date(2026, 12, 9))
    events = generate_customer_cdc_events(customers)

    payloads = [json.loads(event["payload"]) for event in events]

    assert payloads[0]["customer_id"] == events[0]["business_key"]
    assert payloads[1]["customer_id"] == events[1]["business_key"]
    assert payloads[2] == {}


def test_customer_cdc_generator_requires_two_customers() -> None:
    import pytest

    from banking_lakehouse.generation.cdc import generate_customer_cdc_events

    with pytest.raises(ValueError, match="At least two customers"):
        generate_customer_cdc_events([])
