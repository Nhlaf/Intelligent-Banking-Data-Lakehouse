
from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from pathlib import Path

from banking_lakehouse.data_engineering import CDC_SCHEMA, apply_cdc
from banking_lakehouse.generation.cdc import generate_customer_cdc_events
from banking_lakehouse.generation.customers import generate_customers
from banking_lakehouse.spark import create_spark_session


def convert_event_timestamps(events: list[dict]) -> list[dict]:
    """Convert ISO timestamp strings to Python datetime objects for Spark."""
    return [
        {
            **event,
            "event_ts": datetime.fromisoformat(
                event["event_ts"].replace("Z", "+00:00")
            ),
        }
        for event in events
    ]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run a synthetic customer CDC demonstration"
    )
    parser.add_argument("--data-root", type=Path, default=Path("data"))
    parser.add_argument("--seed", type=int, default=2026)
    parser.add_argument("--as-of", default="2026-12-17")
    parser.add_argument("--customer-count", type=int, default=100)
    args = parser.parse_args()

    if args.customer_count < 2:
        parser.error("--customer-count must be at least 2")

    as_of = date.fromisoformat(args.as_of)

    customers = generate_customers(
        args.customer_count,
        seed=args.seed,
        as_of=as_of,
    )

    events = generate_customer_cdc_events(
        customers,
        seed=args.seed,
        as_of=as_of,
    )

    target_path = args.data_root / "cdc" / "customers"
    target_path.parent.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session("customer-cdc-demo")

    try:
        spark_events = convert_event_timestamps(events)

        changes = spark.createDataFrame(
            spark_events,
            schema=CDC_SCHEMA,
        )

        print("\n--- Applying generated CDC events ---")

        first_result = apply_cdc(
            spark,
            target_path,
            changes,
            business_key="customer_id",
        )

        print(json.dumps(first_result, indent=2))

        print("\n--- Applying an older event ---")

        stale_event = [
            {
                "change_id": f"CDC-{args.seed}-STALE",
                "op": "UPDATE",
                "business_key": customers[0]["customer_id"],
                "sequence": 1,
                "event_ts": datetime.fromisoformat(
                    events[0]["event_ts"].replace("Z", "+00:00")
                ),
                "payload": json.dumps(
                    customers[0],
                    sort_keys=True,
                ),
            }
        ]

        stale_changes = spark.createDataFrame(
            stale_event,
            schema=CDC_SCHEMA,
        )

        stale_result = apply_cdc(
            spark,
            target_path,
            stale_changes,
            business_key="customer_id",
        )

        print(json.dumps(stale_result, indent=2))

        print("\n--- Replaying the original CDC events ---")

        replay_result = apply_cdc(
            spark,
            target_path,
            changes,
            business_key="customer_id",
        )

        print(json.dumps(replay_result, indent=2))

        print("\n--- Final CDC table ---")

        final_table = (
            spark.read.format("delta")
            .load(str(target_path.resolve()))
        )

        final_table.select(
            "customer_id",
            "_cdc_sequence",
            "_cdc_op",
            "_cdc_is_deleted",
        ).orderBy("customer_id").show(truncate=False)

        print(f"\nCDC Delta table: {target_path.resolve()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
