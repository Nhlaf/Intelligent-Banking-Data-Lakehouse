from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from banking_lakehouse.modelling.dimensions import build_dimensions
from banking_lakehouse.spark import create_spark_session


def write_delta(spark, path: Path, rows: list[tuple], schema: str) -> None:
    path.mkdir(parents=True, exist_ok=True)
    spark.createDataFrame(rows, schema=schema).write.format("delta").mode("overwrite").save(
        str(path.resolve())
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run an isolated customer SCD2 and Delta time-travel demonstration"
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        default=Path("demo_output/scd2_time_travel"),
        help="Isolated output directory; defaults outside the project datasets",
    )
    args = parser.parse_args()

    if args.data_root.resolve().is_relative_to(Path("data").resolve()):
        parser.error("--data-root must not be inside the project data directory")

    data_root = args.data_root
    silver = data_root / "silver"
    gold = data_root / "gold"
    silver.mkdir(parents=True, exist_ok=True)
    gold.mkdir(parents=True, exist_ok=True)

    spark = create_spark_session("scd2-time-travel-demo")
    try:
        write_delta(
            spark,
            silver / "customers",
            [
                (
                    "C00000001",
                    "Synthetic SCD2 Customer",
                    "Gauteng",
                    "Retail",
                    "active",
                    datetime(2026, 12, 9),
                    datetime(2026, 12, 9),
                )
            ],
            "customer_id string, synthetic_name string, region string, segment string, "
            "status string, created_at timestamp, updated_at timestamp",
        )
        write_delta(
            spark,
            silver / "accounts",
            [("A000000001", "C00000001", "B0001")],
            "account_id string, customer_id string, branch_id string",
        )
        write_delta(
            spark,
            silver / "branches",
            [("B0001", "Synthetic Branch", "Gauteng")],
            "branch_id string, branch_name string, region string",
        )
        write_delta(
            spark,
            silver / "channels",
            [("H001", "ATM")],
            "channel_id string, channel_name string",
        )

        build_dimensions(spark, data_root)
        customer_path = gold / "dim_customer"
        initial_version = (
            DeltaTable.forPath(spark, str(customer_path.resolve()))
            .history()
            .select("version")
            .orderBy(F.col("version").desc())
            .first()["version"]
        )

        customer_silver = spark.read.format("delta").load(
            str((silver / "customers").resolve())
        )
        changed = customer_silver.withColumn("segment", F.lit("Premium")).withColumn(
            "updated_at", F.lit("2026-12-10T00:00:00Z").cast("timestamp")
        )
        changed.write.format("delta").mode("overwrite").save(
            str((silver / "customers").resolve())
        )
        build_dimensions(spark, data_root)

        rows = (
            spark.read.format("delta")
            .load(str(customer_path.resolve()))
            .select(
                "customer_id",
                "segment",
                "valid_from",
                "valid_to",
                "is_current",
            )
            .orderBy("is_current", "valid_from")
            .collect()
        )
        snapshot = (
            spark.read.format("delta")
            .option("versionAsOf", initial_version)
            .load(str(customer_path.resolve()))
            .select("customer_id", "segment", "valid_from", "valid_to", "is_current")
            .collect()
        )

        def serialize_row(row) -> dict:
            return {
                key: value.isoformat() if hasattr(value, "isoformat") else value
                for key, value in row.asDict().items()
            }

        print(
            json.dumps(
                {
                    "data_root": str(data_root.resolve()),
                    "initial_delta_version": initial_version,
                    "current_dimension": [serialize_row(row) for row in rows],
                    "time_travel_snapshot": [serialize_row(row) for row in snapshot],
                },
                indent=2,
                default=str,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
