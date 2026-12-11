from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_dimensions(spark: SparkSession, data_root: Path) -> dict:
    silver = data_root / "silver"
    gold = data_root / "gold"
    gold.mkdir(parents=True, exist_ok=True)

    customers = spark.read.format("delta").load(str((silver / "customers").resolve()))
    customer_path = gold / "dim_customer"
    source_valid_from = F.coalesce(
        F.col("updated_at"),
        F.col("created_at"),
    ) if customer_path.joinpath("_delta_log").exists() else F.coalesce(
        F.col("created_at"),
        F.col("updated_at"),
    )
    source_customer = (
        customers
        .withColumn(
            "attribute_hash",
            F.sha2(F.concat_ws("||", "customer_id", "synthetic_name", "region", "segment", "status"), 256),
        )
        .withColumn("valid_from", source_valid_from)
        .withColumn("valid_to", F.to_timestamp(F.lit("9999-12-31T00:00:00Z")))
        .withColumn("is_current", F.lit(True))
        .withColumn("customer_key", F.concat(F.col("customer_id"), F.lit("-"), F.substring("attribute_hash", 1, 12)))
        .select("customer_key", "customer_id", "synthetic_name", "region", "segment", "status", "attribute_hash", "valid_from", "valid_to", "is_current")
    )
    if customer_path.joinpath("_delta_log").exists():
        target = DeltaTable.forPath(spark, str(customer_path.resolve()))
        (
            target.alias("target")
            .merge(
                source_customer.alias("source"),
                "target.customer_id = source.customer_id "
                "AND target.is_current = true "
                "AND target.customer_key <> source.customer_key",
            )
            .whenMatchedUpdate(
                set={
                    "valid_to": "source.valid_from",
                    "is_current": "false",
                }
            )
            .execute()
        )
        target = DeltaTable.forPath(spark, str(customer_path.resolve()))
        (
            target.alias("target")
            .merge(
                source_customer.alias("source"),
                "target.customer_key = source.customer_key",
            )
            .whenMatchedUpdate(
                set={
                    "synthetic_name": "source.synthetic_name",
                    "region": "source.region",
                    "segment": "source.segment",
                    "status": "source.status",
                    "attribute_hash": "source.attribute_hash",
                    "valid_from": "source.valid_from",
                    "valid_to": "source.valid_to",
                    "is_current": "true",
                }
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        dim_customer = spark.read.format("delta").load(str(customer_path.resolve()))
    else:
        source_customer.write.format("delta").mode("overwrite").save(str(customer_path.resolve()))
        dim_customer = source_customer

    branches = spark.read.format("delta").load(str((silver / "branches").resolve()))
    accounts = spark.read.format("delta").load(str((silver / "accounts").resolve()))
    channels = spark.read.format("delta").load(str((silver / "channels").resolve()))

    dim_account = (
        accounts.join(
            dim_customer.filter(F.col("is_current")).select("customer_key", "customer_id"),
            "customer_id",
            "left",
        )
        .withColumnRenamed("branch_id", "account_branch_id")
    )
    dim_branch = branches
    dim_channel = channels

    start = date(2025, 1, 1)
    as_of = date.fromisoformat("2026-12-09")
    dates = []
    current = start
    while current <= as_of:
        dates.append((int(current.strftime("%Y%m%d")), current, current.year, current.month, current.day, current.strftime("%A"), current.year * 100 + current.month))
        current += timedelta(days=1)
    dim_date = spark.createDataFrame(dates, "date_key int, date date, year int, month int, day int, day_name string, year_month int")

    tables = {
        "dim_account": dim_account,
        "dim_branch": dim_branch,
        "dim_channel": dim_channel,
        "dim_date": dim_date,
    }
    counts = {}
    for name, df in tables.items():
        path = gold / name
        df.write.format("delta").mode("overwrite").save(str(path.resolve()))
        counts[name] = df.count()
    return counts
