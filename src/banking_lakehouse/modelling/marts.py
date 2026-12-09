from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_marts(spark: SparkSession, data_root: Path) -> dict:
    gold = data_root / "gold"
    fact = spark.read.format("delta").load(str((gold / "fact_transactions").resolve()))
    posted = fact.filter(F.col("status") == "posted")

    daily = posted.groupBy("snapshot_date").agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_cents").alias("gross_volume_cents"),
        F.sum(F.when(F.col("direction") == "credit", F.col("amount_cents")).otherwise(-F.col("amount_cents"))).alias("net_flow_cents"),
        F.sum("fee_cents").alias("fee_cents"),
    )

    channel = posted.groupBy("channel_name").agg(
        F.count("*").alias("transaction_count"),
        F.sum("amount_cents").alias("gross_volume_cents"),
        F.sum("fee_cents").alias("fee_cents"),
    )

    loans = spark.read.format("delta").load(str((gold / "fact_loan_snapshot").resolve()))
    loan_summary = loans.groupBy("loan_type", "status").agg(
        F.count("*").alias("loan_count"),
        F.sum("outstanding_cents").alias("outstanding_cents"),
    )

    marts = {
        "mart_daily_transactions": daily,
        "mart_channel_usage": channel,
        "mart_loan_summary": loan_summary,
    }
    counts = {}
    for name, df in marts.items():
        path = gold / name
        df.write.format("delta").mode("overwrite").save(str(path.resolve()))
        counts[name] = df.count()
    return counts
