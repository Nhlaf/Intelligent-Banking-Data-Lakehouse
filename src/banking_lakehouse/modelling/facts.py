from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_facts(spark: SparkSession, data_root: Path) -> dict:
    silver = data_root / "silver"
    gold = data_root / "gold"
    transactions = spark.read.format("delta").load(str((silver / "transactions").resolve()))
    accounts = spark.read.format("delta").load(str((silver / "accounts").resolve()))
    channels = spark.read.format("delta").load(str((silver / "channels").resolve()))
    dim_customer = spark.read.format("delta").load(str((gold / "dim_customer").resolve()))

    fact_transactions = (
        transactions.join(accounts.select("account_id", "customer_id"), "account_id", "left")
        .join(dim_customer.select("customer_id", "customer_key"), "customer_id", "left")
        .join(channels.select("channel_id", "channel_name"), "channel_id", "left")
        .withColumn("date_key", F.date_format("event_ts", "yyyyMMdd").cast("int"))
        .withColumn("snapshot_date", F.to_date("event_ts"))
    )
    fact_transactions = fact_transactions.select("transaction_id", "account_id", "customer_key", "channel_id", "channel_name", "event_ts", "snapshot_date", "date_key", "direction", "transaction_type", "amount_cents", "fee_cents", "status", "currency")

    loans = spark.read.format("delta").load(str((silver / "loans").resolve()))
    dim_customer_loans = dim_customer.select("customer_id", "customer_key")
    fact_loans = loans.join(dim_customer_loans, "customer_id", "left").withColumn("snapshot_date", F.lit("2026-12-09").cast("date"))
    fact_loans = fact_loans.select("loan_id", "customer_key", "branch_id", "loan_type", "principal_cents", "outstanding_cents", "annual_rate_bps", "issued_date", "maturity_date", "status", "snapshot_date")

    counts = {}
    for name, df in {"fact_transactions": fact_transactions, "fact_loan_snapshot": fact_loans}.items():
        path = gold / name
        df.write.format("delta").mode("overwrite").save(str(path.resolve()))
        counts[name] = df.count()
    return counts
