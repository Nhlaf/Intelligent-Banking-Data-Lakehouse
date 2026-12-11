from __future__ import annotations

from pathlib import Path
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def _merge_delta(spark: SparkSession, df, path: Path, keys: list[str]) -> int:
    path.mkdir(parents=True, exist_ok=True)
    df = df.dropDuplicates(keys)
    condition = " AND ".join(f"target.{key} = source.{key}" for key in keys)
    if path.joinpath("_delta_log").exists():
        target = DeltaTable.forPath(spark, str(path.resolve()))
        (
            target.alias("target")
            .merge(df.alias("source"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").save(str(path.resolve()))
    return spark.read.format("delta").load(str(path.resolve())).count()


def build_facts(spark: SparkSession, data_root: Path) -> dict:
    silver = data_root / "silver"
    gold = data_root / "gold"
    transactions = spark.read.format("delta").load(str((silver / "transactions").resolve()))
    accounts = spark.read.format("delta").load(str((silver / "accounts").resolve()))
    channels = spark.read.format("delta").load(str((silver / "channels").resolve()))
    dim_customer = spark.read.format("delta").load(str((gold / "dim_customer").resolve()))

    fact_transactions = (
        transactions.join(accounts.select("account_id", "customer_id"), "account_id", "left")
        .join(
            dim_customer.select(
                "customer_id",
                "customer_key",
                "valid_from",
                "valid_to",
            ).withColumnRenamed("customer_id", "_customer_id"),
            (F.col("customer_id") == F.col("_customer_id"))
            & (F.col("event_ts") >= F.col("valid_from"))
            & (F.col("event_ts") < F.col("valid_to")),
            "left",
        )
        .drop("_customer_id")
        .join(channels.select("channel_id", "channel_name"), "channel_id", "left")
        .withColumn("date_key", F.date_format("event_ts", "yyyyMMdd").cast("int"))
        .withColumn("snapshot_date", F.to_date("event_ts"))
    )
    fact_transactions = fact_transactions.select("transaction_id", "account_id", "customer_key", "channel_id", "channel_name", "event_ts", "snapshot_date", "date_key", "direction", "transaction_type", "amount_cents", "fee_cents", "status", "currency")

    loans = spark.read.format("delta").load(str((silver / "loans").resolve()))
    dim_customer_loans = dim_customer.filter(F.col("is_current")).select("customer_id", "customer_key")
    fact_loans = loans.join(dim_customer_loans, "customer_id", "left").withColumn("snapshot_date", F.lit("2026-12-09").cast("date"))
    fact_loans = fact_loans.select("loan_id", "customer_key", "branch_id", "loan_type", "principal_cents", "outstanding_cents", "annual_rate_bps", "issued_date", "maturity_date", "status", "snapshot_date")

    counts = {}
    fact_specs = {
        "fact_transactions": (fact_transactions, ["transaction_id"]),
        "fact_loan_snapshot": (fact_loans, ["loan_id", "snapshot_date"]),
    }
    for name, (df, keys) in fact_specs.items():
        path = gold / name
        partition_column = "snapshot_date" if name == "fact_transactions" or name == "fact_loan_snapshot" else None
        if not path.joinpath("_delta_log").exists():
            writer = df.write.format("delta").mode("overwrite")
            if partition_column:
                writer = writer.partitionBy(partition_column)
            writer.save(str(path.resolve()))
        counts[name] = _merge_delta(spark, df, path, keys)
    return counts
