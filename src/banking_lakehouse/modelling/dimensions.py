from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_dimensions(spark: SparkSession, data_root: Path) -> dict:
    silver = data_root / "silver"
    gold = data_root / "gold"
    gold.mkdir(parents=True, exist_ok=True)

    customers = spark.read.format("delta").load(str((silver / "customers").resolve()))
    dim_customer = customers.withColumn("customer_key", F.concat(F.col("customer_id"), F.lit("-v1")))
    dim_customer = dim_customer.withColumn("valid_from", F.coalesce(F.col("created_at"), F.to_timestamp(F.lit("2018-01-01")))).withColumn("valid_to", F.to_timestamp(F.lit("9999-12-31T00:00:00Z"))).withColumn("is_current", F.lit(True)).withColumn("attribute_hash", F.sha2(F.concat_ws("||", "customer_id", "synthetic_name", "region", "segment", "status"), 256))
    dim_customer = dim_customer.select("customer_key", "customer_id", "synthetic_name", "region", "segment", "status", "attribute_hash", "valid_from", "valid_to", "is_current")

    branches = spark.read.format("delta").load(str((silver / "branches").resolve()))
    accounts = spark.read.format("delta").load(str((silver / "accounts").resolve()))
    channels = spark.read.format("delta").load(str((silver / "channels").resolve()))

    dim_account = accounts.join(dim_customer.select("customer_key", "customer_id"), "customer_id", "left").withColumnRenamed("branch_id", "account_branch_id")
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
        "dim_customer": dim_customer,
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
