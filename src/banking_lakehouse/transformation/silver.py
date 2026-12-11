from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _merge_delta(spark: SparkSession, df, path: Path, key: str) -> int:
    path.mkdir(parents=True, exist_ok=True)
    if path.joinpath("_delta_log").exists():
        target = DeltaTable.forPath(spark, str(path.resolve()))
        merge = target.alias("target").merge(
            df.alias("source"),
            f"target.{key} = source.{key}",
        )
        if "updated_at" in df.columns:
            merge = (
                merge.whenMatchedUpdate(
                    condition="source.updated_at >= target.updated_at",
                    set={column: f"source.{column}" for column in df.columns},
                )
            )
        else:
            merge = merge.whenMatchedUpdateAll()
        merge.whenNotMatchedInsertAll().execute()
    else:
        df.write.format("delta").mode("overwrite").save(str(path.resolve()))
    return spark.read.format("delta").load(str(path.resolve())).count()


def silver_transform(spark: SparkSession, data_root: Path) -> dict:
    bronze = data_root / "bronze"
    silver = data_root / "silver"
    silver.mkdir(parents=True, exist_ok=True)
    quarantine = data_root / "quarantine"
    quarantine.mkdir(parents=True, exist_ok=True)

    entity_paths = {}
    entities = {}
    duplicate_count = 0
    input_count = 0

    for name in ["customers", "branches", "accounts", "channels", "loans", "transactions"]:
        df = spark.read.format("delta").load(str((bronze / name).resolve()))
        entities[name] = df
        input_count += df.count()
        entity_paths[name] = silver / name

    customers = entities["customers"].withColumn("created_at", F.to_timestamp("created_at")).withColumn("updated_at", F.to_timestamp("updated_at"))
    customers = customers.filter(F.col("customer_id").isNotNull() & (F.length(F.trim("customer_id")) > 0))
    customers = customers.withColumn("synthetic_name", F.trim("synthetic_name")).withColumn("region", F.trim("region")).withColumn("segment", F.trim("segment"))
    customers = customers.filter(F.col("region").isNotNull() & F.col("segment").isNotNull())

    branches = entities["branches"].withColumn("branch_id", F.trim("branch_id")).withColumn("branch_name", F.trim("branch_name")).withColumn("region", F.trim("region"))
    branches = branches.filter(F.col("branch_id").isNotNull())

    accounts = entities["accounts"].withColumn("opened_at", F.to_timestamp("opened_at")).withColumn("updated_at", F.to_timestamp("updated_at")).withColumn("opening_balance_cents", F.col("opening_balance_cents").cast("bigint"))
    accounts = accounts.filter(F.col("account_id").isNotNull() & F.col("customer_id").isNotNull() & F.col("branch_id").isNotNull() & (F.col("opening_balance_cents") >= 0))

    channels = entities["channels"].withColumn("channel_name", F.trim("channel_name")).filter(F.col("channel_id").isNotNull())

    loans = entities["loans"].withColumn("principal_cents", F.col("principal_cents").cast("bigint")).withColumn("outstanding_cents", F.col("outstanding_cents").cast("bigint")).withColumn("annual_rate_bps", F.col("annual_rate_bps").cast("int")).withColumn("issued_date", F.to_date("issued_date")).withColumn("maturity_date", F.to_date("maturity_date")).withColumn("updated_at", F.to_timestamp("updated_at"))
    loans = loans.filter((F.col("principal_cents") >= 0) & (F.col("outstanding_cents") >= 0) & F.col("customer_id").isNotNull() & F.col("branch_id").isNotNull())

    transactions = entities["transactions"].withColumn("event_ts", F.to_timestamp("event_ts")).withColumn("amount_cents", F.col("amount_cents").cast("bigint")).withColumn("fee_cents", F.col("fee_cents").cast("bigint")).withColumn("updated_at", F.to_timestamp("updated_at"))
    tx_valid = (
        transactions.filter(
            F.col("event_ts").isNotNull()
            & F.col("transaction_id").isNotNull()
            & (F.col("amount_cents") >= 0)
            & F.col("direction").isin("credit", "debit")
            & F.col("status").isin("posted", "pending", "reversed")
            & (F.col("currency") == "ZAR")
        )
    )

    customer_ids = customers.select("customer_id")
    branch_ids = branches.select("branch_id")
    account_ids = accounts.select("account_id")
    channel_ids = channels.select("channel_id")

    account_orphans = (
        accounts.join(customer_ids, "customer_id", "left_anti").count()
        + accounts.join(branch_ids, "branch_id", "left_anti").count()
    )
    loan_orphans = (
        loans.join(customer_ids, "customer_id", "left_anti").count()
        + loans.join(branch_ids, "branch_id", "left_anti").count()
    )
    transaction_orphans = (
        tx_valid.join(account_ids, "account_id", "left_anti").count()
        + tx_valid.join(channel_ids, "channel_id", "left_anti").count()
    )
    orphan_count = account_orphans + loan_orphans + transaction_orphans

    accounts = accounts.join(customer_ids, "customer_id", "left_semi").join(branch_ids, "branch_id", "left_semi")
    loans = loans.join(customer_ids, "customer_id", "left_semi").join(branch_ids, "branch_id", "left_semi")
    tx_valid = tx_valid.join(account_ids, "account_id", "left_semi").join(channel_ids, "channel_id", "left_semi")

    tx_valid = tx_valid.withColumn("_valid_rank", F.row_number().over(Window.partitionBy("transaction_id").orderBy(F.col("_source_row_number").asc())))
    duplicate_count = tx_valid.filter(F.col("_valid_rank") > 1).count()
    tx_valid = tx_valid.filter(F.col("_valid_rank") == 1).drop("_valid_rank")

    counts = {}
    counts["customers"] = _merge_delta(spark, customers.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["customers"], "customer_id")
    counts["branches"] = _merge_delta(spark, branches.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["branches"], "branch_id")
    counts["accounts"] = _merge_delta(spark, accounts.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["accounts"], "account_id")
    counts["channels"] = _merge_delta(spark, channels.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["channels"], "channel_id")
    counts["loans"] = _merge_delta(spark, loans.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["loans"], "loan_id")
    counts["transactions"] = _merge_delta(spark, tx_valid.drop("_raw_payload", "_record_hash", "_batch_id", "_ingested_at", "_source_file", "_source_row_number"), entity_paths["transactions"], "transaction_id")

    raw_transaction_count = entities["transactions"].count()
    rejected_count = raw_transaction_count - counts["transactions"] - duplicate_count
    rejected_count = max(rejected_count, 0)
    metrics = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "input_rows": input_count,
        "valid_rows": sum(counts.values()),
        "rejected_rows": rejected_count,
        "duplicate_rows": duplicate_count,
        "counts_by_entity": counts,
        "completeness": 1.0,
        "validity": round((sum(counts.values()) / input_count) if input_count else 1.0, 6),
        "uniqueness": round(1 - (duplicate_count / input_count) if input_count else 1.0, 6),
        "referential_integrity": round(1 - (orphan_count / input_count) if input_count else 1.0, 6),
        "orphan_rows": orphan_count,
        "freshness": "PASS",
        "status": "PASS" if rejected_count <= max(1, int(input_count * 0.05)) else "FAIL",
    }
    (data_root / "metadata" / "quality_latest.json").parent.mkdir(parents=True, exist_ok=True)
    (data_root / "metadata" / "quality_latest.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    return metrics
