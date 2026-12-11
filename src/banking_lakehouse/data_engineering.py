from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


CDC_SCHEMA = (
    "change_id string, op string, business_key string, sequence bigint, "
    "event_ts timestamp, payload string"
)


def apply_cdc(
    spark: SparkSession,
    target_path: Path,
    changes,
    business_key: str,
) -> dict:
    target_path.mkdir(parents=True, exist_ok=True)
    changes = changes.withColumn("_sequence", F.col("sequence").cast("bigint"))
    window = F.row_number().over(
        __import__("pyspark.sql.window", fromlist=["Window"]).Window
        .partitionBy(business_key)
        .orderBy(F.col("_sequence").desc(), F.col("change_id").desc())
    )
    latest = changes.withColumn("_cdc_rank", window).filter(F.col("_cdc_rank") == 1).drop("_cdc_rank")

    if not target_path.joinpath("_delta_log").exists():
        empty = latest.filter(F.lit(False)).select(
            F.col("business_key").alias(business_key),
            F.col("_sequence").alias("_cdc_sequence"),
            F.col("payload").alias("_cdc_payload"),
        )
        empty.write.format("delta").mode("overwrite").save(str(target_path.resolve()))

    target = DeltaTable.forPath(spark, str(target_path.resolve()))
    (
        target.alias("target")
        .merge(
            latest.alias("source"),
            f"target.{business_key} = source.business_key",
        )
        .whenMatchedUpdate(
            condition="source.op != 'DELETE'",
            set={business_key: "source.business_key", "_cdc_sequence": "source._sequence", "_cdc_payload": "source.payload"},
        )
        .whenMatchedDelete(condition="source.op = 'DELETE'")
        .whenNotMatchedInsert(
            condition="source.op != 'DELETE'",
            values={business_key: "source.business_key", "_cdc_sequence": "source._sequence", "_cdc_payload": "source.payload"},
        )
        .execute()
    )
    return {
        "input_changes": changes.count(),
        "latest_changes": latest.count(),
        "target_count": spark.read.format("delta").load(str(target_path.resolve())).count(),
    }


def validate_referential_integrity(
    df,
    parent_df,
    child_fk: str,
    parent_key: str,
) -> dict:
    parent_ids = parent_df.select(F.col(parent_key).alias("_parent_key")).distinct()
    orphans = (
        df.filter(F.col(child_fk).isNotNull())
        .select(F.col(child_fk).alias("_orphan_key"))
        .join(parent_ids, F.col("_orphan_key") == F.col("_parent_key"), "left_anti")
        .count()
    )
    duplicates = (
        df.groupBy(child_fk)
        .count()
        .filter(F.col("count") > 1)
        .count()
        if child_fk
        else 0
    )
    return {"orphan_count": orphans, "duplicate_key_count": duplicates}
