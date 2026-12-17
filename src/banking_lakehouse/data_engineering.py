
from __future__ import annotations

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


CDC_SCHEMA = (
    "change_id string, op string, business_key string, sequence bigint, "
    "event_ts timestamp, payload string"
)

CDC_OPERATIONS = ("INSERT", "UPDATE", "DELETE")


def apply_cdc(
    spark: SparkSession,
    target_path: Path,
    changes,
    business_key: str,
) -> dict:
    """Apply CDC events to a Delta table while preserving delete tombstones."""
    required_columns = {
        "change_id",
        "op",
        "business_key",
        "sequence",
        "payload",
    }
    missing_columns = required_columns - set(changes.columns)
    if missing_columns:
        raise ValueError(
            f"CDC input is missing required columns: {sorted(missing_columns)}"
        )

    invalid_operations = (
        changes.filter(
            F.col("op").isNull()
            | ~F.col("op").isin(*CDC_OPERATIONS)
        )
        .limit(1)
        .count()
    )
    if invalid_operations:
        raise ValueError("CDC operations must be INSERT, UPDATE or DELETE")

    invalid_events = (
        changes.filter(
            F.col("change_id").isNull()
            | F.col("business_key").isNull()
            | (F.length(F.trim(F.col("business_key"))) == 0)
            | F.col("sequence").isNull()
            | (F.col("sequence").cast("bigint").isNull())
        )
        .limit(1)
        .count()
    )
    if invalid_events:
        raise ValueError(
            "CDC events require change_id, business_key and a valid sequence"
        )

    changes = changes.withColumn(
        "_sequence", F.col("sequence").cast("bigint")
    )

    input_count = changes.count()

    latest = (
        changes.withColumn(
            "_cdc_rank",
            F.row_number().over(
                Window.partitionBy("business_key").orderBy(
                    F.col("_sequence").desc(),
                    F.col("change_id").desc(),
                )
            ),
        )
        .filter(F.col("_cdc_rank") == 1)
        .drop("_cdc_rank")
        .withColumn("_cdc_is_deleted", F.col("op") == "DELETE")
    )

    latest_count = latest.count()
    resolved_path = str(target_path.resolve())

    if not target_path.joinpath("_delta_log").exists():
        empty = latest.limit(0).select(
            F.col("business_key").alias(business_key),
            F.col("_sequence").alias("_cdc_sequence"),
            F.col("payload").alias("_cdc_payload"),
            F.col("op").alias("_cdc_op"),
            F.col("_cdc_is_deleted"),
        )

        empty.write.format("delta").mode("overwrite").save(resolved_path)

    target = DeltaTable.forPath(spark, resolved_path)

    (
        target.alias("target")
        .merge(
            latest.alias("source"),
            f"target.{business_key} = source.business_key",
        )
        .whenMatchedUpdate(
            condition="source._sequence > target._cdc_sequence",
            set={
                business_key: "source.business_key",
                "_cdc_sequence": "source._sequence",
                "_cdc_payload": "source.payload",
                "_cdc_op": "source.op",
                "_cdc_is_deleted": "source._cdc_is_deleted",
            },
        )
        .whenNotMatchedInsert(
            values={
                business_key: "source.business_key",
                "_cdc_sequence": "source._sequence",
                "_cdc_payload": "source.payload",
                "_cdc_op": "source.op",
                "_cdc_is_deleted": "source._cdc_is_deleted",
            },
        )
        .execute()
    )

    result = spark.read.format("delta").load(resolved_path)

    return {
        "input_changes": input_count,
        "latest_changes": latest_count,
        "target_count": result.count(),
        "active_count": result.filter(
            ~F.col("_cdc_is_deleted")
        ).count(),
        "deleted_count": result.filter(
            F.col("_cdc_is_deleted")
        ).count(),
    }


def validate_referential_integrity(
    df,
    parent_df,
    child_fk: str,
    parent_key: str,
) -> dict:
    parent_ids = parent_df.select(
        F.col(parent_key).alias("_parent_key")
    ).distinct()

    orphans = (
        df.filter(F.col(child_fk).isNotNull())
        .select(F.col(child_fk).alias("_orphan_key"))
        .join(
            parent_ids,
            F.col("_orphan_key") == F.col("_parent_key"),
            "left_anti",
        )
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

    return {
        "orphan_count": orphans,
        "duplicate_key_count": duplicates,
    }
