from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)


ENTITY_COLUMNS = {
    "customers": ["customer_id", "synthetic_name", "region", "segment", "status", "created_at", "updated_at"],
    "branches": ["branch_id", "branch_name", "region"],
    "accounts": ["account_id", "customer_id", "branch_id", "account_type", "status", "opened_at", "opening_balance_cents", "updated_at"],
    "channels": ["channel_id", "channel_name"],
    "transactions": ["transaction_id", "account_id", "channel_id", "event_ts", "direction", "transaction_type", "amount_cents", "fee_cents", "status", "currency", "updated_at"],
    "loans": ["loan_id", "customer_id", "branch_id", "loan_type", "principal_cents", "outstanding_cents", "annual_rate_bps", "issued_date", "maturity_date", "status", "updated_at"],
}


def _raw_schema(columns: list[str]) -> StructType:
    return StructType([StructField(column, StringType(), True) for column in columns])


def bronze_ingest(spark: SparkSession, data_root: Path) -> dict:
    raw_root = data_root / "raw"
    bronze_root = data_root / "bronze"
    bronze_root.mkdir(parents=True, exist_ok=True)
    manifest_path = raw_root / "manifest.json"
    source_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    ingested_at = datetime.now(timezone.utc).isoformat()
    batch_seed = "|".join(
        f"{name}:{source_manifest['files'][name]['checksum']}"
        for name in ENTITY_COLUMNS
    )
    batch_id = hashlib.sha256(batch_seed.encode("utf-8")).hexdigest()[:32]
    results = {}

    for entity, columns in ENTITY_COLUMNS.items():
        source = raw_root / f"{entity}.csv"
        df = (
            spark.read.schema(_raw_schema(columns))
            .option("header", "true")
            .option("mode", "PERMISSIVE")
            .csv(str(source.resolve()))
        )
        df = df.withColumn("_raw_payload", F.to_json(F.struct(*[F.col(c) for c in columns])))
        df = df.withColumn("_source_row_number", F.monotonically_increasing_id())
        df = df.withColumn(
            "_record_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("_source_row_number").cast("string"),
                    *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in columns],
                ),
                256,
            ),
        )
        df = (
            df.withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.lit(ingested_at))
            .withColumn("_source_file", F.lit(str(source.resolve())))
        )
        table_path = (bronze_root / entity).resolve()
        if table_path.joinpath("_delta_log").exists():
            target = DeltaTable.forPath(spark, str(table_path))
            (
                target.alias("target")
                .merge(df.alias("source"), "target._record_hash = source._record_hash")
                .whenNotMatchedInsertAll()
                .execute()
            )
            count = spark.read.format("delta").load(str(table_path)).count()
        else:
            df.write.format("delta").mode("overwrite").save(str(table_path))
            count = df.count()
        results[entity] = {"batch_id": batch_id, "input_rows": df.count(), "persisted_rows": count, "path": str(table_path)}

    batch_manifest = {
        "batch_id": batch_id,
        "source": str(raw_root.resolve()),
        "ingested_at": ingested_at,
        "status": "completed",
        "entities": results,
    }
    metadata_root = data_root / "metadata"
    metadata_root.mkdir(parents=True, exist_ok=True)
    manifest_path = metadata_root / f"bronze_{batch_id}.json"
    manifest_path.write_text(json.dumps(batch_manifest, indent=2), encoding="utf-8")
    return batch_manifest
