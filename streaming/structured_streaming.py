from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from delta.tables import DeltaTable


TRANSACTION_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("operation", StringType(), False),
    StructField("transaction_id", StringType(), False),
    StructField("account_id", StringType(), False),
    StructField("channel_id", StringType(), False),
    StructField("event_ts", TimestampType(), True),
    StructField("direction", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount_cents", IntegerType(), True),
    StructField("fee_cents", IntegerType(), True),
    StructField("status", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("updated_at", TimestampType(), True),
])


def start_transaction_stream(
    spark: SparkSession,
    data_root: Path,
    bootstrap_servers: str = "127.0.0.1:9092",
):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", "banking.transactions")
        .option("startingOffsets", "earliest")
        .load()
    )
    events = raw.selectExpr("CAST(value AS STRING) AS json")
    parsed = F.from_json(events["json"], TRANSACTION_EVENT_SCHEMA)
    frame = events.select(parsed.alias("event")).select("event.*")
    checkpoint = data_root / "metadata" / "streaming_checkpoint"
    output = data_root / "bronze" / "stream_transactions"
    quarantine = data_root / "quarantine" / "stream_transactions"
    checkpoint.mkdir(parents=True, exist_ok=True)
    quarantine.mkdir(parents=True, exist_ok=True)

    def foreach_batch(batch_df, batch_id: int) -> None:
        valid = batch_df.filter(
            F.col("event_id").isNotNull()
            & F.col("transaction_id").isNotNull()
            & F.col("operation").isin("INSERT", "UPDATE", "DELETE")
            & F.col("amount_cents").isNotNull()
        )
        invalid = batch_df.filter(
            F.col("event_id").isNull()
            | F.col("transaction_id").isNull()
            | ~F.col("operation").isin("INSERT", "UPDATE", "DELETE")
            | F.col("amount_cents").isNull()
        ).withColumn("_batch_id", F.lit(batch_id))
        if invalid.count() > 0:
            invalid.write.format("delta").mode("append").save(str(quarantine.resolve()))

        valid = valid.withColumn("_batch_id", F.lit(batch_id)).dropDuplicates(["event_id"])
        if not output.joinpath("_delta_log").exists():
            valid.limit(0).write.format("delta").mode("overwrite").save(str(output.resolve()))

        target = DeltaTable.forPath(spark, str(output.resolve()))
        deletes = valid.filter(F.col("operation") == "DELETE")
        upserts = valid.filter(F.col("operation").isin("INSERT", "UPDATE"))
        if upserts.count() > 0:
            (
                target.alias("target")
                .merge(upserts.alias("source"), "target.event_id = source.event_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        if deletes.count() > 0:
            (
                target.alias("target")
                .merge(deletes.alias("source"), "target.event_id = source.event_id")
                .whenMatchedDelete()
                .execute()
            )

    return (
        frame.writeStream
        .foreachBatch(foreach_batch)
        .option("checkpointLocation", str(checkpoint.resolve()))
        .trigger(processingTime="10 seconds")
        .start()
    )
