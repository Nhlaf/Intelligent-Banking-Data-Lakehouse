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
    checkpoint.mkdir(parents=True, exist_ok=True)
    return (
        frame.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint.resolve()))
        .option("mergeSchema", "true")
        .trigger(processingTime="10 seconds")
        .start(str(output.resolve()))
    )
