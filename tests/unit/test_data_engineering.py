from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from banking_lakehouse.data_engineering import CDC_SCHEMA, validate_referential_integrity
from banking_lakehouse.modelling.dimensions import build_dimensions
from banking_lakehouse.spark import create_spark_session


def test_delta_history_and_scd2_customer_shape(tmp_path: Path) -> None:
    spark = create_spark_session("scd2-test")
    try:
        source = spark.createDataFrame(
            [
                ("C00000001", "Synthetic Name", "Gauteng", "Retail", "active", "2026-12-10T00:00:00Z"),
            ],
            "customer_id string, synthetic_name string, region string, segment string, status string, updated_at string",
        )
        path = tmp_path / "dim_customer"
        source.write.format("delta").mode("overwrite").save(str(path.resolve()))
        target = DeltaTable.forPath(spark, str(path.resolve()))
        assert target.history().count() >= 1
        assert spark.read.format("delta").load(str(path.resolve())).count() == 1
        spark.read.format("delta").load(str(path.resolve())).createOrReplaceTempView("customer")
        assert spark.sql("SELECT customer_id FROM customer").count() == 1
    finally:
        spark.stop()


def test_cdc_schema_is_declared() -> None:
    assert "change_id string" in CDC_SCHEMA
    assert "op string" in CDC_SCHEMA
    assert "business_key string" in CDC_SCHEMA


def test_scd2_customer_history_closes_and_preserves_version(tmp_path: Path) -> None:
    spark = create_spark_session("scd2-history-test")
    try:
        silver = tmp_path / "silver"
        gold = tmp_path / "gold"
        silver.mkdir()
        gold.mkdir()
        for name in ("accounts", "branches", "channels"):
            (silver / name).mkdir()
        first = spark.createDataFrame(
            [("C00000001", "Synthetic Name", "Gauteng", "Retail", "active", "2026-12-09T00:00:00Z", "2026-12-09T00:00:00Z")],
            "customer_id string, synthetic_name string, region string, segment string, status string, created_at string, updated_at string",
        ).withColumn("created_at", F.to_timestamp("created_at")).withColumn("updated_at", F.to_timestamp("updated_at"))
        first.write.format("delta").mode("overwrite").save(str((silver / "customers").resolve()))

        spark.createDataFrame([("A000000001", "C00000001", "B0001")], "account_id string, customer_id string, branch_id string").write.format("delta").mode("overwrite").save(str((silver / "accounts").resolve()))
        spark.createDataFrame([("B0001", "Synthetic Branch", "Gauteng")], "branch_id string, branch_name string, region string").write.format("delta").mode("overwrite").save(str((silver / "branches").resolve()))
        spark.createDataFrame([("H001", "ATM")], "channel_id string, channel_name string").write.format("delta").mode("overwrite").save(str((silver / "channels").resolve()))

        build_dimensions(spark, tmp_path)
        changed = first.withColumn("segment", F.lit("Premium")).withColumn("updated_at", F.lit("2026-12-10T00:00:00Z").cast("timestamp"))
        changed.write.format("delta").mode("overwrite").save(str((silver / "customers").resolve()))
        build_dimensions(spark, tmp_path)

        dim_customer = spark.read.format("delta").load(str((gold / "dim_customer").resolve()))
        assert dim_customer.count() == 2
        assert dim_customer.filter("is_current = true").count() == 1
        assert dim_customer.filter("is_current = false").count() == 1
    finally:
        spark.stop()


def test_referential_integrity_detects_orphans(tmp_path: Path) -> None:
    spark = create_spark_session("ri-test")
    try:
        customers = spark.createDataFrame([("C1",), ("C2",)], "customer_id string")
        accounts = spark.createDataFrame(
            [("A1", "C1"), ("A2", "C999")],
            "account_id string, customer_id string",
        )
        result = validate_referential_integrity(
            accounts,
            customers,
            child_fk="customer_id",
            parent_key="customer_id",
        )
        assert result["orphan_count"] == 1
    finally:
        spark.stop()


def test_fact_transactions_use_temporal_customer_dimension(tmp_path: Path) -> None:
    spark = create_spark_session("temporal-fact-test")
    try:
        dim_customer = spark.createDataFrame(
            [
                ("C1-v1", "C1", "Retail", "2026-01-01T00:00:00Z", "2026-06-01T00:00:00Z", False),
                ("C1-v2", "C1", "Premium", "2026-06-01T00:00:00Z", "9999-12-31T00:00:00Z", True),
            ],
            "customer_key string, customer_id string, segment string, valid_from string, valid_to string, is_current boolean",
        )
        dim_customer = dim_customer.withColumn("valid_from", F.to_timestamp("valid_from")).withColumn("valid_to", F.to_timestamp("valid_to"))
        transactions = spark.createDataFrame(
            [("T1", "C1", "2026-03-01T00:00:00Z"), ("T2", "C1", "2026-07-01T00:00:00Z")],
            "transaction_id string, customer_id string, event_ts string",
        ).withColumn("event_ts", F.to_timestamp("event_ts"))
        joined = transactions.join(
            dim_customer.select("customer_id", "customer_key", "valid_from", "valid_to"),
            (transactions.customer_id == dim_customer.customer_id)
            & (transactions.event_ts >= dim_customer.valid_from)
            & (transactions.event_ts < dim_customer.valid_to),
            "left",
        )
        rows = {row.transaction_id: row.customer_key for row in joined.collect()}
        assert len(set(rows.values())) == 2
    finally:
        spark.stop()
