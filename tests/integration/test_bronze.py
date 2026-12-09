from pathlib import Path

from delta.tables import DeltaTable

from banking_lakehouse.ingestion.bronze import bronze_ingest
from banking_lakehouse.spark import create_spark_session


def test_bronze_delta_write_rerun_is_idempotent(tmp_path: Path) -> None:
    source = Path("data/raw")
    root = tmp_path / "lake"
    (root / "raw").mkdir(parents=True)
    for file in source.glob("*"):
        (root / "raw" / file.name).write_bytes(file.read_bytes())

    spark = create_spark_session("bronze-test")
    try:
        first = bronze_ingest(spark, root)
        second = bronze_ingest(spark, root)
        transaction_path = root / "bronze" / "transactions"
        assert transaction_path.joinpath("_delta_log").exists()
        assert first["batch_id"] == second["batch_id"]
        df = spark.read.format("delta").load(str(transaction_path.resolve()))
        assert df.count() == 5005
        assert DeltaTable.forPath(spark, str(transaction_path.resolve())).history().count() >= 1
    finally:
        spark.stop()
