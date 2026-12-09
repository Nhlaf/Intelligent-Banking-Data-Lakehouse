from __future__ import annotations

from pathlib import Path

from banking_lakehouse.ingestion.bronze import bronze_ingest
from banking_lakehouse.modelling.dimensions import build_dimensions
from banking_lakehouse.modelling.facts import build_facts
from banking_lakehouse.modelling.marts import build_marts
from banking_lakehouse.spark import create_spark_session
from banking_lakehouse.storage.publish import publish_snapshot
from banking_lakehouse.transformation.silver import silver_transform


def run_pipeline(data_root: Path) -> dict:
    spark = create_spark_session("banking-lakehouse-pipeline")
    try:
        bronze = bronze_ingest(spark, data_root)
        silver = silver_transform(spark, data_root)
        if silver["status"] != "PASS":
            raise RuntimeError("Silver quality gate failed; publication aborted")
        dimensions = build_dimensions(spark, data_root)
        facts = build_facts(spark, data_root)
        marts = build_marts(spark, data_root)
        publication = publish_snapshot(spark, data_root)
        return {
            "bronze": bronze,
            "silver": silver,
            "dimensions": dimensions,
            "facts": facts,
            "marts": marts,
            "publication": publication,
        }
    finally:
        spark.stop()
