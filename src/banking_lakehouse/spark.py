from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def create_spark_session(app_name: str = "banking-lakehouse", kafka: bool = False) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", str(Path(".venv/bin/python").resolve()))
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", str(Path(".venv/bin/python").resolve()))
    java_home = os.environ.get("JAVA_HOME")
    if java_home:
        os.environ["JAVA_HOME"] = java_home
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str((Path("data") / "spark-warehouse").resolve()))
    )
    builder = configure_spark_with_delta_pip(builder)
    if kafka:
        builder = builder.config(
            "spark.jars.packages",
            "io.delta:delta-spark_2.12:3.2.1,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
        )
    return builder.getOrCreate()
