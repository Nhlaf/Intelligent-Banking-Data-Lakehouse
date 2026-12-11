# Databricks notebook source
# ruff: noqa: F821, F401

from pyspark.sql import functions as F

spark.conf.set("spark.sql.shuffle.partitions", "8")

catalog = dbutils.widgets.get("catalog") if dbutils.widgets.get("catalog") else "hive_metastore"
base_path = dbutils.widgets.get("base_path")

print(f"Catalog={catalog}")
print(f"Base path={base_path}")
