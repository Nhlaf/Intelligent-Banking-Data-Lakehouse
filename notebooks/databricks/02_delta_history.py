# Databricks notebook source
# ruff: noqa: F821

base_path = dbutils.widgets.get("base_path")

for table_name in ["dim_customer", "fact_transactions", "fact_loan_snapshot"]:
    table_path = f"{base_path}/gold/{table_name}"
    try:
        spark.read.format("delta").load(table_path).createOrReplaceTempView(table_name)
        display(spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`"))
    except Exception as exc:
        print(f"{table_name}: {type(exc).__name__}")
