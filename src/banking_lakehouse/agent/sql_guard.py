from __future__ import annotations

import re

import sqlglot
from sqlglot import exp

APPROVED_TABLES = {"mart_daily_transactions", "mart_channel_usage", "mart_loan_summary", "dim_date", "dim_branch", "dim_channel"}
PROHIBITED = (
    "ATTACH",
    "COPY",
    "PRAGMA",
    "LOAD",
    "INSTALL",
    "FROM read_",
    "FROM parquet_",
)
PROHIBITED_FUNCTIONS = {
    "read_csv",
    "read_csv_auto",
    "read_json",
    "read_json_auto",
    "read_ndjson",
    "read_parquet",
    "parquet_scan",
    "iceberg_scan",
    "glob",
    "http",
}


def validate_sql(sql: str) -> list[str]:
    errors = []
    if not sql or len(sql) > 4000:
        return ["SQL is empty or exceeds the maximum length"]
    statements = sqlglot.parse(sql, read="duckdb")
    if len(statements) != 1:
        return ["Exactly one SQL statement is allowed"]
    statement = statements[0]
    if not isinstance(statement, (exp.Select, exp.With)):
        return ["Only SELECT and WITH ... SELECT statements are allowed"]
    upper = sql.upper()
    for token in ["DELETE", "UPDATE", "INSERT", "DROP", "ALTER", "CREATE", "TRUNCATE", "ATTACH", "COPY", "PRAGMA", "LOAD", "INSTALL"]:
        if re.search(rf"\b{token}\b", upper):
            errors.append(f"Prohibited statement or function: {token}")
    lower = sql.lower()
    for token in PROHIBITED:
        if token.lower() in lower:
            errors.append(f"Prohibited function or command: {token}")
    cte_names = {
        cte.alias_or_name
        for cte in statement.find_all(exp.CTE)
        if cte.alias_or_name
    }
    tables = {table.name for table in statement.find_all(exp.Table)} - cte_names
    functions = {function.name.lower() for function in statement.find_all(exp.Func)}
    denied_functions = functions & PROHIBITED_FUNCTIONS
    if denied_functions:
        errors.append(
            "Prohibited function(s): " + ", ".join(sorted(denied_functions))
        )
    denied = tables - APPROVED_TABLES
    if denied:
        errors.append(f"Table(s) not approved: {', '.join(sorted(denied))}")
    if not tables:
        errors.append("At least one approved table is required")
    return errors
