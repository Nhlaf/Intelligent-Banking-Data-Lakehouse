from __future__ import annotations

import argparse
from pathlib import Path

import duckdb


TABLES = [
    "dim_date",
    "dim_branch",
    "dim_channel",
    "dim_customer",
    "fact_transactions",
    "fact_loan_snapshot",
    "mart_daily_transactions",
    "mart_channel_usage",
    "mart_loan_summary",
]


def export_powerbi(database: Path, output: Path) -> dict:
    output.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(database), read_only=True)
    counts = {}
    try:
        for table in TABLES:
            destination = output / f"{table}.csv"
            con.execute(
                f"COPY (SELECT * FROM {table}) TO '{destination.as_posix()}' "
                "(HEADER, DELIMITER ',')"
            )
            counts[table] = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    finally:
        con.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Export Power BI-ready CSV datasets")
    parser.add_argument("--database", type=Path, default=Path("data/exports/banking.duckdb"))
    parser.add_argument("--output", type=Path, default=Path("data/powerbi"))
    args = parser.parse_args()
    print(export_powerbi(args.database, args.output))


if __name__ == "__main__":
    main()
