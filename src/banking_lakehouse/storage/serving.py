from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import duckdb


APPROVED_TABLES = {
    "mart_daily_transactions",
    "mart_channel_usage",
    "mart_loan_summary",
    "dim_date",
    "dim_branch",
    "dim_channel",
}


@contextmanager
def read_only_connection(database: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    if not database.exists():
        raise FileNotFoundError("Published DuckDB database is not available")
    con = duckdb.connect(str(database.resolve()), read_only=True)
    try:
        con.execute("SET max_memory='512MB'")
        con.execute("SET threads=2")
        con.execute("SET enable_external_access=false")
        con.execute("SET allow_unsigned_extensions=false")
        yield con
    finally:
        con.close()
