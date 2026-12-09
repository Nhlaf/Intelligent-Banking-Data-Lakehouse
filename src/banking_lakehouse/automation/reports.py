from __future__ import annotations

import json
from pathlib import Path

import duckdb


def generate_report(database: Path, output: Path) -> Path:
    output.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(database), read_only=True)
    try:
        overview = con.execute(
            "SELECT COUNT(*) AS transaction_count, "
            "COALESCE(SUM(amount_cents),0) AS gross_volume_cents, "
            "COALESCE(SUM(fee_cents),0) AS fee_cents "
            "FROM fact_transactions WHERE status='posted'"
        ).fetchone()
    finally:
        con.close()
    payload = {
        "transaction_count": overview[0],
        "gross_volume_cents": overview[1],
        "fee_cents": overview[2],
    }
    output.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return output
