from __future__ import annotations

from pathlib import Path

import duckdb


def overview(database: Path) -> dict:
    con = duckdb.connect(str(database), read_only=True)
    try:
        posted = con.execute(
            "SELECT COUNT(*) AS transaction_count, COALESCE(SUM(amount_cents),0) AS gross_volume_cents, "
            "COALESCE(SUM(CASE WHEN direction='credit' THEN amount_cents ELSE -amount_cents END),0) AS net_flow_cents, "
            "COALESCE(SUM(fee_cents),0) AS fee_cents FROM fact_transactions WHERE status='posted'"
        ).fetchone()
        customers = con.execute("SELECT COUNT(DISTINCT customer_key) FROM dim_customer WHERE is_current").fetchone()
        loans = con.execute("SELECT COALESCE(SUM(outstanding_cents),0) FROM fact_loan_snapshot").fetchone()
        return {
            "transaction_count": posted[0],
            "gross_volume_cents": posted[1],
            "net_flow_cents": posted[2],
            "fee_cents": posted[3],
            "active_customers": customers[0],
            "outstanding_loans_cents": loans[0],
        }
    finally:
        con.close()
