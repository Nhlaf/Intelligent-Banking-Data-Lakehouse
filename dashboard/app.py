from __future__ import annotations

import json
from pathlib import Path

import duckdb
import streamlit as st

DATABASE = Path("data/exports/banking.duckdb")

st.set_page_config(page_title="Intelligent Banking Lakehouse", layout="wide")
st.title("Intelligent Banking Lakehouse")
st.caption("Synthetic ZAR banking data | Posted transaction KPIs")

if not DATABASE.exists():
    st.error("Published snapshot is unavailable. Run the generation and pipeline commands first.")
    st.stop()

con = duckdb.connect(str(DATABASE), read_only=True)
try:
    overview = con.execute(
        "SELECT COUNT(*) AS transaction_count, "
        "COALESCE(SUM(amount_cents),0) AS gross_volume_cents, "
        "COALESCE(SUM(CASE WHEN direction='credit' THEN amount_cents ELSE -amount_cents END),0) AS net_flow_cents, "
        "COALESCE(SUM(fee_cents),0) AS fee_cents "
        "FROM fact_transactions WHERE status='posted'"
    ).fetchone()
    loans = con.execute("SELECT COALESCE(SUM(outstanding_cents),0) FROM fact_loan_summary").fetchone()
finally:
    con.close()

cols = st.columns(5)
cols[0].metric("Posted transactions", f"{overview[0]:,.0f}")
cols[1].metric("Gross volume (ZAR)", f"R {overview[1] / 100:,.2f}")
cols[2].metric("Net flow (ZAR)", f"R {overview[2] / 100:,.2f}")
cols[3].metric("Fees (ZAR)", f"R {overview[3] / 100:,.2f}")
cols[4].metric("Outstanding loans (ZAR)", f"R {loans[0] / 100:,.2f}")

tab_trends, tab_channels, tab_loans, tab_quality, tab_ai = st.tabs(
    ["Transactions", "Channels", "Loans", "Data quality", "AI analytics"]
)

with tab_trends:
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        trends = con.execute("SELECT * FROM mart_daily_transactions ORDER BY snapshot_date").fetchdf()
    finally:
        con.close()
    if trends.empty:
        st.info("No daily transaction data is available.")
    else:
        st.line_chart(trends.set_index("snapshot_date")[["gross_volume_cents"]])
        st.dataframe(trends, use_container_width=True)

with tab_channels:
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        channels = con.execute("SELECT * FROM mart_channel_usage ORDER BY gross_volume_cents DESC").fetchdf()
    finally:
        con.close()
    st.bar_chart(channels.set_index("channel_name")[["gross_volume_cents"]])

with tab_loans:
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        loan_rows = con.execute("SELECT * FROM mart_loan_summary ORDER BY outstanding_cents DESC").fetchdf()
    finally:
        con.close()
    st.dataframe(loan_rows, use_container_width=True)

with tab_quality:
    quality_path = Path("data/metadata/quality_latest.json")
    if quality_path.exists():
        st.json(json.loads(quality_path.read_text(encoding="utf-8")))
    else:
        st.info("No quality metrics have been published.")

with tab_ai:
    question = st.text_input("Ask about transaction trends, channels or loans")
    if st.button("Ask"):
        st.info("Start the FastAPI service and POST to /api/v1/analytics/ask.")
