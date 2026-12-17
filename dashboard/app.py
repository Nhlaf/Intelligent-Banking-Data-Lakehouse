from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

import duckdb
import streamlit as st

from banking_lakehouse.config import load_settings

SETTINGS = load_settings()
DATA_ROOT = SETTINGS.data_root
DATABASE = DATA_ROOT / "exports" / "banking.duckdb"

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
    loans = con.execute("SELECT COALESCE(SUM(outstanding_cents),0) FROM fact_loan_snapshot").fetchone()
finally:
    con.close()

cols = st.columns(5)
cols[0].metric("Posted transactions", f"{overview[0]:,.0f}")
cols[1].metric("Gross volume (ZAR)", f"R {overview[1] / 100:,.2f}")
cols[2].metric("Net flow (ZAR)", f"R {overview[2] / 100:,.2f}")
cols[3].metric("Fees (ZAR)", f"R {overview[3] / 100:,.2f}")
cols[4].metric("Outstanding loans (ZAR)", f"R {loans[0] / 100:,.2f}")

tab_trends, tab_channels, tab_loans, tab_quality, tab_ai, tab_architecture = st.tabs(
    [
        "Transactions",
        "Channels",
        "Loans",
        "Data quality",
        "AI analytics",
        "Data architecture",
    ]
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
    quality_path = DATA_ROOT / "metadata" / "quality_latest.json"
    if quality_path.exists():
        st.json(json.loads(quality_path.read_text(encoding="utf-8")))
    else:
        st.info("No quality metrics have been published.")

with tab_ai:
    question = st.text_input("Ask about transaction trends, channels or loans")
    if st.button("Ask", type="primary"):
        if not question.strip():
            st.warning("Enter a question before submitting.")
            st.stop()
        api_base_url = os.getenv("API_BASE_URL", SETTINGS.api_base_url).rstrip("/")
        request = urllib.request.Request(
            f"{api_base_url}/api/v1/analytics/ask",
            data=json.dumps({"question": question}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
            st.success(payload.get("answer", "No answer returned"))
            if payload.get("sql"):
                st.code(payload["sql"], language="sql")
            if payload.get("aggregate_rows"):
                st.dataframe(payload["aggregate_rows"], use_container_width=True)
            if payload.get("warnings"):
                st.warning("\n".join(payload["warnings"]))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            st.error(f"Analytics API returned HTTP {exc.code}: {detail}")
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            st.error(f"Unable to reach the analytics API: {exc}")

with tab_architecture:
    st.subheader("Implemented warehouse star schema")
    st.code(
        """
dim_customer customer_key -> fact_transactions.customer_key
dim_account account_id -> fact_transactions.account_id
dim_channel channel_id -> fact_transactions.channel_id
dim_date date_key -> fact_transactions.date_key
dim_customer customer_key -> fact_loan_snapshot.customer_key
dim_branch branch_id -> fact_loan_snapshot.branch_id
""".strip(),
        language="text",
    )
    st.markdown(
        """
**Fact grains**

- `fact_transactions`: one transaction ID.
- `fact_loan_snapshot`: one loan ID per snapshot date.

**Delta relationship semantics**

Primary and foreign-key relationships are validated by transformation logic and joins.
Delta Lake tables do not enforce SQL constraints unless a separate validation or
constraint mechanism is added.

**Lineage**

CSV generation -> Bronze Delta -> Silver validation -> Gold dimensions/facts ->
versioned Parquet -> DuckDB -> API, dashboard and LangGraph.
"""
    )
    st.markdown(
        "Documentation: [ERD index](docs/erd/README.md), "
        "[data dictionary](docs/data_dictionary.md), "
        "[data lineage](docs/data_lineage.md)"
    )
