from __future__ import annotations


class MockProvider:
    def generate_sql(self, question: str) -> str:
        normalized = question.lower()
        if "channel" in normalized:
            return "SELECT channel_name, transaction_count, gross_volume_cents, fee_cents FROM mart_channel_usage ORDER BY gross_volume_cents DESC"
        if "loan" in normalized:
            return "SELECT loan_type, status, loan_count, outstanding_cents FROM mart_loan_summary ORDER BY outstanding_cents DESC"
        return "SELECT snapshot_date, transaction_count, gross_volume_cents, net_flow_cents, fee_cents FROM mart_daily_transactions ORDER BY snapshot_date DESC LIMIT 30"
