from __future__ import annotations

import os


class GroqProvider:
    def __init__(self, api_key: str | None = None, model: str | None = None) -> None:
        self.api_key = api_key or os.getenv("GROQ_API_KEY")
        self.model = model or os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")

    def generate_sql(self, question: str) -> str:
        if not self.api_key:
            raise RuntimeError("GROQ_API_KEY is required for Groq provider")
        try:
            from groq import Groq
        except ImportError as exc:
            raise RuntimeError("Groq package is not installed") from exc

        client = Groq(api_key=self.api_key)
        response = client.chat.completions.create(
            model=self.model,
            temperature=0,
            messages=[
                {
                    "role": "system",
                    "content": (
                        "Generate exactly one read-only DuckDB SQL SELECT for the approved "
                        "aggregate tables only: mart_daily_transactions, mart_channel_usage, "
                        "mart_loan_summary, dim_date, dim_branch, dim_channel. "
                        "Never use DDL, DML, ATTACH, COPY, PRAGMA, file functions or other tables."
                    ),
                },
                {"role": "user", "content": question},
            ],
        )
        return response.choices[0].message.content.strip()


class MockProvider:
    def generate_sql(self, question: str) -> str:
        normalized = question.lower()
        if "channel" in normalized:
            return "SELECT channel_name, transaction_count, gross_volume_cents, fee_cents FROM mart_channel_usage ORDER BY gross_volume_cents DESC"
        if "loan" in normalized:
            return "SELECT loan_type, status, loan_count, outstanding_cents FROM mart_loan_summary ORDER BY outstanding_cents DESC"
        return "SELECT snapshot_date, transaction_count, gross_volume_cents, net_flow_cents, fee_cents FROM mart_daily_transactions ORDER BY snapshot_date DESC LIMIT 30"
