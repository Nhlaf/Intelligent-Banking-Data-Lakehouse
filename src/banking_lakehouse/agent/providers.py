from __future__ import annotations

import os
import re


class GroqProviderError(RuntimeError):
    pass


class GroqConfigurationError(GroqProviderError):
    pass


class GroqAuthenticationError(GroqProviderError):
    pass


class GroqTimeoutError(GroqProviderError):
    pass


class GroqUnavailableError(GroqProviderError):
    pass


class GroqProvider:
    def __init__(
        self,
        api_key: str | None = None,
        model: str | None = None,
        timeout_seconds: float = 15,
    ) -> None:
        self.api_key = api_key or os.getenv("GROQ_API_KEY")
        self.model = model or os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")
        self.timeout_seconds = timeout_seconds

    def generate_sql(self, question: str) -> str:
        if not self.api_key:
            raise GroqConfigurationError("GROQ_API_KEY is not configured")
        try:
            from groq import Groq
        except ImportError as exc:
            raise GroqUnavailableError("Groq package is unavailable") from exc

        try:
            client = Groq(api_key=self.api_key)
            response = client.chat.completions.create(
                model=self.model,
                temperature=0,
                timeout=self.timeout_seconds,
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
        except Exception as exc:
            status_code = getattr(exc, "status_code", None)
            class_name = type(exc).__name__.lower()
            if status_code in (401, 403) or "authentication" in class_name or "auth" in class_name:
                raise GroqAuthenticationError("Groq rejected the API credential") from exc
            if "timeout" in class_name or "timedout" in class_name:
                raise GroqTimeoutError("Groq request timed out") from exc
            raise GroqUnavailableError("Groq service request failed") from exc

        content = response.choices[0].message.content or ""
        fenced = re.search(r"```(?:sql)?\s*(.*?)```", content, flags=re.I | re.S)
        return fenced.group(1).strip() if fenced else content.strip()


class MockProvider:
    def generate_sql(self, question: str) -> str:
        normalized = question.lower()
        if "channel" in normalized:
            return "SELECT channel_name, transaction_count, gross_volume_cents, fee_cents FROM mart_channel_usage ORDER BY gross_volume_cents DESC"
        if "loan" in normalized:
            return "SELECT loan_type, status, loan_count, outstanding_cents FROM mart_loan_summary ORDER BY outstanding_cents DESC"
        return "SELECT snapshot_date, transaction_count, gross_volume_cents, net_flow_cents, fee_cents FROM mart_daily_transactions ORDER BY snapshot_date DESC LIMIT 30"
