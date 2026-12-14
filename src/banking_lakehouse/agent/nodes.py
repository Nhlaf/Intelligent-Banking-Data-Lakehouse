from __future__ import annotations

import os
import concurrent.futures
from pathlib import Path

import duckdb

from .providers import (
    GroqAuthenticationError,
    GroqConfigurationError,
    GroqProvider,
    GroqTimeoutError,
    GroqUnavailableError,
    MockProvider,
)
from .sql_guard import validate_sql
from .state import AgentState
from .evaluation import deepeval_evaluate, langsmith_status
from banking_lakehouse.config import load_settings


SCHEMA_CONTEXT = (
    "Approved aggregate tables: mart_daily_transactions "
    "(snapshot_date, transaction_count, gross_volume_cents, net_flow_cents, fee_cents), "
    "mart_channel_usage (channel_name, transaction_count, gross_volume_cents, fee_cents), "
    "mart_loan_summary (loan_type, status, loan_count, outstanding_cents)."
)


def classify_intent(state: AgentState) -> AgentState:
    question = state["question"].lower()
    sensitive = any(word in question for word in ("email", "send", "publish", "share", "approve", "payment"))
    if sensitive:
        return {
            **state,
            "intent": "unsupported",
            "approval_required": True,
            "approval_status": "pending",
            "attempts": state.get("attempts", 0),
        }
    supported = any(word in question for word in ("trend", "daily", "channel", "loan", "transaction", "volume", "fee"))
    return {**state, "intent": "analytics" if supported else "unsupported", "attempts": state.get("attempts", 0)}


def retrieve_schema(state: AgentState) -> AgentState:
    return {**state, "schema_context": SCHEMA_CONTEXT}


def generate_sql(state: AgentState) -> AgentState:
    provider_name = os.getenv("LLM_PROVIDER", "mock").lower()
    try:
        if provider_name == "groq":
            settings = load_settings()
            provider = GroqProvider(
                api_key=settings.groq_api_key,
                model=settings.groq_model,
                timeout_seconds=settings.groq_timeout_seconds,
            )
        else:
            provider = MockProvider()
        sql = provider.generate_sql(state["question"])
        return {
            **state,
            "sql": sql,
            "provider_status": "configured",
            "attempts": state.get("attempts", 0) + 1,
        }
    except GroqConfigurationError:
        return {
            **state,
            "sql": "",
            "provider_status": "missing_credentials",
            "validation_errors": ["Groq API credential is not configured"],
            "attempts": state.get("attempts", 0),
        }
    except GroqAuthenticationError:
        return {
            **state,
            "sql": "",
            "provider_status": "invalid_credentials",
            "validation_errors": ["Groq API credential was rejected"],
            "attempts": state.get("attempts", 0),
        }
    except GroqTimeoutError:
        return {
            **state,
            "sql": "",
            "provider_status": "timeout",
            "validation_errors": ["Groq request timed out"],
            "attempts": state.get("attempts", 0),
        }
    except GroqUnavailableError:
        return {
            **state,
            "sql": "",
            "provider_status": "unavailable",
            "validation_errors": ["Groq service is unavailable"],
            "attempts": state.get("attempts", 0),
        }
    except Exception as exc:
        return {
            **state,
            "sql": "",
            "validation_errors": [f"Provider error: {type(exc).__name__}"],
            "attempts": state.get("attempts", 0) + 1,
        }


def validate_sql_node(state: AgentState) -> AgentState:
    return {**state, "validation_errors": validate_sql(state.get("sql", ""))}


def execute_sql(state: AgentState, database: Path) -> AgentState:
    if not database.exists():
        return {**state, "status": "error", "answer": "Published snapshot is unavailable", "query_results": []}
    def run_query() -> list[dict]:
        con = duckdb.connect(str(database), read_only=True)
        try:
            con.execute("SET max_memory='512MB'")
            con.execute("SET threads=2")
            con.execute("SET enable_external_access=false")
            con.execute("SET allow_unsigned_extensions=false")
            cursor = con.execute(state["sql"])
            columns = [description[0] for description in cursor.description]
            rows = cursor.fetchmany(100)
            return [
                {
                    column: value.isoformat() if hasattr(value, "isoformat") else value
                    for column, value in zip(columns, row)
                }
                for row in rows
            ]
        finally:
            con.close()

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(run_query)
            results = future.result(timeout=5)
        return {**state, "query_results": results}
    except concurrent.futures.TimeoutError:
        return {**state, "status": "error", "answer": "Query exceeded the 5-second execution timeout.", "query_results": []}
    except Exception as exc:
        return {**state, "status": "error", "answer": f"Safe execution error: {type(exc).__name__}", "query_results": []}


def compose_answer(state: AgentState) -> AgentState:
    rows = state.get("query_results", [])
    insight = ""
    if rows:
        numeric_columns = [
            key
            for key in rows[0]
            if key.endswith("_cents") or key.endswith("_count")
        ]
        if "channel_name" in rows[0]:
            highest = max(rows, key=lambda row: row.get("gross_volume_cents", 0))
            insight = (
                f"Highest channel activity is {highest['channel_name']} "
                f"with {highest['gross_volume_cents']} gross cents."
            )
        elif "loan_type" in rows[0]:
            highest = max(rows, key=lambda row: row.get("outstanding_cents", 0))
            insight = (
                f"Highest loan exposure is {highest['loan_type']} "
                f"{highest['status']} with {highest['outstanding_cents']} outstanding cents."
            )
        elif numeric_columns:
            insight = f"The result contains {len(rows)} aggregate row(s)."
    evaluation = deepeval_evaluate(
        answer=(
            f"I found {len(rows)} aggregate warehouse rows grounded in the published snapshot."
        ),
        question=state["question"],
        context=state.get("schema_context", SCHEMA_CONTEXT),
    )
    observability = langsmith_status()
    snapshot_basis = "aggregated warehouse rows"
    return {
        **state,
        "status": "success",
        "answer": (
            f"I found {len(rows)} {snapshot_basis} grounded in the published snapshot. "
            f"{insight} "
            "Amounts are reported in ZAR cents and no financial advice is provided."
        ),
        "warnings": [],
        "evaluation": evaluation,
        "observability": observability,
    }


def clarify_or_refuse(state: AgentState) -> AgentState:
    errors = state.get("validation_errors", [])
    provider_status = state.get("provider_status")
    provider_answers = {
        "missing_credentials": "Groq is not configured. Set GROQ_API_KEY or use LLM_PROVIDER=mock.",
        "invalid_credentials": "Groq rejected the configured API credential.",
        "timeout": "The Groq request timed out. Try again or use mock mode.",
        "unavailable": "The Groq service is unavailable. Try again or use mock mode.",
    }
    if provider_status in provider_answers:
        return {
            **state,
            "status": "clarify",
            "answer": provider_answers[provider_status],
            "warnings": [provider_status],
        }
    if state.get("approval_required"):
        return {
            **state,
            "status": "clarify",
            "answer": "Sensitive external action requires explicit approval and is not executed.",
        }
    if errors:
        answer = "I cannot run that query because it is outside the approved aggregate allowlist."
    elif state["intent"] == "unsupported":
        answer = "Please ask about transaction trends, channels, fees or loan aggregates."
    else:
        answer = "The question could not be answered from the available aggregate snapshot."
    return {**state, "status": "clarify", "answer": answer}
