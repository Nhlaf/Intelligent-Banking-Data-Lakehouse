from __future__ import annotations

import json
from pathlib import Path

import duckdb

from .providers import MockProvider
from .sql_guard import validate_sql
from .state import AgentState


SCHEMA_CONTEXT = "Approved aggregate tables: mart_daily_transactions, mart_channel_usage, mart_loan_summary."


def classify_intent(state: AgentState) -> AgentState:
    question = state["question"].lower()
    supported = any(word in question for word in ("trend", "daily", "channel", "loan", "transaction", "volume", "fee"))
    return {**state, "intent": "analytics" if supported else "unsupported", "attempts": state.get("attempts", 0)}


def retrieve_schema(state: AgentState) -> AgentState:
    return {**state, "schema_context": SCHEMA_CONTEXT}


def generate_sql(state: AgentState) -> AgentState:
    provider = MockProvider()
    return {**state, "sql": provider.generate_sql(state["question"]), "attempts": state.get("attempts", 0) + 1}


def validate_sql_node(state: AgentState) -> AgentState:
    return {**state, "validation_errors": validate_sql(state.get("sql", ""))}


def execute_sql(state: AgentState, database: Path) -> AgentState:
    if not database.exists():
        return {**state, "status": "error", "answer": "Published snapshot is unavailable", "query_results": []}
    con = duckdb.connect(str(database), read_only=True)
    try:
        con.execute("SET max_memory='512MB'")
        con.execute("SET threads=2")
        con.execute("SET enable_external_access=false")
        con.execute("SET allow_unsigned_extensions=false")
        rows = con.execute(state["sql"]).fetchdf().head(100)
        results = json.loads(rows.to_json(orient="records", date_format="iso"))
        return {**state, "query_results": results}
    except Exception as exc:
        return {**state, "status": "error", "answer": f"Safe execution error: {type(exc).__name__}", "query_results": []}
    finally:
        con.close()


def compose_answer(state: AgentState) -> AgentState:
    rows = state.get("query_results", [])
    return {
        **state,
        "status": "success",
        "answer": f"I found {len(rows)} aggregate row(s) grounded in the published snapshot.",
        "warnings": [],
    }


def clarify_or_refuse(state: AgentState) -> AgentState:
    errors = state.get("validation_errors", [])
    if errors:
        answer = "I cannot run that query because it is outside the approved aggregate allowlist."
    elif state["intent"] == "unsupported":
        answer = "Please ask about transaction trends, channels, fees or loan aggregates."
    else:
        answer = "The question could not be answered from the available aggregate snapshot."
    return {**state, "status": "clarify", "answer": answer}
