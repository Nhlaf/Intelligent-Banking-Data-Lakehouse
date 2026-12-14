from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from langgraph.graph import END, StateGraph
from langgraph.checkpoint.memory import InMemorySaver

from .nodes import (
    clarify_or_refuse,
    classify_intent,
    compose_answer,
    execute_sql,
    generate_sql,
    retrieve_schema,
    validate_sql_node,
)
from .state import AgentState



@lru_cache(maxsize=4)
def build_agent_graph(database: Path):
    graph = StateGraph(AgentState)
    graph.add_node("classify_intent", classify_intent)
    graph.add_node("retrieve_schema", retrieve_schema)
    graph.add_node("generate_sql", generate_sql)
    graph.add_node("validate_sql", validate_sql_node)
    graph.add_node("execute_sql", lambda state: execute_sql(state, database))
    graph.add_node("assess_results", lambda state: state)
    graph.add_node("compose_answer", compose_answer)
    graph.add_node("clarify_or_refuse", clarify_or_refuse)

    graph.set_entry_point("classify_intent")
    graph.add_conditional_edges("classify_intent", lambda s: "supported" if s["intent"] == "analytics" else "unsupported", {"supported": "retrieve_schema", "unsupported": "clarify_or_refuse"})
    graph.add_edge("retrieve_schema", "generate_sql")
    graph.add_edge("generate_sql", "validate_sql")
    graph.add_conditional_edges(
        "validate_sql",
        lambda s: (
            "valid"
            if not s.get("validation_errors")
            else (
                "reject"
                if s.get("provider_status") in {
                    "missing_credentials",
                    "invalid_credentials",
                    "timeout",
                    "unavailable",
                }
                else ("retry" if s.get("attempts", 0) < 2 else "reject")
            )
        ),
        {"valid": "execute_sql", "retry": "generate_sql", "reject": "clarify_or_refuse"},
    )
    graph.add_edge("execute_sql", "assess_results")
    graph.add_conditional_edges("assess_results", lambda s: "clarify" if s.get("status") == "error" else ("success" if s.get("query_results") else ("retry" if s.get("attempts", 0) < 2 else "clarify")), {"success": "compose_answer", "retry": "retrieve_schema", "clarify": "clarify_or_refuse"})
    graph.add_edge("compose_answer", END)
    graph.add_edge("clarify_or_refuse", END)
    return graph.compile(checkpointer=InMemorySaver())
