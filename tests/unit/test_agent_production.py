from banking_lakehouse.agent.graph import build_agent_graph
from banking_lakehouse.agent.nodes import classify_intent
from banking_lakehouse.agent.providers import MockProvider
from banking_lakehouse.agent.sql_guard import validate_sql
from banking_lakehouse.agent.evaluation import deepeval_evaluate, langsmith_status


def test_sensitive_action_requires_approval() -> None:
    state = classify_intent({"question": "Email this report to the board"})
    assert state["intent"] == "unsupported"
    assert state["approval_required"] is True
    assert state["approval_status"] == "pending"


def test_mock_provider_returns_allowlisted_sql() -> None:
    sql = MockProvider().generate_sql("Show daily transaction trends")
    assert validate_sql(sql) == []


def test_agent_graph_compiles_with_checkpointer(tmp_path) -> None:
    database = tmp_path / "banking.duckdb"
    database.touch()
    graph = build_agent_graph(database)
    assert graph is not None


def test_optional_evaluations_are_safe_offline(monkeypatch) -> None:
    monkeypatch.delenv("DEEPEVAL_ENABLED", raising=False)
    monkeypatch.delenv("LANGSMITH_TRACING", raising=False)
    assert deepeval_evaluate("answer", "question", "context")["status"] == "skipped"
    assert langsmith_status()["status"] == "disabled"


def test_deepeval_metrics_are_blocked_when_groq_key_is_unset(monkeypatch) -> None:
    monkeypatch.setenv("DEEPEVAL_ENABLED", "true")
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    result = deepeval_evaluate(
        "I found 6 channel rows.",
        "Show channel activity.",
        "Approved aggregate table: mart_channel_usage.",
    )
    assert result["enabled"] is True
    assert result["status"] == "blocked"
    assert "GROQ_API_KEY" in result["reason"]
