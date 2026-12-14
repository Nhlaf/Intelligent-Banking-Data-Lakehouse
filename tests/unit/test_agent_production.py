from banking_lakehouse.agent.graph import build_agent_graph
from banking_lakehouse.agent.nodes import classify_intent
from banking_lakehouse.agent.providers import MockProvider
from banking_lakehouse.agent.sql_guard import validate_sql
from banking_lakehouse.agent.evaluation import deepeval_evaluate, langsmith_status
from banking_lakehouse.agent.providers import (
    GroqAuthenticationError,
    GroqConfigurationError,
    GroqProvider,
    GroqTimeoutError,
)
import pytest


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


def test_groq_provider_missing_credential_is_explicit(monkeypatch) -> None:
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    try:
        GroqProvider().generate_sql("Show channels")
        assert False
    except GroqConfigurationError as exc:
        assert "GROQ_API_KEY" in str(exc)


def test_groq_provider_strips_sql_fence(monkeypatch) -> None:
    from types import SimpleNamespace
    import groq

    class FakeCompletions:
        def create(self, **kwargs):
            return SimpleNamespace(
                choices=[
                    SimpleNamespace(
                        message=SimpleNamespace(
                            content="```sql\nSELECT * FROM mart_channel_usage LIMIT 10\n```"
                        )
                    )
                ]
            )

    class FakeGroq:
        def __init__(self, api_key):
            self.chat = SimpleNamespace(completions=FakeCompletions())

    monkeypatch.setattr(groq, "Groq", FakeGroq)
    sql = GroqProvider(api_key="test-key", model="test-model").generate_sql("Show channels")
    assert sql == "SELECT * FROM mart_channel_usage LIMIT 10"


def test_groq_provider_maps_invalid_credentials(monkeypatch) -> None:
    import groq

    class AuthenticationFailure(Exception):
        status_code = 401

    class FakeGroq:
        def __init__(self, api_key):
            raise AuthenticationFailure("invalid")

    monkeypatch.setattr(groq, "Groq", FakeGroq)
    try:
        GroqProvider(api_key="bad-key").generate_sql("Show channels")
        assert False
    except GroqAuthenticationError:
        assert True


def test_groq_provider_maps_timeout(monkeypatch) -> None:
    import groq

    class TimeoutFailure(Exception):
        pass

    class FakeCompletions:
        def create(self, **kwargs):
            raise TimeoutFailure()

    class FakeGroq:
        def __init__(self, api_key):
            raise TimeoutFailure()

    monkeypatch.setattr(groq, "Groq", FakeGroq)
    try:
        GroqProvider(api_key="test-key").generate_sql("Show channels")
        assert False
    except GroqTimeoutError:
        assert True


def test_deepeval_metric_classes_import_without_live_calls() -> None:
    from deepeval.metrics import AnswerRelevancyMetric, FaithfulnessMetric
    assert AnswerRelevancyMetric is not None
    assert FaithfulnessMetric is not None


def test_live_groq_sql_generation_when_explicitly_enabled() -> None:
    import os

    if os.getenv("RUN_LIVE_GROQ_TEST", "").lower() != "true":
        pytest.skip("Set RUN_LIVE_GROQ_TEST=true and GROQ_API_KEY to run live verification")
    sql = GroqProvider().generate_sql("Show the top channel by gross transaction volume")
    assert validate_sql(sql) == []
