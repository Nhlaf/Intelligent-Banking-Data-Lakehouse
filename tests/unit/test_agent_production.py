from banking_lakehouse.agent.graph import build_agent_graph
from banking_lakehouse.agent.nodes import classify_intent
from banking_lakehouse.agent.providers import MockProvider
from banking_lakehouse.agent.sql_guard import validate_sql
from banking_lakehouse.agent.evaluation import deepeval_evaluate, langsmith_status
from banking_lakehouse.agent.observability import (
    _redacted_trace_payload,
    configure_langsmith,
    safe_trace_config,
)
from banking_lakehouse.config import load_settings
from banking_lakehouse.agent.providers import (
    GroqAuthenticationError,
    GroqConfigurationError,
    GroqProvider,
    GroqTimeoutError,
)
from contextlib import contextmanager
from unittest.mock import Mock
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


def test_langsmith_missing_key_is_blocked_without_disabling_agent(monkeypatch) -> None:
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    monkeypatch.delenv("LANGSMITH_API_KEY", raising=False)
    result = langsmith_status()
    assert result["enabled"] is True
    assert result["status"] == "blocked"
    assert "LANGSMITH_API_KEY" in result["reason"]


def test_langsmith_configured_status_uses_environment(monkeypatch) -> None:
    monkeypatch.setenv("LANGSMITH_TRACING", "true")
    monkeypatch.setenv("LANGSMITH_API_KEY", "test-langsmith-key")
    monkeypatch.setenv("LANGSMITH_PROJECT", "test-project")
    result = configure_langsmith(load_settings())
    assert result == {"enabled": True, "status": "configured"}
    assert _redacted_trace_payload({"question": "private"}) == {"redacted": True}


def test_langsmith_trace_metadata_contains_no_sensitive_request_data() -> None:
    trace_config = safe_trace_config(thread_id="safe-thread")
    serialized_metadata = repr(trace_config["metadata"])

    assert "banking-lakehouse" in serialized_metadata
    assert "provider" in trace_config["metadata"]
    assert "safe-thread" not in serialized_metadata
    assert "question" not in serialized_metadata
    assert "sql" not in serialized_metadata

    assert trace_config["configurable"]["thread_id"] == "safe-thread"


def test_invoke_with_langsmith_passes_redaction_processors(monkeypatch) -> None:
    import langsmith

    captured = {}

    def fake_traceable(**kwargs):
        captured.update(kwargs)
        return lambda function: function

    monkeypatch.setattr(langsmith, "traceable", fake_traceable)

    @contextmanager
    def fake_tracing_context(*, enabled):
        assert enabled is False
        yield

    monkeypatch.setattr(
        "langsmith.run_helpers.tracing_context",
        fake_tracing_context,
    )

    graph = Mock()
    graph.invoke.return_value = {"answer": "original answer"}

    from banking_lakehouse.agent.observability import invoke_with_langsmith

    invoke_with_langsmith(
        graph=graph,
        invoke_input={"question": "private question"},
        invoke_config={"configurable": {"thread_id": "private-thread"}},
        project_name="banking-lakehouse",
        tags=["banking-lakehouse"],
        metadata={"provider": "mock"},
    )

    assert captured["process_inputs"] is _redacted_trace_payload
    assert captured["process_outputs"] is _redacted_trace_payload
    sensitive_input = {
        "question": "Show top channels",
        "sql": "SELECT * FROM mart_channel_usage",
    }
    sensitive_output = {
        "sql": "SELECT * FROM mart_channel_usage",
        "query_results": [{"channel_name": "branch", "gross_volume_cents": 94840660}],
        "answer": "Branch has the highest gross volume.",
    }
    assert captured["process_inputs"](sensitive_input) == {"redacted": True}
    assert captured["process_outputs"](sensitive_output) == {"redacted": True}


def test_invoke_with_langsmith_disables_nested_tracing(monkeypatch) -> None:
    import langsmith

    monkeypatch.setattr(
        langsmith,
        "traceable",
        lambda **_: lambda function: function,
    )

    context_calls = []

    @contextmanager
    def fake_tracing_context(*, enabled):
        context_calls.append(enabled)
        yield

    monkeypatch.setattr(
        "langsmith.run_helpers.tracing_context",
        fake_tracing_context,
    )

    graph = Mock()
    graph.invoke.return_value = {"status": "success"}

    from banking_lakehouse.agent.observability import invoke_with_langsmith

    invoke_with_langsmith(
        graph=graph,
        invoke_input={"question": "private question"},
        invoke_config={"recursion_limit": 8},
        project_name="banking-lakehouse",
        tags=[],
        metadata={},
    )

    assert context_calls == [False]


def test_invoke_with_langsmith_passes_original_input_to_graph(monkeypatch) -> None:
    import langsmith

    monkeypatch.setattr(
        langsmith,
        "traceable",
        lambda **_: lambda function: function,
    )

    @contextmanager
    def fake_tracing_context(*, enabled):
        assert enabled is False
        yield

    monkeypatch.setattr(
        "langsmith.run_helpers.tracing_context",
        fake_tracing_context,
    )

    graph = Mock()
    graph.invoke.return_value = {"status": "success"}
    invoke_input = {"question": "Show daily trends", "request_id": "test-request"}
    invoke_config = {"configurable": {"thread_id": "test-request"}}

    from banking_lakehouse.agent.observability import invoke_with_langsmith

    invoke_with_langsmith(
        graph=graph,
        invoke_input=invoke_input,
        invoke_config=invoke_config,
        project_name="banking-lakehouse",
        tags=[],
        metadata={},
    )

    graph.invoke.assert_called_once_with(invoke_input, invoke_config)


def test_invoke_with_langsmith_returns_original_graph_result(monkeypatch) -> None:
    import langsmith

    monkeypatch.setattr(
        langsmith,
        "traceable",
        lambda **_: lambda function: function,
    )

    @contextmanager
    def fake_tracing_context(*, enabled):
        assert enabled is False
        yield

    monkeypatch.setattr(
        "langsmith.run_helpers.tracing_context",
        fake_tracing_context,
    )

    original_result = {
        "status": "success",
        "answer": "The original answer",
        "sql": "SELECT * FROM mart_daily_transactions",
    }
    graph = Mock()
    graph.invoke.return_value = original_result

    from banking_lakehouse.agent.observability import invoke_with_langsmith

    returned_result = invoke_with_langsmith(
        graph=graph,
        invoke_input={"question": "private question"},
        invoke_config={"recursion_limit": 8},
        project_name="banking-lakehouse",
        tags=[],
        metadata={},
    )

    assert returned_result is original_result
    assert _redacted_trace_payload(original_result) == {"redacted": True}


def test_invoke_with_langsmith_propagates_graph_exceptions(monkeypatch) -> None:
    import langsmith

    monkeypatch.setattr(
        langsmith,
        "traceable",
        lambda **_: lambda function: function,
    )

    @contextmanager
    def fake_tracing_context(*, enabled):
        assert enabled is False
        yield

    monkeypatch.setattr(
        "langsmith.run_helpers.tracing_context",
        fake_tracing_context,
    )

    graph = Mock()
    graph.invoke.side_effect = RuntimeError("graph execution failed")

    from banking_lakehouse.agent.observability import invoke_with_langsmith

    with pytest.raises(RuntimeError, match="graph execution failed"):
        invoke_with_langsmith(
            graph=graph,
            invoke_input={"question": "private question"},
            invoke_config={"recursion_limit": 8},
            project_name="banking-lakehouse",
            tags=[],
            metadata={},
        )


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
