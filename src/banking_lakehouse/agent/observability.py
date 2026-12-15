from __future__ import annotations

import os
from typing import Any


def configure_langsmith(settings: Any | None = None) -> dict:
    if settings is None:
        from banking_lakehouse.config import load_settings

        settings = load_settings()

    tracing = bool(settings.langsmith_tracing)
    if not tracing:
        os.environ["LANGSMITH_TRACING"] = "false"
        os.environ["LANGCHAIN_TRACING_V2"] = "false"
        return {"enabled": False, "status": "disabled"}

    api_key = settings.langsmith_api_key
    if not api_key:
        os.environ["LANGSMITH_TRACING"] = "false"
        os.environ["LANGCHAIN_TRACING_V2"] = "false"
        return {
            "enabled": True,
            "status": "blocked",
            "reason": "LANGSMITH_API_KEY is not configured",
        }

    try:
        import langsmith  # noqa: F401
    except ImportError:
        os.environ["LANGSMITH_TRACING"] = "false"
        os.environ["LANGCHAIN_TRACING_V2"] = "false"
        return {
            "enabled": True,
            "status": "blocked",
            "reason": "langsmith package is not installed",
        }

    os.environ["LANGSMITH_API_KEY"] = api_key
    os.environ["LANGSMITH_TRACING"] = "true"
    os.environ["LANGCHAIN_TRACING_V2"] = "true"

    if settings.langsmith_project:
        os.environ["LANGSMITH_PROJECT"] = settings.langsmith_project
    if settings.langsmith_endpoint:
        os.environ["LANGSMITH_ENDPOINT"] = settings.langsmith_endpoint

    return {"enabled": True, "status": "configured"}


def langsmith_status() -> dict:
    return configure_langsmith()


def safe_trace_config(thread_id: str | None = None) -> dict:
    provider = os.getenv("LLM_PROVIDER", "mock").lower()

    return {
        "tags": ["banking-lakehouse", "langgraph", "analytics"],
        "metadata": {
            "application": "banking-lakehouse",
            "provider": provider,
        },
        "recursion_limit": 8,
        "configurable": {
            "thread_id": thread_id
        } if thread_id else {},
    }


def _redacted_trace_payload(_: Any) -> dict:
    return {"redacted": True}


def invoke_with_langsmith(
    *,
    graph: Any,
    invoke_input: dict,
    invoke_config: dict,
    project_name: str,
    tags: list[str],
    metadata: dict,
) -> dict:
    from langsmith import traceable
    from langsmith.run_helpers import tracing_context

    @traceable(
        name="banking-lakehouse-analytics",
        run_type="chain",
        project_name=project_name,
        tags=tags,
        metadata=metadata,
        process_inputs=_redacted_trace_payload,
        process_outputs=_redacted_trace_payload,
    )
    def invoke(_invoke_input: dict, _invoke_config: dict) -> dict:
        with tracing_context(enabled=False):
            return graph.invoke(_invoke_input, _invoke_config)

    return invoke(invoke_input, invoke_config)
