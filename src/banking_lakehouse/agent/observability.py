from __future__ import annotations

import os
from typing import Any


def configure_langsmith(settings: Any | None = None) -> dict:
    if settings is None:
        from banking_lakehouse.config import load_settings

        settings = load_settings()

    tracing = bool(settings.langsmith_tracing)
    os.environ["LANGSMITH_HIDE_INPUTS"] = "true"
    os.environ["LANGSMITH_HIDE_OUTPUTS"] = "true"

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