from __future__ import annotations

from typing import Literal, TypedDict


class AgentState(TypedDict, total=False):
    question: str
    request_id: str
    intent: str
    schema_context: str
    sql: str
    validation_errors: list[str]
    query_results: list[dict]
    attempts: int
    answer: str
    status: Literal["success", "clarify", "refused", "error"]
    warnings: list[str]
    approval_required: bool
    approval_status: Literal["pending", "approved", "rejected"]
    thread_id: str
    evaluation: dict
    observability: dict
    provider_status: Literal[
        "configured",
        "missing_credentials",
        "invalid_credentials",
        "timeout",
        "unavailable",
    ]
