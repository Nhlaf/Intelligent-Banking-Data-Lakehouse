from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class AskRequest(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    request_id: str | None = None


class AskResponse(BaseModel):
    request_id: str
    status: str
    answer: str
    sql: str | None = None
    aggregate_rows: list[dict[str, Any]]
    snapshot_id: str | None = None
    warnings: list[str] = []
    evaluation: dict[str, Any] | None = None
    observability: dict[str, Any] | None = None
    provider_status: str | None = None
