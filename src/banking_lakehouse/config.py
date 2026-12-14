from __future__ import annotations

import os
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field


class Settings(BaseModel):
    model_config = ConfigDict(extra="ignore")

    app_env: str = Field(default="development", alias="APP_ENV")
    data_root: Path = Field(default=Path("data"), alias="DATA_ROOT")
    data_profile: str = Field(default="small", alias="DATA_PROFILE")
    data_seed: int = Field(default=2026, alias="DATA_SEED")
    as_of_date: str = Field(default="2026-12-09", alias="AS_OF_DATE")
    llm_provider: str = Field(default="mock", alias="LLM_PROVIDER")
    groq_api_key: str | None = Field(default=None, alias="GROQ_API_KEY")
    groq_model: str = Field(default="llama-3.3-70b-versatile", alias="GROQ_MODEL")
    groq_timeout_seconds: float = Field(default=15, alias="GROQ_TIMEOUT_SECONDS")
    api_base_url: str = Field(default="http://127.0.0.1:8000", alias="API_BASE_URL")
    automation_api_key: str | None = Field(default=None, alias="AUTOMATION_API_KEY")
    langsmith_tracing: bool = Field(default=False, alias="LANGSMITH_TRACING")
    langsmith_api_key: str | None = Field(default=None, alias="LANGSMITH_API_KEY")
    langsmith_project: str = Field(default="banking-lakehouse", alias="LANGSMITH_PROJECT")
    langsmith_endpoint: str | None = Field(default=None, alias="LANGSMITH_ENDPOINT")
    deepeval_enabled: bool = Field(default=False, alias="DEEPEVAL_ENABLED")


def load_settings(environ: dict[str, str] | None = None) -> Settings:
    source = environ if environ is not None else os.environ
    return Settings.model_validate(source)
