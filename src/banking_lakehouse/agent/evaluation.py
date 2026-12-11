from __future__ import annotations

import os


def deepeval_evaluate(answer: str, question: str, context: str) -> dict:
    if os.getenv("DEEPEVAL_ENABLED", "false").lower() != "true":
        return {"enabled": False, "status": "skipped"}
    try:
        from deepeval.metrics import FaithfulnessMetric
        from deepeval.test_case import LLMTestCase
    except ImportError:
        return {"enabled": True, "status": "blocked", "reason": "deepeval is not installed"}

    test_case = LLMTestCase(
        input=question,
        actual_output=answer,
        retrieval_context=[context],
    )
    metric = FaithfulnessMetric(threshold=0.7)
    metric.measure(test_case)
    return {
        "enabled": True,
        "status": "passed" if metric.success else "failed",
        "score": getattr(metric, "score", None),
    }


def langsmith_status() -> dict:
    tracing = os.getenv("LANGSMITH_TRACING", "false").lower() == "true"
    api_key = os.getenv("LANGSMITH_API_KEY")
    if not tracing:
        return {"enabled": False, "status": "disabled"}
    if not api_key:
        return {"enabled": True, "status": "blocked", "reason": "LANGSMITH_API_KEY is not configured"}
    try:
        import langsmith  # noqa: F401
        return {"enabled": True, "status": "configured"}
    except ImportError:
        return {"enabled": True, "status": "blocked", "reason": "langsmith package is not installed"}
