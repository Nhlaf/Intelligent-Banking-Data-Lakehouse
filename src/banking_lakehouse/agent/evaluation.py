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
