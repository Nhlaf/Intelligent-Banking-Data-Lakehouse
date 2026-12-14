from __future__ import annotations

import os
import asyncio


class GroqDeepEvalJudge:
    def __init__(self, api_key: str | None = None, model: str | None = None) -> None:
        self.api_key = api_key or os.getenv("GROQ_API_KEY")
        self.model_name = model or os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile")

    def load_model(self):
        if not self.api_key:
            raise RuntimeError("GROQ_API_KEY is required for DeepEval Groq judge")
        from groq import Groq
        return Groq(api_key=self.api_key)

    def generate(self, prompt: str, *args, **kwargs) -> str:
        client = self.load_model()
        response = client.chat.completions.create(
            model=self.model_name,
            temperature=0,
            messages=[{"role": "user", "content": prompt}],
        )
        return response.choices[0].message.content or ""

    async def a_generate(self, prompt: str, *args, **kwargs) -> str:
        return await asyncio.to_thread(self.generate, prompt, *args, **kwargs)

    def get_model_name(self) -> str:
        return self.model_name


def _groq_deepeval_model():
    try:
        from deepeval.models import DeepEvalBaseLLM
    except ImportError:
        return None

    class GroqDeepEvalAdapter(DeepEvalBaseLLM):
        def __init__(self, api_key: str | None = None, model: str | None = None) -> None:
            judge = GroqDeepEvalJudge(api_key=api_key, model=model)
            self.judge = judge
            super().__init__(model=judge.model_name)

        def load_model(self):
            return self.judge.load_model()

        def generate(self, prompt: str, *args, **kwargs) -> str:
            return self.judge.generate(prompt, *args, **kwargs)

        async def a_generate(self, prompt: str, *args, **kwargs) -> str:
            return await self.judge.a_generate(prompt, *args, **kwargs)

        def get_model_name(self) -> str:
            return self.judge.model_name

    return GroqDeepEvalAdapter


def deepeval_evaluate(answer: str, question: str, context: str) -> dict:
    if os.getenv("DEEPEVAL_ENABLED", "false").lower() != "true":
        return {"enabled": False, "status": "skipped"}
    try:
        from deepeval.metrics import AnswerRelevancyMetric, FaithfulnessMetric
        from deepeval.test_case import LLMTestCase
    except ImportError:
        return {"enabled": True, "status": "blocked", "reason": "deepeval is not installed"}

    adapter_type = _groq_deepeval_model()
    if adapter_type is None:
        return {"enabled": True, "status": "blocked", "reason": "DeepEval model adapter is unavailable"}
    if not os.getenv("GROQ_API_KEY"):
        return {"enabled": True, "status": "blocked", "reason": "GROQ_API_KEY is not configured"}

    model = adapter_type(
        api_key=os.getenv("GROQ_API_KEY"),
        model=os.getenv("GROQ_MODEL", "llama-3.3-70b-versatile"),
    )
    test_case = LLMTestCase(
        input=question,
        actual_output=answer,
        retrieval_context=[context],
    )
    faithfulness = FaithfulnessMetric(threshold=0.7, model=model, async_mode=False)
    relevancy = AnswerRelevancyMetric(threshold=0.7, model=model, async_mode=False)
    faithfulness.measure(test_case)
    relevancy.measure(test_case)
    return {
        "enabled": True,
        "status": "passed" if faithfulness.success and relevancy.success else "failed",
        "faithfulness_score": getattr(faithfulness, "score", None),
        "answer_relevancy_score": getattr(relevancy, "score", None),
        "judge": "groq",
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
