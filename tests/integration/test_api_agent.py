from fastapi.testclient import TestClient

from api.main import app


def test_health_and_readiness() -> None:
    client = TestClient(app)
    assert client.get("/health").status_code == 200
    response = client.get("/ready")
    assert response.status_code in (200, 503)


def test_mock_agent_answers_supported_question() -> None:
    if not __import__("pathlib").Path("data/exports/banking.duckdb").exists():
        return
    client = TestClient(app)
    response = client.post("/api/v1/analytics/ask", json={"question": "Show daily transaction trends"})
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] in ("success", "clarify")
    assert payload["request_id"]


def test_report_endpoint_generates_local_report() -> None:
    client = TestClient(app)
    response = client.post("/api/v1/reports/generate")
    assert response.status_code == 200
    assert response.json()["status"] in ("generated", "snapshot_unavailable")


def test_sensitive_agent_request_requires_approval() -> None:
    client = TestClient(app)
    response = client.post(
        "/api/v1/analytics/ask",
        json={"question": "Email this transaction report to my manager"},
    )
    assert response.status_code == 200
    assert response.json()["status"] == "clarify"


def test_groq_missing_credential_is_safe(monkeypatch) -> None:
    monkeypatch.setenv("LLM_PROVIDER", "groq")
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    client = TestClient(app)
    response = client.post(
        "/api/v1/analytics/ask",
        json={"question": "Show channel activity"},
    )
    assert response.status_code == 200
    payload = response.json()
    assert payload["status"] == "clarify"
    assert payload["provider_status"] == "missing_credentials"
