from __future__ import annotations

import json
import uuid
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException

from banking_lakehouse.analytics.queries import overview
from banking_lakehouse.agent.graph import build_agent_graph
from banking_lakehouse.config import load_settings
from .schemas import AskRequest, AskResponse

DATA_ROOT = load_settings().data_root
DATABASE = DATA_ROOT / "exports" / "banking.duckdb"
MANIFEST = DATA_ROOT / "exports" / "manifest.json"

app = FastAPI(title="Intelligent Banking Lakehouse API", version="0.1.0")


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/ready")
def ready() -> dict:
    if not DATABASE.exists() or not MANIFEST.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    return {"status": "ready", "snapshot_id": manifest["snapshot_id"]}


@app.get("/api/v1/overview")
def overview_route() -> dict:
    if not DATABASE.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    return overview(DATABASE)


@app.get("/api/v1/transactions/trends")
def transaction_trends() -> dict:
    if not DATABASE.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        cursor = con.execute("SELECT * FROM mart_daily_transactions ORDER BY snapshot_date")
        columns = [description[0] for description in cursor.description]
        rows = [
            {
                column: value.isoformat() if hasattr(value, "isoformat") else value
                for column, value in zip(columns, row)
            }
            for row in cursor.fetchall()
        ]
        return {"rows": rows}
    finally:
        con.close()


@app.get("/api/v1/customers/segments")
def customer_segments() -> dict:
    if not DATABASE.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        cursor = con.execute("SELECT segment, COUNT(*) AS customer_count FROM dim_customer WHERE is_current GROUP BY segment ORDER BY customer_count DESC")
        columns = [description[0] for description in cursor.description]
        rows = [
            {column: value for column, value in zip(columns, row)}
            for row in cursor.fetchall()
        ]
        return {"rows": rows}
    finally:
        con.close()


@app.get("/api/v1/loans/summary")
def loans_summary() -> dict:
    if not DATABASE.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    con = duckdb.connect(str(DATABASE), read_only=True)
    try:
        cursor = con.execute("SELECT * FROM mart_loan_summary ORDER BY outstanding_cents DESC")
        columns = [description[0] for description in cursor.description]
        rows = [
            {column: value.isoformat() if hasattr(value, "isoformat") else value for column, value in zip(columns, row)}
            for row in cursor.fetchall()
        ]
        return {"rows": rows}
    finally:
        con.close()


@app.get("/api/v1/quality")
def quality() -> dict:
    path = DATA_ROOT / "metadata" / "quality_latest.json"
    if not path.exists():
        raise HTTPException(status_code=503, detail="Quality metrics unavailable")
    return json.loads(path.read_text(encoding="utf-8"))


@app.get("/api/v1/pipeline/runs")
def pipeline_runs() -> dict:
    metadata = DATA_ROOT / "metadata"
    runs = []
    if metadata.exists():
        runs = [
            {"file": path.name, "status": "completed"}
            for path in sorted(metadata.glob("bronze_*.json"))
        ]
    return {"runs": runs}


@app.post("/api/v1/analytics/ask", response_model=AskResponse)
def ask(request: AskRequest) -> AskResponse:
    if not DATABASE.exists():
        raise HTTPException(status_code=503, detail="Published snapshot is unavailable")
    request_id = request.request_id or uuid.uuid4().hex
    graph = build_agent_graph(DATABASE)
    thread_id = request.request_id or request_id
    from banking_lakehouse.agent.observability import (
        configure_langsmith,
        invoke_with_langsmith,
        safe_trace_config,
    )

    observability = configure_langsmith(load_settings())
    trace_config = safe_trace_config(thread_id=thread_id)
    invoke_input = {
        "question": request.question,
        "request_id": request_id,
        "thread_id": thread_id,
        "attempts": 0,
    }
    if observability["status"] == "configured":
        settings = load_settings()
        state = invoke_with_langsmith(
            graph=graph,
            invoke_input=invoke_input,
            invoke_config=trace_config,
            project_name=settings.langsmith_project,
            tags=trace_config["tags"],
            metadata=trace_config["metadata"],
        )
    else:
        state = graph.invoke(invoke_input, trace_config)
    snapshot_id = None
    if MANIFEST.exists():
        snapshot_id = json.loads(MANIFEST.read_text(encoding="utf-8")).get("snapshot_id")
    return AskResponse(
        request_id=request_id,
        status=state.get("status", "error"),
        answer=state.get("answer", "Unable to answer"),
        sql=state.get("sql"),
        aggregate_rows=state.get("query_results", []),
        snapshot_id=snapshot_id,
        warnings=state.get("warnings", []),
        evaluation=state.get("evaluation"),
        observability=state.get("observability"),
        provider_status=state.get("provider_status"),
    )


@app.post("/api/v1/reports/generate")
def generate_report() -> dict:
    reports = DATA_ROOT / "exports"
    payload = overview(DATABASE) if DATABASE.exists() else {"status": "snapshot_unavailable"}
    try:
        reports.mkdir(parents=True, exist_ok=True)
        report = reports / "kpi_report.json"
        report.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except OSError:
        reports = Path("/tmp/banking-reports")
        reports.mkdir(parents=True, exist_ok=True)
        report = reports / "kpi_report.json"
        report.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return {"status": "generated", "path": str(report.resolve())}
