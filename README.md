# Intelligent-Banking-Data-Lakehouse

An end-to-end portfolio lakehouse demonstrating synthetic South African banking analytics with PySpark, Delta Lake, dimensional modelling, DuckDB, FastAPI, Streamlit and LangGraph.

> This repository uses generated demonstration data. It is not a production banking system and does not reconcile a complete ledger or provide financial advice.

## Problem statement and business objectives

Banks need a reproducible, auditable path from raw transactions to governed
analytics. This project demonstrates that path using synthetic ZAR data:

- preserve source history in Bronze Delta tables;
- separate validation and quarantine from Gold modelling;
- publish governed dimensions, facts and aggregates;
- expose operational metrics and guarded natural-language analytics;
- demonstrate CDC, SCD2 history and Delta time travel.

The portfolio objectives are engineering reproducibility, data-quality visibility,
secure SQL execution and clear separation between batch lakehouse processing and
application/automation consumers.

## Architecture

```mermaid
flowchart LR
  A[Synthetic ZAR CSV] --> B[PySpark Bronze]
  B --> C[Delta Bronze]
  C --> D[Silver validation and quality]
  D --> E[Gold dimensions and facts]
  E --> F[Spark Parquet snapshot]
  F --> G[Read-only DuckDB]
  G --> H[FastAPI]
  G --> I[Streamlit]
  G --> J[LangGraph aggregate SQL agent]
  H --> K[n8n local reports]
```

## Stack

- Python 3.12
- PySpark 3.5.7 / Delta Lake 3.2.1
- DuckDB 1.4.2
- FastAPI / Pydantic
- Streamlit
- LangGraph / SQLGlot
- Docker Compose
- Faker for deterministic synthetic records

## API endpoints

| Method | Route | Purpose |
|---|---|---|
| `GET` | `/health` | Process liveness |
| `GET` | `/ready` | Published snapshot readiness |
| `GET` | `/api/v1/overview` | Banking overview KPIs |
| `GET` | `/api/v1/transactions/trends` | Daily transaction aggregates |
| `GET` | `/api/v1/customers/segments` | Current customer segment aggregates |
| `GET` | `/api/v1/loans/summary` | Loan aggregates |
| `GET` | `/api/v1/quality` | Latest quality metrics |
| `GET` | `/api/v1/pipeline/runs` | Available Bronze run metadata |
| `POST` | `/api/v1/analytics/ask` | Guarded LangGraph analytics |
| `POST` | `/api/v1/reports/generate` | Generate local KPI report |

FastAPI publishes interactive OpenAPI documentation at `/docs`.

## Docker

After dependencies/data are available:

```bash
docker compose -f compose.yaml config
DOCKER_BUILDKIT=0 docker compose -f compose.yaml up -d --build pipeline api dashboard
docker compose -f compose.yaml ps
```

The core Compose services bind API and dashboard ports to loopback. Dashboard
container settings use `DATA_ROOT=/app/data` and `API_BASE_URL=http://api:8000`.

## Tests

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m compileall -q src scripts api dashboard
git diff --check
```

Live provider tests remain environment-gated and should not be enabled without
the corresponding credential.

## Example analytics questions

- "What is the daily transaction trend?"
- "Which channel has the highest gross transaction volume?"
- "Summarize outstanding loans by type."
- "How many current customers are in each segment?"

## Limitations and future improvements

This is a synthetic demonstration, not a reconciled ledger or production banking
system. Optional live Groq, LangSmith, cloud, n8n, Kafka, Databricks and
credential-dependent integrations remain environment-gated. Real screenshots
are not fabricated or committed as evidence; capture them only from a successfully
started application.

## Quickstart

```bash
virtualenv -p /usr/bin/python3.12 .venv
.venv/bin/python -m pip install -r requirements.txt -r requirements-dev.txt
.venv/bin/python -m pip install -e .
cp .env.example .env

.venv/bin/python -m scripts.generate_data --profile small --quality-demo
.venv/bin/python -m scripts.run_pipeline --data-root data
.venv/bin/python -m scripts.verify_lakehouse --data-root data
.venv/bin/python -m pytest -q
.venv/bin/python -m uvicorn api.main:app --host 127.0.0.1 --port 8000
```

In a second terminal:

```bash
.venv/bin/python -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Set `JAVA_HOME` to Java 17 and `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` to `.venv/bin/python` for Spark execution.

## Data

The small profile generates:

| Entity | Rows |
|---|---:|
| Customers | 100 |
| Accounts | 150 |
| Transactions | 5,000 |
| Loans | 50 |
| Branches | 10 |
| Channels | 6 |

Each transaction is one account-side event. Credits are deposit/transfer-biased in synthetic generation, while net flow is credits minus debits. Gross volume is the sum of absolute positive posted amounts. Fees are reported separately.

## Metrics

- `gross_volume_cents`: sum of posted transaction amounts
- `net_flow_cents`: posted credits minus posted debits
- `fee_cents`: sum of posted fee cents
- `outstanding_loans_cents`: sum of current synthetic loan snapshots

## Security

No credentials are stored in this repository. `.env` is ignored. The SQL agent uses a table allowlist and AST validation, and execution uses a read-only DuckDB connection with memory and thread limits. PII/credentials must not be sent to a live provider.

## Verified Result

The current small quality-demo run publishes:

- 5,000 fact transactions
- 50 loan snapshot rows
- 365 daily transaction rows
- 6 channel rows
- 12 loan summary rows

Live n8n, Databricks, Kafka and cloud deployment are optional and remain explicitly environment-gated.

## Groq live verification

The agent defaults to mock mode. To verify a real Groq request:

1. Store `GROQ_API_KEY` as a Codespaces Secret or set it in the local shell.
2. Optionally set `GROQ_MODEL` and `GROQ_TIMEOUT_SECONDS`.
3. Set `LLM_PROVIDER=groq`.
4. Run:

```bash
RUN_LIVE_GROQ_TEST=true GROQ_API_KEY="$GROQ_API_KEY" LLM_PROVIDER=groq \
  .venv/bin/python -m pytest -q tests/unit/test_agent_production.py::test_live_groq_sql_generation_when_explicitly_enabled
```

Live Groq calls are disabled unless `RUN_LIVE_GROQ_TEST=true`. The test never prints the API key.

## LangSmith observability

LangSmith tracing is optional and disabled by default. It requires credentials and is
safe to enable without changing the agent's mock or Groq behavior:

```bash
LANGSMITH_TRACING=true
LANGSMITH_API_KEY=<your-langsmith-api-key>
LANGSMITH_PROJECT=banking-lakehouse
LANGSMITH_ENDPOINT=
```

The API wraps LangGraph invocations with a single privacy-preserving LangSmith
trace. Trace inputs and outputs are replaced with `{"redacted": true}` before
upload. Nested LangGraph tracing is disabled, so questions, generated SQL,
query results and answers are not included in the verified trace. This was
confirmed through a live dashboard test: both root inputs and outputs showed
only the redaction marker, with no nested child runs visible. This verification
covers the tested API invocation and should not be treated as a guarantee for
other logging systems or execution paths.
Traces include application and provider metadata. Missing credentials or
an unavailable SDK are reported by the API's `observability` field and
do not prevent the agent from answering.

Do not add LangSmith API keys to `.env` files, source control or Docker images. Use
local environment variables or a secure secret store. A LangSmith account and paid
cloud resources are not required to run or test the project.

## Local advanced demonstrations

Run synthetic CDC and SCD2 demonstrations against isolated output directories:

```bash
.venv/bin/python -m scripts.run_cdc_demo --data-root /tmp/banking-cdc-demo
.venv/bin/python -m scripts.run_scd2_time_travel_demo --data-root /tmp/banking-scd2-demo
```

The CDC demo applies INSERT, UPDATE and DELETE events, then shows stale-event
and replay behavior. The SCD2 demo closes a historical customer version, inserts
the changed current version and reads the original Delta table version.

## Data architecture documentation

- [ERD index](docs/erd/README.md)
- [Conceptual ERD](docs/erd/conceptual_erd.md)
- [Logical ERD](docs/erd/logical_erd.md)
- [Physical ERD](docs/erd/physical_erd.md)
- [Banking ERD](docs/erd/banking_erd.md)
- [Warehouse star schema](docs/erd/warehouse_star_schema.md)
- [Application database ERD](docs/erd/application_database_erd.md)
- [Data dictionary](docs/data_dictionary.md)
- [Data lineage](docs/data_lineage.md)
- [Power BI CSV model](docs/power_bi.md)
- [AWS deployment design](docs/aws.md)

## Optional integrations

- dbt: run `dbt build --project-dir dbt --profiles-dir dbt`.
- n8n: start `docker run` or the Compose n8n profile, then import JSON workflows from `workflows/n8n/`.
- Kafka: start `docker compose -f compose.kafka.yaml up -d`; produce and consume with `streaming/kafka_producer.py` and `streaming/kafka_consumer.py`.
- Airflow: use the DAG in `airflow/dags/banking_lakehouse_dag.py` when Airflow is installed.
- Databricks: upload the notebooks under `notebooks/databricks/` to a compatible workspace.
- Power BI: run `python -m scripts.export_powerbi_data` for CSV datasets.
- AWS: no resources are provisioned; see `docs/aws.md`.
