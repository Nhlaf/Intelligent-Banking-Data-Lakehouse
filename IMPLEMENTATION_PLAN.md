# Intelligent Banking Data Lakehouse & AI Analytics Platform

## 1. Master instructions for the coding agent

## Implementation reconciliation (2026-12-17)

The repository contains a substantial implemented core and several optional
integrations. CDC and isolated SCD2/time-travel demonstrations are present.
Dashboard AI now invokes the API rather than only displaying setup guidance.
This reconciliation is not a claim that every optional external integration or
containerized smoke test is runtime-verified.

Remaining acceptance work should be tracked as: complete broad repository
verification, container startup/smoke testing where the Docker environment
permits, live credential-gated providers only with explicit user credentials,
and documentation screenshots only from real application runs.

Act as a senior data engineer, AI engineer and solution architect. Implement this specification in the current VS Code workspace. Build working software, not merely examples or empty scaffolding. Inspect existing files first and preserve unrelated work. Use small coherent implementation phases, execute tests after each phase, fix failures and maintain `IMPLEMENTATION_STATUS.md` with completed tasks, commands, actual test results, blockers and next actions. Continue autonomously through locally executable phases; ask before paid cloud provisioning, credential use, external notifications, destructive changes or public publication. Never fabricate test results, screenshots, deployment evidence or integrations. Do not commit secrets or generated datasets. Do not push without permission.

**Goal:** deliver a reproducible portfolio application demonstrating genuine Spark/Delta Lake processing, dimensional modelling, SQL analytics, LangGraph orchestration and n8n automation. Use synthetic South African banking data (ZAR). This is a demonstration, not a production banking system.

## 2. Environment and implementation strategy

Develop locally in VS Code on Windows, not Codespaces. First inspect `git status`, `py -0p`, `python --version`, `java -version`, `docker version`, `docker compose version`, available RAM/disk and PowerShell restrictions. Do not assume administrator rights. Prefer Python 3.11 or 3.12 in `.venv`; use `.venv\Scripts\python.exe` directly if activation is blocked. Do not change execution policy or install system software without approval. If Docker is already available, use Linux containers for Spark and supporting services. Otherwise use an existing compatible Java runtime and local Spark; if unavailable, provide a Databricks notebook path and clearly mark local Spark tests blocked. Never substitute Pandas for Spark and claim Spark is implemented.

Suggested compatible baseline: Python 3.11, Java 17, PySpark 3.5.x, delta-spark 3.2.x. Verify compatibility and resolve exact versions before locking dependencies; Spark may need network access to download Delta JVM artifacts. Keep Spark local master `local[2]`, modest shuffle partitions (4--8), UTC timezone, and 2 GB driver memory initially. Use absolute file URIs for local Delta paths. Use one Spark session factory configured with Delta extensions and catalog. Avoid simultaneous writers to local Delta tables. Use PostgreSQL as optional SQL serving database; DuckDB reading exported Gold Parquet is the lightweight default. Do not read raw Delta Parquet files directly because obsolete files may still exist. Export Gold snapshots through Spark. Databricks Free Edition is an optional separate execution environment, subject to current quotas and integration restrictions. No paid resources by default.

## 3. Architecture

``` mermaid
flowchart TD
 A[Synthetic banking CSV and JSON] --> B[PySpark batch ingestion]
 K[Optional Kafka events] --> B2[Spark Structured Streaming]
 B --> C[Bronze Delta tables]
 B2 --> C
 C --> D[Silver validation and deduplication]
 D --> Q[Quarantine and quality metrics]
 D --> E[Gold dimensional Delta tables]
 E --> F[Published Gold snapshots]
 F --> G[DuckDB SQL serving]
 G --> H[Streamlit analytics]
 G --> I[LangGraph SQL agent]
 I --> J[FastAPI]
 J --> H
 J --> N[n8n scheduled reporting]
 N --> O[Local report and alert log]
 P[Optional Airflow] --> B
```

Spark owns lakehouse transformations; SQL serving is read-only for consumers. n8n handles business automation, not core Spark transformations. Airflow is an optional scheduler. Keep local and Databricks adapters separate. Optional PostgreSQL, dbt, Kafka, AWS and Power BI integrations must not prevent the core application from running.

## 4. Repository structure

``` text
Intelligent-Banking-Data-Lakehouse/
  README.md
  IMPLEMENTATION_PLAN.md
  IMPLEMENTATION_STATUS.md
  pyproject.toml
  requirements.txt
  requirements-dev.txt
  .env.example
  .gitignore
  .dockerignore
  Dockerfile
  compose.yaml
  configs/{development.yaml,quality_rules.yaml}
  data/{raw,bronze,silver,gold,quarantine,exports,metadata}/
  src/banking_lakehouse/
    config.py
    spark.py
    logging.py
    generation/{customers.py,accounts.py,transactions.py,loans.py,generate.py}
    ingestion/bronze.py
    transformation/{silver.py,quality.py}
    modelling/{dimensions.py,facts.py,marts.py}
    storage/{delta.py,publish.py,serving.py}
    orchestration/pipeline.py
    analytics/{queries.py,metrics.py}
    agent/{state.py,nodes.py,graph.py,sql_guard.py,providers.py}
    automation/reports.py
  api/{main.py,schemas.py,dependencies.py}
  dashboard/app.py
  scripts/{generate_data.py,run_pipeline.py,verify_lakehouse.py}
  notebooks/databricks/
  workflows/n8n/
  airflow/dags/
  dbt/
  streaming/
  tests/{unit,integration,fixtures}/
  docs/{architecture.md,data_dictionary.md,runbook.md,security.md,deployment.md,screenshots/}
  .github/workflows/ci.yml
```

Create packages and imports correctly; choose consistent CLI module paths. Ignore `.env`, credentials, virtual environments, generated data, Spark warehouse/metastore, checkpoints, logs, database files and caches. Track only small synthetic fixtures and `.gitkeep` where needed.

## 5. Data contract and generation

Use seeded Faker and Python random generators; no real personal data. Generate stable IDs, deterministic dates and valid foreign keys. Use Decimal or integer cents for money, never binary float for financial aggregation. Store UTC timestamps, currency ZAR, and explicit transaction direction. Use configurable seed and as-of date. Small default profile: 100 customers, 150 accounts, 5,000 transactions, 50 loans, 10 branches, 6 channels. Scale profile: 10,000 customers, 15,000 accounts, 1 million transactions, 5,000 loans, 100 branches; generate in chunks. Date dimension covers configured range, including leap days.

  -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
  Dataset                             Required fields
  ----------------------------------- -------------------------------------------------------------------------------------------------------------------------------------------------
  customers                           customer_id, synthetic_name, region, segment, status, created_at, updated_at

  branches                            branch_id, branch_name, region

  accounts                            account_id, customer_id, branch_id, account_type, status, opened_at, opening_balance_cents, updated_at

  channels                            channel_id, channel_name

  transactions                        transaction_id, account_id, channel_id, event_ts, direction, transaction_type, amount_cents, fee_cents, status, currency, updated_at

  loans                               loan_id, customer_id, branch_id, loan_type, principal_cents, outstanding_cents, annual_rate_bps, issued_date, maturity_date, status, updated_at
  -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------

Transaction types: deposit, withdrawal, payment, transfer, fee; statuses posted, pending, reversed. Treat each transaction as one account-side event, not a complete double-entry ledger. Do not claim balance reconciliation or bank profit. Loan outstanding balances are synthetic snapshots, not derived amortisation schedules. Channels: ATM, branch, mobile, web, POS, EFT. Include deliberate invalid records in a separate configurable quality demo: duplicate IDs, missing FK, negative amount, invalid currency/status, malformed timestamp. Record expected rejected counts in a fixture manifest. Never silently modify source records.

## 6. Core lakehouse implementation

### Bronze

Read explicit Spark schemas (retain raw text for malformed fields), append ingestion metadata `_batch_id`, `_ingested_at`, `_source_file`, `_record_hash`. Persist genuine Delta tables for each entity. Maintain batch manifest with input checksum, source, row counts, status and timestamps. Rerunning identical input must not duplicate logical rows; implement deterministic batch identity and Delta MERGE or idempotent batch replacement. Verify `_delta_log` exists and use Delta APIs to inspect history. Keep source history.

### Silver

Cast types safely, trim strings, normalise categories, validate required fields, timestamps, nonnegative money, enumerations and foreign keys. Process dimensions before dependent entities. Deduplicate deterministically using latest updated_at and stable hash tie-break. Reject invalid rows with source payload, batch ID, entity, reason codes and timestamp. Distinguish duplicates from invalid rows in reconciliation. Use Delta MERGE keyed by business ID for incremental upserts, with newer-version condition. Preserve old versions via Delta history. Validate that valid + rejected + duplicate counts reconcile with input; define whether counts are per batch or snapshot. Quality metrics: completeness, validity, uniqueness, referential integrity, freshness. Configurable thresholds and explicit PASS/FAIL. Fail publication on critical quality errors; allow intentional demo rejects only under configured thresholds. No destructive overwrite of historical Bronze data.

### Gold dimensional model

Implement `dim_customer` (SCD2), `dim_account`, `dim_branch`, `dim_channel`, `dim_date`, `fact_transactions`, `fact_loan_snapshot`, and marts. Document grain and join rules. Customer SCD2 fields: customer_key, customer_id, attributes, valid_from, valid_to (exclusive), is_current, attribute_hash. Use stable surrogate keys derived from business ID and version start or persisted mapping; never use unstable row numbers. Close previous versions and insert new versions atomically in a single table MERGE where practical. Handle same-time updates deterministically; reject or explicitly handle late-arriving changes. Ensure no overlapping intervals, one current row per customer. Join transaction customer dimension as of event time; define unknown member policy. Other dimensions may use SCD1 initially. Date key YYYYMMDD. Transaction fact grain one transaction ID; loan fact grain one loan ID per snapshot date. Use idempotent MERGE. Test that joins do not multiply facts.

Marts: daily transaction volume and value, monthly fee income, customer segment activity, channel usage, branch performance, loan outstanding by type/status. Only posted transactions contribute to posted KPIs. Define gross volume as sum of absolute positive amounts, net flow as credits minus debits, fees separately. Avoid calling transaction volume revenue. Include date filters and explicit metric definitions.

### Serving and publication

Export curated Gold tables via Spark to versioned Parquet snapshot directories. Build a DuckDB database from the completed snapshot; publish an atomic manifest/pointer only after successful validation. Keep last successful snapshot on failure. Consumers open read-only connections and use a consistent snapshot per request. Avoid exposing raw customer names or IDs to the LLM; expose aggregate views with a documented allowlist. Optional PostgreSQL adapter loads curated tables transactionally. Verify counts and totals match Gold. Document local filesystem assumptions and limitations of concurrent publication.

## 7. Analytics and interface

Build Streamlit pages/tabs: executive overview, transactions, customer segments, loans, data quality/pipeline runs, AI analytics. Filters for date range, region, channel and segment where relevant. Show transaction count, gross volume, net flow, fees, active customers and outstanding loans with clear definitions. Charts: daily trends, channel breakdown, regional performance, segment activity and loan distribution. Include empty states, loading/error messages, last successful refresh and CSV export of aggregate results. Use FastAPI for AI requests; analytics can use API endpoints or a shared read-only serving module. Do not expose private raw data. Power BI optional: export curated CSV/Parquet, document relationships, measures and manual import; do not claim a PBIX exists unless actually created.

## 8. LangGraph AI analytics agent

Use actual `langgraph.graph.StateGraph`, not a sequential function disguised as a graph. State includes question, request_id, intent, schema_context, sql, validation_errors, query_results, attempts, answer, status and optional approval metadata. Use typed state and Pydantic structured outputs. Nodes: classify_intent, retrieve_schema, generate_sql, validate_sql, execute_sql, assess_results, compose_answer, clarify_or_refuse. Conditional edges route unsupported questions to clarification/refusal, invalid SQL to bounded regeneration, valid SQL to execution, insufficient results to bounded retry, and successful results to grounded answer. Maximum 2 regeneration attempts and explicit graph recursion limit. No infinite loops. Optional persistent checkpoint and human approval for report distribution; use LangGraph interrupt/resume with thread ID if implemented, not a fake approval flag.

``` mermaid
flowchart TD
 A[Question] --> B[Classify intent]
 B -->|Supported| C[Retrieve approved schema]
 B -->|Unsupported| Z[Clarify or refuse]
 C --> D[Generate SQL]
 D --> E{SQL guard}
 E -->|Invalid and retry available| D
 E -->|Rejected or exhausted| Z
 E -->|Valid| F[Read-only execution]
 F --> G{Results sufficient?}
 G -->|Retry available| C
 G -->|No| Z
 G -->|Yes| H[Grounded answer and chart data]
```

Use Groq through an adapter with configurable model and API key; no hardcoded model availability assumption. Provide deterministic mock provider for offline tests and clearly label mock mode. Never send raw customer PII, credentials or unrestricted schema to the model. Treat questions and retrieved text as untrusted. Use SQLGlot AST validation for one SELECT/CTE query only; recursively inspect all nodes, enforce approved views and functions, reject DDL/DML, external file/network functions, ATTACH, COPY, PRAGMA, extension loading, system tables and multiple statements. Use database read-only mode, disable external access and extension auto-loading where supported, apply row limits, memory limits and a real execution timeout/cancellation mechanism. Fail closed. AST validation alone is not a security boundary. Prefer parameterised predefined queries for common metrics. Ground answer in returned data, include executed SQL and snapshot date; do not invent figures or give financial advice. Test prompt injection, nested prohibited statements, external file access, invalid schema, empty results, timeout and retry exhaustion.

Evaluation: deterministic expected-result tests against fixtures first; optional DeepEval for answer relevance/faithfulness with mocked or explicitly enabled judge. Optional LangSmith tracing off by default; redact sensitive data. No paid calls in CI.

## 9. FastAPI contract

Use Pydantic request/response models and consistent errors. Routes:

  Method   Route                         Purpose
  -------- ----------------------------- ------------------------------
  GET      /health                       Process liveness
  GET      /ready                        Published snapshot readiness
  GET      /api/v1/overview              Filtered KPIs
  GET      /api/v1/transactions/trends   Aggregated trends
  GET      /api/v1/customers/segments    Segment aggregates
  GET      /api/v1/loans/summary         Loan aggregates
  GET      /api/v1/quality               Latest quality metrics
  GET      /api/v1/pipeline/runs         Run history
  POST     /api/v1/analytics/ask         LangGraph question
  POST     /api/v1/reports/generate      Generate local report

Question request: question (1--1000 chars), optional request_id. Response: request_id, status, answer, sql (if permitted), aggregate rows, snapshot_id, warnings. Validate date ranges and filters; parameterise ordinary SQL. Return 422 for invalid input, 503 for unavailable snapshot/provider, safe error messages. Local-only bind by default; optional service API key for automation routes, never in frontend code. No unauthenticated public deployment. OpenAPI docs and TestClient tests.

## 10. n8n automation

Create importable workflow JSON files and documentation for actual n8n Community Edition. Use compatible node versions and environment-configured base URL; Docker service names rather than localhost for inter-container requests. Never export credentials. Workflows: daily KPI report (schedule/manual trigger → HTTP API → format → local report sink), quality alert (fetch metrics → IF threshold breach → local alert log), pipeline failure alert (fetch run status → IF failed → local alert log), optional approval (manual/webhook approval with unique request ID → approved report distribution). Default to manual trigger and local sinks; enable schedules only after testing. Email/Teams integrations optional and require explicit credentials and consent. Include idempotency keys, retry limits and error branch. Test import and manual execution if n8n available; otherwise mark unverified. Provide screenshots only from real execution.

## 11. Advanced data engineering extensions

Implement after core acceptance, independently gated by environment availability:

-   Databricks notebooks: setup/config, Bronze, Silver, Gold, SQL analytics, Delta history/time travel. Use supported workspace/catalog paths, not assumed DBFS root or external network access. Share transformation logic where feasible. Document actual Free Edition limitations and manual upload/import steps.
-   CDC: synthetic change events with operation, event ID, business key, sequence, timestamp and payload; deduplicate and apply ordered inserts/updates/deletes via MERGE. Define tombstones and late-event handling. Demonstrate SCD2 changes and time travel with tests. Never VACUUM aggressively.
-   Kafka: optional Compose profile using a pinned compatible Kafka KRaft image; producer generates JSON transaction events with unique IDs; Spark Structured Streaming uses compatible connector, explicit schema, checkpoint and foreachBatch idempotent MERGE. Quarantine malformed events. Test restart/replay without duplicate facts. Avoid concurrent batch/stream writes. Document at-least-once delivery and effective deduplication, not blanket exactly-once claims.
-   Airflow: optional pinned compatible version, DAG for generation (demo only), Bronze, Silver, Gold, publication and quality gate; dependencies, retries, timeouts, run IDs. Use shared storage and same CLI functions. Do not run two orchestrators concurrently. Verify DAG import and local execution when available.
-   dbt Core: optional dbt-duckdb project for serving-layer marts, sources, staging models, tests (unique, not_null, relationships, accepted_values), documentation and lineage. Avoid duplicating Spark Gold ownership; use separate schema/database and read published snapshots. Run dbt build when installed.
-   Optimisation: benchmark small vs scale profiles, compare partitioning and query plans, document actual timings and environment. Avoid high-cardinality partitioning and small-file explosion. Use Delta compaction only when supported.

## 12. DevOps, security and cloud

Use `.env.example` with placeholders: APP_ENV, DATA_ROOT, DATA_PROFILE, DATA_SEED, AS_OF_DATE, LLM_PROVIDER=mock, GROQ_API_KEY, GROQ_MODEL, API_BASE_URL, AUTOMATION_API_KEY, LANGSMITH_TRACING=false. Validate config at startup. Structured logs with run ID, stage, duration, counts and safe error messages. Never log keys or raw sensitive records. Docker Compose core profile: pipeline one-shot writer, API, dashboard; optional n8n, Kafka, Airflow, PostgreSQL profiles. Pin tested images/dependencies, health checks, non-root runtime where feasible, persistent volumes, read-only serving mounts, localhost host bindings. Avoid bundling generated data or secrets into images. Document resource requirements and Windows volume path handling. GitHub Actions Linux CI: lint, unit tests, Spark/Delta integration tests with compatible Java, API/agent tests using mock provider, optional Docker build/smoke. No cloud credentials or live LLM calls. Report actual pass counts.

AWS extension: optional S3 for Delta data or curated exports (clearly distinguish), IAM least privilege, encryption, block public access, compatible S3 connector if Spark writes Delta. Optional EC2 deployment of serving API/dashboard/n8n with private ports and SSH tunnel, not necessarily full Spark cluster. Require explicit approval and cost estimate before provisioning. Document budget alerts (not spending caps), teardown, stopped-instance storage costs. Do not expose services publicly or claim cloud deployment until verified. Keep local app fully functional without AWS.

## 13. Implementation phases and gates

  ---------------------------------------------------------------------------------------------------------------------------------------------------------
  Phase                   Deliverables                                   Acceptance gate
  ----------------------- ---------------------------------------------- ----------------------------------------------------------------------------------
  0                       Environment audit, dependency lock, scaffold   Imports and CLI help work; blockers recorded

  1                       Synthetic data generator                       Deterministic data, valid FKs, fixture tests

  2                       Spark/Delta Bronze                             Real Delta logs, row counts, idempotent rerun

  3                       Silver and quality                             Reject reasons, reconciled counts, incremental merge

  4                       Gold and SCD2                                  Fact grain, temporal joins, no duplicate keys, correct totals

  5                       SQL serving and pipeline                       Atomic publication, read-only queries, failure retains prior snapshot

  6                       FastAPI and Streamlit                          API tests, dashboard renders real metrics

  7                       LangGraph                                      Real graph, mock end-to-end, SQL guard and retry tests

  8                       n8n                                            Importable workflows, manual local report and alert verification

  9                       DevOps and documentation                       Clean CI, reproducible runbook, actual evidence

  10                      Advanced extensions                            Independently verified Databricks, CDC, Kafka, Airflow, dbt, BI and optional AWS
  ---------------------------------------------------------------------------------------------------------------------------------------------------------

Prioritise phases 0--9 for a fast complete MVP. Phase 10 is not required for core completion, but do not silently omit it: implement feasible extensions and record remaining blockers. Do not add unnecessary frameworks or duplicate orchestration. If a dependency blocks progress, isolate it and continue independent work.

## 14. Expected developer commands

Implement and document these commands (adjust only if necessary and update README). PowerShell, from repository root:

``` powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-dev.txt
.\.venv\Scripts\python.exe -m pip install -e .
Copy-Item .env.example .env
.\.venv\Scripts\python.exe -m scripts.generate_data --profile small
.\.venv\Scripts\python.exe -m scripts.run_pipeline
.\.venv\Scripts\python.exe -m scripts.verify_lakehouse
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe -m uvicorn api.main:app --host 127.0.0.1 --port 8000
# Separate terminal
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py --server.address 127.0.0.1
```

Use installed Python version if 3.11 unavailable; do not overwrite an existing `.env`. Provide equivalent Docker commands (`docker compose run --rm pipeline`, `docker compose up -d api dashboard`, optional profiles) and Linux commands. Verify commands actually work before declaring success. Document first-run JVM artifact downloads and offline limitations.

## 15. Testing and definition of done

Unit tests: deterministic generation, schemas, quality rules, metric formulas, SQL guard, graph routing, configuration. Integration tests: real Delta write/read/history, rerun idempotency, incremental update, SCD2 intervals and as-of joins, quarantine, Gold totals, publication failure recovery, API readiness and filtered metrics, LangGraph mock answer. Optional tests for live provider and external systems explicitly marked and skipped by default. Test edge cases: empty datasets, missing columns, duplicate events, invalid FK, negative money, late updates, leap dates, zero denominator, malicious SQL, provider failure. Use temporary paths and tiny fixtures. Do not weaken assertions to make tests pass.

Core done means: clean checkout can generate data, execute actual Spark/Delta pipeline, publish dimensional Gold data, query SQL, view dashboard, run LangGraph in mock mode, and generate a report; tests pass with actual output recorded. n8n integration must be verified or explicitly marked blocked. Live LLM and cloud are separate acceptance checks. No empty placeholders counted as complete.

## 16. Portfolio deliverables

README: business problem, architecture Mermaid, stack, quickstart, data model, metric definitions, actual results, screenshots, tests, security, limitations, roadmap. Include data dictionary, star schema diagram, LangGraph diagram, n8n workflow diagrams, runbook, deployment guide and actual screenshots. Document that data is synthetic and local processing is not evidence of distributed production scale. Include benchmark results only if measured. Create `IMPLEMENTATION_STATUS.md` with status (implemented/tested/blocked/planned), evidence, commands and next actions. Prepare LinkedIn Featured title: **Intelligent Banking Data Lakehouse \| PySpark, Delta Lake & Agentic AI**. Draft description based only on completed features. Never publish automatically.

## 17. Start now

Inspect workspace and environment, create implementation status, then implement phase 0 and proceed through core phases in order. Prefer working vertical slices over generating hundreds of untested files. Run tests continuously. At the end, provide exact startup commands, actual test results, files changed, verified functionality, remaining blockers and optional next steps. Ask the user only when credentials, administrator privileges, paid resources or material architectural decisions are unavoidable.

## 18. Data modelling and architecture extension

Maintain schema documentation derived from implemented source files. Separate:

- Conceptual entities and banking business relationships.
- Logical entities, attributes, business keys and informational cardinality.
- Physical Bronze, Silver and Gold Delta structures.
- The warehouse star schema and fact grains.
- Optional application-state entities for API, agent, automation and publication metadata.

Use Mermaid ER diagrams. Explicitly label relationships that are informational rather than enforced because Delta Lake does not provide SQL primary-key or foreign-key constraints unless separately validated. Business keys identify source records; surrogate keys are required only where SCD2 or dimensional joins need stable versions. Preserve data types and integer-cent money conventions.
