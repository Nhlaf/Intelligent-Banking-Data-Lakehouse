# Architecture

Raw CSV and JSON inputs enter PySpark Bronze ingestion. Bronze uses `_batch_id`, `_ingested_at`, `_source_file`, `_record_hash`, and Delta `_delta_log` history. Silver casts and validates entities, filters referential integrity, deduplicates business keys, and publishes quality metrics. Gold stores dimensions and facts, plus aggregate marts.

Spark exports Gold into versioned Parquet snapshots. DuckDB builds a read-only serving database. The FastAPI and Streamlit consumers read only the latest successful publication. LangGraph uses aggregate approved views and SQLGlot validation.

## Responsibilities

- **Bronze:** retain source strings and ingestion metadata in Delta tables.
- **Silver:** normalize and validate records, deduplicate business keys, quarantine rejected records and publish quality metrics.
- **Gold:** build dimensions/facts and aggregate marts used by application consumers.
- **Serving:** export versioned Parquet snapshots and build the DuckDB serving database.
- **Application:** FastAPI exposes health/readiness, data APIs and guarded analytics; Streamlit reads published data and calls the analytics API.
- **Advanced demonstrations:** CDC is maintained separately from the snapshot pipeline; SCD2 and Delta history/time travel are demonstrated with synthetic isolated outputs.

Consumers must not treat raw Delta files or invalid/quarantined records as the
published serving source. Optional n8n, dbt, Kafka, Airflow, Databricks and AWS
components are external to core correctness and remain environment-gated.
