# Architecture

Raw CSV and JSON inputs enter PySpark Bronze ingestion. Bronze uses `_batch_id`, `_ingested_at`, `_source_file`, `_record_hash`, and Delta `_delta_log` history. Silver casts and validates entities, filters referential integrity, deduplicates business keys, and publishes quality metrics. Gold stores dimensions and facts, plus aggregate marts.

Spark exports Gold into versioned Parquet snapshots. DuckDB builds a read-only serving database. The FastAPI and Streamlit consumers read only the latest successful publication. LangGraph uses aggregate approved views and SQLGlot validation.
