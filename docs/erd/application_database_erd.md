# Application and Publication ERD

There is no transactional application database. The implemented application data stores are DuckDB serving, JSON run metadata and n8n workflow JSON. This diagram describes those published artifacts.

```mermaid
erDiagram
    PUBLICATION_MANIFEST {
        string snapshot_id PK
        timestamp published_at
        string database
        string manifest_hash
    }
    DUCKDB_DATABASE {
        string snapshot_id FK
        string table_name
        bigint row_count
    }
    QUALITY_METADATA {
        timestamp timestamp PK
        bigint input_rows
        bigint valid_rows
        bigint rejected_rows
        bigint duplicate_rows
        string status
    }
    BRONZE_BATCH_METADATA {
        string batch_id PK
        string source
        timestamp ingested_at
        string status
    }
    N8N_WORKFLOW {
        string workflow_id PK
        string workflow_name
        boolean active
        string webhook_path
    }

    PUBLICATION_MANIFEST ||--o{ DUCKDB_DATABASE : "lists snapshot tables"
    BRONZE_BATCH_METADATA ||--o{ QUALITY_METADATA : "quality results"
```

The JSON and workflow artifacts are not enforced relational tables. The relationships document their operational references.
