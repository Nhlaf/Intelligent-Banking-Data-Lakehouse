# Physical Delta Lake ERD

```mermaid
erDiagram
    BRONZE_CUSTOMERS {
        string customer_id
        string synthetic_name
        string region
        string segment
        string status
        string created_at
        string updated_at
        string _raw_payload
        string _record_hash PK
        string _batch_id
        timestamp _ingested_at
        string _source_file
    }
    BRONZE_ACCOUNTS {
        string account_id
        string customer_id
        string branch_id
        string account_type
        string status
        string opened_at
        string opening_balance_cents
        string updated_at
        string _record_hash PK
    }
    BRONZE_TRANSACTIONS {
        string transaction_id
        string account_id
        string channel_id
        string event_ts
        string direction
        string transaction_type
        string amount_cents
        string fee_cents
        string status
        string currency
        string updated_at
        string _record_hash PK
    }
    SILVER_CUSTOMERS {
        string customer_id PK
        timestamp created_at
        timestamp updated_at
    }
    SILVER_ACCOUNTS {
        string account_id PK
        string customer_id FK
        string branch_id FK
    }
    SILVER_TRANSACTIONS {
        string transaction_id PK
        string account_id FK
        string channel_id FK
    }
    SILVER_LOANS {
        string loan_id PK
        string customer_id FK
        string branch_id FK
    }
    FACT_TRANSACTIONS {
        string transaction_id PK
        string account_id FK
        string customer_key FK
        string channel_id FK
        int date_key
    }
    DIM_CUSTOMER {
        string customer_key PK
        string customer_id
        timestamp valid_from
        timestamp valid_to
        boolean is_current
        string attribute_hash
    }
    FACT_LOAN_SNAPSHOT {
        string loan_id FK
        string customer_key FK
        date snapshot_date
    }

    BRONZE_ACCOUNTS ||--|| SILVER_ACCOUNTS : "validated MERGE"
    BRONZE_TRANSACTIONS ||--|| SILVER_TRANSACTIONS : "validated MERGE"
    SILVER_ACCOUNTS }o--|| SILVER_CUSTOMERS : "informational join"
    SILVER_TRANSACTIONS }o--|| SILVER_ACCOUNTS : "informational join"
    SILVER_LOANS }o--|| SILVER_CUSTOMERS : "informational join"
    SILVER_TRANSACTIONS }o--|| FACT_TRANSACTIONS : "Gold fact"
    DIM_CUSTOMER ||--o{ FACT_TRANSACTIONS : "current-key join"
    DIM_CUSTOMER ||--o{ FACT_LOAN_SNAPSHOT : "customer-key join"
```

Bronze columns retain raw strings so malformed timestamps and enumerations remain observable. `_record_hash` supports Bronze duplicate suppression; `_batch_id` identifies ingestion batches. Silver and Gold use MERGE keyed by business ID, subject to validation.
