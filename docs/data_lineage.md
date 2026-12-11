# Data Lineage

```mermaid
flowchart LR
    G[Deterministic synthetic CSV/JSON generation] --> B[Bronze Delta ingestion]
    B --> S[Silver casting, validation, FK filtering, deduplication]
    S --> D[Dimension construction]
    S --> F[Fact construction]
    D --> F
    F --> M[Published Gold marts]
    D --> P[Parquet snapshot]
    F --> P
    M --> P
    P --> Q[Atomic DuckDB serving database]
    Q --> API[FastAPI analytics]
    Q --> Dashboard[Streamlit dashboard]
    Q --> Agent[LangGraph SQL agent]
    API --> N[n8n reports and alerts]
```

## Generated datasets

| Dataset | Source | Business key | Delta MERGE target |
|---|---|---|---|
| customers | `raw/customers.csv` | `customer_id` | `silver/customers` |
| branches | `raw/branches.csv` | `branch_id` | `silver/branches` |
| accounts | `raw/accounts.csv` | `account_id` | `silver/accounts` |
| channels | `raw/channels.csv` | `channel_id` | `silver/channels` |
| transactions | `raw/transactions.csv` | `transaction_id` | `silver/transactions` |
| loans | `raw/loans.csv` | `loan_id` | `silver/loans` |

Bronze ingestion retains raw text and ingestion metadata. Silver transformation casts types, trims strings, validates money and enums, filters invalid foreign keys and deduplicates valid transactions. Gold dimensions and facts are derived from Silver. Spark exports completed Gold tables to versioned Parquet, builds DuckDB and atomically replaces the manifest and database pointer.
