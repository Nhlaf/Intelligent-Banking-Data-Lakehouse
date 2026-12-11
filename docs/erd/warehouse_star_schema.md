# Warehouse Star Schema

```mermaid
erDiagram
    DIM_CUSTOMER ||--o{ FACT_TRANSACTIONS : "customer_key"
    DIM_CUSTOMER ||--o{ FACT_LOAN_SNAPSHOT : "customer_key"
    DIM_ACCOUNT ||--o{ FACT_TRANSACTIONS : "account_id"
    DIM_CHANNEL ||--o{ FACT_TRANSACTIONS : "channel_id"
    DIM_DATE ||--o{ FACT_TRANSACTIONS : "date_key"
    DIM_BRANCH ||--o{ FACT_LOAN_SNAPSHOT : "branch_id"

    DIM_CUSTOMER {
        string customer_key PK
        string customer_id
        string region
        string segment
        string status
        timestamp valid_from
        timestamp valid_to
        boolean is_current
        string attribute_hash
    }
    DIM_ACCOUNT {
        string account_id PK
        string customer_key FK
        string account_branch_id
        string account_type
        string status
    }
    DIM_BRANCH {
        string branch_id PK
        string branch_name
        string region
    }
    DIM_CHANNEL {
        string channel_id PK
        string channel_name
    }
    DIM_DATE {
        int date_key PK
        date date
        int year
        int month
        int day
        string day_name
        int year_month
    }
    FACT_TRANSACTIONS {
        string transaction_id PK
        string account_id FK
        string customer_key FK
        string channel_id FK
        int date_key FK
        timestamp event_ts
        string direction
        string transaction_type
        bigint amount_cents
        bigint fee_cents
        string status
        string currency
    }
    FACT_LOAN_SNAPSHOT {
        string loan_id PK
        string customer_key FK
        string branch_id FK
        date snapshot_date PK
        bigint principal_cents
        bigint outstanding_cents
        int annual_rate_bps
        string status
    }
    MART_DAILY_TRANSACTIONS {
        date snapshot_date PK
        bigint transaction_count
        bigint gross_volume_cents
        bigint net_flow_cents
        bigint fee_cents
    }
    MART_CHANNEL_USAGE {
        string channel_name PK
        bigint transaction_count
        bigint gross_volume_cents
        bigint fee_cents
    }
    MART_LOAN_SUMMARY {
        string loan_type PK
        string status PK
        bigint loan_count
        bigint outstanding_cents
    }
```
