# Banking Domain ERD

```mermaid
erDiagram
    CUSTOMER ||--o{ ACCOUNT : "owns"
    CUSTOMER ||--o{ LOAN : "has"
    ACCOUNT ||--o{ TRANSACTION : "contains"
    BRANCH ||--o{ ACCOUNT : "serves"
    BRANCH ||--o{ LOAN : "originates"
    CHANNEL ||--o{ TRANSACTION : "channels"

    CUSTOMER {
        string customer_id PK
        string synthetic_name
        string region
        string segment
        string status
        timestamp updated_at
    }
    ACCOUNT {
        string account_id PK
        string customer_id FK
        string branch_id FK
        string account_type
        bigint opening_balance_cents
        string status
    }
    LOAN {
        string loan_id PK
        string customer_id FK
        string branch_id FK
        string loan_type
        bigint outstanding_cents
        string status
    }
    TRANSACTION {
        string transaction_id PK
        string account_id FK
        string channel_id FK
        timestamp event_ts
        string direction
        bigint amount_cents
        bigint fee_cents
        string status
        string currency
    }
    CHANNEL {
        string channel_id PK
        string channel_name
    }
    BRANCH {
        string branch_id PK
        string branch_name
        string region
    }
```

The application is a demonstration and does not model a complete double-entry ledger or reconciled bank balances.
