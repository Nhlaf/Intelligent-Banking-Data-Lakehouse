# Logical ERD

```mermaid
erDiagram
    CUSTOMER {
        string customer_id PK
        string synthetic_name
        string region
        string segment
        string status
        timestamp created_at
        timestamp updated_at
    }
    BRANCH {
        string branch_id PK
        string branch_name
        string region
    }
    ACCOUNT {
        string account_id PK
        string customer_id FK
        string branch_id FK
        string account_type
        string status
        timestamp opened_at
        bigint opening_balance_cents
        timestamp updated_at
    }
    CHANNEL {
        string channel_id PK
        string channel_name
    }
    TRANSACTION {
        string transaction_id PK
        string account_id FK
        string channel_id FK
        timestamp event_ts
        string direction
        string transaction_type
        bigint amount_cents
        bigint fee_cents
        string status
        string currency
        timestamp updated_at
    }
    LOAN {
        string loan_id PK
        string customer_id FK
        string branch_id FK
        string loan_type
        bigint principal_cents
        bigint outstanding_cents
        int annual_rate_bps
        date issued_date
        date maturity_date
        string status
        timestamp updated_at
    }

    CUSTOMER ||--o{ ACCOUNT : "informational FK"
    CUSTOMER ||--o{ LOAN : "informational FK"
    BRANCH ||--o{ ACCOUNT : "informational FK"
    BRANCH ||--o{ LOAN : "informational FK"
    ACCOUNT ||--o{ TRANSACTION : "informational FK"
    CHANNEL ||--o{ TRANSACTION : "informational FK"
```
