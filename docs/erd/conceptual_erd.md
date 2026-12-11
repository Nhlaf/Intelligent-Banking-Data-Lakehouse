# Conceptual Banking ERD

```mermaid
erDiagram
    CUSTOMER ||--o{ ACCOUNT : owns
    CUSTOMER ||--o{ LOAN : receives
    BRANCH ||--o{ ACCOUNT : services
    BRANCH ||--o{ LOAN : originates
    ACCOUNT ||--o{ TRANSACTION : records
    CHANNEL ||--o{ TRANSACTION : accepts
```

This conceptual view represents the banking domain. It intentionally excludes ingestion metadata, surrogate keys, Silver quality fields and analytical marts.
