# Data Dictionary

## Currency and timestamps

- Money columns are integer cents; ZAR values are cents divided by 100 for display.
- Timestamps are UTC-compatible Spark `timestamp` values.
- Date keys use `YYYYMMDD`.

## Source and Silver entities

| Table | Grain | Primary/business key | Main foreign keys | Data types |
|---|---|---|---|---|
| `customers` | one customer | `customer_id` | none | string, timestamp |
| `branches` | one branch | `branch_id` | none | string |
| `accounts` | one account | `account_id` | `customer_id`, `branch_id` | string, bigint, timestamp |
| `channels` | one transaction channel | `channel_id` | none | string |
| `transactions` | one account-side event | `transaction_id` | `account_id`, `channel_id` | string, timestamp, bigint |
| `loans` | one loan record | `loan_id` | `customer_id`, `branch_id` | string, bigint, int, date, timestamp |

## Gold dimensions

| Table | Grain | Key | Constraint type |
|---|---|---|---|
| `dim_customer` | one customer version | `customer_key`; business `customer_id` | Informational FK relationships; unique key implemented through transformation logic |
| `dim_account` | one account | `account_id` | Informational FK to customer/branch |
| `dim_branch` | one branch | `branch_id` | Business key |
| `dim_channel` | one channel | `channel_id` | Business key |
| `dim_date` | one calendar date | `date_key` | Surrogate integer key |

`dim_customer` includes `valid_from`, `valid_to`, `is_current`, and `attribute_hash`. SCD2 historical versions are the target state for customer changes.

## Gold facts

| Table | Grain | Primary key | Foreign dimensions |
|---|---|---|---|
| `fact_transactions` | one transaction ID | `transaction_id` | `customer_key`, `account_id`, `channel_id`, `date_key` |
| `fact_loan_snapshot` | one loan ID per `snapshot_date` | (`loan_id`, `snapshot_date`) | `customer_key`, `branch_id` |

Only posted transactions contribute to posted KPIs. Gross volume is the sum of positive posted amounts. Net flow is posted credits minus posted debits. Fees are separate.

## Published marts

| Table | Grain | Measures |
|---|---|---|
| `mart_daily_transactions` | one date | transaction count, gross volume cents, net flow cents, fees cents |
| `mart_channel_usage` | one channel name | transaction count, gross volume cents, fees cents |
| `mart_loan_summary` | one loan type/status | loan count, outstanding cents |
