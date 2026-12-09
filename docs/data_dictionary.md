# Data Dictionary

## Grain

- `dim_customer`: one current or historical customer version
- `dim_account`: one account record
- `fact_transactions`: one transaction ID
- `fact_loan_snapshot`: one loan ID per snapshot date
- `mart_daily_transactions`: one aggregate row per date
- `mart_channel_usage`: one aggregate row per channel
- `mart_loan_summary`: one aggregate row per loan type/status

Money values are integer cents. Currency is ZAR. UTC timestamps are explicit. Date keys use `YYYYMMDD`.
