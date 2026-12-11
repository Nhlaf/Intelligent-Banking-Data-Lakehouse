# Power BI Reporting Model

Run `python -m scripts.export_powerbi_data` to generate CSV datasets under `data/powerbi`.

Import `dim_date`, `dim_branch`, `dim_channel`, `dim_customer`, `fact_transactions`, `fact_loan_snapshot`, and the mart tables. Create relationships using:

- `fact_transactions[date_key]` to `dim_date[date_key]`
- `fact_transactions[channel_id]` to `dim_channel[channel_id]`
- `fact_transactions[customer_key]` to `dim_customer[customer_key]`
- `fact_loan_snapshot[customer_key]` to `dim_customer[customer_key]`
- `fact_loan_snapshot[branch_id]` to `dim_branch[branch_id]`

Use the marts for pre-aggregated reporting. This is a CSV dataset export; no `.pbix` or live Power BI service is claimed.
