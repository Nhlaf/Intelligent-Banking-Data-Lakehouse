select
    snapshot_date,
    transaction_count,
    gross_volume_cents,
    net_flow_cents,
    fee_cents,
    gross_volume_cents / 100.0 as gross_volume_zar,
    fee_cents / 100.0 as fee_zar
from {{ ref('stg_daily_transactions') }}
