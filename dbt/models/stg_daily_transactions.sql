select
    snapshot_date,
    cast(transaction_count as bigint) as transaction_count,
    cast(gross_volume_cents as bigint) as gross_volume_cents,
    cast(net_flow_cents as bigint) as net_flow_cents,
    cast(fee_cents as bigint) as fee_cents
from {{ source('published', 'mart_daily_transactions') }}
