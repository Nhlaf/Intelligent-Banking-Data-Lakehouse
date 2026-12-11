select
    channel_name,
    cast(transaction_count as bigint) as transaction_count,
    cast(gross_volume_cents as bigint) as gross_volume_cents,
    cast(fee_cents as bigint) as fee_cents
from {{ source('published', 'mart_channel_usage') }}
