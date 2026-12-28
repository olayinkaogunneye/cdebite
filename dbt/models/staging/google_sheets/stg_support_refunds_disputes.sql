-- Keep every ticket, even when its order has no match.
with full_snapshots as (
    select
        nullif(trim(ticket_id), '') as ticket_id,
        -- Only remove a single # followed by a complete UUID.
        case
            when length(order_id) = 37
             and regexp_like(
                 lower(order_id),
                 '^#[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
             )
            then lower(substr(order_id, 2))
            else order_id
        end as order_id,
        refund_amount,
        nullif(lower(trim(status)), '') as ticket_status,
        created_at,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        order_id as original_order_id
    from {{ source('google_sheets', 'support_refunds_disputes') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

select tickets.*
from full_snapshots as tickets
join latest_batch as latest
    on tickets._batch_id = latest._batch_id
