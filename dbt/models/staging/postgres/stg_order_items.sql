-- Each full batch contains the order lines present at extraction time.
with full_snapshots as (
    select
        order_item_id,
        order_id,
        quantity,
        unit_price,
        line_total,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type
    from {{ source('postgres', 'order_items') }}
    where _extraction_type = 'full'
),

latest_batch as (
    select _batch_id
    from full_snapshots
    group by _batch_id
    order by max(_ingested_at) desc, _batch_id desc
    limit 1
)

-- Keep all lines from the selected batch together.
select items.*
from full_snapshots as items
join latest_batch as latest
    on items._batch_id = latest._batch_id
