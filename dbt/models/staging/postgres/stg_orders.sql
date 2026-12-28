-- Keep the latest version of each order, including cancelled orders.
with ranked_orders as (
    select
        order_id,
        restaurant_id,
        placed_at,
        order_status,
        subtotal_amount,
        delivery_fee,
        discount_amount,
        total_amount,
        updated_at,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        row_number() over (
            partition by order_id
            order by updated_at desc nulls last,
                     _ingested_at desc nulls last,
                     _batch_id desc
        ) as version_rank
    from {{ source('postgres', 'orders') }}
)

select
    order_id,
    restaurant_id,
    placed_at,
    order_status,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    updated_at,
    _source_system,
    _source_table,
    _batch_id,
    _ingested_at,
    _extraction_type
from ranked_orders
where version_rank = 1
