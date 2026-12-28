-- Add the item lines before comparing them with each order.
with item_totals as (
    select
        order_id,
        sum(line_total) as item_subtotal,
        count(*) - count(line_total) as missing_line_totals
    from {{ ref('stg_order_items') }}
    group by order_id
)

-- Return only orders that need investigation.
select
    orders.order_id,
    orders.subtotal_amount,
    items.item_subtotal,
    items.missing_line_totals
from {{ ref('stg_orders') }} as orders
left join item_totals as items
    on orders.order_id = items.order_id
where items.order_id is null
   or items.missing_line_totals > 0
   or orders.subtotal_amount is null
   or orders.subtotal_amount <> items.item_subtotal
