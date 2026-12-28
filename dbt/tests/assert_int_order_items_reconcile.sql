-- Start with orders so a missing summary also fails the test.
select
    orders.order_id,
    orders.subtotal_amount as expected_subtotal,
    items.item_subtotal as calculated_subtotal
from {{ ref('stg_orders') }} as orders
left join {{ ref('int_order_items') }} as items
    on orders.order_id = items.order_id
where items.order_id is null
   or items.item_subtotal is null
   or orders.subtotal_amount is null
   or items.item_subtotal <> orders.subtotal_amount
