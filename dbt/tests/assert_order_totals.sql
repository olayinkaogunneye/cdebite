-- Return orders with missing amounts or an incorrect total.
select
    order_id,
    subtotal_amount,
    delivery_fee,
    discount_amount,
    total_amount,
    subtotal_amount + delivery_fee - discount_amount as expected_total
from {{ ref('stg_orders') }}
where subtotal_amount is null
   or delivery_fee is null
   or discount_amount is null
   or total_amount is null
   or total_amount <> subtotal_amount + delivery_fee - discount_amount
