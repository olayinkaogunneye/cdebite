-- Warn when an order differs from the pattern in the first full load.
{{ config(severity='warn') }}

with payment_summary as (
    select
        order_id,
        count(*) as attempts,
        sum(case when lower(trim(payment_status)) = 'succeeded'
                 then 1 else 0 end) as successes
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    orders.order_id,
    orders.order_status,
    coalesce(payments.attempts, 0) as payment_attempts,
    coalesce(payments.successes, 0) as successful_payments
from {{ ref('stg_orders') }} as orders
left join payment_summary as payments
    on orders.order_id = payments.order_id
where payments.order_id is null
   or nullif(trim(orders.order_status), '') is null
   or (lower(trim(orders.order_status)) = 'cancelled' and payments.successes > 0)
   or (lower(trim(orders.order_status)) <> 'cancelled' and payments.successes = 0)
