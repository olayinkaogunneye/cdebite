-- A retry can succeed after a failed attempt.
-- Check only orders with at least one successful payment.
with successful_payments as (
    select
        order_id,
        payment_id,
        amount,
        currency,
        count(*) over (partition by order_id) as success_count
    from {{ ref('stg_payments') }}
    where lower(trim(payment_status)) = 'succeeded'
)

select
    payments.order_id,
    payments.payment_id,
    payments.success_count,
    payments.currency,
    payments.amount as paid_amount,
    orders.total_amount as order_total
from successful_payments as payments
left join {{ ref('stg_orders') }} as orders
    on payments.order_id = orders.order_id
where payments.success_count > 1
   or orders.order_id is null
   or orders.total_amount is null
   or payments.amount is null
   or payments.amount <> orders.total_amount
