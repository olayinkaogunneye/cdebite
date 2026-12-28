-- Compare the model with the original attempts and the order total.
with attempts as (
    select
        order_id,
        count(*) as attempt_count,
        count(case when lower(trim(payment_status)) = 'failed' then 1 end) as failures,
        count(case when lower(trim(payment_status)) = 'succeeded' then 1 end) as successes,
        min(case when lower(trim(payment_status)) = 'succeeded' then attempt_number end) as first_success,
        sum(case when lower(trim(payment_status)) = 'succeeded' then amount else 0 end) as paid
    from {{ ref('stg_payments') }}
    group by order_id
)

select
    o.order_id,
    p.payment_outcome,
    a.attempt_count,
    p.payment_attempts,
    o.total_amount,
    p.paid_amount
from {{ ref('stg_orders') }} o
left join attempts a on o.order_id = a.order_id
left join {{ ref('int_order_payments') }} p on o.order_id = p.order_id
where a.order_id is null
   or p.order_id is null
   or p.payment_attempts is distinct from a.attempt_count
   or p.failed_attempts is distinct from a.failures
   or p.successful_attempts is distinct from a.successes
   or p.first_success_attempt is distinct from a.first_success
   or p.paid_amount is distinct from a.paid
   or a.successes + a.failures <> a.attempt_count
   or a.successes > 1
   or (a.successes = 1 and p.paid_amount is distinct from o.total_amount)
   or (a.successes = 1 and a.first_success is distinct from a.attempt_count)
   or p.payment_outcome is distinct from
      case
          when a.successes = 0 then 'all_failed'
          when a.attempt_count = 1 then 'first_try_success'
          else 'retry_success'
      end
