-- Keep one row per order and distinguish attempts from successful payments.
with attempts as (
    select
        order_id,
        attempt_number,
        lower(trim(payment_status)) as status_name,
        nullif(upper(trim(currency)), '') as currency_code,
        amount
    from {{ ref('stg_payments') }}
),

order_summary as (
    select
        order_id,
        count(*) as payment_attempts,
        sum(case when status_name = 'succeeded' then 1 else 0 end) as successful_attempts,
        sum(case when status_name = 'failed' then 1 else 0 end) as failed_attempts,

        -- Attempt numbers must run from 1 to the number of attempts without gaps.
        case
            when min(attempt_number) = 1
             and max(attempt_number) = count(*)
             and count(distinct attempt_number) = count(*)
            then true else false
        end as valid_sequence,
        min(case when status_name = 'succeeded' then attempt_number end) as first_success_attempt,

        -- A missing or mixed currency makes the order amount unsafe to report.
        case
            when count(currency_code) = count(*) and count(distinct currency_code) = 1
            then min(currency_code)
        end as currency,
        count(*) - count(amount) as missing_amounts,
        max(case when status_name = 'succeeded' then amount end) as success_amount
    from attempts
    group by order_id
)

select
    order_id,
    payment_attempts,
    successful_attempts,
    failed_attempts,
    first_success_attempt,
    currency,
    case
        when not valid_sequence then 'invalid_sequence'
        when successful_attempts > 1 then 'multiple_successes'
        when successful_attempts + failed_attempts <> payment_attempts then 'unknown_status'
        when successful_attempts = 0 then 'all_failed'
        when first_success_attempt < payment_attempts then 'attempt_after_success'
        when first_success_attempt = 1 then 'first_try_success'
        else 'retry_success'
    end as payment_outcome,
    case
        when currency is null or missing_amounts > 0 then null
        when successful_attempts = 1 then success_amount
        when failed_attempts = payment_attempts then 0
    end as paid_amount
from order_summary
