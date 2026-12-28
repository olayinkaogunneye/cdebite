-- Keep every attempt, using its most recent payment status.
with ranked_payments as (
    select
        payment_id,
        order_id,
        payment_status,
        attempt_number,
        amount,
        currency,
        updated_at,
        _source_system,
        _source_table,
        _batch_id,
        _ingested_at,
        _extraction_type,
        row_number() over (
            partition by payment_id
            order by updated_at desc nulls last,
                     _ingested_at desc nulls last,
                     _batch_id desc
        ) as version_rank
    from {{ source('postgres', 'payments') }}
)

select
    payment_id,
    order_id,
    payment_status,
    attempt_number,
    amount,
    currency,
    updated_at,
    _source_system,
    _source_table,
    _batch_id,
    _ingested_at,
    _extraction_type
from ranked_payments
where version_rank = 1
